"""Government-source ETL policy declarations and historical receipt-backed prior reader.

Active government pipelines publish native tables without per-row receipts. This module keeps the
declared policies, earlier policy lineage, and ``internal_prior`` for restoring historical
receipt-era priors.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from contextvars import ContextVar
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import etl_bulk, government_bulk
from spicy_regs.etl_receipts import (
    DatasetPolicy,
    read_with_receipts,
    select_receipts,
)
from spicy_regs.policy_migrations import earlier_policies
from spicy_regs.sources import publication
from spicy_regs.transforms.government_source_shapes import (
    IDENTITY_FIELDS,
    LEGACY_COLUMNS,
    SUBJECT_SCHEMAS,
    GovernmentShapeError,
)
from spicy_regs.transforms.parquet_rows import write_rows

#: A dataset whose subject columns changed after it first published states its own version; the rest keep the
#: family's. Columns returned from the receipt to the subject table on 2026-10-05: gao_decisions
#: ``b_numbers_truncated``; gao_recommendations ``first_seen`` and ``last_seen``. Columns added on 2026-10-05 (owner
#: decision 2026-10-04): gao_reports ``major_rule_agency``, ``major_rule_rins`` and ``major_rule_fr_citations``.
#: fcc_proceedings gs/2 (ss-17vd): ``date_nprm``, ``date_reporting_and_order`` and ``rule_section`` added, ECFS fields
#: the July 2026 column list left out by mistake; the four comment-window columns ECFS never filled dropped (owner,
#: 2026-10-31).
POLICY_VERSIONS = {
    "crs_reports": "government-sources/3",
    "fcc_filings": "government-sources/3",
    "fcc_proceedings": "government-sources/2",
    "gao_decisions": "government-sources/3",
    "gao_recommendations": "government-sources/2",
    "gao_reports": "government-sources/4",
    # 2026-10-30 (ss-hqoi), /2: fifteen native filing fields the first mapper dropped, rebuilt from retained pages.
    # 2026-11-11 (ss-vse3): the family's receipts are retired and ``url``, which only they held, is the last column
    # of these three (``PROMOTED_LAST``); the first night fills it from the last receipts (``build_lobbying_filings``).
    "lobbying_filings": "government-sources/3",
    "lobbying_registrants": "government-sources/2",
    "lobbying_clients": "government-sources/2",
}
POLICIES = {
    dataset: DatasetPolicy(
        dataset,
        schema,
        tuple(IDENTITY_FIELDS[dataset]),
        ("raw_record",),
        policy_version=POLICY_VERSIONS.get(dataset, "government-sources/1"),
        nullable_identity_fields=("entity_eft_indicator",) if dataset == "sam_entities" else (),
    )
    for dataset, schema in SUBJECT_SCHEMAS.items()
}

#: Exact policies a published prior may still carry (``policy_migrations``). A prior is read under one only to
#: restore its receipts' whole original rows.
EARLIER_POLICIES: dict[str, tuple[DatasetPolicy, ...]] = {name: earlier_policies(p) for name, p in POLICIES.items()}
_INHERITED: ContextVar[dict[str, Path] | None] = ContextVar("government_prior_receipts", default=None)
BUILD_METADATA = ".government-etl-build.json"


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _legacy_schema(dataset: str) -> pa.Schema:
    return pa.schema(
        [
            (
                c,
                pa.int64()
                if c in ("recommendation_count", "matters_for_congress_count", "page_count")
                else pa.string(),
            )
            for c in LEGACY_COLUMNS[dataset]
        ]
    )


def _native(path: Path, dataset: str) -> bool:
    schema = pq.read_schema(path)
    return (
        schema.metadata is not None
        and schema.metadata.get(b"government_etl_policy") == b"1"
        or (
            not schema.equals(_legacy_schema(dataset), check_metadata=False)
            and schema.equals(SUBJECT_SCHEMAS[dataset], check_metadata=False)
        )
    )


def _prior_policy(dataset: str, path: Path) -> DatasetPolicy:
    """The earlier policy whose exact subject schema the prior was written under, else the current one."""
    schema = pq.read_schema(path)
    return next(
        (p for p in EARLIER_POLICIES.get(dataset, ()) if schema.equals(p.subject_schema, check_metadata=False)),
        POLICIES[dataset],
    )


def internal_prior(
    dataset: str,
    path: Path,
    *,
    receipt_path: Path | None = None,
    generation_id: str | None = None,
    admit: Callable[[Path, Path | None], None] | None = None,
    work_dir: Path | None = None,
) -> Path:
    """Restore literal processing input from a validated native subject/receipt pair.

    Explicit local receipt selection takes precedence. Otherwise a build metadata
    file must pin the subject bytes, or the captured publication index must pin
    them. Missing, changed, wrong-generation or ambiguous receipts always refuse.
    Legacy source-shaped inputs remain explicitly distinguishable by schema.
    """
    if not _native(path, dataset):
        if admit is not None:
            admit(path, None)
        if unknown := set(pq.read_schema(path).names) - set(LEGACY_COLUMNS[dataset]):
            raise GovernmentShapeError(f"{dataset}: unclassified prior fields {sorted(unknown)}")
        return path
    work_dir = work_dir or path.parent
    scratch = work_dir / f".{path.name}.receipts.parquet"
    selected = work_dir / f".{path.name}.selected-receipts.parquet"
    restored = work_dir / f".{path.name}.processing.parquet"
    try:
        if receipt_path is None:
            local = path.parent / BUILD_METADATA
            metadata = json.loads(local.read_text()) if local.exists() else None
            if metadata and metadata.get("subjects", {}).get(dataset, {}).get("sha256") == _digest(path):
                receipt_path = Path(metadata["receipt_path"])
                if _digest(receipt_path) != metadata["receipt_sha256"]:
                    raise ValueError("Local receipt bytes differ from the selected build")
                generation_id = metadata["generation_id"]
            else:
                public_url = os.getenv("R2_PUBLIC_URL")
                if not public_url:
                    raise ValueError(f"{dataset}: native prior requires explicitly selected receipts")
                index = publication.current_index(public_url)
                descriptor = publication.table_descriptor(index, dataset + ".parquet")
                if descriptor is None or descriptor.get("sha256") != _digest(path):
                    raise ValueError("Local native prior differs from the selected publication")
                members = publication.receipt_members(index, dataset=dataset)
                if len(members) != 1:
                    raise ValueError("Expected one selected family receipt member")
                if not publication.fetch_member(public_url, members[0], scratch, dataset + " receipts"):
                    raise ValueError("Selected receipt member is missing")
                receipt_path = scratch
                owner = publication.table_owner(index, dataset + ".parquet")
                assert owner is not None
                generation_id = owner[1]["etlReceipts"]["generationId"]
        if generation_id is None:
            raise ValueError("An explicit receipt generation identity is required")
        if admit is not None:
            admit(path, receipt_path)
        select_receipts(receipt_path, selected, dataset=dataset)
        inherited = _INHERITED.get()
        if inherited is not None:
            inherited[dataset] = selected
        policy = _prior_policy(dataset, path)
        try:
            government_bulk.restore_legacy(
                path,
                selected,
                restored,
                dataset=dataset,
                policy=policy,
                generation_id=generation_id,
                schema=_legacy_schema(dataset),
            )
        except etl_bulk.NotBulkEligible as error:
            etl_bulk.log_row_fallback(
                "prior restore", error, dataset=dataset, rows=pq.ParquetFile(path).metadata.num_rows
            )
            restored_rows = (
                row["raw_record"] for row in read_with_receipts([path], [selected], policy, generation_id=generation_id)
            )
            write_rows(restored_rows, restored, _legacy_schema(dataset))
        return restored
    finally:
        scratch.unlink(missing_ok=True)
        if _INHERITED.get() is None:
            selected.unlink(missing_ok=True)
