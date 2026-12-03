"""Government-source ETL policy declarations and earlier policy lineage."""

from __future__ import annotations

import hashlib
from pathlib import Path

from spicy_regs.etl_receipts import DatasetPolicy
from spicy_regs.policy_migrations import earlier_policies
from spicy_regs.transforms.government_source_shapes import (
    IDENTITY_FIELDS,
    SUBJECT_SCHEMAS,
)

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
    # of these three (``PROMOTED_LAST``).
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

#: Exact policies a published prior may still carry (``policy_migrations``).
EARLIER_POLICIES: dict[str, tuple[DatasetPolicy, ...]] = {name: earlier_policies(p) for name, p in POLICIES.items()}


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
