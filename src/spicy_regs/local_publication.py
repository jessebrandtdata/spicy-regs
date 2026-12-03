"""Publish one locally built generation of a family that no hosted workflow builds.

``--dry-run`` runs the real publication guards against a private disk store seeded with the public
index: no credentials are read and nothing leaves this machine. Without it the command compares with
the stored index, writes to the verified R2 target, then reads the family back as an anonymous reader
and records what was served. The per-family steps are in docs/local-family-refresh.md.

``unpublish-families`` (:func:`unpublish_main`) is the reverse hand write: it takes whole families out of the
index through the same conditional pointer write, a dry run unless told the index ETag to replace.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from typing import Any

from spicy_regs.catalog_refresh_request import REQUEST_ENV
from spicy_regs.disbursement_summary_tables import (
    FAMILY_TABLES as DISBURSEMENT_SUMMARY_FAMILIES,
    SINGLE_FILE_SUMMARY_FAMILIES,
)
from spicy_regs.generations import implementation_id
from spicy_regs.source_evidence import (
    ARCHIVE_REFERENCE,
    BULK_ARCHIVE_HASH_ONLY_BYTES,
    INPUT_ROLE,
    JOURNAL,
    is_original,
)
from spicy_regs.sources import publication, r2
from spicy_regs.sources.publication import PublicationError

_HISTORICAL_DISBURSEMENT_FAMILIES = frozenset({"senate-disbursements", *DISBURSEMENT_SUMMARY_FAMILIES})

#: Families refreshed by hand. A family with a hosted workflow is published by that workflow, never from here.
#: court-opinions has none: its 51.5 GiB export takes longer to download than a hosted job may run
#: (docs/court-receipt-archive.md). uscode-editions has none: each edition is added by an explicit decision, after
#: an independent audit of its original (docs/uscode-editions.md).
LOCAL_FAMILIES = frozenset({
    "gsa-iolp",
    "cbo-data",
    "census-acs",
    "cbo-eval-projections",
    "cms-medicaid",
    "cms-open-payments",
    "cms-part-b",
    "cms-part-b-associations",
    "cms-part-d",
    "court-opinion-texts",
    "court-opinions",
    "courtlistener-bankruptcy-dockets",
    "courtlistener-reference",
    "crs-report-files",
    "cms-medicare-provider",
    "executive-disclosures",
    "fec-election-results",
    "fec-research-profiles",
    "lobbying-quarterly-profiles",
    "historical-vetoes",
    "hospital-cost-reports",
    "house-disbursement-pages",
    "house-disclosures",
    "fjc-judicial-careers",
    "irs-527",
    "irs-form990",
    "sam-exclusions",
    "sam-opportunities",
    "scdb-supreme-court",
    "sec-edgar",
    "senate-disclosures",
    "table3-history",
    "foreign-assistance",
    "usaspending-awards",
    "uscode-editions",
    "white-house-actions",
    *_HISTORICAL_DISBURSEMENT_FAMILIES,
})
RAW_ROOT_ENV = "SPICYGOV_RAW_ROOT"
#: Either one loosens the publisher's shrink guard (``r2._assert_upload_safe``).
SHRINK_OVERRIDES = ("R2_ALLOW_SHRINK", "R2_MIN_SIZE_RATIO")
#: Free space that ``publish-local-generation --dry-run`` must leave on the target volume (40 GiB).
DRY_RUN_FREE_FLOOR_BYTES = 40 * 1024**3
#: Maximum evidence blob size (50 MiB) admitted into R2 ``source-evidence/blobs/`` without explicit override.
BULK_EVIDENCE_BLOB_LIMIT_BYTES = BULK_ARCHIVE_HASH_ONLY_BYTES


def _family_schemas(family: str) -> dict | None:
    """Declared Arrow ``SCHEMAS`` for local families with explicit Arrow schema modules."""
    if summary_tables := DISBURSEMENT_SUMMARY_FAMILIES.get(family):
        from spicy_regs.schemas.disbursement_summaries import SCHEMAS
        return {table: SCHEMAS[table] for table in summary_tables}
    if family == "cbo-data":
        from spicy_regs.transforms.build_cbo_data import SCHEMAS
        return SCHEMAS
    if family == "cbo-eval-projections":
        from spicy_regs.transforms.build_cbo_eval_projections import SCHEMAS
        return SCHEMAS
    if family == "census-acs":
        from spicy_regs.transforms.build_census_acs import SCHEMAS
        return SCHEMAS
    if family == "cms-medicaid":
        from spicy_regs.transforms.build_cms_medicaid import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    if family == "cms-medicare-provider":
        from spicy_regs.transforms.build_cms_provider import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    if family == "cms-open-payments":
        from spicy_regs.transforms.build_cms_open_payments import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    if family == "cms-part-b":
        from spicy_regs.transforms.build_cms_part_b import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    if family == "cms-part-b-associations":
        from spicy_regs.transforms.build_cms_part_b_associations import SCHEMAS
        return SCHEMAS
    if family == "cms-part-d":
        from spicy_regs.transforms.build_cms_part_d import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    if family == "court-opinion-texts":
        from spicy_regs.court_subjects import SUBJECT_SCHEMAS
        return {"court_opinion_texts": SUBJECT_SCHEMAS["court_opinion_texts"]}
    if family == "courtlistener-bankruptcy-dockets":
        from spicy_regs.transforms.build_courtlistener_bankruptcy_dockets import SCHEMAS
        return SCHEMAS
    if family == "courtlistener-reference":
        from spicy_regs.transforms.build_courtlistener_reference import SCHEMAS
        return SCHEMAS
    if family == "crs-report-files":
        from spicy_regs.transforms.build_crs_report_files import DATASET, SCHEMA
        return {DATASET: SCHEMA}
    if family == "executive-disclosures":
        from spicy_regs.transforms.build_executive_disclosures import SCHEMAS
        return SCHEMAS
    if family == "fec-election-results":
        from spicy_regs.transforms.fec_election_results import SCHEMAS
        return SCHEMAS
    if family == "fec-research-profiles":
        from spicy_regs.pipelines.fec_research_profiles import SCHEMAS
        return SCHEMAS
    if family == "fjc-judicial-careers":
        from spicy_regs.transforms.build_fjc import SCHEMAS
        return SCHEMAS
    if family == "foreign-assistance":
        from spicy_regs.transforms.build_foreign_assistance import SCHEMAS
        return SCHEMAS
    if family == "gsa-iolp":
        from spicy_regs.transforms.build_gsa_iolp import SCHEMAS
        return SCHEMAS
    if family == "historical-vetoes":
        from spicy_regs.transforms.build_historical_vetoes import SCHEMAS
        return SCHEMAS
    if family == "hospital-cost-reports":
        from spicy_regs.transforms.build_hospital_cost_reports import SCHEMAS
        return SCHEMAS
    if family == "house-disbursement-pages":
        from spicy_regs.schemas.house_disbursement_pages import SCHEMAS
        return SCHEMAS
    if family == "house-disclosures":
        from spicy_regs.pipelines.house_disclosures import SCHEMAS
        return SCHEMAS
    if family == "irs-527":
        from spicy_regs.transforms.build_irs_527 import SCHEMAS
        return SCHEMAS
    if family == "irs-form990":
        from spicy_regs.transforms.build_irs_form990 import SCHEMAS
        return SCHEMAS
    if family == "lobbying-quarterly-profiles":
        from spicy_regs.transforms.build_lobbying_quarterly_profiles import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    if family == "sam-exclusions":
        from spicy_regs.transforms.build_sam_sources import SCHEMAS, SNAPSHOTS, TABLES
        return {key: SCHEMAS[key] for key in (TABLES["exclusions"], SNAPSHOTS["exclusions"])}
    if family == "sam-opportunities":
        from spicy_regs.transforms.build_sam_sources import SCHEMAS, SNAPSHOTS, TABLES
        return {key: SCHEMAS[key] for key in (TABLES["opportunities"], SNAPSHOTS["opportunities"])}
    if family == "scdb-supreme-court":
        from spicy_regs.transforms.build_scdb import SCHEMAS
        return SCHEMAS
    if family == "sec-edgar":
        from spicy_regs.transforms.build_sec_edgar import SCHEMAS
        return SCHEMAS
    if family == "senate-disclosures":
        from spicy_regs.schemas.senate_disclosures import SCHEMAS
        return SCHEMAS
    if family == "senate-disbursements":
        from spicy_regs.schemas.senate_disbursements import SCHEMAS
        return SCHEMAS
    if family == "table3-history":
        from spicy_regs.sources.table3_history import SCHEMAS
        return SCHEMAS
    if family == "usaspending-awards":
        from spicy_regs.transforms.build_usaspending_awards import SCHEMAS
        return SCHEMAS
    if family == "uscode-editions":
        from spicy_regs.sources.uscode_editions import SCHEMAS
        return SCHEMAS
    if family == "white-house-actions":
        from spicy_regs.pipelines.white_house import SCHEMA, TABLE
        return {TABLE: SCHEMA}
    return None


def _parquet_schema_diff(expected, actual, *, check_nullability: bool = False) -> list[str]:
    from spicy_regs.odcs_contracts import parquet_schema_diff

    return parquet_schema_diff(expected, actual, check_order=True, check_nullability=check_nullability)


def _resolve_family_odcs_contract(
    family: str,
    *,
    odcs_contract: Path | Mapping[str, Any] | None = None,
    odcs_contracts_dir: Path | None = None,
    require_odcs_contract: bool = False,
) -> tuple[dict[str, Any], str] | None:
    """Load and validate an explicit or manifest-enrolled ODCS v3.2.0 DataContract for ``family``."""
    from spicy_regs.odcs_contracts import (
        DEFAULT_ODCS_DIR,
        ODCSContractError,
        load_enrolled_family_contract,
        validate_odcs_v320_contract,
    )

    if odcs_contract is not None:
        if isinstance(odcs_contract, (str, Path)):
            contract_path = Path(odcs_contract)
            if contract_path.is_symlink():
                raise PublicationError(f"{family} ODCS contract path must not be a symlink: {contract_path}")
            if not contract_path.is_file():
                raise PublicationError(f"{family} ODCS contract file is missing: {contract_path}")
            try:
                contract = json.loads(contract_path.read_bytes())
            except (OSError, ValueError) as exc:
                raise PublicationError(f"{family} ODCS contract {contract_path} could not be parsed: {exc}") from exc
            source = str(contract_path)
        elif isinstance(odcs_contract, Mapping):
            contract = dict(odcs_contract)
            source = str(contract.get("id") or "<in-memory>")
        else:
            raise PublicationError(f"Unsupported ODCS contract input type: {type(odcs_contract).__name__}")
        if errors := validate_odcs_v320_contract(contract):
            raise PublicationError(f"{family} ODCS contract ({source}) is invalid: " + "; ".join(errors))
        declared_family = next(
            (
                cp.get("value")
                for cp in contract.get("customProperties", ())
                if isinstance(cp, Mapping) and cp.get("vendor") == "spicy-regs" and cp.get("property") == "family"
            ),
            None,
        )
        if declared_family is not None and declared_family != family:
            raise PublicationError(
                f"ODCS contract ({source}) declares family {declared_family!r}, not the expected {family!r}"
            )
        return contract, source

    explicit_dir = odcs_contracts_dir is not None
    contracts_dir = DEFAULT_ODCS_DIR if odcs_contracts_dir is None else Path(odcs_contracts_dir)
    if explicit_dir:
        if contracts_dir.is_symlink():
            raise PublicationError(f"{family} ODCS contracts directory must not be a symlink: {contracts_dir}")
        if not contracts_dir.is_dir():
            raise PublicationError(f"{family} ODCS contracts directory does not exist: {contracts_dir}")
        manifest_path = contracts_dir / "manifest.json"
        if manifest_path.is_symlink():
            raise PublicationError(f"{family} ODCS manifest must not be a symlink: {manifest_path}")
        if not manifest_path.is_file():
            raise PublicationError(f"{family} ODCS contracts directory is missing manifest.json: {manifest_path}")
    try:
        loaded = load_enrolled_family_contract(family, contracts_dir=contracts_dir)
    except ODCSContractError as exc:
        raise PublicationError(f"{family} ODCS contract check failed: {exc}") from exc
    if loaded is None:
        if require_odcs_contract or family in _HISTORICAL_DISBURSEMENT_FAMILIES:
            raise PublicationError(
                f"{family} requires an enrolled ODCS v3.2.0 DataContract in {contracts_dir}. "
                "Pass --odcs-contract or point --odcs-dir to an export that enrolls this family."
            )
        return None
    contract, contract_path = loaded
    return contract, str(contract_path)


def _candidate_table_files(directory: Path, family: str, root: Mapping) -> dict[str, list[Path]]:
    """Resolve every declared table's local Parquet file(s) in ``directory``, failing closed if absent."""
    tables = root.get("spec", {}).get("tables") or {}
    resolved: dict[str, list[Path]] = {}
    for table_key, table_spec in sorted(tables.items()):
        table_name = table_key.removesuffix(".parquet")
        if "partitionColumns" in table_spec:
            member_dir = directory / table_name
            files = sorted(member_dir.rglob("*.parquet")) if member_dir.is_dir() else []
            if not files:
                raise PublicationError(f"{family} partitioned table {table_key!r} has no Parquet member files")
        else:
            parquet_path = directory / table_key
            if not parquet_path.is_file():
                raise PublicationError(f"{family} table {table_key!r} is missing its Parquet file")
            files = [parquet_path]
        resolved[table_name] = files
    return resolved


def _verify_family_schemas(
    directory: Path,
    family: str,
    root: dict,
    *,
    odcs_contract: Path | Mapping[str, Any] | None = None,
    odcs_contracts_dir: Path | None = None,
    require_odcs_contract: bool = False,
) -> dict[str, Any] | None:
    """Refuse any candidate generation whose Parquet schemas drift from declared Arrow or ODCS v3.2.0 contracts."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.odcs_contracts import (
        ODCSContractError,
        contract_declared_schemas,
        verify_parquet_schema_parity,
    )
    from spicy_regs.reader_parity import ConsumerParityError, verify_family_reader_parity

    declared = _family_schemas(family)
    resolved_odcs = _resolve_family_odcs_contract(
        family,
        odcs_contract=odcs_contract,
        odcs_contracts_dir=odcs_contracts_dir,
        require_odcs_contract=require_odcs_contract,
    )
    if declared is None and resolved_odcs is None:
        return None

    tables = root.get("spec", {}).get("tables") or {}
    historical_disbursements = family in _HISTORICAL_DISBURSEMENT_FAMILIES
    if historical_disbursements:
        from spicy_regs.schemas.disbursement_pages import PARTITION_COLUMNS

        assert declared is not None
        expected_keys = {f"{name}.parquet" for name in declared}
        if missing := expected_keys - tables.keys():
            raise PublicationError(f"{family} candidate generation is missing required tables {sorted(missing)}")
        if unexpected := tables.keys() - expected_keys:
            raise PublicationError(f"{family} candidate generation declares unexpected tables {sorted(unexpected)}")
        single_file_summary = family in SINGLE_FILE_SUMMARY_FAMILIES
        for table_key, spec in tables.items():
            if single_file_summary:
                if "partitionColumns" in spec:
                    raise PublicationError(
                        f"{family} table {table_key!r} must be a single-file table, not partitioned"
                    )
            elif spec.get("partitionColumns") != list(PARTITION_COLUMNS):
                raise PublicationError(
                    f"{family} table {table_key!r} must declare partitionColumns {list(PARTITION_COLUMNS)}"
                )
    candidate_files = _candidate_table_files(directory, family, root)

    if declared is not None:
        for table_key in sorted(tables):
            table_name = table_key.removesuffix(".parquet")
            if table_name not in declared:
                raise PublicationError(
                    f"{family} candidate generation declares unexpected table {table_key!r}; "
                    f"declared tables are {sorted(declared)}"
                )
            expected = declared[table_name]
            for parquet_path in candidate_files[table_name]:
                relative = parquet_path.relative_to(directory).as_posix()
                try:
                    actual = pq.read_schema(parquet_path)
                except (pa.ArrowException, OSError) as exc:
                    raise PublicationError(
                        f"{family} schema parity check could not read Parquet schema for {table_key} ({relative}): "
                        f"{exc}"
                    ) from exc
                if issues := _parquet_schema_diff(expected, actual, check_nullability=historical_disbursements):
                    raise PublicationError(
                        f"{family} schema parity check failed for {table_key} ({relative}): "
                        + "; ".join(issues)
                    )

    try:
        verify_family_reader_parity(family, declared_schemas=declared)
    except ConsumerParityError as exc:
        raise PublicationError(f"{family} reader parity check failed: {exc}") from exc

    if resolved_odcs is None:
        return None

    contract, contract_source = resolved_odcs
    try:
        odcs_declared = contract_declared_schemas(contract)
        if declared is not None:
            for table_name in sorted(candidate_files):
                if table_name in odcs_declared and table_name in declared:
                    if contract_issues := _parquet_schema_diff(
                        odcs_declared[table_name], declared[table_name], check_nullability=historical_disbursements
                    ):
                        raise PublicationError(
                            f"{family} ODCS contract ({contract_source}) disagrees with declared Arrow schema "
                            f"for {table_name!r}: " + "; ".join(contract_issues)
                        )
        parity_summary = verify_parquet_schema_parity(
            odcs_declared,
            candidate_files,
            check_order=True,
            check_nullability=historical_disbursements,
            allow_subset_tables=not historical_disbursements,
        )
    except ODCSContractError as exc:
        raise PublicationError(f"{family} ODCS schema parity check failed ({contract_source}): {exc}") from exc

    return {
        "contract_id": contract["id"],
        "odcs_api_version": contract["apiVersion"],
        "domain": contract["domain"],
        "source": contract_source,
        "tables": parity_summary,
    }


def _candidate(
    directory: Path,
    family: str,
    evidence: tuple[Path, ...],
    *,
    odcs_contract: Path | Mapping[str, Any] | None = None,
    odcs_contracts_dir: Path | None = None,
    require_odcs_contract: bool = False,
    verify_schemas: bool = True,
) -> dict:
    """The generation's root, refused unless it is the expected family and pins source evidence.

    Every family here builds with evidence, so a root without it is not one of their builds. Publication
    admits the members and holds ``evidence`` to the root's pins later.
    """
    root = json.loads((directory / "artifact.json").read_bytes())
    if root["spec"]["family"] != family:
        raise PublicationError(f"Generation is family {root['spec']['family']}, not the expected {family}")
    if not evidence or not any(item["role"] == INPUT_ROLE for item in root["inputs"]):
        raise PublicationError(f"A {family} generation is published with the source evidence it pins; pass --evidence")
    if verify_schemas:
        _verify_family_schemas(
            directory,
            family,
            root,
            odcs_contract=odcs_contract,
            odcs_contracts_dir=odcs_contracts_dir,
            require_odcs_contract=require_odcs_contract,
        )
    return root


def _require_prior(live: dict | None, expected: str | None, family: str) -> None:
    """Refuse when the live family is not the generation the build was compared against."""
    if expected is None:
        return
    wanted = expected.removeprefix(f"generations/{family}/").removeprefix("sha256:")
    if not re.fullmatch(r"[0-9a-f]{8,64}", wanted):
        raise ValueError("--expect-prior takes a generation digest, its prefix path or its first 8 or more hex digits")
    held = live["artifactDigest"].removeprefix("sha256:") if live else None
    if held is None or not held.startswith(wanted):
        raise PublicationError(
            f"Live {family} is {held or 'absent'}, not the expected prior {wanted}; compare the build with it again"
        )


def _cited_originals(evidence: Path) -> set[str]:
    """The digest of every retained publisher original an evidence journal cites in the central raw archive.

    Files the build wrote for itself (a selection, a manifest, a normalized input) are published with the
    evidence, not kept in the raw archive, so they are not asked of it. Non-retaining captures
    (``evidence_policy="hash_only"`` / ``body_retained=False``) intentionally record only their digest and
    HTTP metadata without storing a body blob in the central raw archive.
    """
    cited = set()
    for line in (evidence / JOURNAL).read_text().splitlines():
        event = json.loads(line)
        if is_original(event) and event.get("body_retained") is not False and event.get("sha256"):
            cited.add(event["sha256"])
    return cited


def _require_shared_raw(evidence: tuple[Path, ...]) -> None:
    """Refuse a build unless every original it cites is in the shared raw archive.

    A scratch build's tables and evidence pins equal a real build's, so two things are checked. The pointer
    each build leaves beside its evidence must name the shared archive; an evidence directory moved away from
    its pointer is refused. And each original the journal cites must be present in the shared archive by
    digest, which also catches a build that read its originals from another archive than its pointer names.
    Presence is checked by name; the archive's own verification hashes the bytes.
    """
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore, default_raw_archive_root

    if os.environ.get(RAW_ROOT_ENV):
        raise PublicationError(f"Unset {RAW_ROOT_ENV}: a publish reads its originals from the shared raw archive")
    shared = default_raw_archive_root().resolve()
    store = CentralRawArchiveStore(shared, create=False)
    for directory in evidence:
        pointer = directory.parent / ARCHIVE_REFERENCE
        if not pointer.exists():
            raise PublicationError(f"{directory} is not beside the {ARCHIVE_REFERENCE} its build wrote; "
                                   "publish the evidence from its build directory")
        if Path(json.loads(pointer.read_bytes())["root"]).resolve() != shared:
            raise PublicationError("Generation was built on another raw archive than the shared one")
        absent = []
        for digest in sorted(_cited_originals(directory)):
            try:
                with store.open(digest):
                    pass
            except FileNotFoundError:
                absent.append(digest)
        if absent:
            raise PublicationError(f"{len(absent)} cited original(s) are not in the shared raw archive, "
                                   f"first {absent[0]}; acquire into it before publishing")


def _require_default_thresholds() -> None:
    """Refuse when the shrink guard is loosened, so a dry run and the publish it rehearses apply one threshold."""
    if loosened := sorted(name for name in SHRINK_OVERRIDES if os.environ.get(name)):
        raise PublicationError("Unset " + " and ".join(loosened) + ": a hand publish keeps the default shrink guard")


def _require_bulk_evidence_hash_only(
    evidence: tuple[Path, ...],
    *,
    max_blob_bytes: int | None = None,
    allow_large_evidence_blobs: bool = False,
) -> None:
    """Refuse duplicating ``>50 MiB`` immutable bulk archives into R2 ``source-evidence/blobs/``.

    Small receipts, manifests, API JSON responses, and files ``<= 50 MiB`` remain unaffected.
    """
    if allow_large_evidence_blobs:
        return
    limit = BULK_EVIDENCE_BLOB_LIMIT_BYTES if max_blob_bytes is None else max_blob_bytes
    if type(limit) is not int or limit < 1:
        raise ValueError("max_blob_bytes must be a positive integer")
    from spicy_regs.source_evidence import EvidenceMemberSource, SourceEvidenceError

    blob_sizes: list[tuple[str, int]] = []
    for ev_dir in evidence:
        ev_root_path = ev_dir / "artifact.json"
        if not ev_root_path.is_file():
            raise PublicationError(f"Evidence directory {ev_dir} is missing artifact.json")
        try:
            ev_root = json.loads(ev_root_path.read_bytes())
        except (OSError, ValueError) as exc:
            raise PublicationError(f"Cannot read evidence root {ev_root_path}: {exc}") from exc
        if not isinstance(ev_root, Mapping):
            raise PublicationError(f"Evidence root {ev_root_path} must be a JSON object")
        manifest_sizes = _strict_manifest_member_sizes(ev_dir, ev_root)
        checked_keys: set[str] = set()
        for key, byte_size in sorted(manifest_sizes.items()):
            if publication._BLOB_KEY.fullmatch(key):
                checked_keys.add(key)
                blob_sizes.append((key, byte_size))
        try:
            ev_source = EvidenceMemberSource(ev_dir)
        except (OSError, ValueError, SourceEvidenceError) as exc:
            raise PublicationError(f"Cannot inspect evidence directory {ev_dir}: {exc}") from exc
        for key in ev_source.keys():
            if key in checked_keys or not publication._BLOB_KEY.fullmatch(key):
                continue
            if key in ev_source.blobs:
                recorded = ev_source.blobs[key].get("byte_size")
                if type(recorded) is not int or recorded < 0:
                    raise PublicationError(f"Evidence blob {key} has invalid byte_size {recorded!r}")
                size = recorded
            else:
                blob_path = ev_dir / key
                try:
                    size = blob_path.stat().st_size
                except OSError as exc:
                    raise PublicationError(f"Cannot stat evidence blob {blob_path}: {exc}") from exc
            blob_sizes.append((key, size))
    publication._require_evidence_blob_limit(
        blob_sizes,
        max_blob_bytes=limit,
        allow_large_evidence_blobs=allow_large_evidence_blobs,
    )


def _prior_index(root: dict, stored: dict) -> dict:
    """The index the build read, when it recorded one: the publisher then refuses a family changed since."""
    from rulespec_artifacts import canonical_json_bytes

    return publication.parse_read_snapshot(canonical_json_bytes(root["spec"]["readSnapshot"])) if (
        root["spec"]["readSnapshot"]) else stored


@contextmanager
def _no_local_side_effects():
    """A dry run neither mirrors its unpublished generation nor asks the catalogue to refresh."""
    held = {name: os.environ.pop(name) for name in (publication.PUBLICATION_MIRROR, REQUEST_ENV) if name in os.environ}
    try:
        yield
    finally:
        os.environ.update(held)


_PUBLIC_READBACK_WORKERS = 8


def _public_readback(
    family: str,
    entry: dict,
    *,
    expected_etags: Mapping[str, str] | None = None,
    deep_audit: bool = False,
) -> int:
    """Hold what an anonymous reader is served to the published pins; returns member/footer bytes read.

    By default (``deep_audit=False``), checks ``publication.v2.json`` and ``artifact.json`` via ``GET``,
    then verifies every pinned member in parallel via anonymous ``HEAD (200, ContentLength, ETag)`` plus
    a 64 KiB Parquet footer range check (``206`` + ``PAR1`` trailer). Pass ``deep_audit=True`` to stream
    and SHA-256 every member body in full via :func:`publication.verify_member`.
    """
    served = publication.load_index(r2.VERIFIED_PUBLIC_URL)["families"].get(family)
    if served != entry:
        raise PublicationError(f"The public index serves another {family} generation than the one published")
    loaded_root = publication.load_family_root(r2.VERIFIED_PUBLIC_URL, entry)
    root = loaded_root[1] if isinstance(loaded_root, tuple) else loaded_root
    members = [
        member
        for member in publication.generation_files(entry, base_url=r2.VERIFIED_PUBLIC_URL).values()
        if member.sha256 is not None
    ]
    if isinstance(root, Mapping) and root.get("spec", {}).get("processingCheckpoints"):
        cp_map = publication.checkpoint_members_for_family(r2.VERIFIED_PUBLIC_URL, entry)
        members.extend(cp_member for _, cp_member in sorted(cp_map.values(), key=lambda pair: pair[1].path))
    if deep_audit:
        return sum(publication.verify_member(r2.VERIFIED_PUBLIC_URL, member) for member in members)
    if not members:
        return 0
    etags = expected_etags or {}

    def check_member(member: publication.Member) -> int:
        return publication.verify_member_head_and_footer(
            r2.VERIFIED_PUBLIC_URL,
            member,
            expected_etag=etags.get(member.path),
        )

    if len(members) == 1:
        return check_member(members[0])
    with ThreadPoolExecutor(max_workers=min(_PUBLIC_READBACK_WORKERS, len(members))) as pool:
        return sum(pool.map(check_member, members))


def _receipt(status: str, root: dict, entry: dict, prior: dict | None, **facts) -> dict:
    prior_tables = (prior or {}).get("tables", {})
    return {
        "status": status,
        "observed_at": datetime.now(UTC).isoformat(),
        "family": root["spec"]["family"],
        **{key: entry.get(key) for key in ("prefix", "artifactDigest", "logicalId", "publishedAt")},
        "prior": prior and {key: prior.get(key) for key in ("prefix", "artifactDigest", "publishedAt")},
        "tables": {
            key: {**{field: table[field] for field in ("rows", "byteSize", "sha256") if field in table},
                  "priorRows": prior_tables.get(key, {}).get("rows")}
            for key, table in sorted(entry["tables"].items())
        },
        "etlReceipts": entry.get("etlReceipts") and {
            field: entry["etlReceipts"][field] for field in ("key", "rows", "byteSize", "sha256")},
        "evidence": [{key: item[key] for key in ("logicalId", "artifactDigest")}
                     for item in root["inputs"] if item["role"] == INPUT_ROLE],
        "verifier_implementation_id": implementation_id(),
        **facts,
    }


def _unrelated_changes(before: dict, after: dict, family: str) -> list[str]:
    names = (before["families"].keys() | after["families"].keys()) - {family}
    return sorted(name for name in names if before["families"].get(name) != after["families"].get(name))


def _existing_ancestor(path: Path) -> Path:
    """Walk up ``path`` to the nearest existing ancestor so ``disk_usage`` probes before creating directories."""
    current = path.resolve(strict=False)
    while not current.exists():
        parent = current.parent
        if parent == current:
            break
        current = parent
    return current


def _file_opener(path: Path):
    return lambda: path.open("rb")


def _member_opener(source, key: str):
    return lambda: source.open(key)


def _strict_manifest_member_sizes(directory: Path, root: Mapping) -> dict[str, int]:
    """Read declared member byte sizes strictly so corrupt manifests fail closed."""
    sizes: dict[str, int] = {}
    references = root.get("memberManifests", ())
    if not isinstance(references, list):
        raise PublicationError(f"Evidence root in {directory} has invalid memberManifests")
    for reference in references:
        if not isinstance(reference, Mapping):
            raise PublicationError(f"Evidence root in {directory} has invalid member manifest reference")
        object_key = reference.get("objectKey")
        if not isinstance(object_key, str) or not object_key:
            raise PublicationError(f"Evidence root in {directory} has invalid member manifest objectKey")
        manifest_path = directory / object_key
        if not manifest_path.is_file():
            raise PublicationError(f"Evidence manifest {manifest_path} is missing")
        try:
            manifest = json.loads(manifest_path.read_bytes())
        except (OSError, ValueError) as exc:
            raise PublicationError(f"Cannot read evidence manifest {manifest_path}: {exc}") from exc
        if not isinstance(manifest, Mapping) or not isinstance(manifest.get("members"), list):
            raise PublicationError(f"Evidence manifest {manifest_path} has invalid members list")
        for member in manifest["members"]:
            if not isinstance(member, Mapping):
                raise PublicationError(f"Evidence manifest {manifest_path} has invalid member entry")
            key, byte_size = member.get("objectKey"), member.get("byteSize")
            if not isinstance(key, str) or type(byte_size) is not int or byte_size < 0:
                raise PublicationError(
                    f"Evidence manifest {manifest_path} has invalid member pin ({key!r}, {byte_size!r})"
                )
            sizes[key] = byte_size
    return sizes


def _manifest_member_sizes(directory: Path, root: Mapping) -> dict[str, int]:
    sizes: dict[str, int] = {}
    for reference in root.get("memberManifests", ()):
        object_key = reference.get("objectKey")
        if not isinstance(object_key, str):
            continue
        manifest_path = directory / object_key
        if not manifest_path.is_file():
            continue
        try:
            manifest = json.loads(manifest_path.read_bytes())
        except (OSError, ValueError):
            continue
        for member in manifest.get("members", ()):
            key, byte_size = member.get("objectKey"), member.get("byteSize")
            if isinstance(key, str) and type(byte_size) is int and byte_size >= 0:
                sizes[key] = byte_size
    return sizes


def _dry_run_local_sources(
    generation: Path,
    family: str,
    root: Mapping,
    live: Mapping | None,
    evidence: tuple[Path, ...],
    *,
    prior_base_url: str | None = None,
    prior_local_root: Path | None = None,
    prior_manifest_cache: dict[tuple[str, str], bytes] | None = None,
) -> dict[str, Any]:
    """Map dry-run store object keys to read-only local sources so multi-GB blobs are verified without copying."""
    from rulespec_artifacts import LocalMemberSource

    from spicy_regs.source_evidence import EvidenceMemberSource, SourceEvidenceError
    from spicy_regs.sources.disk_store import LocalObjectSource

    digest = root["artifactDigest"].removeprefix("sha256:")
    prefix = f"generations/{family}/{digest}"
    sources: dict[str, LocalObjectSource] = {}

    for key in LocalMemberSource(generation).keys():
        path = generation / key
        if path.is_file():
            local_source = LocalObjectSource(size=path.stat().st_size, open_stream=_file_opener(path), path=path)
            sources[f"{prefix}/{key}"] = local_source

    if live is not None:
        live_files = publication.generation_files(
            live,
            local_root=prior_local_root,
            base_url=prior_base_url,
            manifest_cache=prior_manifest_cache,
        )
        for key, member in live_files.items():
            local = generation / key
            if member.sha256 is not None and local.is_file() and local.stat().st_size == member.byte_size:
                sources[member.path] = LocalObjectSource(
                    size=local.stat().st_size, open_stream=_file_opener(local), path=local
                )

    for ev_dir in evidence:
        ev_root_path = ev_dir / "artifact.json"
        if not ev_root_path.is_file():
            continue
        try:
            ev_root = json.loads(ev_root_path.read_bytes())
            ev_source = EvidenceMemberSource(ev_dir)
        except (OSError, ValueError, SourceEvidenceError):
            continue
        ev_digest = str(ev_root.get("artifactDigest", "")).removeprefix("sha256:")
        manifest_sizes = _manifest_member_sizes(ev_dir, ev_root)
        for key in ev_source.keys():
            if publication._BLOB_KEY.fullmatch(key):
                remote_key = f"{publication.EVIDENCE_PREFIX}/{key}"
                blob_hex = key.rsplit("/", 1)[1]
                if key in ev_source.blobs:
                    size = manifest_sizes.get(key)
                    if size is None:
                        recorded = ev_source.blobs[key].get("byte_size")
                        size = int(recorded) if isinstance(recorded, int) and recorded >= 0 else 0
                    raw_path: Path | None = None
                    if ev_source.store is not None:
                        candidate = ev_source.store.root / "objects" / "sha256" / blob_hex[:2] / blob_hex
                        if candidate.is_file():
                            raw_path = candidate
                    blob_source = LocalObjectSource(size=size, open_stream=_member_opener(ev_source, key), path=raw_path)
                else:
                    blob_path = ev_dir / key
                    if not blob_path.is_file():
                        continue
                    blob_source = LocalObjectSource(
                        size=blob_path.stat().st_size, open_stream=_file_opener(blob_path), path=blob_path
                    )
                sources[remote_key] = blob_source
            else:
                meta_path = ev_dir / key
                if not meta_path.is_file():
                    continue
                meta_source = LocalObjectSource(
                    size=meta_path.stat().st_size, open_stream=_file_opener(meta_path), path=meta_path
                )
                if ev_digest:
                    sources[f"{publication.EVIDENCE_PREFIX}/{ev_digest}/{key}"] = meta_source
    return sources


def _projected_dry_run_bytes(
    generation: Path,
    family: str,
    root: Mapping,
    evidence: tuple[Path, ...],
    raw_index: bytes,
    *,
    local_sources: Mapping[str, Any] | None = None,
) -> int:
    """Upper bound on temporary bytes a dry run will write under ``--output``'s volume."""
    from rulespec_artifacts import LocalMemberSource

    from spicy_regs.source_evidence import EvidenceMemberSource, SourceEvidenceError

    digest = root["artifactDigest"].removeprefix("sha256:")
    prefix = f"generations/{family}/{digest}"
    root_size = (generation / "artifact.json").stat().st_size
    index_seed = len(raw_index)
    index_update = min(len(raw_index) + root_size + 4096, publication.INDEX_LIMIT)
    receipt_bytes = max(root_size + 4096, 16 * 1024)

    control_bytes = root_size
    for ref in root.get("memberManifests", ()):
        object_key = ref.get("objectKey")
        if isinstance(object_key, str) and (generation / object_key).is_file():
            control_bytes += (generation / object_key).stat().st_size

    unreferenced: list[int] = []
    for key in LocalMemberSource(generation).keys():
        path = generation / key
        if path.is_file() and (local_sources is None or f"{prefix}/{key}" not in local_sources):
            unreferenced.append(path.stat().st_size)

    for ev_dir in evidence:
        ev_root_path = ev_dir / "artifact.json"
        if not ev_root_path.is_file():
            continue
        control_bytes += ev_root_path.stat().st_size
        try:
            ev_root = json.loads(ev_root_path.read_bytes())
        except (OSError, ValueError):
            continue
        for ref in ev_root.get("memberManifests", ()):
            object_key = ref.get("objectKey")
            if isinstance(object_key, str) and (ev_dir / object_key).is_file():
                control_bytes += (ev_dir / object_key).stat().st_size
        if (ev_dir / JOURNAL).is_file():
            control_bytes += (ev_dir / JOURNAL).stat().st_size
        ev_digest = str(ev_root.get("artifactDigest", "")).removeprefix("sha256:")
        manifest_sizes = _manifest_member_sizes(ev_dir, ev_root)
        try:
            ev_source = EvidenceMemberSource(ev_dir)
        except (OSError, ValueError, SourceEvidenceError):
            continue
        for key in ev_source.keys():
            if publication._BLOB_KEY.fullmatch(key):
                remote_key = f"{publication.EVIDENCE_PREFIX}/{key}"
                if local_sources is None or remote_key not in local_sources:
                    size = manifest_sizes.get(key)
                    if size is None and key in ev_source.blobs:
                        recorded = ev_source.blobs[key].get("byte_size")
                        size = int(recorded) if isinstance(recorded, int) and recorded >= 0 else 0
                    elif size is None and (ev_dir / key).is_file():
                        size = (ev_dir / key).stat().st_size
                    if size:
                        unreferenced.append(size)
            elif ev_digest:
                remote_key = f"{publication.EVIDENCE_PREFIX}/{ev_digest}/{key}"
                if (local_sources is None or remote_key not in local_sources) and (ev_dir / key).is_file():
                    unreferenced.append((ev_dir / key).stat().st_size)

    inputs_json_bound = max(2 * control_bytes, 64 * 1024)
    # Any blob not backed by local_sources may traverse multipart scratch + reassembly (~2x peak of largest).
    unreferenced_peak = sum(unreferenced) + (max(unreferenced) if unreferenced else 0)
    return index_seed + index_update + inputs_json_bound + receipt_bytes + unreferenced_peak


def _require_dry_run_headroom(
    target_dir: Path,
    projected_bytes: int,
    *,
    disk_usage: Callable[[Path], Any] | None = None,
    floor_bytes: int = DRY_RUN_FREE_FLOOR_BYTES,
) -> dict[str, int]:
    """Refuse a dry run before writing when projected temporary bytes would leave less than ``floor_bytes`` free."""
    probe = _existing_ancestor(target_dir)
    usage = (shutil.disk_usage if disk_usage is None else disk_usage)(probe)
    free_bytes = int(usage.free)
    remaining_bytes = free_bytes - projected_bytes
    if remaining_bytes < floor_bytes:
        gib = 1024**3
        raise PublicationError(
            f"Refusing dry run on {probe}: projected {projected_bytes / gib:.3f} GiB of temporary writes "
            f"would leave {remaining_bytes / gib:.2f} GiB free, below the {floor_bytes / gib:.0f} GiB floor "
            f"(currently {free_bytes / gib:.2f} GiB free)"
        )
    return {
        "free_bytes": free_bytes,
        "projected_temp_bytes": projected_bytes,
        "floor_bytes": floor_bytes,
    }


def _default_prior_local_root(live_index: Path, prior_root: Path | None) -> Path:
    """Resolve the default local root for prior externalized manifests beside ``--live-index``.

    When ``--live-index`` points to a mirrored snapshot inside ``<mirror>/publication.v2/<sha>.json``
    and ``--prior-root`` is omitted, fall back to ``<mirror>`` so ``generations/<family>/<digest>/``
    manifests resolve automatically.
    """
    if prior_root is not None:
        return prior_root
    parent = live_index.parent
    if parent.name == publication.SNAPSHOT_DIRECTORY and not (parent / "generations").is_dir():
        return parent.parent
    return parent


def _seed_referenced_parent_manifests(
    store,
    root: Mapping,
    *,
    prior_base_url: str | None = None,
    prior_local_root: Path | None = None,
    prior_manifest_cache: dict[tuple[str, str], bytes] | None = None,
    seeded_manifests: set[str] | None = None,
) -> None:
    """Seed externalized parent manifests referenced by ``root['spec']['readSnapshot']`` into ``DiskStore``."""
    spec = root.get("spec")
    if not isinstance(spec, Mapping):
        return
    parents = spec.get("parents")
    read_snapshot = spec.get("readSnapshot")
    if not isinstance(parents, Mapping) or not isinstance(read_snapshot, Mapping):
        return
    cache = {} if prior_manifest_cache is None else prior_manifest_cache
    seeded = set() if seeded_manifests is None else seeded_manifests
    for key, parent in parents.items():
        if not isinstance(parent, Mapping) or "family" not in parent or "etag" in parent:
            continue
        owner = publication.table_owner(read_snapshot, key)
        if owner is None:
            continue
        _, parent_entry = owner
        table = parent_entry["tables"][key]
        if not publication.is_externalized_split_table(table):
            continue
        manifest_ref = table["memberManifest"]
        remote_key = f"{parent_entry['prefix']}/{manifest_ref['key']}"
        if remote_key in seeded:
            continue
        raw = publication._load_manifest_bytes(
            parent_entry,
            manifest_ref,
            local_root=prior_local_root,
            base_url=prior_base_url,
            manifest_cache=cache,
        )
        store.put_object(Bucket=store.bucket, Key=remote_key, Body=raw)
        seeded.add(remote_key)


def _seed_unchanged_members(
    store,
    live: dict | None,
    generation: Path,
    *,
    prior_base_url: str | None = None,
    prior_local_root: Path | None = None,
    prior_manifest_cache: dict[tuple[str, str], bytes] | None = None,
    seeded_manifests: set[str] | None = None,
) -> None:
    """Give the dry-run store each live member the candidate holds unchanged, from the candidate's own file.

    The publisher copies such a member inside the bucket instead of uploading it, so the copy needs its
    source. The bytes are the live member's by digest; that R2 still holds it is what a dry run cannot see.
    When ``live`` references externalized per-family member manifests, those manifests are seeded too so
    prior partition checks and copy-reuse work offline inside ``DiskStore``.
    """
    if live is None:
        return
    cache = {} if prior_manifest_cache is None else prior_manifest_cache
    seeded = set() if seeded_manifests is None else seeded_manifests
    for table in live.get("tables", {}).values():
        if publication.is_externalized_split_table(table):
            manifest_ref = table["memberManifest"]
            remote_key = f"{live['prefix']}/{manifest_ref['key']}"
            if remote_key not in seeded:
                raw = publication._load_manifest_bytes(
                    live,
                    manifest_ref,
                    local_root=prior_local_root,
                    base_url=prior_base_url,
                    manifest_cache=cache,
                )
                store.put_object(Bucket=store.bucket, Key=remote_key, Body=raw)
                seeded.add(remote_key)
    for key, member in publication.generation_files(
        live,
        local_root=prior_local_root,
        base_url=prior_base_url,
        manifest_cache=cache,
    ).items():
        local = generation / key
        if (member.sha256 is not None and local.is_file() and local.stat().st_size == member.byte_size
                and publication.file_identity(local)["sha256"] == member.sha256):
            with local.open("rb") as body:
                store.put_object(Bucket=store.bucket, Key=member.path, Body=body)


def _dry_run_metadata_only(
    args,
    root: dict,
    stored: dict,
    live: dict | None,
    *,
    odcs_parity: dict[str, Any] | None,
    prior_base_url: str | None = None,
    prior_local_root: Path | None = None,
    prior_manifest_cache: dict[tuple[str, str], bytes] | None = None,
) -> dict:
    """Validate every publication guard in metadata/receipt mode without streaming multi-GB payloads through DiskStore."""
    from rulespec_artifacts import LocalMemberSource, iter_member_descriptors

    from spicy_regs.generations import verify_generation_metadata
    from spicy_regs.source_evidence import EvidenceMemberSource, PRIOR_ROLE, verify_evidence

    artifact, members = verify_generation_metadata(args.generation)
    stored_v2 = {**stored, "version": 2}
    publication._assert_family_unchanged(stored_v2, _prior_index(root, stored), args.family, exact=False)
    compact_tables = frozenset(getattr(args, "compact_table", ()))
    allow_over_partition_tables = frozenset(getattr(args, "allow_over_partition_table", ()))
    cache = {} if prior_manifest_cache is None else prior_manifest_cache
    entry, family, old_family = publication._validate_generation_staging_gates(
        artifact,
        members,
        index=stored_v2,
        client=None,
        bucket=None,
        generation_dir=args.generation,
        added_tables=frozenset(args.added_table),
        compact_tables=compact_tables,
        allow_over_partition_tables=allow_over_partition_tables,
        prior_base_url=prior_base_url,
        prior_local_root=prior_local_root,
        prior_manifest_cache=cache,
    )
    evidence_dirs = tuple(args.evidence)
    evidence = [verify_evidence(path, verify_blobs=False) for path in evidence_dirs]
    declared = [item for item in artifact.root["inputs"] if item["role"] == INPUT_ROLE]
    actual = [{"role": INPUT_ROLE, **item.pin.as_dict()} for item in evidence]
    if actual != declared:
        raise PublicationError("Generation source evidence is missing or differs from its input pins")
    expected_prior_inputs = [value for value in artifact.root["inputs"] if value["role"] == PRIOR_ROLE]
    for item in evidence:
        if item.root["spec"]["family"] != family:
            raise PublicationError("Source evidence belongs to a different family")
        if item.root["inputs"] != expected_prior_inputs:
            raise PublicationError("Source evidence and generation name different inherited inputs")

    from spicy_regs.source_catalog.input_proof import input_proof

    generation_source = LocalMemberSource(args.generation)
    input_proof(
        artifact,
        generation_source,
        tuple((EvidenceMemberSource(path), item) for path, item in zip(evidence_dirs, evidence, strict=True)),
        members=members,
        base_url=prior_base_url,
        local_root=prior_local_root,
        manifest_cache=cache,
    )

    already_current = live is not None and publication._generation_entry(live) == entry
    moved = live if live is not None and already_current else {**entry, "publishedAt": publication._instant()}
    after, raw_after = publication._merge_family(stored_v2, family, moved)

    prior_members: dict[str, tuple[str, int]] = (
        {
            member["key"]: (member["sha256"], member["byteSize"])
            for key in old_family.get("tables", {})
            for member in publication.resolve_table_member_descriptors(
                old_family,
                key,
                local_root=prior_local_root,
                base_url=prior_base_url,
                manifest_cache=cache,
            )
        }
        if old_family is not None
        else {}
    )
    copied_keys = {
        member.object_key
        for member in members
        if old_family is not None
        and prior_members.get(member.object_key) == (member.sha256, member.byte_size)
        and member.byte_size <= publication._MAX_SINGLE_COPY_BYTES
    }
    store_bytes_written = len(raw_after)
    for key in generation_source.keys():
        if key not in copied_keys:
            store_bytes_written += (args.generation / key).stat().st_size
    seen_blobs: set[str] = set()
    for ev_dir, ev_item in zip(evidence_dirs, evidence, strict=True):
        ev_source = EvidenceMemberSource(ev_dir)
        ev_members = {m.object_key: m for m in iter_member_descriptors(ev_item, ev_source)}
        for key in ev_source.keys():
            if publication._BLOB_KEY.fullmatch(key) and key in ev_members:
                if key not in seen_blobs:
                    seen_blobs.add(key)
                    store_bytes_written += ev_members[key].byte_size
            elif (ev_dir / key).is_file():
                store_bytes_written += (ev_dir / key).stat().st_size

    allow_large = bool(getattr(args, "allow_large_evidence_blobs", False))
    return _receipt(
        "dry_run_accepted", root, after["families"][args.family], live,
        added_tables=sorted(args.added_table),
        **({"compacted_tables": sorted(compact_tables)} if compact_tables else {}),
        **({"over_partition_tables": sorted(allow_over_partition_tables)} if allow_over_partition_tables else {}),
        **({"allow_large_evidence_blobs": True} if allow_large else {}),
        other_family_changes=_unrelated_changes(stored, after, args.family),
        raw_archive="scratch: not publishable" if args.scratch_raw else "shared",
        store_bytes_written=store_bytes_written,
        store_disk_bytes_written=0,
        store_members_copied=len(copied_keys),
        **({"odcs_schema_parity": odcs_parity} if odcs_parity is not None else {}),
    )


def dry_run(args, root: dict, *, disk_usage: Callable[[Path], Any] | None = None) -> dict:
    """Every guard of a real publish against the public index; metadata-only by default, DiskStore with --deep-audit."""
    from spicy_regs.sources.disk_store import DiskStore

    odcs_parity = _verify_family_schemas(
        args.generation,
        args.family,
        root,
        odcs_contract=getattr(args, "odcs_contract", None),
        odcs_contracts_dir=getattr(args, "odcs_contracts_dir", None),
        require_odcs_contract=bool(getattr(args, "require_odcs_contract", False)),
    )
    if not args.scratch_raw:
        _require_shared_raw(tuple(args.evidence))
    allow_large = bool(getattr(args, "allow_large_evidence_blobs", False))
    _require_bulk_evidence_hash_only(
        tuple(args.evidence),
        allow_large_evidence_blobs=allow_large,
    )
    _require_default_thresholds()
    raw = args.live_index.read_bytes() if args.live_index else publication.load_index_bytes(r2.VERIFIED_PUBLIC_URL)
    if raw is None:
        raise PublicationError("The public index is absent; pass --live-index for a rehearsal without one")
    stored = publication.parse_index(raw)
    live = stored["families"].get(args.family)
    _require_prior(live, args.expect_prior, args.family)
    prior_base_url = None if args.live_index else r2.VERIFIED_PUBLIC_URL
    prior_root_arg = getattr(args, "prior_root", None)
    prior_local_root = _default_prior_local_root(args.live_index, prior_root_arg) if args.live_index else None
    prior_manifest_cache: dict[tuple[str, str], bytes] = {}
    local_sources = _dry_run_local_sources(
        args.generation,
        args.family,
        root,
        live,
        tuple(args.evidence),
        prior_base_url=prior_base_url,
        prior_local_root=prior_local_root,
        prior_manifest_cache=prior_manifest_cache,
    )
    projected_bytes = _projected_dry_run_bytes(
        args.generation, args.family, root, tuple(args.evidence), raw, local_sources=local_sources
    )
    _require_dry_run_headroom(args.output.parent, projected_bytes, disk_usage=disk_usage)
    deep_audit = bool(getattr(args, "deep_audit", False))
    compact_tables = frozenset(getattr(args, "compact_table", ()))
    allow_over_partition_tables = frozenset(getattr(args, "allow_over_partition_table", ()))
    if not deep_audit:
        with _no_local_side_effects():
            return _dry_run_metadata_only(
                args,
                root,
                stored,
                live,
                odcs_parity=odcs_parity,
                prior_base_url=prior_base_url,
                prior_local_root=prior_local_root,
                prior_manifest_cache=prior_manifest_cache,
            )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.output.parent, prefix=".dry-run-store-") as scratch, _no_local_side_effects():
        store = DiskStore(Path(scratch) / "store", bucket="dry-run", local_sources=local_sources)
        store.put_object(Bucket=store.bucket, Key=publication.INDEX_V2_KEY, Body=raw)
        seeded_manifests: set[str] = set()
        _seed_unchanged_members(
            store,
            live,
            args.generation,
            prior_base_url=prior_base_url,
            prior_local_root=prior_local_root,
            prior_manifest_cache=prior_manifest_cache,
            seeded_manifests=seeded_manifests,
        )
        _seed_referenced_parent_manifests(
            store,
            root,
            prior_base_url=prior_base_url,
            prior_local_root=prior_local_root,
            prior_manifest_cache=prior_manifest_cache,
            seeded_manifests=seeded_manifests,
        )
        seeded = len(store.calls)
        after = publication.publish_generation(
            args.generation, client=store, bucket=store.bucket, prior_index=_prior_index(root, stored),
            evidence_directories=tuple(args.evidence), added_tables=frozenset(args.added_table),
            compact_tables=compact_tables,
            allow_over_partition_tables=allow_over_partition_tables,
            allow_large_evidence_blobs=allow_large,
            verify_remote_bytes=True,
        )
        # Bytes a publish would upload: the pointer and every member and evidence blob it does not copy.
        puts = [call for call in store.calls[seeded:] if call["method"] in ("put_object", "upload_part")]
        copies = [call for call in store.calls if call["method"] == "copy_object"]
        disk_bytes_written = store.disk_bytes_written
    return _receipt(
        "dry_run_accepted", root, after["families"][args.family], live,
        added_tables=sorted(args.added_table),
        **({"compacted_tables": sorted(compact_tables)} if compact_tables else {}),
        **({"over_partition_tables": sorted(allow_over_partition_tables)} if allow_over_partition_tables else {}),
        **({"allow_large_evidence_blobs": True} if allow_large else {}),
        other_family_changes=_unrelated_changes(stored, after, args.family),
        raw_archive="scratch: not publishable" if args.scratch_raw else "shared",
        store_bytes_written=sum(call["bytes"] for call in puts),
        store_disk_bytes_written=disk_bytes_written,
        store_members_copied=len(copies),
        **({"odcs_schema_parity": odcs_parity} if odcs_parity is not None else {}),
    )


def _stored_member_etags(client, bucket: str, entry: Mapping) -> dict[str, str]:
    """Fetch stored R2 ETags for an already-published entry's pinned members via parallel HEAD."""
    members = [
        member
        for member in publication.generation_files(entry, client=client, bucket=bucket).values()
        if member.sha256 is not None
    ]
    if not members:
        return {}

    def head_one(member: publication.Member) -> tuple[str, str | None]:
        head = publication._head(client, bucket, member.path)
        etag = head.get("ETag") if isinstance(head, Mapping) else None
        return member.path, etag if isinstance(etag, str) and etag else None

    if len(members) == 1:
        pairs = [head_one(members[0])]
    else:
        with ThreadPoolExecutor(max_workers=min(_PUBLIC_READBACK_WORKERS, len(members))) as pool:
            pairs = list(pool.map(head_one, members))
    return {path: etag for path, etag in pairs if etag is not None}


def publish(args, root: dict) -> dict:
    """Publish to the verified target unless the family already is this generation, then read it back publicly."""
    from dotenv import load_dotenv

    odcs_parity = _verify_family_schemas(
        args.generation,
        args.family,
        root,
        odcs_contract=getattr(args, "odcs_contract", None),
        odcs_contracts_dir=getattr(args, "odcs_contracts_dir", None),
        require_odcs_contract=bool(getattr(args, "require_odcs_contract", False)),
    )
    _require_shared_raw(tuple(args.evidence))
    allow_large = bool(getattr(args, "allow_large_evidence_blobs", False))
    _require_bulk_evidence_hash_only(
        tuple(args.evidence),
        allow_large_evidence_blobs=allow_large,
    )
    load_dotenv(args.env_file)
    _require_default_thresholds()
    r2.require_credentials("Local generation publication")
    client, bucket = r2.verified_target_client()
    before, _ = publication._stored_index(client, bucket)
    live = before["families"].get(args.family)
    deep_audit = bool(getattr(args, "deep_audit", False))
    compact_tables = frozenset(getattr(args, "compact_table", ()))
    allow_over_partition_tables = frozenset(getattr(args, "allow_over_partition_table", ()))
    # A rerun after an uncertain result finds its own generation selected: it writes nothing and only reads back.
    write = live is None or live["artifactDigest"] != root["artifactDigest"]
    expected_etags: Mapping[str, str] | None = None
    if write:
        if live is not None and args.expect_prior is None:
            raise PublicationError(
                f"{args.family} is live: pass --expect-prior with the digest the dry run printed, so a generation "
                "published since then is not replaced unseen")
        _require_prior(live, args.expect_prior, args.family)
        published = publication.publish_generation(
            args.generation, client=client, bucket=bucket, prior_index=_prior_index(root, before),
            evidence_directories=tuple(args.evidence), added_tables=frozenset(args.added_table),
            compact_tables=compact_tables,
            allow_over_partition_tables=allow_over_partition_tables,
            allow_large_evidence_blobs=allow_large,
            verify_remote_bytes=deep_audit,
        )
        expected_etags = getattr(published, "member_etags", None)
    after, _ = publication._stored_index(client, bucket)
    entry = after["families"].get(args.family)
    if entry is None or entry["artifactDigest"] != root["artifactDigest"]:
        raise PublicationError(f"Stored {args.family} is not this generation after publication")
    if not deep_audit and expected_etags is None:
        expected_etags = _stored_member_etags(client, bucket, entry)
    return _receipt(
        "published_public_readback" if write else "already_published_public_readback", root, entry,
        live if write else None,
        added_tables=sorted(args.added_table),
        **({"compacted_tables": sorted(compact_tables)} if compact_tables else {}),
        **({"over_partition_tables": sorted(allow_over_partition_tables)} if allow_over_partition_tables else {}),
        **({"allow_large_evidence_blobs": True} if allow_large else {}),
        other_family_changes=_unrelated_changes(before, after, args.family),
        public_index_url=f"{r2.VERIFIED_PUBLIC_URL}/{publication.INDEX_V2_KEY}",
        public_bytes_read=_public_readback(
            args.family, entry, expected_etags=expected_etags, deep_audit=deep_audit,
        ),
        **({"odcs_schema_parity": odcs_parity} if odcs_parity is not None else {}),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generation", type=Path, required=True, help="The built generation directory")
    parser.add_argument("--family", required=True, choices=sorted(LOCAL_FAMILIES), help="The family it must be")
    parser.add_argument("--evidence", type=Path, action="append", default=[],
                        help="A source-evidence artifact directory the generation pins, repeatable")
    parser.add_argument("--added-table", action="append", default=[],
                        help="A table key (NAME.parquet) this generation adds to the family, repeatable")
    parser.add_argument("--compact-table", action="append", default=[],
                        help="A table key (NAME.parquet) compacted from split partitions to a single file, repeatable")
    parser.add_argument(
        "--allow-over-partition-table",
        action="append",
        default=[],
        help=(
            f"Explicitly override the <= {publication.MAX_TABLE_MEMBERS} members/table coarse partition budget "
            "for a genuinely multi-tens-of-GiB table (NAME.parquet), repeatable"
        ),
    )
    parser.add_argument("--allow-large-evidence-blobs", action="store_true",
                        help="Explicitly override the 50 MiB bulk evidence blob limit (normally use policy='hash_only')")
    parser.add_argument("--expect-prior", help="Digest (or its first 8+ hex digits) of the live generation the "
                                               "build was compared against")
    parser.add_argument("--output", type=Path, required=True, help="A fresh directory for the receipt")
    parser.add_argument("--dry-run", action="store_true", help="Run every guard in fast metadata mode; no credentials")
    parser.add_argument("--deep-audit", action="store_true",
                        help="Opt into full-body S3/CDN GET read-back (or full DiskStore multipart rehearsal on --dry-run)")
    parser.add_argument("--live-index", type=Path, help="Dry run only: a saved publication.v2.json instead of the "
                                                        "public one")
    parser.add_argument(
        "--prior-root",
        type=Path,
        default=None,
        help="Dry run only (with --live-index): local directory containing prior externalized generation manifests "
             "(defaults to --live-index parent directory)",
    )
    parser.add_argument("--env-file", type=Path, default=Path(".env"), help="Publish only: where R2_* values load from")
    parser.add_argument("--scratch-raw", action="store_true",
                        help="Dry run only: the build is a rehearsal on a scratch raw archive, which a publish refuses")
    parser.add_argument("--odcs-contract", type=Path, default=None,
                        help="Explicit ODCS v3.2.0 DataContract JSON file to enforce Arrow schema parity against")
    parser.add_argument("--odcs-contracts-dir", "--odcs-dir", type=Path, default=None,
                        help="Directory holding ODCS manifest.json and families/*.odcs.json for enrolled families")
    parser.add_argument("--require-odcs-contract", action="store_true",
                        help="Require an ODCS v3.2.0 contract for this family. Historical disbursements always require one.")
    args = parser.parse_args(argv)
    if (args.live_index or args.prior_root or args.scratch_raw) and not args.dry_run:
        parser.error("--live-index, --prior-root, and --scratch-raw are dry-run inputs; a publish uses the stored "
                     "index and the shared raw archive")
    if args.prior_root and not args.live_index:
        parser.error("--prior-root requires --live-index")
    if args.output.exists():
        parser.error(f"--output {args.output} exists; a receipt directory is written once")
    root = _candidate(
        args.generation,
        args.family,
        tuple(args.evidence),
        odcs_contract=args.odcs_contract,
        odcs_contracts_dir=args.odcs_contracts_dir,
        require_odcs_contract=args.require_odcs_contract,
        verify_schemas=False,
    )
    receipt = dry_run(args, root) if args.dry_run else publish(args, root)
    # Created only now, so a refused run leaves nothing behind and the same command can be run again.
    args.output.mkdir(parents=True)
    name = "dry-run.json" if args.dry_run else "receipt.json"
    (args.output / name).write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps(receipt, indent=2, sort_keys=True))


def _current_roots(client, bucket: str, index: dict) -> dict[str, dict]:
    """Every family's current root, read with credentials and held to its index entry."""
    roots = {}
    for family, entry in sorted(index["families"].items()):
        stored = publication._get_bounded(client, bucket, f"{entry['prefix']}/artifact.json")
        if stored is None:
            raise PublicationError(f"{family}'s current root is not stored")
        roots[family] = publication.family_root(stored[0], entry)
    return roots


def _held_elsewhere(client, bucket: str, index: dict) -> dict[str, str]:
    """What pins each family name or bare generation digest outside the index, by the readers retention uses."""
    from spicy_regs import generation_retention as retention

    held = {}
    for digest, (family, reason) in retention.load_explicit_pins().generations.items():
        held[family] = held[digest] = reason
    held |= retention.archive_pins(retention._read_pin_source(retention.ARCHIVE_PINS, client=client))
    snapshot_id, inputs, native = retention._snapshot_inputs(client, bucket)
    for name, digest in native.items():
        held[digest] = f"rulemaking snapshot {snapshot_id} (native input {name})"
    for key in inputs:
        if (owner := publication.table_owner(index, key)) is not None:
            held[owner[0]] = f"rulemaking snapshot {snapshot_id} (input {key})"
    return held


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _removal_summary(removal: publication.FamilyRemoval) -> dict:
    before = publication.parse_index(removal.before)["families"]
    return {
        "index_etag": removal.etag,
        "index_sha256": _sha256(removal.before),
        "families_before": len(before),
        "families_after": len(before) - len(removal.removed),
        "removed": {name: {
            **{key: entry.get(key) for key in ("artifactDigest", "prefix", "publishedAt")},
            "tables": {key: table["rows"] for key, table in sorted(entry["tables"].items())},
            "rows": sum(table["rows"] for table in entry["tables"].values()),
        } for name, entry in removal.removed.items()},
        "write_sha256": _sha256(removal.after),
        "write_bytes": len(removal.after),
    }


def _write_summary(output: Path, summary: dict) -> None:
    (output / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")


def _execute_removal(client, bucket: str, removal: publication.FamilyRemoval, summary: dict, output: Path) -> None:
    """Write, settle and read back the removal; the record files are written before any refusal is raised."""
    from spicy_regs.sources.cloudflare import purge_urls

    try:
        outcome = publication.write_family_removal(client, bucket, removal)
    except Exception as failure:
        summary |= {"status": "unknown", "error": f"{type(failure).__name__}: {failure}"}
        _write_summary(output, summary)
        raise
    (output / "stored-after.json").write_bytes(outcome.stored)
    summary |= {"status": outcome.status, "read_back": {
        "stored_sha256": _sha256(outcome.stored), "stored_equals_planned": outcome.stored == removal.after,
        **({"note": outcome.note} if outcome.note else {}),
    }}
    if outcome.status != "removed":
        _write_summary(output, summary)
        raise PublicationError(outcome.note)
    summary["read_back"]["stored"] = publication.check_family_removal(removal.before, outcome.stored, removal.removed)
    purge_urls([f"{r2.VERIFIED_PUBLIC_URL}/{publication.INDEX_V2_KEY}"])
    served = publication.load_index_bytes(r2.VERIFIED_PUBLIC_URL) or b""
    summary["read_back"] |= {"public_sha256": _sha256(served), "public_equals_stored": served == outcome.stored}
    if served != outcome.stored:
        _write_summary(output, summary)
        raise PublicationError(f"The stored index has the removal, but {r2.VERIFIED_PUBLIC_URL} serves other "
                               "bytes; fetch it again before anything else")


def unpublish_main(argv=None) -> int:
    """Take whole families out of the publication index; a dry run unless --execute and --expect-etag are given.

    The dry run reads the stored index, every current root and the pin documents, and prints the index's ETag and
    SHA-256, each named family's entry and the SHA-256 of the exact bytes a run would store. ``--execute`` writes
    those bytes only if the index still has ``--expect-etag``, reads the stored and the public index back, and proves
    the families are gone and every other entry is byte-identical. Generations stay stored, so a family is put back
    with ``publication.restore_family`` from the entry saved in ``before.json``.
    """
    parser = argparse.ArgumentParser(description=(unpublish_main.__doc__ or "").split("\n\n")[0])
    parser.add_argument("family", nargs="+", help="A family to take out of the index")
    parser.add_argument("--output", type=Path, required=True,
                        help="A fresh directory for the index read (before.json), the planned bytes and the summary")
    parser.add_argument("--execute", action="store_true", help="Write the index; without it nothing is written")
    parser.add_argument("--expect-etag", help="With --execute: the index_etag the dry run printed")
    args = parser.parse_args(argv)
    if args.execute != (args.expect_etag is not None):
        parser.error("--execute and --expect-etag go together: pass the index_etag the dry run printed")
    if args.output.exists():
        parser.error(f"--output {args.output} exists; a removal record is written once")
    r2.require_credentials("Reading the stored publication index")
    client, bucket = r2.verified_target_client()
    stored = publication._get_bounded(client, bucket, publication.INDEX_V2_KEY)
    if stored is None:
        raise PublicationError("The publication index is absent")
    raw, etag = stored
    if args.execute and etag.strip('"') != args.expect_etag.strip('"'):
        raise PublicationError(f"The index ETag is {etag}, not {args.expect_etag}; nothing was written. Dry-run again")
    index = publication.parse_index(raw)
    removal = publication.plan_family_removal(
        raw, etag, args.family, roots=_current_roots(client, bucket, index), held=_held_elsewhere(client, bucket, index))
    summary = {"status": "dry_run", **_removal_summary(removal)}
    args.output.mkdir(parents=True)
    (args.output / "before.json").write_bytes(removal.before)
    (args.output / "planned.json").write_bytes(removal.after)
    if args.execute:
        _execute_removal(client, bucket, removal, summary, args.output)
    _write_summary(args.output, summary)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    main()
