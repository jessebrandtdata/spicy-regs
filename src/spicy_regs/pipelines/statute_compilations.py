"""Acquire GovInfo ``COMPS/COMPS.zip`` under ``policy='hash_only'`` and build typed Parquet tables.

``COMPS.zip`` (~85.28 MB, keyless HTTP 200) exceeds the 50 MiB bulk evidence blob barrier
(``ss-crgo``), so its acquisition is always bound with ``policy='hash_only'``: exact SHA-256,
byte size, URL, and observation timestamp are journaled in source evidence (and committed to
local ``CentralRawArchiveStore`` receipts when run locally) without duplicating the 85 MB ZIP
into R2 ``source-evidence/blobs/``. Outputs are strictly receipts-free.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

from loguru import logger
from spicy_docs.sources.govinfo.uslm_acquisition import UslmAcquirer, UslmAcquisitionBudget

from spicy_regs.transforms import build_statute_compilations as comps_transform
from spicy_regs.transforms.build_statute_compilations import (
    SCHEMAS,
    build_statute_compilations,
)

FAMILY = "statute-compilations"
PUBLISHER_ID = "govinfo-comps"
STAGE = "govinfo-comps-zip"
EVIDENCE_POLICY = "hash_only"
POLICY_DECISION_ID = "ss-b5li-govinfo-comps-hash-only"

#: Keyless GovInfo COMPS.zip is ~85.28 MB (81.33 MiB as of 2026-11-27); allow 160 MiB headroom.
COMPS_BUDGET = UslmAcquisitionBudget(
    max_requests=4,
    max_bytes=160 * 1024 * 1024,
    timeout_seconds=300.0,
    min_request_interval_seconds=0.5,
)


def _parser_version() -> str:
    """Bind source interpretation to both the spicy-docs validator and this repo's COMPS parser/pipeline code."""
    from spicy_docs.sources.govinfo import uslm

    reader_version = comps_transform.READER_VERSION
    hasher = hashlib.sha256()
    hasher.update(f"reader_version:{reader_version}\0".encode("utf-8"))
    for label, raw_path in (
        ("uslm", uslm.__file__),
        ("transform", comps_transform.__file__),
        ("pipeline", __file__),
    ):
        assert raw_path is not None
        data = Path(raw_path).read_bytes()
        hasher.update(f"{label}:{len(data)}\0".encode("utf-8"))
        hasher.update(data)
    return f"{reader_version}:sha256:{hasher.hexdigest()}"


def source_context(evidence, *, byte_size: int | None):
    """Bind ``govinfo-comps`` under explicit ``policy='hash_only'`` so ``COMPS.zip`` never uploads to R2 blobs."""
    return evidence.for_bulk_archive(
        PUBLISHER_ID,
        byte_size=byte_size,
        policy=EVIDENCE_POLICY,
        parser_version=_parser_version(),
        policy_decision_id=POLICY_DECISION_ID,
    )


def acquire_archive(
    evidence,
    *,
    transport=None,
    budget: UslmAcquisitionBudget = COMPS_BUDGET,
):
    """Acquire ``COMPS.zip`` via ``UslmAcquirer`` and journal its ``hash_only`` capture receipt."""
    with UslmAcquirer(budget=budget, transport=transport) as acquirer:
        acquired = acquirer.acquire_statute_compilations_archive()
    owner = source_context(evidence, byte_size=len(acquired.capture.body))
    owner.capture(acquired.capture, stage=STAGE)
    return acquired, owner


def build_tables(
    archive: Path | bytes,
    output_dir: Path,
    *,
    archive_sha256: str,
    source_url: str,
    observed_at: str,
    evidence=None,
    owner=None,
) -> tuple[Path, Path]:
    """Build ``statute_compilations.parquet`` and ``statute_compilation_sections.parquet`` and journal stats."""
    compilations_path, sections_path, stats = build_statute_compilations(
        archive,
        output_dir,
        source_url=source_url,
        observed_at=observed_at,
        archive_sha256=archive_sha256,
    )
    logger.info(
        "Statute compilations: {:,} acts ({:,} parsed, {:,} unsectioned, {:,} stub), {:,} sections from {}",
        stats["compilations"],
        stats["parsed"],
        stats["unsectioned"],
        stats["stub"],
        stats["sections"],
        archive_sha256,
    )
    target = owner if owner is not None else evidence
    if target is not None:
        target.event(
            "statute-compilations-built",
            archive_sha256=archive_sha256,
            source_url=source_url,
            reader_version=comps_transform.READER_VERSION,
            **stats,
        )
    return compilations_path, sections_path


__all__ = [
    "COMPS_BUDGET",
    "EVIDENCE_POLICY",
    "FAMILY",
    "POLICY_DECISION_ID",
    "PUBLISHER_ID",
    "SCHEMAS",
    "STAGE",
    "acquire_archive",
    "build_tables",
    "source_context",
]
