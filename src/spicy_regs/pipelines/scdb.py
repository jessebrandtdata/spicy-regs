"""Acquire and build the receipts-free ``scdb-supreme-court`` family under ``policy='hash_only'``.

Acquires the official Modern (``SCDB_2026_01``, Terms 1946-2025) and Legacy (``SCDB_Legacy_07``,
Terms 1791-1945) Supreme Court Database CSV ZIP archives into ``CentralRawArchiveStore``, builds
``scdb_cases.parquet`` and ``scdb_justice_votes.parquet``, and seals one receipts-free local
generation with ``policy="hash_only"`` in published source evidence.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
import hashlib
import json
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.pipelines.raw_releases import (
    READ_INDEX_HELP,
    download_original,
    inherit_read_index,
    open_raw,
    raw_original,
)
from spicy_regs.source_evidence import CaptureEvidence, acquisition_evidence
from spicy_regs.transforms.build_scdb import (
    CASES_TABLE,
    FAMILY,
    JUSTICE_VOTES_TABLE,
    SCHEMAS,
    build_scdb_tables,
)

STAGE_ARCHIVE = "scdb-csv-zip"
BUILD_EVENT = "scdb-build"
POLICY_DECISION_ID = "ss-balb-scdb-hash-only/1"
ZIP_MAGIC = b"PK\x03\x04"


def _source_context(evidence: CaptureEvidence, *, policy: str = "hash_only"):
    from spicy_docs.sources import scdb

    if policy != "hash_only":
        raise ValueError(f"{FAMILY} enforces policy='hash_only' for SCDB bulk archives; refused policy={policy!r}")
    digest = hashlib.sha256(Path(scdb.__file__).read_bytes()).hexdigest()
    return evidence.for_source(
        "scdb",
        "hash_only",
        parser_version=f"{scdb.PARSER_REVISION}:sha256:{digest}",
        policy_decision_id=POLICY_DECISION_ID,
    )


def acquire(
    output_dir: Path,
    *,
    transport=None,
    allow_unpinned_release: bool = False,
) -> dict[str, Any]:
    """Acquire all four pinned Modern + Legacy SCDB CSV ZIP archives into ``CentralRawArchiveStore``.

    Because WashU ``WUSTL_BRICK_BASE_URL`` serves over plaintext HTTP, every downloaded archive is
    verified to start with the ZIP local-file-header magic prefix (``PK\\x03\\x04``) and to match
    ``edition.expected_zip_sha256`` unless ``allow_unpinned_release=True`` is explicitly passed.
    """
    from spicy_docs.sources import scdb

    editions_out: dict[str, dict[str, Any]] = {}
    with acquisition_evidence(FAMILY, output_dir=Path(output_dir)) as evidence:
        for key, edition in scdb.EDITIONS.items():
            descriptor = download_original(
                evidence,
                lambda acquirer, store, edition_key=key: scdb.acquire_edition(
                    acquirer, store=store, edition_key=edition_key
                ),
                stage=STAGE_ARCHIVE,
                max_bytes=scdb.MAX_ZIP_BYTES,
                transport=transport,
                validate_url=scdb.validate_download_url,
            )
            observed_sha = str(descriptor["response_sha256"])
            observed_bytes = int(descriptor["byte_size"])
            stored_path = raw_original(evidence.store, observed_sha, observed_bytes)
            with stored_path.open("rb") as handle:
                magic = handle.read(len(ZIP_MAGIC))
            if magic != ZIP_MAGIC:
                raise ValueError(
                    f"{FAMILY}: acquired {key} does not start with ZIP magic prefix {ZIP_MAGIC!r} (got {magic!r})"
                )
            if not allow_unpinned_release and observed_sha != edition.expected_zip_sha256:
                raise ValueError(
                    f"{FAMILY}: acquired {key} SHA-256 {observed_sha} differs from pinned "
                    f"{edition.expected_zip_sha256} (pass --allow-unpinned-release to override)"
                )
            editions_out[key] = {
                "key": key,
                "era": edition.era,
                "granularity": edition.granularity,
                "release_version": edition.release_version,
                "member_name": edition.member_name,
                "filename": f"{edition.member_name}.zip",
                "url": descriptor["request_url"],
                "sha256": observed_sha,
                "byte_size": observed_bytes,
                "observed_at": descriptor["observed_at"],
            }
    return {"family": FAMILY, "editions": editions_out}


def _resolve_editions(
    *,
    scdb_dir: Path | None,
    selection: Mapping[str, Any] | None,
    store,
) -> tuple[dict[str, Path], dict[str, dict[str, Any]]]:
    from spicy_docs.sources.scdb import EDITIONS

    paths: dict[str, Path] = {}
    meta: dict[str, dict[str, Any]] = {}

    if selection is not None:
        sel = selection.get("editions")
        if not isinstance(sel, Mapping):
            raise ValueError("SCDB selection must declare an 'editions' mapping")
        for key, edition in EDITIONS.items():
            entry = sel.get(key)
            if not isinstance(entry, Mapping):
                raise ValueError(f"SCDB selection missing edition {key!r}")
            sha256 = str(entry["sha256"])
            byte_size = int(entry["byte_size"])
            if scdb_dir is not None:
                candidate = Path(scdb_dir) / str(entry.get("filename") or f"{edition.member_name}.zip")
                if not candidate.is_file():
                    raise FileNotFoundError(f"Missing SCDB archive {candidate}")
                paths[key] = candidate
            else:
                paths[key] = raw_original(store, sha256, byte_size)
            meta[key] = dict(entry)
        return paths, meta

    for key, edition in EDITIONS.items():
        filename = f"{edition.member_name}.zip"
        if scdb_dir is not None:
            candidate = Path(scdb_dir) / filename
            if not candidate.is_file():
                raise FileNotFoundError(f"Missing SCDB archive {candidate}")
            paths[key] = candidate
        else:
            paths[key] = raw_original(store, edition.expected_zip_sha256, edition.expected_zip_bytes)
        meta[key] = {
            "key": key,
            "era": edition.era,
            "granularity": edition.granularity,
            "release_version": edition.release_version,
            "member_name": edition.member_name,
            "filename": filename,
            "url": edition.url,
            "sha256": edition.expected_zip_sha256,
            "byte_size": edition.expected_zip_bytes,
        }
    return paths, meta


def build(
    output_dir: Path,
    *,
    scdb_dir: Path | None = None,
    selection: Mapping[str, Any] | None = None,
    archive_root: Path | None = None,
    read_index: Path | None = None,
    evidence_policy: str = "hash_only",
    check_member_name: bool = True,
) -> tuple[Any, Path, dict[str, Any]]:
    """Build and admit one receipts-free ``scdb-supreme-court`` generation under ``policy='hash_only'``."""
    if evidence_policy != "hash_only":
        raise ValueError(
            f"{FAMILY} enforces policy='hash_only' for SCDB bulk archives; refused evidence_policy={evidence_policy!r}"
        )
    resolved_output = Path(output_dir).resolve()
    if resolved_output.exists():
        raise ValueError(f"Use a fresh output directory for each {FAMILY} generation: {resolved_output}")

    store = open_raw(archive_root) if scdb_dir is None else None
    edition_paths, edition_meta = _resolve_editions(scdb_dir=scdb_dir, selection=selection, store=store)

    evidence = CaptureEvidence(resolved_output, FAMILY, archive_root=archive_root)
    try:
        read_snapshot = inherit_read_index(evidence, read_index)
        owner = _source_context(evidence, policy=evidence_policy)

        expected_sha256s: dict[str, str] = {}
        for key, path in sorted(edition_paths.items()):
            info = edition_meta[key]
            retained = owner.retain_file(
                path,
                stage=STAGE_ARCHIVE,
                raw_source=True,
                source_url=info["url"],
                original_location=info["url"],
                dataset_id=key,
                source_version=info["release_version"],
            )
            if retained.get("body_retained") is not False:
                raise RuntimeError(f"{FAMILY}: expected hash_only retention (body_retained=False) for {key}")
            expected_sha = info.get("sha256")
            if expected_sha and retained.get("sha256") != expected_sha:
                raise ValueError(
                    f"{FAMILY}: {key} SHA-256 {retained.get('sha256')} differs from pinned {expected_sha}"
                )
            expected_sha256s[key] = str(retained["sha256"])

        tables_dir = resolved_output / "tables"
        built_paths, stats = build_scdb_tables(
            edition_paths,
            tables_dir,
            expected_sha256s=expected_sha256s,
            check_member_name=check_member_name,
        )
        stats["evidence_policy"] = evidence_policy
        owner.event(BUILD_EVENT, **stats)

        artifact = build_generation(
            resolved_output / "generation",
            family=FAMILY,
            files=built_paths,
            expected_keys=(f"{CASES_TABLE}.parquet", f"{JUSTICE_VOTES_TABLE}.parquet"),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            read_snapshot=read_snapshot,
            owned_output_root=resolved_output,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, stats


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    acq = commands.add_parser("acquire", help="Acquire official Modern + Legacy SCDB CSV ZIP archives into raw")
    acq.add_argument("--output-dir", required=True, type=Path)
    acq.add_argument("--selection-out", required=True, type=Path)
    acq.add_argument(
        "--allow-unpinned-release",
        action="store_true",
        help="Allow acquiring an SCDB ZIP archive whose SHA-256 differs from the pinned release digest",
    )

    bld = commands.add_parser("build", help="Build and seal a receipts-free scdb-supreme-court generation")
    bld.add_argument("--output-dir", required=True, type=Path)
    bld.add_argument("--scdb-dir", type=Path, help="Local directory holding retained SCDB .csv.zip archives")
    bld.add_argument("--selection", type=Path, help="Selection JSON written by acquire")
    bld.add_argument("--archive-root", type=Path)
    bld.add_argument("--read-index", type=Path, help=READ_INDEX_HELP)

    args = parser.parse_args(argv)
    if args.command == "acquire":
        selection_doc = acquire(args.output_dir, allow_unpinned_release=args.allow_unpinned_release)
        args.selection_out.parent.mkdir(parents=True, exist_ok=True)
        args.selection_out.write_text(json.dumps(selection_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps({"selection": str(args.selection_out), **selection_doc}, sort_keys=True))
        return

    selection_doc = json.loads(args.selection.read_text(encoding="utf-8")) if args.selection else None
    artifact, evidence_dir, stats = build(
        args.output_dir,
        scdb_dir=args.scdb_dir,
        selection=selection_doc,
        archive_root=args.archive_root,
        read_index=args.read_index,
    )
    print(
        json.dumps(
            {
                "generation": str(Path(args.output_dir).resolve() / "generation"),
                "evidence": str(evidence_dir),
                "pin": artifact.pin.as_dict(),
                "stats": stats,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
