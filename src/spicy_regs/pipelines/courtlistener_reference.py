"""Acquire and build the receipts-free ``courtlistener-reference`` family (pinned 2026-09-30).

Enforces ``policy="hash_only"`` on all bulk CSV originals in published evidence (matching ``ss-crgo``)
so raw bzip2 archives never duplicate into R2 ``source-evidence/blobs/``, while keeping local
``CentralRawArchiveStore`` custody intact during acquisition. Explicitly skips and rejects the four
65-118 B stub CSVs (``search_opinioncluster_non_participating_judges``, ``court-appeals-to``,
``people-db-retention-events``, ``people_db_race``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from datetime import date
import hashlib
import json
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.pipelines.raw_releases import READ_INDEX_HELP, inherit_read_index, open_raw, raw_original
from spicy_regs.source_evidence import CaptureEvidence, acquisition_evidence
from spicy_regs.transforms.build_court_bulk_tables import export_file
from spicy_regs.transforms.build_courtlistener_reference import (
    DEFAULT_DECOMPRESSION_THREADS,
    DEFAULT_DUMP_DATE,
    DEFAULT_PARSE_WORKERS,
    DEFAULT_PIECE_BYTES,
    FAMILY,
    SCHEMAS,
    SKIPPED_STUB_DATASETS,
    SPECS_BY_DATASET,
    TABLE_SPECS,
    build_courtlistener_reference_tables,
)

STAGE_EXPORT = "courtlistener-reference-export"
BUILD_EVENT = "courtlistener-reference-build"
POLICY_DECISION_ID = "ss-balb-courtlistener-reference-hash-only/1"


def _source_context(evidence: CaptureEvidence, *, policy: str = "hash_only"):
    from spicy_docs.sources.courtlistener import reference_pack

    if policy != "hash_only":
        raise ValueError(
            f"{FAMILY} enforces policy='hash_only' for immutable bulk exports; refused policy={policy!r}"
        )
    digest = hashlib.sha256(Path(reference_pack.__file__).read_bytes()).hexdigest()
    return evidence.for_source(
        "courtlistener",
        "hash_only",
        parser_version=f"{reference_pack.PARSER_REVISION}:sha256:{digest}",
        policy_decision_id=POLICY_DECISION_ID,
    )


def acquire(
    output_dir: Path,
    *,
    dump_date: date | None = None,
    objects=None,
    transport=None,
) -> dict[str, Any]:
    """Acquire all 19 pinned CourtListener small-reference exports into ``CentralRawArchiveStore``."""
    from spicy_docs.sources.courtlistener.bulk import list_bulk_dumps
    from spicy_docs.sources.courtlistener.reference_pack import (
        PINNED_REFERENCE_DUMP_DATE,
        SMALL_REFERENCE_DATASETS,
        select_reference_pack_objects,
    )

    edition = PINNED_REFERENCE_DUMP_DATE if dump_date is None else dump_date
    listing = list_bulk_dumps() if objects is None else list(objects)
    selected = select_reference_pack_objects(listing, dump_date=edition, datasets=SMALL_REFERENCE_DATASETS)

    entries: dict[str, dict[str, Any]] = {}
    with acquisition_evidence(FAMILY, output_dir=Path(output_dir)) as evidence:
        for dataset, published in selected.items():
            local_path, sha256 = export_file(published, Path(output_dir), evidence, transport=transport)
            if sha256 is None:
                with local_path.open("rb") as handle:
                    sha256 = "sha256:" + hashlib.file_digest(handle, "sha256").hexdigest()
            entries[dataset] = {
                "dataset": dataset,
                "table": SPECS_BY_DATASET[dataset].table,
                "filename": published.filename,
                "url": published.url,
                "byte_size": published.size,
                "etag": published.etag,
                "last_modified": published.last_modified,
                "sha256": sha256,
            }
    return {
        "family": FAMILY,
        "dump_date": edition.isoformat(),
        "skipped_stub_datasets": sorted(SKIPPED_STUB_DATASETS),
        "datasets": entries,
    }


def _resolve_pinned_inputs(
    *,
    dump_date: str,
    bulk_dir: Path | None,
    selection: Mapping[str, Any] | None,
    store,
) -> tuple[dict[str, Path], dict[str, dict[str, Any]]]:
    """Resolve all 19 local input files and their publisher metadata (refusing skipped stubs)."""
    from spicy_docs.sources.courtlistener.reference_pack import PINNED_2026_09_30_OBJECTS

    inputs: dict[str, Path] = {}
    metadata: dict[str, dict[str, Any]] = {}

    if selection is not None:
        sel_datasets = selection.get("datasets")
        if not isinstance(sel_datasets, Mapping):
            raise ValueError("CourtListener reference selection must declare a 'datasets' mapping")
        if stub_overlap := sorted(set(sel_datasets) & SKIPPED_STUB_DATASETS):
            raise ValueError(f"Selection contains explicitly excluded stub dataset(s): {', '.join(stub_overlap)}")
        for spec in TABLE_SPECS:
            entry = sel_datasets.get(spec.dataset)
            if not isinstance(entry, Mapping):
                raise ValueError(f"CourtListener reference selection is missing dataset {spec.dataset!r}")
            sha256 = str(entry["sha256"])
            byte_size = int(entry["byte_size"])
            if bulk_dir is not None:
                candidate = Path(bulk_dir) / str(entry["filename"])
                if not candidate.is_file():
                    raise FileNotFoundError(f"Missing bulk export {candidate}")
                inputs[spec.dataset] = candidate
            else:
                inputs[spec.dataset] = raw_original(store, sha256, byte_size)
            metadata[spec.dataset] = dict(entry)
        return inputs, metadata

    if dump_date != DEFAULT_DUMP_DATE:
        raise ValueError(
            f"Default pinned inputs only exist for {DEFAULT_DUMP_DATE}; pass --selection for {dump_date}"
        )
    for spec in TABLE_SPECS:
        pin = PINNED_2026_09_30_OBJECTS[spec.dataset]
        if bulk_dir is not None:
            candidate = Path(bulk_dir) / pin.filename
            if not candidate.is_file():
                raise FileNotFoundError(f"Missing CourtListener 2026-09-30 export {candidate}")
            inputs[spec.dataset] = candidate
        else:
            inputs[spec.dataset] = raw_original(store, pin.sha256, pin.byte_size)
        metadata[spec.dataset] = {
            "dataset": pin.dataset,
            "table": spec.table,
            "filename": pin.filename,
            "url": pin.url,
            "byte_size": pin.byte_size,
            "etag": pin.etag,
            "sha256": pin.sha256,
        }
    return inputs, metadata


def build(
    output_dir: Path,
    *,
    dump_date: str = DEFAULT_DUMP_DATE,
    bulk_dir: Path | None = None,
    selection: Mapping[str, Any] | None = None,
    archive_root: Path | None = None,
    read_index: Path | None = None,
    evidence_policy: str = "hash_only",
    piece_bytes: int = DEFAULT_PIECE_BYTES,
    parse_workers: int = DEFAULT_PARSE_WORKERS,
    decompression_threads: int = DEFAULT_DECOMPRESSION_THREADS,
) -> tuple[Any, Path, dict[str, Any]]:
    """Build and admit one receipts-free ``courtlistener-reference`` generation under ``policy='hash_only'``."""
    if evidence_policy != "hash_only":
        raise ValueError(
            f"{FAMILY} enforces policy='hash_only' for immutable bulk exports; refused evidence_policy={evidence_policy!r}"
        )
    resolved_output = Path(output_dir).resolve()
    if resolved_output.exists():
        raise ValueError(f"Use a fresh output directory for each {FAMILY} generation: {resolved_output}")

    store = open_raw(archive_root) if bulk_dir is None else None
    inputs_by_dataset, metadata_by_dataset = _resolve_pinned_inputs(
        dump_date=dump_date,
        bulk_dir=bulk_dir,
        selection=selection,
        store=store,
    )

    evidence = CaptureEvidence(resolved_output, FAMILY, archive_root=archive_root)
    try:
        read_snapshot = inherit_read_index(evidence, read_index)
        owner = _source_context(evidence, policy=evidence_policy)

        expected_sha256s: dict[str, str] = {}
        for spec in TABLE_SPECS:
            meta = metadata_by_dataset[spec.dataset]
            source_path = inputs_by_dataset[spec.dataset]
            retained = owner.retain_file(
                source_path,
                stage=STAGE_EXPORT,
                raw_source=True,
                source_url=meta["url"],
                original_location=meta["url"],
                etag=meta.get("etag"),
                dataset_id=spec.dataset,
                source_version=dump_date,
            )
            if retained.get("body_retained") is not False:
                raise RuntimeError(f"{FAMILY}: expected hash_only retention (body_retained=False) for {spec.dataset}")
            expected_sha = meta.get("sha256")
            if expected_sha and retained.get("sha256") != expected_sha:
                raise ValueError(
                    f"{FAMILY}: {spec.dataset} SHA-256 {retained.get('sha256')} differs from pinned {expected_sha}"
                )
            expected_sha256s[spec.dataset] = str(retained["sha256"])

        tables_dir = resolved_output / "tables"
        built_paths, stats_by_table = build_courtlistener_reference_tables(
            inputs_by_dataset,
            tables_dir,
            dump_date=dump_date,
            expected_sha256s=expected_sha256s,
            piece_bytes=piece_bytes,
            parse_workers=parse_workers,
            decompression_threads=decompression_threads,
        )

        summary: dict[str, Any] = {
            "family": FAMILY,
            "dump_date": dump_date,
            "evidence_policy": evidence_policy,
            "skipped_stub_datasets": sorted(SKIPPED_STUB_DATASETS),
            "tables": stats_by_table,
            "total_rows": sum(item["rows"] for item in stats_by_table.values()),
            "total_output_bytes": sum(item["output_bytes"] for item in stats_by_table.values()),
        }
        owner.event(BUILD_EVENT, **summary)

        artifact = build_generation(
            resolved_output / "generation",
            family=FAMILY,
            files=built_paths,
            expected_keys=tuple(spec.output for spec in TABLE_SPECS),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            read_snapshot=read_snapshot,
            owned_output_root=resolved_output,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    acq = commands.add_parser("acquire", help="Acquire all 19 pinned 2026-09-30 CourtListener small-reference CSVs")
    acq.add_argument("--output-dir", required=True, type=Path)
    acq.add_argument("--selection-out", required=True, type=Path)
    acq.add_argument("--dump-date", default=DEFAULT_DUMP_DATE, type=date.fromisoformat)

    bld = commands.add_parser("build", help="Build and seal a receipts-free courtlistener-reference generation")
    bld.add_argument("--output-dir", required=True, type=Path)
    bld.add_argument("--dump-date", default=DEFAULT_DUMP_DATE)
    bld.add_argument("--bulk-dir", type=Path, help="Local directory holding retained <dataset>-<date>.csv.bz2 files")
    bld.add_argument("--selection", type=Path, help="Selection JSON written by acquire")
    bld.add_argument("--archive-root", type=Path)
    bld.add_argument("--read-index", type=Path, help=READ_INDEX_HELP)
    bld.add_argument("--piece-bytes", default=DEFAULT_PIECE_BYTES, type=int)
    bld.add_argument("--parse-workers", default=DEFAULT_PARSE_WORKERS, type=int)
    bld.add_argument("--decompression-threads", default=DEFAULT_DECOMPRESSION_THREADS, type=int)

    args = parser.parse_args(argv)
    if args.command == "acquire":
        selection_doc = acquire(args.output_dir, dump_date=args.dump_date)
        args.selection_out.parent.mkdir(parents=True, exist_ok=True)
        args.selection_out.write_text(json.dumps(selection_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps({"selection": str(args.selection_out), **selection_doc}, sort_keys=True))
        return

    selection_doc = json.loads(args.selection.read_text(encoding="utf-8")) if args.selection else None
    artifact, evidence_dir, summary = build(
        args.output_dir,
        dump_date=args.dump_date,
        bulk_dir=args.bulk_dir,
        selection=selection_doc,
        archive_root=args.archive_root,
        read_index=args.read_index,
        piece_bytes=args.piece_bytes,
        parse_workers=args.parse_workers,
        decompression_threads=args.decompression_threads,
    )
    print(
        json.dumps(
            {
                "generation": str(Path(args.output_dir).resolve() / "generation"),
                "evidence": str(evidence_dir),
                "pin": artifact.pin.as_dict(),
                "summary": summary,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
