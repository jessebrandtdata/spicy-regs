"""Validate a same-run IRS generation and export its reviewed CT1 comparisons."""

from __future__ import annotations

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
from typing import Any

from rulespec_artifacts import (
    LocalMemberSource,
    VerifiedArtifact,
    admit_artifact,
    canonical_json_bytes,
    iter_member_descriptors,
    parse_admitted_json,
    sha256_digest,
)

from spicy_regs import local_publication
from spicy_regs.pipelines.irs_form990 import _parse_partition_year
from spicy_regs.source_evidence import INPUT_ROLE, JOURNAL, _is_valid_sha256, require_current_evidence_root
from spicy_regs.sources import publication
from spicy_regs.sources.irs990_reposts import (
    REVIEWED_REPOST_EVENT,
    _CT1,
    _RANGE_ZIP,
    RepostPair,
    ReviewedRepostBatchSummary,
    SelectedFiling,
    canonical_repost_batch,
    verify_selected_filings,
)
from spicy_regs.transforms.build_irs_form990 import PARTITIONED_TABLES

_FAMILY = "irs-form990"
_SUMMARY_STAGE = "irs990-population-summary"

type DecodedBatch = tuple[dict[str, Any], ReviewedRepostBatchSummary]


def _build_result(path: Path) -> dict[str, Any]:
    result = json.loads(path.read_bytes())
    if not isinstance(result, dict):
        raise ValueError("Build result must be a JSON object")
    for field in ("artifactDigest", "sourceEvidence"):
        value = result.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Build result {field} must be a non-empty string")
    return result


def _read_evidence(
    evidence: LocalMemberSource, pin: dict[str, Any],
) -> tuple[list[str | None], list[DecodedBatch], str]:
    # sync-build already admitted the evidence. Check the journal through the generation's pin.
    with evidence.open("artifact.json") as stream:
        root = publication.family_root(stream.read(), pin)
    require_current_evidence_root(root)
    [manifest_ref] = root["memberManifests"]
    with evidence.open(manifest_ref["objectKey"]) as stream:
        manifest_raw = stream.read()
    if sha256_digest(manifest_raw) != manifest_ref["sha256"]:
        raise ValueError("The source evidence manifest differs from its pin")
    [journal_pin] = [
        member for member in parse_admitted_json(manifest_raw)["members"] if member["objectKey"] == JOURNAL
    ]

    summary_pins = []
    batches = []
    journal_sha = sha256()
    with evidence.open(JOURNAL) as stream:
        for line in stream:
            journal_sha.update(line)
            event = json.loads(line)
            kind = event.get("event")
            if kind == "retained-file" and event.get("stage") == _SUMMARY_STAGE:
                summary_pins.append(event.get("local_sha256"))
            elif kind == REVIEWED_REPOST_EVENT:
                record = canonical_repost_batch(event)
                batches.append((record, ReviewedRepostBatchSummary.from_record(record)))
    journal_digest = "sha256:" + journal_sha.hexdigest()
    if journal_digest != journal_pin["sha256"]:
        raise ValueError("The source evidence journal differs from its pin")
    return summary_pins, batches, journal_digest


def _reconcile_batches(year: dict[str, Any], batches: list[DecodedBatch]) -> int:
    carried = year.get("mode") in {"carried_forward", "carried_forward_unlisted"}
    entries = year.get("reviewed_repost_batches", [])
    expected_pairs = 0 if carried else year.get("duplicate_reviewed_repost_oids", 0)
    if not isinstance(entries, list) or (carried and entries):
        raise ValueError("Invalid current-run reviewed_repost_batches in population summary")

    expected = []
    urls = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("Invalid reviewed repost batch summary")
        url, count, digest = (entry.get(key) for key in ("repost_url", "pair_count", "batch_sha256"))
        if (
            not isinstance(url, str) or not url or url in urls
            or type(count) is not int or count <= 0
            or not isinstance(digest, str) or not digest
        ):
            raise ValueError("Invalid or duplicate reviewed repost batch summary")
        urls.add(url)
        expected.append(ReviewedRepostBatchSummary(url, count, digest))

    decoded = [batch for _, batch in batches]
    pair_count = sum(batch.pair_count for batch in decoded)
    if type(expected_pairs) is not int or pair_count != expected_pairs:
        raise ValueError("Reviewed 2020 repost pair count differs from the current build summary")
    if decoded != expected:
        raise ValueError("Reviewed 2020 repost batch digest mismatch against the current build summary")
    if not batches:
        return pair_count

    source_index = year.get("source_index")
    if not isinstance(source_index, dict) or not _is_valid_sha256(source_index.get("sha256")):
        raise ValueError("Population summary requires a valid 2020 source index digest for reviewed reposts")
    archive_entries = year.get("source_archives", ())
    if not isinstance(archive_entries, (list, tuple)):
        raise ValueError("Population summary 2020 source_archives must be a list")
    source_archives = {}
    for entry in archive_entries:
        url = entry.get("url") if isinstance(entry, dict) else None
        if not isinstance(url, str) or not url or url in source_archives:
            raise ValueError("Invalid or duplicate 2020 source archive URL in population summary")
        source_archives[url] = entry

    for record, _ in batches:
        if record["index_sha256"] != source_index["sha256"]:
            raise ValueError("Reviewed 2020 repost batch index_sha256 differs from the captured source index")
        for side in ("first_archive", "repost_archive"):
            archive = record[side]
            url = archive["request_url"]
            fingerprint = source_archives.get(url)
            if (
                fingerprint is None
                or archive["response_sha256"] != fingerprint.get("sha256")
                or type(fingerprint.get("byte_size")) is not int
                or archive["byte_size"] != fingerprint["byte_size"]
                or archive.get("etag") != fingerprint.get("etag")
            ):
                raise ValueError(f"Reviewed 2020 repost batch {side} differs from the captured source archive for {url}")
    return pair_count


def _selected_filings(batches: list[DecodedBatch]) -> dict[str, SelectedFiling]:
    selections: dict[str, SelectedFiling] = {}
    for record, batch in batches:
        first_archive = record["first_archive"]
        if first_archive["request_url"] != _CT1 or batch.repost_url == _CT1:
            raise ValueError("Reviewed 2020 repost batch requires a CT1 original and a different later ZIP")
        seen: set[str] = set()
        for pair in record["pairs"]:
            oid = pair["object_id"]
            if oid in seen:
                raise ValueError(f"Duplicate reviewed filing {oid} in repost batch {batch.repost_url}")
            seen.add(oid)
            if batch.repost_url == _RANGE_ZIP and not RepostPair(**pair).matches_range_pin():
                raise ValueError(f"Reviewed 2020 repost filing {oid} differs from the pinned range member pair")
            selected = SelectedFiling(first_archive, pair["first_member_name"], pair["first_member_sha256"])
            if selections.setdefault(oid, selected) != selected:
                raise ValueError(f"Conflicting original descriptors in source journal for reviewed filing {oid}")
    return selections


def _reconcile_totals(
    table_rows: dict[str, Any], summary: dict[str, Any], result: dict[str, Any],
    admitted: VerifiedArtifact, generation: LocalMemberSource,
) -> None:
    for label, rows in (
        ("Admitted generation", table_rows), ("Population summary", summary.get("rows")),
        ("Build result", result.get("rows")),
    ):
        if not isinstance(rows, dict) or any(type(value) is not int or value < 0 for value in rows.values()):
            raise ValueError(f"{label} row totals must be nonnegative integers")
        if rows != table_rows:
            raise ValueError(f"{label} row totals differ from admitted generation")
    if table_rows.get("irs990_filings", 0) <= 0:
        raise ValueError("Expected positive irs990_filings rows")

    summary_years = summary.get("submission_years")
    if (
        not isinstance(summary_years, list) or not summary_years
        or any(type(year) is not int for year in summary_years)
        or summary_years != sorted(int(year) for year in summary["years"])
    ):
        raise ValueError("Population summary submission_years differ from its years")
    result_years = result.get("submissionYears")
    if (
        not isinstance(result_years, list) or any(type(year) is not int for year in result_years)
        or result_years != summary_years
    ):
        raise ValueError("Build result submissionYears differ from the population summary")
    years_by_table: dict[str, set[int]] = {table: set() for table in PARTITIONED_TABLES}
    for member in iter_member_descriptors(admitted, generation):
        key = member.object_key
        if not key:
            continue
        table = publication.member_table(key)
        if table not in years_by_table:
            continue
        year = _parse_partition_year(PurePosixPath(key).parent.name)
        if year is None:
            raise ValueError(f"Invalid submission_year partition on admitted table member {key}")
        years_by_table[table].add(year)
    expected_years = set(summary_years)
    for table, years in years_by_table.items():
        if years != expected_years:
            raise ValueError(f"Population summary submission_years differ from admitted {table} partitions: {sorted(years)}")
    if not isinstance(summary.get("telemetry"), dict) or result.get("telemetry") != summary["telemetry"]:
        raise ValueError("Build result telemetry differs from the population summary")


def validate_candidate(
    build_result: Path,
    generation_dir: Path,
    *,
    prior_digest: str | None = None,
    skip_upload: bool = False,
) -> tuple[dict[str, Any], list[dict[str, Any]], Path]:
    """Return the receipt, authenticated comparisons and evidence path after all checks pass."""
    result = _build_result(build_result)
    evidence_dir = Path(result["sourceEvidence"])
    generation = LocalMemberSource(generation_dir)
    admitted = admit_artifact(generation)
    if admitted.pin.artifact_digest != result["artifactDigest"]:
        raise ValueError("Admitted generation digest differs from build output")
    spec = admitted.root["spec"]
    if "etlReceipts" in spec:
        raise ValueError("irs-form990 must publish receipts-free (unexpected etlReceipts in spec)")
    tables = spec["tables"]
    for key, table in tables.items():
        if table.get("partitionColumns") != ["submission_year"]:
            raise ValueError(f"Expected submission_year partitioning on {key}")

    [pin] = [item for item in admitted.root["inputs"] if item["role"] == INPUT_ROLE]
    summary_pins, batches, journal_digest = _read_evidence(LocalMemberSource(evidence_dir), pin)

    summary_raw = (generation_dir.parent / f"{_SUMMARY_STAGE}.json").read_bytes()
    summary_digest = sha256_digest(summary_raw)
    if summary_pins != [summary_digest]:
        raise ValueError("The population summary differs from its retained source evidence pin")
    summary = json.loads(summary_raw)
    if not isinstance(summary, dict) or not isinstance(summary.get("years"), dict):
        raise ValueError("Population summary must contain a years object")
    year = summary["years"].get("2020", {})
    if not isinstance(year, dict):
        raise ValueError("Population summary 2020 year must be an object")

    pair_count = _reconcile_batches(year, batches)
    selections = _selected_filings(batches)
    local_publication._candidate(generation_dir, _FAMILY, (evidence_dir,))
    filing_parts = verify_selected_filings(admitted, generation, selections)
    table_rows = {key.removesuffix(".parquet"): table["rows"] for key, table in tables.items()}
    _reconcile_totals(table_rows, summary, result, admitted, generation)

    validation = {
        "status": "candidate_validated",
        "family": _FAMILY,
        "artifact_digest": admitted.pin.artifact_digest,
        # This digest records workflow invocation context. The admitted generation records its own lineage.
        "prior_artifact_digest": prior_digest,
        "source_evidence_digest": pin["artifactDigest"],
        "source_evidence_journal_sha256": journal_digest,
        "population_summary_sha256": summary_digest,
        "logical_id": admitted.pin.logical_id,
        "publication_status": spec["publicationStatus"],
        "tables": sorted(tables),
        "partition_columns": {key: table["partitionColumns"] for key, table in sorted(tables.items())},
        "rows": table_rows,
        "submission_years": summary["submission_years"],
        "telemetry": summary["telemetry"],
        "discarded_member_provenance": "producer_comparison_batch_digest" if pair_count else "no_current_comparisons",
        "retained_original_provenance": (
            "independent_admitted_parquet_readback" if pair_count else "no_current_comparisons"
        ),
        "reviewed_2020_repost_batches": len(batches),
        "reviewed_2020_repost_pairs": pair_count,
        "reviewed_2020_filing_parts": filing_parts,
        "skip_upload": skip_upload,
    }
    return validation, [record for record, _ in batches], evidence_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-result", required=True, type=Path)
    parser.add_argument("--generation", required=True, type=Path)
    args = parser.parse_args()
    try:
        validation, records, evidence_dir = validate_candidate(
            args.build_result, args.generation,
            prior_digest=os.environ.get("PRIOR_DIGEST") or None,
            skip_upload=os.environ.get("SKIP_UPLOAD") == "true",
        )
        github_output = Path(os.environ["GITHUB_OUTPUT"])
    except (KeyError, OSError, ValueError) as exc:
        raise SystemExit(str(exc)) from exc

    output = Path("output")
    output.mkdir(exist_ok=True)
    export = output / "irs990-reviewed-2020-reposts.jsonl"
    if records:
        pending = export.with_suffix(".tmp")
        with pending.open("wb") as stream:
            for record in records:
                stream.write(canonical_json_bytes(record) + b"\n")
        pending.replace(export)
    else:
        export.unlink(missing_ok=True)
    receipt = output / "candidate-validation.json"
    pending = receipt.with_suffix(".tmp")
    pending.write_text(json.dumps(validation, indent=2) + "\n", encoding="utf-8")
    pending.replace(receipt)

    with github_output.open("a", encoding="utf-8") as stream:
        stream.write(f"generation_dir={args.generation}\n")
        stream.write(f"evidence_dir={evidence_dir}\n")
        stream.write(f"artifact_digest={validation['artifact_digest']}\n")


if __name__ == "__main__":
    main()
