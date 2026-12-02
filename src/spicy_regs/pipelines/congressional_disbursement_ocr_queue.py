"""Build and verify the pruned congressional disbursement successor OCR queue manifest.

Reconciles the retained Nov 7 Flex stop closure and v14 successor queue with the
post-Nov-7 recovered Senate volumes (v15-v19):

- Permanently excludes born-digital 2016-2026 House CSV-era PDFs (already served
  from official CSVs) from active OCR tiers.
- Admits unattempted 2008-2009 scanned House PDFs plus the 9 post-Nov-7 recovered
  Senate scanned PDFs into Tier 1 with explicit repeated-scan interval tags,
  stale-heading and A-6 discrepancy notes, ``use_native_text=False``, and
  ``blanket_deduplication_allowed=False``.
- Keeps native-era image/summary tails in optional Tier 2 and records print-only
  ILL-blocked gaps separately without inventing pages.

Makes zero network, API, OCR, or archive writes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from copy import deepcopy
from pathlib import Path
from typing import Any

from spicy_regs.pipelines.congressional_disbursement_ocr import OcrBudget
from spicy_regs.pipelines.congressional_disbursement_pages import pin

PRUNED_QUEUE_SCHEMA = "congressional-disbursement-pruned-ocr-queue/1"

_SOURCE_DATE_RE = re.compile(r"^(house|senate)-(\d{4})-(\d{2})-(\d{2})-pdf-(.+)$")

#: Verified source anomalies from independent raw visual reviews (ss-4a8e, v15-v19).
#: Original bytes stay untouched; downstream normalization must never blanket-deduplicate.
RECOVERED_SENATE_SOURCE_ANOMALIES: dict[str, tuple[dict[str, Any], ...]] = {
    "senate-2009-04-01-pdf-part-1": (
        {
            "kind": "repeated_scan_block",
            "document_number": "S. Doc. 111-8",
            "part_number": 1,
            "recovery_pass": "v15",
            "block_a_physical_pages": [562, 587],
            "block_b_physical_pages": [588, 613],
            "printed_label_range": ["B-543", "B-568"],
            "repeated_page_count": 26,
            "preceding_page": {"physical": 561, "printed": "B-542"},
            "resumption_page": {"physical": 614, "printed": "B-569"},
            "blanket_deduplication_allowed": False,
            "disposition": (
                "Confirmed 26-page repeated numbered scan block (B-543..B-568 at pp. 562-587 vs "
                "588-613). Preserve all original physical pages; reconcile repeated scans only after "
                "explicit cell-level verification."
            ),
        },
    ),
    "senate-2009-10-01-pdf-part-1": (
        {
            "kind": "repeated_scan_block",
            "document_number": "S. Doc. 111-12",
            "part_number": 1,
            "recovery_pass": "v17",
            "block_a_physical_pages": [604, 621],
            "block_b_physical_pages": [622, 639],
            "printed_label_range": ["B-585", "B-602"],
            "repeated_page_count": 18,
            "preceding_page": {"physical": 603, "printed": "B-584"},
            "resumption_page": {"physical": 640, "printed": "B-603"},
            "blanket_deduplication_allowed": False,
            "disposition": (
                "Confirmed 18-page repeated numbered scan block (B-585..B-602 at pp. 604-621 vs "
                "622-639). Preserve every physical page; do not blanket-deduplicate."
            ),
        },
    ),
    "senate-2008-10-01-pdf-part-1": (
        {
            "kind": "repeated_scan_block",
            "document_number": "S. Doc. 111-2",
            "part_number": 1,
            "recovery_pass": "v18",
            "block_a_physical_pages": [21, 26],
            "block_b_physical_pages": [27, 32],
            "printed_label_range": ["B-2", "B-7"],
            "repeated_page_count": 6,
            "total_extra_physical_positions": 82,
            "unresolved_extra_positions": 76,
            "physical_b_span": [20, 1053],
            "nominal_printed_b_span": ["B-1", "B-952"],
            "blanket_deduplication_allowed": False,
            "disposition": (
                "Six verified repeated scans (B-2..B-7 at pp. 21-26 vs 27-32) explain 6 of 82 "
                "extra physical positions; 76 extra positions remain unresolved across the unviewed "
                "interior. Preserve all original pages and map printed labels during extraction."
            ),
        },
        {
            "kind": "cover_title_printing_discrepancy",
            "document_number": "S. Doc. 111-2",
            "part_number": 1,
            "recovery_pass": "v18",
            "printed_title_label": "Report 111-2",
            "canonical_cover_label": "S. Doc. 111-2",
            "disposition": (
                "Title literally prints 'Report 111-2' while cover and Serial Set index confirm "
                "Senate Document 111-2. Retain literal typography and canonical document identity."
            ),
        },
    ),
    "senate-2010-10-01-pdf-part-2": (
        {
            "kind": "stale_mail_heading_year",
            "document_number": "S. Doc. 112-2",
            "part_number": 2,
            "recovery_pass": "v18",
            "affected_physical_pages": [1053, 1057],
            "printed_label_range": ["D-6", "D-10"],
            "printed_heading_date": "03/31/2010",
            "catalog_period_end": "2011-03-31",
            "allocation_fiscal_year": "FY2011",
            "disposition": (
                "Five consecutive mail headings (pp. 1053-1057, D-6..D-10) print stale quarter-end "
                "year 03/31/2010 under FY2011 allocation headings while cover/title/transmittal "
                "confirm report period ending 2011-03-31. Preserve literal heading and reconcile "
                "during normalization."
            ),
        },
        {
            "kind": "oversized_original_exceeds_legacy_128mib_cap",
            "document_number": "S. Doc. 112-2",
            "part_number": 2,
            "recovery_pass": "v18",
            "original_bytes": 221_172_410,
            "legacy_limit_bytes": 128 * 1024**2,
            "required_limit_bytes": 256 * 1024**2,
            "disposition": "Admitted once max_source_bytes is raised from 128 MiB to 256 MiB.",
        },
    ),
    "senate-2010-04-01-pdf-part-1": (
        {
            "kind": "contents_a6_extent_discrepancy",
            "document_number": "S. Doc. 111-17",
            "part_number": 1,
            "recovery_pass": "v19",
            "contents_advertised_range": ["A-1", "A-6"],
            "actual_summary_range": ["A-1", "A-5"],
            "actual_summary_physical_pages": [14, 18],
            "blank_physical_page": 19,
            "first_detailed_physical_page": 20,
            "disposition": (
                "Contents page V advertises A-1..A-6, while actual summary pages are A-1..A-5 "
                "(pp. 14-18, A-5 ends with TOTALS), p. 19 is blank, and B-1 starts on p. 20. "
                "Preserve literal contents labels and actual extent separately."
            ),
        },
    ),
    "senate-2010-04-01-pdf-part-2": (
        {
            "kind": "contents_a6_extent_discrepancy",
            "document_number": "S. Doc. 111-17",
            "part_number": 2,
            "recovery_pass": "v19",
            "contents_advertised_range": ["A-1", "A-6"],
            "actual_summary_range": ["A-1", "A-5"],
            "actual_summary_physical_pages": [14, 18],
            "blank_physical_page": 19,
            "clipped_contents_page": "VIII",
            "disposition": (
                "Same A-1..A-6 contents discrepancy as Part I (actual A-1..A-5 plus blank p. 19), "
                "and contents page VIII has clipped/unclear range-end text on the right edge. "
                "Preserve original image and reconcile interior pages independently."
            ),
        },
    ),
}


def _normalize_sha256(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.removeprefix("sha256:").lower()
    if not re.fullmatch(r"[0-9a-f]{64}", cleaned):
        raise ValueError(f"Expected 64-character hex SHA-256 digest, got {value!r}")
    return cleaned


def _canonical_json_bytes(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")


def compress_page_ranges(pages: Sequence[int]) -> list[list[int]]:
    """Coalesce sorted distinct positive 1-based page numbers into inclusive ``[start, end]`` ranges."""
    if not pages:
        return []
    ordered = sorted(pages)
    if len(set(ordered)) != len(ordered) or any(type(p) is not int or p < 1 for p in ordered):
        raise ValueError("Pages must be distinct positive integers")
    ranges: list[list[int]] = []
    start = end = ordered[0]
    for number in ordered[1:]:
        if number == end + 1:
            end = number
        else:
            ranges.append([start, end])
            start = end = number
    ranges.append([start, end])
    return ranges


def expand_page_ranges(ranges: Sequence[Sequence[int]]) -> list[int]:
    """Expand inclusive ``[start, end]`` page ranges back to sorted distinct page numbers."""
    pages: list[int] = []
    previous_end = 0
    for interval in ranges:
        if len(interval) != 2:
            raise ValueError("Each page range must have exact shape [start, end]")
        start, end = interval[0], interval[1]
        if type(start) is not int or type(end) is not int or start < 1 or end < start or start <= previous_end:
            raise ValueError("Page ranges must be strictly increasing, disjoint, positive inclusive intervals")
        pages.extend(range(start, end + 1))
        previous_end = end
    return pages


def classify_nov7_source(source_id: str) -> str:
    """Classify a Nov 7 disbursement OCR queue source into its exact pruning/priority bucket."""
    match = _SOURCE_DATE_RE.fullmatch(source_id)
    if match is None:
        raise ValueError(f"Unrecognized disbursement source_id format: {source_id!r}")
    chamber, year_str, month_str = match.group(1), match.group(2), match.group(3)
    year, month = int(year_str), int(month_str)
    if chamber == "house":
        if (year, month) <= (2009, 4):
            return "tier1_house_2008_2009_scanned"
        if year <= 2015:
            return "tier2_house_2009q3_2015_tail"
        return "tier3_pruned_house_2016_2026_csv_era"
    if year <= 2010:
        return "completed_senate_pre2011_in_nov7"
    return "tier2_senate_2011_2025_tail"


def _infer_recovery_pass(entry: dict[str, Any]) -> str:
    for key in ("registration", "mirror", "review", "identity_review", "retained_selection", "completion"):
        ref = entry.get(key)
        if isinstance(ref, dict) and isinstance(ref.get("path"), str):
            found = re.search(r"missing-pdf-recovery-(v\d+)", ref["path"])
            if found:
                return found.group(1)
    return "unknown"


def _resolve_recovered_senate_entry(
    entry: dict[str, Any],
    *,
    archive_root: Path | None,
) -> dict[str, Any]:
    """Normalize one entry from ``remaining-parts-v1.json['recovered_exclusions']``."""
    identity = dict(entry.get("identity") or {})
    prior_missing = dict(entry.get("prior_missing_part") or {})
    original = dict(entry.get("original") or {})

    source_id: str | None = None
    source_sha256: str | None = _normalize_sha256(original.get("sha256") or entry.get("original_sha256"))
    source_bytes: int | None = original.get("bytes")
    source_object: str | None = original.get("object")
    source_path: str | None = None
    physical_pages: int | None = identity.get("physical_page_count")
    document_number: str | None = identity.get("document_number") or prior_missing.get("document_number")
    part_number: int | None = identity.get("part_number") or prior_missing.get("part_number")
    period_start: str | None = identity.get("period_start") or prior_missing.get("period_start")
    period_end: str | None = identity.get("period_end") or prior_missing.get("period_end")
    google_books_id: str | None = identity.get("google_books_id")
    library: str | None = identity.get("library")

    selection_ref = entry.get("retained_selection")
    if isinstance(selection_ref, dict) and isinstance(selection_ref.get("path"), str):
        sel_path = Path(selection_ref["path"])
        if sel_path.is_file():
            sel_data = json.loads(sel_path.read_text(encoding="utf-8"))
            sel_file = sel_data["files"][0]
            source_id = sel_file.get("id") or source_id
            source_sha256 = source_sha256 or _normalize_sha256(sel_file.get("source_sha256"))
            source_bytes = source_bytes if source_bytes is not None else sel_file.get("source_byte_size")
            source_path = sel_file.get("source_path") or source_path
            physical_pages = (
                physical_pages
                if physical_pages is not None
                else sel_file.get("physical_page_count")
                or (sel_file.get("normalization_qualification") or {}).get("physical_pages")
            )
            document_number = document_number or sel_file.get("printed_document_number")
            part_number = part_number if part_number is not None else sel_file.get("part_number")
            period_start = period_start or sel_file.get("period_start")
            period_end = period_end or sel_file.get("period_end")
            url = sel_file.get("url") or ""
            if google_books_id is None:
                gb_match = re.search(r"[?&]id=([A-Za-z0-9_-]+)", url)
                if gb_match:
                    google_books_id = gb_match.group(1)

    if source_id is None:
        reg_ref = entry.get("registration")
        if isinstance(reg_ref, dict) and isinstance(reg_ref.get("path"), str):
            reg_path = Path(reg_ref["path"])
            if reg_path.is_file():
                reg_data = json.loads(reg_path.read_text(encoding="utf-8"))
                nested_sel = reg_data.get("selection")
                if isinstance(nested_sel, dict) and isinstance(nested_sel.get("path"), str):
                    nested_sel_path = Path(nested_sel["path"])
                    if nested_sel_path.is_file():
                        nested_file = json.loads(nested_sel_path.read_text(encoding="utf-8"))["files"][0]
                        source_id = nested_file.get("id") or source_id
                        source_path = nested_file.get("source_path") or source_path

    if source_id is None:
        if not period_start or part_number is None:
            raise ValueError(f"Cannot derive canonical Senate source_id from recovered exclusion: {entry!r}")
        source_id = f"senate-{period_start}-pdf-part-{part_number}"

    if source_path is None and archive_root is not None:
        if source_object:
            source_path = str((archive_root / source_object).resolve())
        elif source_sha256:
            source_path = str((archive_root / "objects" / "sha256" / source_sha256[:2] / source_sha256).resolve())

    if physical_pages is None or type(physical_pages) is not int or physical_pages < 1:
        raise ValueError(f"Recovered Senate source {source_id} is missing a positive physical_page_count")
    if source_sha256 is None:
        raise ValueError(f"Recovered Senate source {source_id} is missing its original SHA-256 digest")

    review_pin = entry.get("review") or entry.get("identity_review")
    return {
        "source_id": source_id,
        "chamber": "senate",
        "recovery_pass": _infer_recovery_pass(entry),
        "document_number": document_number,
        "part_number": part_number,
        "period_start": period_start,
        "period_end": period_end,
        "google_books_id": google_books_id,
        "library": library,
        "physical_pages": physical_pages,
        "original": {
            "sha256": source_sha256,
            "bytes": source_bytes,
            "object": source_object,
            "path": source_path,
        },
        "review": review_pin,
        "registration": entry.get("registration"),
        "mirror": entry.get("mirror"),
    }


def _sample_nov7_source_metadata(
    successor_queue: dict[str, Any],
    closure: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    """Read at most one retained chunk manifest per Nov 7 source_id to attach pinned original metadata."""
    job_by_id = {job["id"]: job for job in successor_queue["jobs"]}
    first_job_for_source: dict[str, str] = {}
    for record in closure["records"]:
        keys = record["remaining_page_keys"] or record["successful_page_keys"]
        if not keys:
            continue
        source_id = keys[0][0]
        if source_id not in first_job_for_source:
            first_job_for_source[source_id] = record["job_id"]

    metadata: dict[str, dict[str, Any]] = {}
    for source_id, job_id in first_job_for_source.items():
        job = job_by_id.get(job_id)
        if not job:
            continue
        manifest_ref = job.get("manifest")
        if not isinstance(manifest_ref, dict) or not isinstance(manifest_ref.get("path"), str):
            continue
        manifest_path = Path(manifest_ref["path"])
        if not manifest_path.is_file():
            continue
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for src in manifest.get("sources", []):
            if src.get("id") == source_id:
                orig = src.get("original") or {}
                metadata[source_id] = {
                    "physical_pages": src.get("physical_pages"),
                    "original": {
                        "sha256": _normalize_sha256(orig.get("sha256")),
                        "bytes": orig.get("bytes"),
                        "path": orig.get("path"),
                    },
                }
                break
    return metadata


def build_pruned_successor_queue(
    *,
    successor_queue_path: Path,
    closure_path: Path,
    remaining_parts_path: Path,
    archive_root: Path | None = None,
    max_source_bytes: int = OcrBudget.max_source_bytes,
    anomalies: Mapping[str, Sequence[dict[str, Any]]] | None = None,
    verify_source_files: bool = False,
) -> dict[str, Any]:
    """Construct and reconcile the pruned disbursement OCR successor queue manifest."""
    if type(max_source_bytes) is not int or max_source_bytes < 1:
        raise ValueError("max_source_bytes must be a positive integer")
    successor_queue_path = Path(successor_queue_path).resolve()
    closure_path = Path(closure_path).resolve()
    remaining_parts_path = Path(remaining_parts_path).resolve()
    resolved_archive_root = Path(archive_root).resolve() if archive_root is not None else None

    queue_pin = pin(successor_queue_path)
    closure_pin = pin(closure_path)
    remaining_pin = pin(remaining_parts_path)

    successor_queue = json.loads(successor_queue_path.read_text(encoding="utf-8"))
    closure = json.loads(closure_path.read_text(encoding="utf-8"))
    remaining_parts = json.loads(remaining_parts_path.read_text(encoding="utf-8"))

    # Verify closure binds cleanly to the supplied successor queue and has zero unresolved roots.
    closure_queue_sha = _normalize_sha256((closure.get("queue") or {}).get("sha256"))
    actual_queue_sha = _normalize_sha256(queue_pin["sha256"])
    if closure_queue_sha is not None and closure_queue_sha != actual_queue_sha:
        raise ValueError("Closure receipt queue SHA-256 does not match successor_queue_path")
    unresolved = closure.get("unresolved_roots", ())
    if (
        isinstance(unresolved, bool)
        or (isinstance(unresolved, (list, tuple)) and len(unresolved) != 0)
        or (isinstance(unresolved, int) and unresolved != 0)
        or not isinstance(unresolved, (list, tuple, int))
    ):
        raise ValueError("Cannot build pruned successor queue while closure reports unresolved roots")

    jobs = successor_queue.get("jobs", [])
    records = closure.get("records", [])
    if len(jobs) != len(records):
        raise ValueError("Successor queue job count differs from closure record count")
    if {job["id"] for job in jobs} != {record["job_id"] for record in records}:
        raise ValueError("Successor queue job IDs differ from closure record IDs")

    reused_initial = successor_queue.get("reused_initial_pages", [])
    if len(reused_initial) != closure.get("initial_reused_pages", 0):
        raise ValueError("Successor queue reused_initial_pages count differs from closure initial_reused_pages")

    rem_pages_by_source: dict[str, list[int]] = defaultdict(list)
    done_pages_by_source: dict[str, list[int]] = defaultdict(list)
    unattempted_jobs_by_source: dict[str, int] = defaultdict(int)
    for item in reused_initial:
        done_pages_by_source[item["source_id"]].append(int(item["page"]))
    for record in records:
        if record["remaining_page_keys"]:
            src_ids_in_job = {sid for sid, _ in record["remaining_page_keys"]}
            for sid in src_ids_in_job:
                unattempted_jobs_by_source[sid] += 1
        for sid, page_num in record["remaining_page_keys"]:
            rem_pages_by_source[sid].append(int(page_num))
        for sid, page_num in record["successful_page_keys"]:
            done_pages_by_source[sid].append(int(page_num))

    total_nov7_unattempted = sum(len(pages) for pages in rem_pages_by_source.values())
    if total_nov7_unattempted != closure.get("unattempted_pages"):
        raise ValueError(
            f"Closure unattempted_pages ({closure.get('unattempted_pages')}) differs from summed "
            f"remaining_page_keys ({total_nov7_unattempted})"
        )
    total_nov7_completed = sum(len(pages) for pages in done_pages_by_source.values())
    expected_completed = int(closure.get("initial_reused_pages", 0)) + int(closure.get("verified_success_pages", 0))
    if total_nov7_completed != expected_completed:
        raise ValueError(
            f"Closure completed pages ({expected_completed}) differs from summed completed keys ({total_nov7_completed})"
        )

    nov7_metadata = _sample_nov7_source_metadata(successor_queue, closure)
    nov7_source_ids = set(rem_pages_by_source) | set(done_pages_by_source)
    nov7_source_shas = {
        meta["original"]["sha256"]
        for meta in nov7_metadata.values()
        if meta.get("original", {}).get("sha256") is not None
    }

    tier1_house_sources: list[dict[str, Any]] = []
    tier2_senate_sources: list[dict[str, Any]] = []
    tier2_house_sources: list[dict[str, Any]] = []
    tier3_pruned_sources: list[dict[str, Any]] = []
    completed_pre2011_senate_sources: list[dict[str, Any]] = []
    completed_nov7_zero_remaining_sources: list[dict[str, Any]] = []

    for source_id in sorted(nov7_source_ids):
        bucket = classify_nov7_source(source_id)
        unattempted_pages = sorted(rem_pages_by_source.get(source_id, ()))
        completed_pages = sorted(done_pages_by_source.get(source_id, ()))
        meta = nov7_metadata.get(source_id, {})
        orig = meta.get("original")
        if bucket != "tier3_pruned_house_2016_2026_csv_era" and unattempted_pages and orig and orig.get("bytes"):
            if orig["bytes"] > max_source_bytes:
                raise ValueError(
                    f"Admitted source {source_id} ({orig['bytes']} bytes) exceeds max_source_bytes ({max_source_bytes})"
                )
        base_entry: dict[str, Any] = {
            "source_id": source_id,
            "chamber": "house" if source_id.startswith("house-") else "senate",
            "bucket": bucket,
            "origin": "nov7_successor_queue",
            "physical_pages": meta.get("physical_pages"),
            "original": orig,
            "completed_before_stop_pages": len(completed_pages),
            "unattempted_pages": len(unattempted_pages),
            "unattempted_page_ranges": compress_page_ranges(unattempted_pages),
            "nov7_unattempted_chunk_count": unattempted_jobs_by_source.get(source_id, 0),
        }
        if bucket == "tier1_house_2008_2009_scanned":
            if unattempted_pages:
                tier1_house_sources.append(
                    {
                        **base_entry,
                        "tier": "tier1",
                        "disposition": "admit_tier1",
                        "use_native_text": False,
                        "blanket_deduplication_allowed": False,
                        "orientation_policy": "explicit_volume_or_page_override_plus_fast_ocr_auto_orient",
                        "anomalies": [],
                    }
                )
            else:
                completed_nov7_zero_remaining_sources.append(
                    {
                        **base_entry,
                        "tier": "completed",
                        "disposition": "already_captured_before_nov7_stop",
                        "use_native_text": False,
                    }
                )
        elif bucket == "completed_senate_pre2011_in_nov7":
            if unattempted_pages:
                raise ValueError(f"Expected 0 unattempted pages for pre-Nov-7 recovered Senate {source_id}")
            completed_entry = {
                **base_entry,
                "tier": "completed",
                "disposition": "already_captured_before_nov7_stop",
                "use_native_text": False,
            }
            completed_pre2011_senate_sources.append(completed_entry)
            completed_nov7_zero_remaining_sources.append(completed_entry)
        elif bucket == "tier2_senate_2011_2025_tail":
            if unattempted_pages:
                tier2_senate_sources.append(
                    {
                        **base_entry,
                        "tier": "tier2",
                        "disposition": "admit_tier2_optional",
                        "use_native_text": False,
                        "blanket_deduplication_allowed": False,
                        "anomalies": [],
                    }
                )
            else:
                completed_nov7_zero_remaining_sources.append(
                    {
                        **base_entry,
                        "tier": "completed",
                        "disposition": "already_captured_before_nov7_stop",
                        "use_native_text": False,
                    }
                )
        elif bucket == "tier2_house_2009q3_2015_tail":
            if unattempted_pages:
                tier2_house_sources.append(
                    {
                        **base_entry,
                        "tier": "tier2",
                        "disposition": "admit_tier2_optional",
                        "use_native_text": False,
                        "blanket_deduplication_allowed": False,
                        "anomalies": [],
                    }
                )
            else:
                completed_nov7_zero_remaining_sources.append(
                    {
                        **base_entry,
                        "tier": "completed",
                        "disposition": "already_captured_before_nov7_stop",
                        "use_native_text": False,
                    }
                )
        elif bucket == "tier3_pruned_house_2016_2026_csv_era":
            tier3_pruned_sources.append(
                {
                    **base_entry,
                    "tier": "tier3_pruned",
                    "disposition": "permanently_excluded",
                    "exclusion_reason": "born_digital_house_csv_era_already_live_on_r2",
                }
            )
        else:
            raise ValueError(f"Unhandled bucket {bucket!r} for {source_id}")

    anomaly_map = RECOVERED_SENATE_SOURCE_ANOMALIES if anomalies is None else anomalies
    tier1_senate_v15_v19_sources: list[dict[str, Any]] = []
    seen_recovered_ids: set[str] = set()

    for raw_excl in remaining_parts.get("recovered_exclusions", []):
        resolved = _resolve_recovered_senate_entry(raw_excl, archive_root=resolved_archive_root)
        sid = resolved["source_id"]
        sha = resolved["original"]["sha256"]
        if sid in seen_recovered_ids:
            raise ValueError(f"Duplicate recovered Senate exclusion in remaining_parts: {sid}")
        seen_recovered_ids.add(sid)
        # Skip the 3 pre-Nov-7 recovered Senate PDFs already 100% captured in the Nov 7 queue.
        if sid in nov7_source_ids or sha in nov7_source_shas:
            continue
        orig_bytes = resolved["original"]["bytes"]
        if orig_bytes is None or type(orig_bytes) is not int or orig_bytes < 1:
            raise ValueError(f"Post-Nov-7 recovered Senate volume {sid} is missing positive byte size")
        if orig_bytes > max_source_bytes:
            raise ValueError(
                f"Post-Nov-7 recovered Senate volume {sid} ({orig_bytes} bytes) exceeds "
                f"max_source_bytes ({max_source_bytes})"
            )
        if verify_source_files:
            src_path = resolved["original"].get("path")
            if not src_path or not Path(src_path).is_file():
                raise ValueError(f"Missing retained archive original on disk for {sid}: {src_path}")
            if Path(src_path).stat().st_size != orig_bytes:
                raise ValueError(f"Retained archive original byte size differs on disk for {sid}")
        source_anomalies = [deepcopy(item) for item in anomaly_map.get(sid, ())]
        repeated_intervals = [item for item in source_anomalies if item.get("kind") == "repeated_scan_block"]
        pages = resolved["physical_pages"]
        tier1_senate_v15_v19_sources.append(
            {
                "source_id": sid,
                "chamber": "senate",
                "bucket": "tier1_senate_2008_2011_recovered_v15_v19",
                "tier": "tier1",
                "disposition": "admit_tier1",
                "origin": "post_nov7_recovered_senate_inventory",
                "recovery_pass": resolved["recovery_pass"],
                "document_number": resolved["document_number"],
                "part_number": resolved["part_number"],
                "period_start": resolved["period_start"],
                "period_end": resolved["period_end"],
                "google_books_id": resolved["google_books_id"],
                "library": resolved["library"],
                "physical_pages": pages,
                "original": resolved["original"],
                "completed_before_stop_pages": 0,
                "unattempted_pages": pages,
                "unattempted_page_ranges": [[1, pages]],
                "use_native_text": False,
                "blanket_deduplication_allowed": False,
                "orientation_policy": "explicit_volume_or_page_override_plus_fast_ocr_auto_orient",
                "repeated_scan_intervals": repeated_intervals,
                "anomalies": source_anomalies,
                "review": resolved["review"],
                "registration": resolved["registration"],
                "mirror": resolved["mirror"],
            }
        )

    tier1_senate_v15_v19_sources.sort(
        key=lambda item: (item["period_start"] or "", item["part_number"] or 0, item["source_id"])
    )

    tier1_house_pages = sum(item["unattempted_pages"] for item in tier1_house_sources)
    tier1_senate_pages = sum(item["unattempted_pages"] for item in tier1_senate_v15_v19_sources)
    tier1_total_pages = tier1_house_pages + tier1_senate_pages

    tier2_senate_pages = sum(item["unattempted_pages"] for item in tier2_senate_sources)
    tier2_house_pages = sum(item["unattempted_pages"] for item in tier2_house_sources)
    tier2_total_pages = tier2_senate_pages + tier2_house_pages

    tier3_pruned_pages = sum(item["unattempted_pages"] for item in tier3_pruned_sources)

    blocked_missing_parts = [
        {
            "document_number": part.get("document_number"),
            "part_number": part.get("part_number"),
            "period_start": part.get("period_start"),
            "period_end": part.get("period_end"),
            "serial_set_volume": part.get("serial_set_volume"),
            "body_status": part.get("body_status"),
            "disposition": "deferred_ill_blocked",
        }
        for part in remaining_parts.get("parts", [])
    ]

    reconciliation = {
        "nov7_total_queue_pages": total_nov7_completed + total_nov7_unattempted,
        "nov7_completed_pages": total_nov7_completed,
        "nov7_initial_reused_pages": int(closure.get("initial_reused_pages", 0)),
        "nov7_verified_success_pages": int(closure.get("verified_success_pages", 0)),
        "nov7_unattempted_pages": total_nov7_unattempted,
        "post_nov7_recovered_senate_pages": tier1_senate_pages,
        "gross_unattempted_pages": total_nov7_unattempted + tier1_senate_pages,
        "tier1_total_pages": tier1_total_pages,
        "tier1_house_2008_2009_pages": tier1_house_pages,
        "tier1_senate_v15_v19_pages": tier1_senate_pages,
        "tier2_total_pages": tier2_total_pages,
        "tier2_senate_2011_2025_pages": tier2_senate_pages,
        "tier2_house_2009q3_2015_pages": tier2_house_pages,
        "active_queue_total_pages": tier1_total_pages + tier2_total_pages,
        "tier3_pruned_house_2016_2026_pages": tier3_pruned_pages,
        "tier1_source_count": len(tier1_house_sources) + len(tier1_senate_v15_v19_sources),
        "tier1_house_source_count": len(tier1_house_sources),
        "tier1_senate_v15_v19_source_count": len(tier1_senate_v15_v19_sources),
        "tier2_source_count": len(tier2_senate_sources) + len(tier2_house_sources),
        "tier2_senate_source_count": len(tier2_senate_sources),
        "tier2_house_source_count": len(tier2_house_sources),
        "tier3_pruned_source_count": len(tier3_pruned_sources),
        "completed_pre2011_senate_source_count": len(completed_pre2011_senate_sources),
        "completed_nov7_zero_remaining_source_count": len(completed_nov7_zero_remaining_sources),
        "total_retained_sources_accounted": (
            len(tier1_house_sources)
            + len(tier1_senate_v15_v19_sources)
            + len(tier2_senate_sources)
            + len(tier2_house_sources)
            + len(tier3_pruned_sources)
            + len(completed_nov7_zero_remaining_sources)
        ),
        "blocked_missing_part_count": len(blocked_missing_parts),
    }

    manifest = {
        "schema": PRUNED_QUEUE_SCHEMA,
        "policy": {
            "max_source_bytes": max_source_bytes,
            "min_free_disk_bytes": OcrBudget.min_free_disk_bytes,
            "use_native_text": False,
            "blanket_deduplication_allowed": False,
            "tier3_modern_house_csv_era_permanently_excluded": True,
            "paid_ocr_authorized": False,
        },
        "inputs": {
            "successor_queue": queue_pin,
            "stop_closure": closure_pin,
            "remaining_parts": remaining_pin,
            "archive_root": str(resolved_archive_root) if resolved_archive_root is not None else None,
        },
        "reconciliation": reconciliation,
        "tiers": {
            "tier1": {
                "description": "Core historical scanned backlog (2008-2009 House scans + v15-v19 recovered Senate scans).",
                "page_count": tier1_total_pages,
                "house_2008_2009_pages": tier1_house_pages,
                "senate_v15_v19_pages": tier1_senate_pages,
                "sources": [*tier1_house_sources, *tier1_senate_v15_v19_sources],
            },
            "tier2": {
                "description": "Optional native-era non-ledger/summary image tail (2011-2025 Senate + 2009Q3-2015 House).",
                "page_count": tier2_total_pages,
                "senate_2011_2025_pages": tier2_senate_pages,
                "house_2009q3_2015_pages": tier2_house_pages,
                "sources": [*tier2_senate_sources, *tier2_house_sources],
            },
            "tier3_pruned": {
                "description": ("Permanently excluded born-digital 2016-2026 House CSV-era PDFs already live on R2."),
                "page_count": tier3_pruned_pages,
                "sources": tier3_pruned_sources,
            },
        },
        "completed_pre2011_senate_sources": completed_pre2011_senate_sources,
        "completed_nov7_zero_remaining_sources": completed_nov7_zero_remaining_sources,
        "blocked_missing_parts": blocked_missing_parts,
    }
    verify_pruned_successor_queue(manifest)
    return manifest


def verify_pruned_successor_queue(manifest: dict[str, Any]) -> dict[str, int]:
    """Independently verify reconciliation arithmetic, tier disjointness, and safety invariants."""
    if manifest.get("schema") != PRUNED_QUEUE_SCHEMA:
        raise ValueError(f"Unsupported pruned queue schema: {manifest.get('schema')!r}")
    policy = manifest["policy"]
    if policy.get("use_native_text") is not False:
        raise ValueError("Pruned queue policy must enforce use_native_text=False")
    if policy.get("blanket_deduplication_allowed") is not False:
        raise ValueError("Pruned queue policy must forbid blanket deduplication")
    max_source_bytes = policy["max_source_bytes"]

    rec = manifest["reconciliation"]
    tiers = manifest["tiers"]

    active_source_ids: set[str] = set()
    pruned_source_ids: set[str] = set()
    counted: dict[str, int] = defaultdict(int)

    for tier_name in ("tier1", "tier2", "tier3_pruned"):
        tier = tiers[tier_name]
        tier_pages = 0
        for source in tier["sources"]:
            sid = source["source_id"]
            pages = expand_page_ranges(source["unattempted_page_ranges"])
            if len(pages) != source["unattempted_pages"]:
                raise ValueError(f"Page range sum mismatch for {sid}")
            tier_pages += len(pages)
            counted[source["bucket"]] += len(pages)
            if tier_name == "tier3_pruned":
                if source["disposition"] != "permanently_excluded":
                    raise ValueError(f"Tier 3 source {sid} must be permanently_excluded")
                pruned_source_ids.add(sid)
            else:
                if source.get("use_native_text") is not False:
                    raise ValueError(f"Active source {sid} must enforce use_native_text=False")
                if source.get("blanket_deduplication_allowed") is not False:
                    raise ValueError(f"Active source {sid} must forbid blanket deduplication")
                orig = source.get("original") or {}
                if orig.get("bytes") is not None and orig["bytes"] > max_source_bytes:
                    raise ValueError(f"Active source {sid} exceeds max_source_bytes")
                if sid in active_source_ids:
                    raise ValueError(f"Duplicate active source_id across tiers: {sid}")
                active_source_ids.add(sid)
        if tier_pages != tier["page_count"]:
            raise ValueError(f"Tier {tier_name} page_count ({tier['page_count']}) differs from sum ({tier_pages})")

    if active_source_ids & pruned_source_ids:
        raise ValueError("Active OCR tiers overlap with permanently pruned Tier 3 sources")

    tier1_total = counted["tier1_house_2008_2009_scanned"] + counted["tier1_senate_2008_2011_recovered_v15_v19"]
    tier2_total = counted["tier2_senate_2011_2025_tail"] + counted["tier2_house_2009q3_2015_tail"]
    tier3_total = counted["tier3_pruned_house_2016_2026_csv_era"]
    nov7_unattempted_sum = counted["tier1_house_2008_2009_scanned"] + tier2_total + tier3_total

    checks = {
        "tier1_house_2008_2009_pages": counted["tier1_house_2008_2009_scanned"],
        "tier1_senate_v15_v19_pages": counted["tier1_senate_2008_2011_recovered_v15_v19"],
        "tier1_total_pages": tier1_total,
        "tier2_senate_2011_2025_pages": counted["tier2_senate_2011_2025_tail"],
        "tier2_house_2009q3_2015_pages": counted["tier2_house_2009q3_2015_tail"],
        "tier2_total_pages": tier2_total,
        "active_queue_total_pages": tier1_total + tier2_total,
        "tier3_pruned_house_2016_2026_pages": tier3_total,
        "nov7_unattempted_pages": nov7_unattempted_sum,
        "gross_unattempted_pages": nov7_unattempted_sum + counted["tier1_senate_2008_2011_recovered_v15_v19"],
    }
    for key, expected in checks.items():
        if rec.get(key) != expected:
            raise ValueError(f"Reconciliation mismatch on {key}: manifest={rec.get(key)} vs verified={expected}")
    if rec["nov7_total_queue_pages"] != rec["nov7_completed_pages"] + rec["nov7_unattempted_pages"]:
        raise ValueError("Nov 7 total queue pages do not equal completed + unattempted")
    if rec["gross_unattempted_pages"] != tier1_total + tier2_total + tier3_total:
        raise ValueError("Gross unattempted pages do not equal Tier 1 + Tier 2 + Tier 3")
    return checks


def write_pruned_successor_queue(manifest: dict[str, Any], output_path: Path) -> dict[str, Any]:
    """Verify, write canonical JSON, and return its SHA-256 receipt summary."""
    verified_counts = verify_pruned_successor_queue(manifest)
    output_path = Path(output_path).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = _canonical_json_bytes(manifest)
    output_path.write_bytes(payload)
    digest = "sha256:" + hashlib.sha256(payload).hexdigest()
    return {
        "path": str(output_path),
        "sha256": digest,
        "bytes": len(payload),
        "reconciliation": verified_counts,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--successor-queue", type=Path, required=True)
    parser.add_argument("--closure", type=Path, required=True)
    parser.add_argument("--remaining-parts", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--archive-root", type=Path)
    parser.add_argument("--max-source-bytes", type=int, default=OcrBudget.max_source_bytes)
    parser.add_argument("--verify-source-files", action="store_true")
    args = parser.parse_args(argv)
    manifest = build_pruned_successor_queue(
        successor_queue_path=args.successor_queue,
        closure_path=args.closure,
        remaining_parts_path=args.remaining_parts,
        archive_root=args.archive_root,
        max_source_bytes=args.max_source_bytes,
        verify_source_files=args.verify_source_files,
    )
    receipt = write_pruned_successor_queue(manifest, args.output)
    print(json.dumps(receipt, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
