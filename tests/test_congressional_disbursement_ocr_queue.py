"""Offline unit tests for disbursement OCR queue pruning and v15-v19 reconciliation."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from pathlib import Path

import pytest

from spicy_regs.pipelines.congressional_disbursement_ocr import OcrBudget
from spicy_regs.pipelines.congressional_disbursement_ocr_queue import (
    PRUNED_QUEUE_SCHEMA,
    build_pruned_successor_queue,
    classify_nov7_source,
    compress_page_ranges,
    expand_page_ranges,
    main,
    verify_pruned_successor_queue,
    write_pruned_successor_queue,
)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write_json(path: Path, payload: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


def _synthetic_queue_inputs(tmp_path: Path):
    """Build compact synthetic Nov 7 queue, stop closure, and v15-v19 recovered inventory."""
    manifests_dir = tmp_path / "manifests"

    def make_job(job_id: str, source_id: str, pages: list[int], *, physical_pages: int, size: int, sha_byte: str):
        sha = sha_byte * 32
        manifest_path = _write_json(
            manifests_dir / f"{job_id}.json",
            {
                "version": 1,
                "scope": "synthetic",
                "sources": [
                    {
                        "id": source_id,
                        "physical_pages": physical_pages,
                        "pages": pages,
                        "original": {"path": str(tmp_path / f"{source_id}.pdf"), "sha256": sha, "bytes": size},
                    }
                ],
            },
        )
        raw = manifest_path.read_bytes()
        return {
            "id": job_id,
            "pages": len(pages),
            "output": str(tmp_path / "chunks" / job_id),
            "manifest": {"path": str(manifest_path), "sha256": _sha(raw), "bytes": len(raw)},
        }

    jobs = [
        # Pre-2010 House scanned: 10 pages total (2 done + 1 initial reused + 7 unattempted)
        make_job(
            "house-2008q1-done", "house-2008-01-01-pdf-part-1", [1, 2], physical_pages=2, size=50_000_000, sha_byte="a1"
        ),
        make_job(
            "house-2008q4-rem",
            "house-2008-10-01-pdf-part-1",
            [1, 2, 3, 5, 6, 7, 8],
            physical_pages=8,
            size=100_000_000,
            sha_byte="a2",
        ),
        # Pre-Nov-7 recovered Senate (v14): 100% done (3 pages)
        make_job(
            "senate-2008q2-pt2-done",
            "senate-2008-04-01-pdf-part-2",
            [1, 2, 3],
            physical_pages=3,
            size=65_000_000,
            sha_byte="b1",
        ),
        # Tier 2 Senate 2011+ tail: 4 unattempted
        make_job(
            "senate-2016-tail",
            "senate-2016-04-01-pdf-full",
            [11, 12, 13, 14],
            physical_pages=20,
            size=40_000_000,
            sha_byte="c1",
        ),
        # Tier 2 House 2009Q3-2015 tail: 2 unattempted
        make_job(
            "house-2011-tail", "house-2011-01-01-pdf-full", [49, 50], physical_pages=50, size=60_000_000, sha_byte="d1"
        ),
        # Tier 3 Modern House 2016-2026 CSV-era: 100 unattempted (must be permanently excluded)
        make_job(
            "house-2024-csv-era",
            "house-2024-01-01-pdf-full",
            list(range(1, 101)),
            physical_pages=100,
            size=80_000_000,
            sha_byte="e1",
        ),
    ]
    successor_queue_path = _write_json(
        tmp_path / "successor-queue.json",
        {
            "schema": "retained-pdf-flex-recovery/1",
            "jobs": jobs,
            "reused_initial_pages": [
                {"source_id": "house-2008-10-01-pdf-part-1", "page": 4, "status": "observed_unqualified"}
            ],
        },
    )
    sq_bytes = successor_queue_path.read_bytes()

    records = [
        {
            "job_id": "house-2008q1-done",
            "pages": 2,
            "status": "mirrored_direct",
            "successful_page_keys": [["house-2008-01-01-pdf-part-1", 1], ["house-2008-01-01-pdf-part-1", 2]],
            "remaining_page_keys": [],
        },
        {
            "job_id": "house-2008q4-rem",
            "pages": 7,
            "status": "unattempted",
            "successful_page_keys": [],
            "remaining_page_keys": [["house-2008-10-01-pdf-part-1", p] for p in [1, 2, 3, 5, 6, 7, 8]],
        },
        {
            "job_id": "senate-2008q2-pt2-done",
            "pages": 3,
            "status": "mirrored_direct",
            "successful_page_keys": [["senate-2008-04-01-pdf-part-2", p] for p in [1, 2, 3]],
            "remaining_page_keys": [],
        },
        {
            "job_id": "senate-2016-tail",
            "pages": 4,
            "status": "unattempted",
            "successful_page_keys": [],
            "remaining_page_keys": [["senate-2016-04-01-pdf-full", p] for p in [11, 12, 13, 14]],
        },
        {
            "job_id": "house-2011-tail",
            "pages": 2,
            "status": "unattempted",
            "successful_page_keys": [],
            "remaining_page_keys": [["house-2011-01-01-pdf-full", 49], ["house-2011-01-01-pdf-full", 50]],
        },
        {
            "job_id": "house-2024-csv-era",
            "pages": 100,
            "status": "unattempted",
            "successful_page_keys": [],
            "remaining_page_keys": [["house-2024-01-01-pdf-full", p] for p in range(1, 101)],
        },
    ]
    closure_path = _write_json(
        tmp_path / "closure.json",
        {
            "status": "closed_old_scope_verified",
            "queue": {"path": str(successor_queue_path), "sha256": _sha(sq_bytes), "bytes": len(sq_bytes)},
            "unresolved_roots": [],
            "initial_reused_pages": 1,
            "verified_success_pages": 5,
            "unattempted_pages": 113,
            "records": records,
        },
    )

    # v15 selection file style (S. Doc. 111-8 Pt 1)
    v15_sel_path = _write_json(
        tmp_path / "missing-pdf-recovery-v15-google-books-browser" / "canonical-selection-addon.json",
        {
            "schema": "congressional-disbursement-selection/1",
            "files": [
                {
                    "id": "senate-2009-04-01-pdf-part-1",
                    "printed_document_number": "S. Doc. 111-8",
                    "part_number": 1,
                    "period_start": "2009-04-01",
                    "period_end": "2009-09-30",
                    "physical_page_count": 1135,
                    "source_sha256": "sha256:" + "36" * 32,
                    "source_byte_size": 59_066_283,
                    "url": "https://books.google.com/books/download/x.pdf?id=_JqMqHqpkc0C&output=pdf",
                }
            ],
        },
    )

    remaining_parts_path = _write_json(
        tmp_path / "remaining-parts-v1.json",
        {
            "parts": [
                {
                    "document_number": "S. Doc. 110-15",
                    "part_number": 1,
                    "period_start": "2007-10-01",
                    "period_end": "2008-03-31",
                    "body_status": "not_retained",
                },
                {
                    "document_number": "S. Doc. 110-15",
                    "part_number": 2,
                    "period_start": "2007-10-01",
                    "period_end": "2008-03-31",
                    "body_status": "not_retained",
                },
            ],
            "recovered_exclusions": [
                # Pre-Nov-7 v14 already in Nov 7 closure -> must NOT be double-queued!
                {
                    "identity": {
                        "document_number": "S. Doc. 110-19",
                        "part_number": 2,
                        "period_start": "2008-04-01",
                        "period_end": "2008-09-30",
                        "physical_page_count": 3,
                    },
                    "original": {"sha256": "b1" * 32, "bytes": 65_000_000},
                },
                # Post-Nov-7 v15: S. Doc. 111-8 Pt 1 (26-page repeated block)
                {
                    "prior_missing_part": {
                        "document_number": "S. Doc. 111-8",
                        "part_number": 1,
                        "period_start": "2009-04-01",
                        "period_end": "2009-09-30",
                    },
                    "retained_selection": {"path": str(v15_sel_path)},
                },
                # Post-Nov-7 v17: S. Doc. 111-12 Pt 1 (pp. 604-621 vs 622-639)
                {
                    "identity": {
                        "document_number": "S. Doc. 111-12",
                        "part_number": 1,
                        "period_start": "2009-10-01",
                        "period_end": "2010-03-31",
                        "physical_page_count": 1077,
                    },
                    "original": {"sha256": "67" * 32, "bytes": 32_859_633},
                    "registration": {"path": "/synthetic/missing-pdf-recovery-v17-20261114/reg.json"},
                },
                # Post-Nov-7 v18: S. Doc. 111-2 Pt 1 (pp. 21-26 vs 27-32 + 76 unresolved)
                {
                    "identity": {
                        "document_number": "S. Doc. 111-2",
                        "part_number": 1,
                        "period_start": "2008-10-01",
                        "period_end": "2009-03-31",
                        "physical_page_count": 1055,
                    },
                    "original": {"sha256": "60" * 32, "bytes": 56_680_715},
                    "registration": {"path": "/synthetic/missing-pdf-recovery-v18-20261116/reg1.json"},
                },
                # Post-Nov-7 v18: S. Doc. 112-2 Pt 2 (221,172,410 B > 128 MiB + stale heading)
                {
                    "identity": {
                        "document_number": "S. Doc. 112-2",
                        "part_number": 2,
                        "period_start": "2010-10-01",
                        "period_end": "2011-03-31",
                        "physical_page_count": 1065,
                    },
                    "original": {"sha256": "26" * 32, "bytes": 221_172_410},
                    "registration": {"path": "/synthetic/missing-pdf-recovery-v18-20261116/reg2.json"},
                },
                # Post-Nov-7 v19: S. Doc. 111-17 Pt 1 (A-6 contents discrepancy)
                {
                    "identity": {
                        "document_number": "S. Doc. 111-17",
                        "part_number": 1,
                        "period_start": "2010-04-01",
                        "period_end": "2010-09-30",
                        "physical_page_count": 1117,
                    },
                    "original": {"sha256": "c4" * 32, "bytes": 123_377_181},
                    "registration": {"path": "/synthetic/missing-pdf-recovery-v19-20261116/reg1.json"},
                },
            ],
        },
    )
    return successor_queue_path, closure_path, remaining_parts_path


def test_compress_and_expand_page_ranges_roundtrip_and_validation():
    pages = [1, 2, 3, 5, 6, 7, 8, 12]
    ranges = compress_page_ranges(pages)
    assert ranges == [[1, 3], [5, 8], [12, 12]]
    assert expand_page_ranges(ranges) == pages
    assert compress_page_ranges([]) == []
    assert expand_page_ranges([]) == []

    with pytest.raises(ValueError, match="distinct positive"):
        compress_page_ranges([1, 1, 2])
    with pytest.raises(ValueError, match="disjoint"):
        expand_page_ranges([[1, 5], [5, 8]])


@pytest.mark.parametrize(
    "source_id,expected",
    [
        ("house-2008-01-01-pdf-part-1", "tier1_house_2008_2009_scanned"),
        ("house-2009-04-01-pdf-part-3", "tier1_house_2008_2009_scanned"),
        ("house-2009-07-01-pdf-full", "tier2_house_2009q3_2015_tail"),
        ("house-2015-10-01-pdf-full", "tier2_house_2009q3_2015_tail"),
        ("house-2016-01-01-pdf-full", "tier3_pruned_house_2016_2026_csv_era"),
        ("house-2026-01-01-pdf-full", "tier3_pruned_house_2016_2026_csv_era"),
        ("senate-2008-04-01-pdf-part-1", "completed_senate_pre2011_in_nov7"),
        ("senate-2010-10-01-pdf-part-1", "completed_senate_pre2011_in_nov7"),
        ("senate-2011-04-01-pdf-full", "tier2_senate_2011_2025_tail"),
        ("senate-2025-10-01-pdf-full", "tier2_senate_2011_2025_tail"),
    ],
)
def test_classify_nov7_source_buckets(source_id, expected):
    assert classify_nov7_source(source_id) == expected


def test_build_pruned_successor_queue_reconciles_tiers_and_tags_all_anomalies(tmp_path):
    sq_path, closure_path, rp_path = _synthetic_queue_inputs(tmp_path)
    manifest = build_pruned_successor_queue(
        successor_queue_path=sq_path,
        closure_path=closure_path,
        remaining_parts_path=rp_path,
    )
    assert manifest["schema"] == PRUNED_QUEUE_SCHEMA
    assert manifest["policy"]["max_source_bytes"] == 256 * 1024**2
    assert manifest["policy"]["min_free_disk_bytes"] == 15 * 1024**3
    assert manifest["policy"]["use_native_text"] is False
    assert manifest["policy"]["blanket_deduplication_allowed"] is False

    rec = manifest["reconciliation"]
    expected_senate_v15_v19 = 1135 + 1077 + 1055 + 1065 + 1117
    assert rec["nov7_completed_pages"] == 6
    assert rec["nov7_unattempted_pages"] == 113
    assert rec["nov7_total_queue_pages"] == 119
    assert rec["tier1_house_2008_2009_pages"] == 7
    assert rec["tier1_senate_v15_v19_pages"] == expected_senate_v15_v19
    assert rec["tier1_total_pages"] == 7 + expected_senate_v15_v19
    assert rec["tier2_senate_2011_2025_pages"] == 4
    assert rec["tier2_house_2009q3_2015_pages"] == 2
    assert rec["tier2_total_pages"] == 6
    assert rec["tier3_pruned_house_2016_2026_pages"] == 100
    assert rec["gross_unattempted_pages"] == 113 + expected_senate_v15_v19

    # Verify Tier 3 permanently excluded and absent from Tier 1 / Tier 2.
    tier1_by_id = {src["source_id"]: src for src in manifest["tiers"]["tier1"]["sources"]}
    assert "house-2024-01-01-pdf-full" not in tier1_by_id
    assert "senate-2008-04-01-pdf-part-2" not in tier1_by_id  # Already 100% done before Nov 7 stop.
    assert [s["source_id"] for s in manifest["tiers"]["tier3_pruned"]["sources"]] == ["house-2024-01-01-pdf-full"]

    # Verify exact repeated-scan interval tags and stale-heading / A-6 notes.
    s111_8 = tier1_by_id["senate-2009-04-01-pdf-part-1"]
    assert s111_8["repeated_scan_intervals"][0]["repeated_page_count"] == 26
    assert s111_8["repeated_scan_intervals"][0]["block_a_physical_pages"] == [562, 587]
    assert s111_8["repeated_scan_intervals"][0]["block_b_physical_pages"] == [588, 613]

    s111_12 = tier1_by_id["senate-2009-10-01-pdf-part-1"]
    assert s111_12["repeated_scan_intervals"][0]["block_a_physical_pages"] == [604, 621]
    assert s111_12["repeated_scan_intervals"][0]["block_b_physical_pages"] == [622, 639]

    s111_2 = tier1_by_id["senate-2008-10-01-pdf-part-1"]
    assert s111_2["repeated_scan_intervals"][0]["block_a_physical_pages"] == [21, 26]
    assert s111_2["repeated_scan_intervals"][0]["block_b_physical_pages"] == [27, 32]
    assert s111_2["repeated_scan_intervals"][0]["unresolved_extra_positions"] == 76

    s112_2 = tier1_by_id["senate-2010-10-01-pdf-part-2"]
    assert any(a["kind"] == "stale_mail_heading_year" for a in s112_2["anomalies"])
    assert s112_2["original"]["bytes"] == 221_172_410

    s111_17 = tier1_by_id["senate-2010-04-01-pdf-part-1"]
    assert any(a["kind"] == "contents_a6_extent_discrepancy" for a in s111_17["anomalies"])

    # Verify House 2008Q4 non-contiguous remaining range skipped reused page 4.
    assert tier1_by_id["house-2008-10-01-pdf-part-1"]["unattempted_page_ranges"] == [[1, 3], [5, 8]]

    # Verify write + CLI roundtrip and SHA-256 receipt.
    out_file = tmp_path / "receipt" / "pruned_successor_queue.json"
    receipt = write_pruned_successor_queue(manifest, out_file)
    assert receipt["sha256"] == "sha256:" + _sha(out_file.read_bytes())
    assert receipt["bytes"] == out_file.stat().st_size

    cli_out = tmp_path / "cli" / "pruned.json"
    assert (
        main(
            [
                "--successor-queue",
                str(sq_path),
                "--closure",
                str(closure_path),
                "--remaining-parts",
                str(rp_path),
                "--output",
                str(cli_out),
            ]
        )
        == 0
    )
    assert cli_out.read_bytes() == out_file.read_bytes()


def test_pruned_queue_rejects_221mb_senate_under_legacy_128mib_cap_and_admits_under_256mib(tmp_path):
    sq_path, closure_path, rp_path = _synthetic_queue_inputs(tmp_path)
    with pytest.raises(ValueError, match="exceeds max_source_bytes"):
        build_pruned_successor_queue(
            successor_queue_path=sq_path,
            closure_path=closure_path,
            remaining_parts_path=rp_path,
            max_source_bytes=128 * 1024**2,
        )
    admitted = build_pruned_successor_queue(
        successor_queue_path=sq_path,
        closure_path=closure_path,
        remaining_parts_path=rp_path,
        max_source_bytes=OcrBudget.max_source_bytes,
    )
    assert admitted["policy"]["max_source_bytes"] == 256 * 1024**2


def test_pruned_queue_refuses_tampered_closure_unresolved_roots_and_invariant_breaks(tmp_path):
    sq_path, closure_path, rp_path = _synthetic_queue_inputs(tmp_path)
    manifest = build_pruned_successor_queue(
        successor_queue_path=sq_path,
        closure_path=closure_path,
        remaining_parts_path=rp_path,
    )

    bad_rec = deepcopy(manifest)
    bad_rec["reconciliation"]["tier1_total_pages"] += 1
    with pytest.raises(ValueError, match="Reconciliation mismatch"):
        verify_pruned_successor_queue(bad_rec)

    bad_native = deepcopy(manifest)
    bad_native["tiers"]["tier1"]["sources"][0]["use_native_text"] = True
    with pytest.raises(ValueError, match="use_native_text=False"):
        verify_pruned_successor_queue(bad_native)

    bad_dedup = deepcopy(manifest)
    bad_dedup["policy"]["blanket_deduplication_allowed"] = True
    with pytest.raises(ValueError, match="blanket deduplication"):
        verify_pruned_successor_queue(bad_dedup)

    # Unresolved roots in closure are refused before building queue.
    closure_data = json.loads(closure_path.read_text(encoding="utf-8"))
    closure_data["unresolved_roots"] = ["stuck-job-1"]
    bad_closure = _write_json(tmp_path / "bad-closure.json", closure_data)
    with pytest.raises(ValueError, match="unresolved roots"):
        build_pruned_successor_queue(
            successor_queue_path=sq_path,
            closure_path=bad_closure,
            remaining_parts_path=rp_path,
        )

    # Queue SHA-256 mismatch in closure is refused.
    closure_data["unresolved_roots"] = []
    closure_data["queue"]["sha256"] = "00" * 32
    bad_sha_closure = _write_json(tmp_path / "bad-sha-closure.json", closure_data)
    with pytest.raises(ValueError, match="SHA-256 does not match"):
        build_pruned_successor_queue(
            successor_queue_path=sq_path,
            closure_path=bad_sha_closure,
            remaining_parts_path=rp_path,
        )
