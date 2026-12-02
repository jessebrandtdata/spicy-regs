"""Unit, planted-error, fail-closed, and real-receipt tests for pre-2011 Senate canonical pagination."""

from __future__ import annotations

import copy
import dataclasses
import json
import os
from pathlib import Path
from typing import Any

import pytest

from spicy_regs.pipelines.congressional_disbursement_pages import pin
from spicy_regs.pipelines.senate_pre2011_pagination import (
    MAIL_STATUS_LITERAL_IN_PERIOD,
    MAIL_STATUS_NORMALIZED_ATTESTED,
    MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD,
    MAIL_STATUS_QUARANTINED_UNPARSEABLE,
    RECEIPT_SCHEMA,
    MailHeadingAnomalyAttestation,
    build_canonical_reading_pages_for_source,
    extract_mail_heading_attestations,
    extract_volume_anomaly_attestations,
    load_and_verify_volume_page_map,
    normalize_senate_mail_heading_quarter_end,
    verify_pagination_receipt,
)

_LOCAL_SCRATCH_DIR = Path(
    os.environ.get(
        "SPICYREGS_PAGINATION_SCRATCH_DIR",
        str(Path.home() / ".gemini/antigravity/brain/5a1b3bd1-e467-47ab-86e0-485c43a8c7b1/scratch/ss-4a8e-pagination"),
    )
)
_LOCAL_RECEIPT_PATH = _LOCAL_SCRATCH_DIR / "senate_12vol_pagination_and_anomalies.json"
_LOCAL_PAGE_MAPS_DIR = _LOCAL_SCRATCH_DIR / "page_maps"
_HAS_LOCAL_RECEIPT = _LOCAL_RECEIPT_PATH.is_file() and _LOCAL_PAGE_MAPS_DIR.is_dir()

_SHA_VOL_A = "sha256:" + "1" * 64
_SHA_VOL_B = "sha256:" + "2" * 64
_SHA_UNSEEN = "sha256:" + "f" * 64


def _row(
    *,
    source_id: str = "senate-2008-10-01-pdf-part-1",
    document_number: str = "S. Doc. 111-2",
    part_number: int = 1,
    physical_page: int,
    printed_label: str | None,
    section: str,
    page_role: str = "ledger_or_summary",
    canonical_for_extraction: bool = True,
    repeat_block_id: str | None = None,
    repeat_pass: int | None = None,
    label_evidence: str = "vision_and_embedded_exact",
    anomaly_flags: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "source_id": source_id,
        "document_number": document_number,
        "part_number": part_number,
        "physical_page": physical_page,
        "printed_label": printed_label,
        "printed_roman": None,
        "section": section,
        "page_role": page_role,
        "label_evidence": label_evidence,
        "vision_label": printed_label,
        "embedded_label": printed_label,
        "repeat_block_id": repeat_block_id,
        "repeat_pass": repeat_pass,
        "canonical_for_extraction": canonical_for_extraction,
        "anomaly_flags": list(anomaly_flags or []),
    }


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> Path:
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    return path


def _synthetic_volume_rows() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build a 15-page synthetic volume modeling non-contiguous repeats, singletons, and Pass-2 canonical rescans.

    Layout (15 physical pages):
      p. 1:  front_matter (front_cover_or_prelim)
      p. 2:  contents (contents)
      p. 3:  A-1 (canonical)
      p. 4:  B-467 Pass 1 (canonical, blk-b-left)
      p. 5:  B-468 singleton (canonical! skipped in Pass 2 like 111-2 Pt 1)
      p. 6:  B-469 singleton (canonical! skipped in Pass 2 like 111-2 Pt 1)
      p. 7:  B-470 Pass 1 (canonical, blk-b-right)
      p. 8:  B-467 Pass 2 (excluded duplicate, blk-b-left)
      p. 9:  B-470 Pass 2 (excluded duplicate, blk-b-right)
      p. 10: unprinted_blank_verso (section_divider_blank)
      p. 11: B-2-33 Pass 1 blurred (excluded duplicate, blk-b2-crisp)
      p. 12: B-2-33 Pass 2 crisp (canonical, blk-b2-crisp)
      p. 13: B-2-34 singleton present only in Pass 2 (canonical!)
      p. 14: D-1 (canonical)
      p. 15: back_matter (back_blank_or_cover)
    """
    rows = [
        _row(
            physical_page=1,
            printed_label=None,
            section="front_matter",
            page_role="front_cover_or_prelim",
            canonical_for_extraction=False,
            label_evidence="front_matter_unlabeled",
        ),
        _row(
            physical_page=2,
            printed_label=None,
            section="contents",
            page_role="contents",
            canonical_for_extraction=False,
            label_evidence="front_matter_unlabeled",
        ),
        _row(physical_page=3, printed_label="A-1", section="A"),
        _row(
            physical_page=4,
            printed_label="B-467",
            section="B",
            repeat_block_id="blk-b-left",
            repeat_pass=1,
            canonical_for_extraction=True,
            anomaly_flags=["repeated_scan_canonical_pass_1"],
        ),
        _row(
            physical_page=5,
            printed_label="B-468",
            section="B",
            canonical_for_extraction=True,
            anomaly_flags=["unique_leaf_B468_B469_skipped_in_pass_2_rescan"],
        ),
        _row(
            physical_page=6,
            printed_label="B-469",
            section="B",
            canonical_for_extraction=True,
            anomaly_flags=["unique_leaf_B468_B469_skipped_in_pass_2_rescan"],
        ),
        _row(
            physical_page=7,
            printed_label="B-470",
            section="B",
            repeat_block_id="blk-b-right",
            repeat_pass=1,
            canonical_for_extraction=True,
            anomaly_flags=["repeated_scan_canonical_pass_1"],
        ),
        _row(
            physical_page=8,
            printed_label="B-467",
            section="B",
            repeat_block_id="blk-b-left",
            repeat_pass=2,
            canonical_for_extraction=False,
            anomaly_flags=["repeated_scan_duplicate_pass_2"],
        ),
        _row(
            physical_page=9,
            printed_label="B-470",
            section="B",
            repeat_block_id="blk-b-right",
            repeat_pass=2,
            canonical_for_extraction=False,
            anomaly_flags=["repeated_scan_duplicate_pass_2"],
        ),
        _row(
            physical_page=10,
            printed_label=None,
            section="section_divider_blank",
            page_role="unprinted_blank_verso",
            canonical_for_extraction=False,
            label_evidence="blank_or_divider",
        ),
        _row(
            physical_page=11,
            printed_label="B-2-33",
            section="B-2",
            repeat_block_id="blk-b2-crisp",
            repeat_pass=1,
            canonical_for_extraction=False,
            anomaly_flags=["repeated_scan_duplicate_pass_1", "superseded_by_crisp_pass_2_rescan"],
        ),
        _row(
            physical_page=12,
            printed_label="B-2-33",
            section="B-2",
            repeat_block_id="blk-b2-crisp",
            repeat_pass=2,
            canonical_for_extraction=True,
            anomaly_flags=["repeated_scan_canonical_pass_2"],
        ),
        _row(
            physical_page=13,
            printed_label="B-2-34",
            section="B-2",
            canonical_for_extraction=True,
            anomaly_flags=["unique_page_B2_34_present_only_in_pass_2_rescan"],
        ),
        _row(physical_page=14, printed_label="D-1", section="D"),
        _row(
            physical_page=15,
            printed_label=None,
            section="back_matter",
            page_role="back_blank_or_cover",
            canonical_for_extraction=False,
            label_evidence="blank_or_unlabeled",
        ),
    ]
    repeat_blocks = [
        {
            "repeat_block_id": "blk-b-left",
            "source_id": "senate-2008-10-01-pdf-part-1",
            "printed_start": "B-467",
            "printed_end": "B-467",
            "extra_physical_positions": 1,
            "pass1_physical": [4, 4],
            "pass2_physical": [8, 8],
            "canonical_pass": 1,
        },
        {
            "repeat_block_id": "blk-b-right",
            "source_id": "senate-2008-10-01-pdf-part-1",
            "printed_start": "B-470",
            "printed_end": "B-470",
            "extra_physical_positions": 1,
            "pass1_physical": [7, 7],
            "pass2_physical": [9, 9],
            "canonical_pass": 1,
        },
        {
            "repeat_block_id": "blk-b2-crisp",
            "source_id": "senate-2008-10-01-pdf-part-1",
            "printed_start": "B-2-33",
            "printed_end": "B-2-33",
            "extra_physical_positions": 1,
            "pass1_physical": [11, 11],
            "pass2_physical": [12, 12],
            "canonical_pass": 2,
        },
    ]
    return rows, repeat_blocks


def _source_dict(
    *,
    source_id: str = "senate-2008-10-01-pdf-part-1",
    source_sha256: str = _SHA_VOL_A,
    physical_page_count: int = 15,
    source_byte_size: int = 4096,
    period_start: str = "2008-10-01",
    period_end: str = "2009-03-31",
) -> dict[str, Any]:
    return {
        "id": source_id,
        "chamber": "senate",
        "format": "pdf",
        "kind": "part",
        "url": "https://books.google.com/books/download/example.pdf?id=test&output=pdf",
        "source_sha256": source_sha256,
        "source_byte_size": source_byte_size,
        "physical_page_count": physical_page_count,
        "period_start": period_start,
        "period_end": period_end,
    }


class TestVolumePageMapLoadingAndSelection:
    def test_clean_load_canonical_selection_and_section_filters(self, tmp_path: Path) -> None:
        rows, repeat_blocks = _synthetic_volume_rows()
        jsonl_path = _write_jsonl(tmp_path / "vol.jsonl", rows)
        pm_pin = pin(jsonl_path)

        page_map = load_and_verify_volume_page_map(
            jsonl_path,
            source_id="senate-2008-10-01-pdf-part-1",
            source_sha256=_SHA_VOL_A.removeprefix("sha256:"),  # raw 64-hex normalized cleanly
            physical_page_count=15,
            source_byte_size=4096,
            period_start="2008-10-01",
            period_end="2009-03-31",
            expected_canonical_pages=8,
            expected_duplicate_rescan_pages=3,
            expected_repeat_block_ids=["blk-b-left", "blk-b-right", "blk-b2-crisp"],
            repeat_blocks=repeat_blocks,
            expected_page_map_pin=pm_pin,
        )

        assert page_map.source_sha256 == _SHA_VOL_A
        assert page_map.canonical_reading_pages == [3, 4, 5, 6, 7, 12, 13, 14]
        assert page_map.non_financial_pages == [1, 2, 10, 15]
        assert [rec["physical_page"] for rec in page_map.excluded_rescan_pages] == [8, 9, 11]
        assert page_map.excluded_rescan_pages[0]["canonical_physical_page"] == 4
        assert page_map.excluded_rescan_pages[1]["canonical_physical_page"] == 7
        assert page_map.excluded_rescan_pages[2]["canonical_physical_page"] == 12
        assert page_map.section_counts == {"A": 1, "B": 4, "B-2": 2, "D": 1}

        source = _source_dict()
        all_pages, all_audit = build_canonical_reading_pages_for_source(source, page_map)
        assert all_pages == [3, 4, 5, 6, 7, 12, 13, 14]
        assert all_audit.physical_pages == 15
        assert all_audit.canonical_pages == 8
        assert all_audit.excluded_duplicate_rescan_pages == 3
        assert all_audit.excluded_non_financial_pages == 4
        assert all_audit.excluded_other_section_pages == 0
        assert all_audit.page_map_pin == pm_pin

        # Audit record is deeply immutable and cleanly JSON-serializable.
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(all_audit, "canonical_pages", 0)
        pin_view: Any = all_audit.page_map_pin
        with pytest.raises(TypeError):
            pin_view["sha256"] = "tampered"
        roundtrip = json.loads(json.dumps(all_audit.to_dict()))
        assert roundtrip["canonical_pages"] == 8
        assert roundtrip["excluded_rescan_page_numbers"] == [8, 9, 11]

        # Section-filtered selection preserves full physical page conservation.
        sec_a_pages, sec_a_audit = build_canonical_reading_pages_for_source(source, page_map, sections={"A"})
        assert sec_a_pages == [3]
        assert sec_a_audit.canonical_pages == 1
        assert sec_a_audit.excluded_other_section_pages == 7
        assert sec_a_audit.physical_pages == 15

        body_pages, body_audit = build_canonical_reading_pages_for_source(
            source, page_map, sections={"B", "B-2", "C", "D"}
        )
        assert body_pages == [4, 5, 6, 7, 12, 13, 14]
        assert body_audit.selected_sections == ("B", "B-2", "D")
        assert body_audit.canonical_pages == 7
        assert body_audit.excluded_other_section_pages == 1

        # Requesting a valid financial section absent from this volume returns [] with exact audit.
        sec_c_pages, sec_c_audit = build_canonical_reading_pages_for_source(source, page_map, sections={"C"})
        assert sec_c_pages == []
        assert sec_c_audit.canonical_pages == 0
        assert sec_c_audit.excluded_other_section_pages == 8

        # Also accepts normalization_qualification.physical_pages when top-level physical_page_count is omitted.
        alt_source = _source_dict()
        del alt_source["physical_page_count"]
        alt_source["normalization_qualification"] = {"physical_pages": 15}
        alt_pages, _ = build_canonical_reading_pages_for_source(alt_source, page_map)
        assert alt_pages == all_pages

    def test_rejects_mismatched_source_identity(self, tmp_path: Path) -> None:
        rows, repeat_blocks = _synthetic_volume_rows()
        jsonl_path = _write_jsonl(tmp_path / "vol.jsonl", rows)
        page_map = load_and_verify_volume_page_map(
            jsonl_path,
            source_id="senate-2008-10-01-pdf-part-1",
            source_sha256=_SHA_VOL_A,
            physical_page_count=15,
            source_byte_size=4096,
            period_start="2008-10-01",
            period_end="2009-03-31",
            repeat_blocks=repeat_blocks,
        )

        # Mismatched source_sha256
        with pytest.raises(ValueError, match="mismatched source_sha256"):
            build_canonical_reading_pages_for_source(_source_dict(source_sha256=_SHA_UNSEEN), page_map)

        # Mismatched physical_page_count
        with pytest.raises(ValueError, match="mismatched physical_page_count"):
            build_canonical_reading_pages_for_source(_source_dict(physical_page_count=16), page_map)

        # Mismatched source_byte_size
        with pytest.raises(ValueError, match="mismatched source_byte_size"):
            build_canonical_reading_pages_for_source(_source_dict(source_byte_size=9999), page_map)

        # Mismatched source_id
        with pytest.raises(ValueError, match="source_id"):
            build_canonical_reading_pages_for_source(_source_dict(source_id="senate-2008-10-01-pdf-part-2"), page_map)

        # Unknown section filter
        with pytest.raises(ValueError, match="Unknown or non-financial section"):
            build_canonical_reading_pages_for_source(_source_dict(), page_map, sections={"front_matter"})

        # Missing physical_page_count
        missing_phys = _source_dict()
        del missing_phys["physical_page_count"]
        with pytest.raises(ValueError, match="physical_page_count"):
            build_canonical_reading_pages_for_source(missing_phys, page_map)

    def test_planted_error_rejects_dropping_singleton_b468_or_b2_34(self, tmp_path: Path) -> None:
        # Case 1: Try to drop singleton B-468 (p. 5) by marking canonical_for_extraction=False with a repeat_block_id.
        rows, _ = _synthetic_volume_rows()
        rows[4]["canonical_for_extraction"] = False
        rows[4]["repeat_block_id"] = "blk-b-left"
        rows[4]["repeat_pass"] = 2
        bad_b468 = _write_jsonl(tmp_path / "drop_b468.jsonl", rows)
        with pytest.raises(ValueError, match="Orphaned non-canonical financial page.*B-468"):
            load_and_verify_volume_page_map(
                bad_b468,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Case 2: Try to drop singleton B-2-34 (p. 13) by marking canonical_for_extraction=False without repeat_block_id.
        rows2, _ = _synthetic_volume_rows()
        rows2[12]["canonical_for_extraction"] = False
        bad_b2_34_no_rb = _write_jsonl(tmp_path / "drop_b2_34_no_rb.jsonl", rows2)
        with pytest.raises(ValueError, match="lacks a repeat_block_id"):
            load_and_verify_volume_page_map(
                bad_b2_34_no_rb,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Case 3: Try to drop singleton B-2-34 with a fabricated repeat_block_id (still no canonical twin!).
        rows3, _ = _synthetic_volume_rows()
        rows3[12]["canonical_for_extraction"] = False
        rows3[12]["repeat_block_id"] = "blk-b2-crisp"
        rows3[12]["repeat_pass"] = 1
        bad_b2_34_orphan = _write_jsonl(tmp_path / "drop_b2_34_orphan.jsonl", rows3)
        with pytest.raises(ValueError, match="Orphaned non-canonical financial page.*B-2-34"):
            load_and_verify_volume_page_map(
                bad_b2_34_orphan,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

    def test_rejects_duplicate_canonical_label_gaps_and_tampered_pins(self, tmp_path: Path) -> None:
        # Duplicate canonical (section, printed_label): both Pass 1 and Pass 2 of B-467 marked canonical.
        rows, _ = _synthetic_volume_rows()
        rows[7]["canonical_for_extraction"] = True
        dup_canon = _write_jsonl(tmp_path / "dup_canon.jsonl", rows)
        with pytest.raises(ValueError, match="Duplicate canonical.*B-467"):
            load_and_verify_volume_page_map(
                dup_canon,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Physical page gap (missing page 6)
        rows_gap, _ = _synthetic_volume_rows()
        del rows_gap[5]
        gap_path = _write_jsonl(tmp_path / "gap.jsonl", rows_gap)
        with pytest.raises(ValueError, match="does not cover exact physical pages 1..15"):
            load_and_verify_volume_page_map(
                gap_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Duplicate physical_page number (page 5 appears twice)
        rows_dup_phys, _ = _synthetic_volume_rows()
        rows_dup_phys[5]["physical_page"] = 5
        dup_phys_path = _write_jsonl(tmp_path / "dup_phys.jsonl", rows_dup_phys)
        with pytest.raises(ValueError, match="duplicate physical_page numbers"):
            load_and_verify_volume_page_map(
                dup_phys_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Mismatched physical_page_count (expecting 14 on a 15-page file)
        rows_ok, _ = _synthetic_volume_rows()
        ok_path = _write_jsonl(tmp_path / "ok.jsonl", rows_ok)
        with pytest.raises(ValueError, match="exceeds physical_page_count"):
            load_and_verify_volume_page_map(
                ok_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=14,
            )

        # Tampered page map bytes rejected when expected_page_map_pin is verified
        orig_pin = pin(ok_path)
        ok_path.write_text(ok_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
        with pytest.raises(ValueError, match="Retained PDF reading input or output changed"):
            load_and_verify_volume_page_map(
                ok_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
                expected_page_map_pin=orig_pin,
            )

    def test_rejects_non_financial_canonical_and_repeat_block_conflicts(self, tmp_path: Path) -> None:
        # Non-financial page claiming canonical_for_extraction=True
        rows, _ = _synthetic_volume_rows()
        rows[0]["canonical_for_extraction"] = True
        bad_nf = _write_jsonl(tmp_path / "bad_nf.jsonl", rows)
        with pytest.raises(ValueError, match="non-financial role.*canonical_for_extraction=True"):
            load_and_verify_volume_page_map(
                bad_nf,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Repeat block declaring wrong canonical_pass
        rows_ok, repeat_blocks = _synthetic_volume_rows()
        ok_path = _write_jsonl(tmp_path / "ok_rb.jsonl", rows_ok)
        bad_blocks = copy.deepcopy(repeat_blocks)
        bad_blocks[2]["canonical_pass"] = 1  # page map selects Pass 2!
        with pytest.raises(ValueError, match="canonical_for_extraction"):
            load_and_verify_volume_page_map(
                ok_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
                repeat_blocks=bad_blocks,
            )

        # Canonical page declaring repeat_block_id without any paired excluded duplicate twin
        rows_lone_rb, _ = _synthetic_volume_rows()
        rows_lone_rb[4]["repeat_block_id"] = "blk-phantom"
        rows_lone_rb[4]["repeat_pass"] = 1
        lone_rb_path = _write_jsonl(tmp_path / "lone_rb.jsonl", rows_lone_rb)
        with pytest.raises(ValueError, match="without any paired non-canonical duplicate twin"):
            load_and_verify_volume_page_map(
                lone_rb_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )

        # Excluded twin sharing the same repeat_pass as its canonical twin
        rows_same_pass, _ = _synthetic_volume_rows()
        rows_same_pass[7]["repeat_pass"] = 1
        same_pass_path = _write_jsonl(tmp_path / "same_pass.jsonl", rows_same_pass)
        with pytest.raises(ValueError, match="shares repeat_pass"):
            load_and_verify_volume_page_map(
                same_pass_path,
                source_id="senate-2008-10-01-pdf-part-1",
                source_sha256=_SHA_VOL_A,
                physical_page_count=15,
            )


class TestSectionDMailHeadingNormalizer:
    def test_in_period_literals_pass_preserving_verbatim_text(self) -> None:
        for literal, start, end, expected_iso in [
            ("06/30/08", "2008-04-01", "2008-09-30", "2008-06-30"),
            ("12/31/2008", "2008-10-01", "2009-03-31", "2008-12-31"),
            ("03/31/10", "2009-10-01", "2010-03-31", "2010-03-31"),
            (" 12/31/2010 ", "2010-10-01", "2011-03-31", "2010-12-31"),
            ("2010-09-30", "2010-04-01", "2010-09-30", "2010-09-30"),
            ("December 31, 2008", "2008-10-01", "2009-03-31", "2008-12-31"),
        ]:
            result = normalize_senate_mail_heading_quarter_end(
                _SHA_VOL_A,
                1047,
                "D-6",
                literal,
                start,
                end,
            )
            assert result.status == MAIL_STATUS_LITERAL_IN_PERIOD
            assert result.literal_heading_date == literal  # preserved verbatim!
            assert result.normalized_quarter_end == expected_iso
            assert not result.is_quarantined
            assert result.anomaly_id is None
            assert result.evidence_pin is None

    def test_attested_111_12_and_112_2_typos_normalize_preserving_verbatim_literal(self, tmp_path: Path) -> None:
        ev1 = tmp_path / "p1042_D-1_hdr.png"
        ev1.write_bytes(b"fake-png-111-12-d1")
        ev2 = tmp_path / "p1053_D-6_rotCW.png"
        ev2.write_bytes(b"fake-png-112-2-d6")

        att_111_12 = MailHeadingAnomalyAttestation(
            anomaly_id="111-12-pt2-NEW-future-mail-heading-year-12-31-10",
            source_id="senate-2009-10-01-pdf-part-2",
            source_sha256=_SHA_VOL_A,
            physical_page=1042,
            printed_label="D-1",
            expected_literal_date="12/31/10",
            normalized_quarter_end="2009-12-31",
            evidence_pin=pin(ev1),
        )
        att_112_2 = MailHeadingAnomalyAttestation(
            anomaly_id="112-2-pt2-stale-mail-heading-year-03-31-2010",
            source_id="senate-2010-10-01-pdf-part-2",
            source_sha256=_SHA_VOL_B,
            physical_page=1053,
            printed_label="D-6",
            expected_literal_date="03/31/2010",
            normalized_quarter_end="2011-03-31",
            evidence_pin=pin(ev2),
        )
        attested = (att_111_12, att_112_2)

        r1 = normalize_senate_mail_heading_quarter_end(
            _SHA_VOL_A,
            1042,
            "D-1",
            "12/31/10",
            "2009-10-01",
            "2010-03-31",
            attested_anomalies=attested,
            verify_evidence_pin=True,
        )
        assert r1.status == MAIL_STATUS_NORMALIZED_ATTESTED
        assert r1.literal_heading_date == "12/31/10"
        assert r1.parsed_literal_date == "2010-12-31"
        assert r1.normalized_quarter_end == "2009-12-31"
        assert r1.anomaly_id == "111-12-pt2-NEW-future-mail-heading-year-12-31-10"
        assert r1.evidence_pin == pin(ev1)
        assert not r1.is_quarantined

        r2 = normalize_senate_mail_heading_quarter_end(
            _SHA_VOL_B,
            1053,
            "D-6",
            "03/31/2010",
            "2010-10-01",
            "2011-03-31",
            attested_anomalies=attested,
            verify_evidence_pin=True,
        )
        assert r2.status == MAIL_STATUS_NORMALIZED_ATTESTED
        assert r2.literal_heading_date == "03/31/2010"
        assert r2.parsed_literal_date == "2010-03-31"
        assert r2.normalized_quarter_end == "2011-03-31"
        assert r2.anomaly_id == "112-2-pt2-stale-mail-heading-year-03-31-2010"
        assert r2.evidence_pin == pin(ev2)

        # Tampering with pinned evidence file on disk fails closed when verify_evidence_pin=True.
        ev1.write_bytes(b"tampered")
        with pytest.raises(ValueError, match="Retained PDF reading input or output changed"):
            normalize_senate_mail_heading_quarter_end(
                _SHA_VOL_A,
                1042,
                "D-1",
                "12/31/10",
                "2009-10-01",
                "2010-03-31",
                attested_anomalies=attested,
                verify_evidence_pin=True,
            )

    def test_unattested_unseen_sha_and_mismatched_literal_fail_closed(self, tmp_path: Path) -> None:
        ev = tmp_path / "p1042.png"
        ev.write_bytes(b"png")
        att = MailHeadingAnomalyAttestation(
            anomaly_id="111-12-pt2-NEW-future-mail-heading-year-12-31-10",
            source_sha256=_SHA_VOL_A,
            physical_page=1042,
            printed_label="D-1",
            expected_literal_date="12/31/10",
            normalized_quarter_end="2009-12-31",
            evidence_pin=pin(ev),
        )

        # 1. Unseen SHA-256 with same physical page, printed label, and literal date -> QUARANTINED!
        r_unseen = normalize_senate_mail_heading_quarter_end(
            _SHA_UNSEEN,
            1042,
            "D-1",
            "12/31/10",
            "2009-10-01",
            "2010-03-31",
            attested_anomalies=(att,),
        )
        assert r_unseen.status == MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD
        assert r_unseen.normalized_quarter_end is None
        assert r_unseen.literal_heading_date == "12/31/10"
        assert r_unseen.is_quarantined

        # 2. Mismatched literal on an attested page -> QUARANTINED!
        r_wrong_literal = normalize_senate_mail_heading_quarter_end(
            _SHA_VOL_A,
            1042,
            "D-1",
            "12/31/11",
            "2009-10-01",
            "2010-03-31",
            attested_anomalies=(att,),
        )
        assert r_wrong_literal.status == MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD
        assert r_wrong_literal.normalized_quarter_end is None
        assert r_wrong_literal.literal_heading_date == "12/31/11"
        assert "expected_literal_date" in r_wrong_literal.reason

        # 3. Wrong physical page on the same SHA-256 -> QUARANTINED!
        r_wrong_page = normalize_senate_mail_heading_quarter_end(
            _SHA_VOL_A,
            1043,
            "D-1",
            "12/31/10",
            "2009-10-01",
            "2010-03-31",
            attested_anomalies=(att,),
        )
        assert r_wrong_page.status == MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD
        assert r_wrong_page.normalized_quarter_end is None

        # 4. Attested normalized_quarter_end outside caller's report period -> QUARANTINED!
        r_out_of_target = normalize_senate_mail_heading_quarter_end(
            _SHA_VOL_A,
            1042,
            "D-1",
            "12/31/10",
            "2010-04-01",
            "2010-09-30",
            attested_anomalies=(att,),
        )
        assert r_out_of_target.status == MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD
        assert r_out_of_target.normalized_quarter_end is None

        # 5. Unparseable calendar date -> QUARANTINED!
        r_bad_date = normalize_senate_mail_heading_quarter_end(
            _SHA_VOL_A,
            1042,
            "D-1",
            "02/30/2010",
            "2009-10-01",
            "2010-03-31",
            attested_anomalies=(att,),
        )
        assert r_bad_date.status == MAIL_STATUS_QUARANTINED_UNPARSEABLE
        assert r_bad_date.normalized_quarter_end is None
        assert r_bad_date.parsed_literal_date is None


class TestSyntheticReceiptAndStructuralAnomalies:
    def test_synthetic_receipt_verification_and_anomaly_extraction(self, tmp_path: Path) -> None:
        rows, repeat_blocks = _synthetic_volume_rows()
        pm_dir = tmp_path / "page_maps"
        pm_dir.mkdir()
        pm_path = _write_jsonl(pm_dir / "senate-2008-10-01-pdf-part-1.jsonl", rows)

        ev_d1 = tmp_path / "p0014_D-1_hdr.png"
        ev_d1.write_bytes(b"png-bytes-d1")

        receipt_payload: dict[str, Any] = {
            "schema": RECEIPT_SCHEMA,
            "original_bytes_modified": False,
            "blanket_deduplication_performed": False,
            "corpus_totals": {
                "volumes_mapped": 1,
                "total_physical_pages": 15,
                "total_unique_canonical_financial_pages": 8,
                "total_duplicate_rescan_pages": 3,
                "volumes_with_repeated_scan_blocks": 1,
                "volumes_100pct_continuous_zero_repeats": 0,
                "total_repeated_scan_intervals": 3,
                "unexplained_positions_remaining": 0,
                "missing_printed_pages_remaining": 0,
            },
            "volumes": [
                {
                    "source_id": "senate-2008-10-01-pdf-part-1",
                    "document_number": "S. Doc. 111-2",
                    "part_number": 1,
                    "period": "2008-10-01/2009-03-31",
                    "original_sha256": _SHA_VOL_A.removeprefix("sha256:"),
                    "original_bytes": 4096,
                    "physical_pages": 15,
                    "unprinted_blank_dividers": [10],
                    "toc_section_a_advertised": "A-1 - A-2",
                    "sections": {
                        "A": {
                            "printed_range": "A-1..A-1",
                            "nominal_printed_pages": 1,
                            "physical_pages_assigned": 1,
                            "physical_span_inclusive": [3, 3],
                            "excess_physical_positions": 0,
                        },
                        "B": {
                            "printed_range": "B-467..B-470",
                            "nominal_printed_pages": 4,
                            "physical_pages_assigned": 6,
                            "physical_span_inclusive": [4, 9],
                            "excess_physical_positions": 2,
                        },
                        "B-2": {
                            "printed_range": "B-2-33..B-2-34",
                            "nominal_printed_pages": 2,
                            "physical_pages_assigned": 3,
                            "physical_span_inclusive": [11, 13],
                            "excess_physical_positions": 1,
                        },
                        "D": {
                            "printed_range": "D-1..D-1",
                            "nominal_printed_pages": 1,
                            "physical_pages_assigned": 1,
                            "physical_span_inclusive": [14, 14],
                            "excess_physical_positions": 0,
                        },
                    },
                    "nominal_unique_financial_pages": 8,
                    "duplicate_rescan_pages": 3,
                    "repeat_block_ids": ["blk-b-left", "blk-b-right", "blk-b2-crisp"],
                    "page_map_jsonl": str(pm_path),
                }
            ],
            "repeated_scan_blocks": repeat_blocks,
            "section_d_official_mail_heading_audit_60_pages": [
                {
                    "source_id": "senate-2008-10-01-pdf-part-1",
                    "document_number": "S. Doc. 111-2",
                    "report_period": "2008-10-01/2009-03-31",
                    "physical_pages": [14, 14],
                    "q1_pages": {
                        "printed_labels": "D-1",
                        "physical": [14, 14],
                        "printed_quarter_ending": "12/31/09",
                        "expected_quarter_ending": "12/31/08",
                        "printed_fy": "FY 2009",
                        "status": "PUBLISHER_FUTURE_YEAR_ERROR",
                        "evidence_pngs": [str(ev_d1)],
                        "handling_rule": "Preserve literal '12/31/09'; normalize to 2008-12-31.",
                    },
                    "q2_pages": {
                        "printed_labels": "D-1",
                        "physical": [14, 14],
                        "printed_quarter_ending": "03/31/09",
                        "expected_quarter_ending": "03/31/09",
                        "printed_fy": "FY 2009",
                        "status": "ok",
                    },
                }
            ],
            "publisher_and_structural_anomalies": [
                {
                    "id": "111-2-pt1-cover-vs-title-designation-misprint",
                    "document_number": "S. Doc. 111-2",
                    "part_number": 1,
                    "source_id": "senate-2008-10-01-pdf-part-1",
                    "status": "confirmed_preserved_literally",
                    "summary": (
                        "Cover prints 'Senate Document 111-2' while title page (p. 4) prints 'SENATE REPORT 111-2'."
                    ),
                },
                {
                    "id": "111-2-pt1-mail-heading-year-12-31-09",
                    "document_number": "S. Doc. 111-2",
                    "part_number": 1,
                    "source_id": "senate-2008-10-01-pdf-part-1",
                    "status": "verified",
                    "summary": "D-1 prints '12/31/09' instead of '12/31/08'.",
                },
            ],
        }
        receipt_file = tmp_path / "receipt.json"
        receipt_file.write_text(json.dumps(receipt_payload), encoding="utf-8")

        verified = verify_pagination_receipt(receipt_file, verify_evidence_files=True)
        assert verified.volume_count == 1
        assert verified.total_physical_pages == 15
        assert verified.total_canonical_financial_pages == 8
        assert verified.total_duplicate_rescan_pages == 3
        assert verified.total_non_financial_pages == 4
        assert len(verified.mail_heading_attestations) == 1
        assert verified.mail_heading_attestations[0].normalized_quarter_end == "2008-12-31"
        assert verified.mail_heading_attestations[0].evidence_pin == pin(ev_d1)

        anomalies = extract_volume_anomaly_attestations(receipt_file, source_sha256=_SHA_VOL_A)
        by_id = {item.anomaly_id: item for item in anomalies}
        assert by_id["111-2-pt1-cover-vs-title-designation-misprint"].category == "title_designation_misprint"
        assert by_id["111-2-pt1-cover-vs-title-designation-misprint"].affected_physical_pages == (4,)
        assert (
            by_id["111-2-pt1-cover-vs-title-designation-misprint"].details["literal_title_page_designation"]
            == "SENATE REPORT 111-2"
        )
        assert len(by_id["111-2-pt1-mail-heading-year-12-31-09"].mail_heading_attestations) == 1

        # Reject receipt if corpus_totals disagrees with verified counts.
        bad_totals = copy.deepcopy(receipt_payload)
        bad_totals["corpus_totals"]["total_duplicate_rescan_pages"] = 999
        bad_receipt = tmp_path / "bad_receipt.json"
        bad_receipt.write_text(json.dumps(bad_totals), encoding="utf-8")
        with pytest.raises(ValueError, match="corpus_totals"):
            verify_pagination_receipt(bad_receipt)

        # Reject receipt if original_bytes_modified is not False.
        bad_mod = copy.deepcopy(receipt_payload)
        bad_mod["original_bytes_modified"] = True
        bad_mod_file = tmp_path / "bad_mod.json"
        bad_mod_file.write_text(json.dumps(bad_mod), encoding="utf-8")
        with pytest.raises(ValueError, match="original_bytes_modified=false"):
            verify_pagination_receipt(bad_mod_file)

    def test_compound_source_id_expansion_and_unknown_source_rejection(self) -> None:
        receipt_dict: dict[str, Any] = {
            "schema": RECEIPT_SCHEMA,
            "volumes": [
                {
                    "source_id": "senate-2010-04-01-pdf-part-1",
                    "document_number": "S. Doc. 111-17",
                    "part_number": 1,
                    "original_sha256": _SHA_VOL_A,
                    "physical_pages": 1117,
                    "unprinted_blank_dividers": [19],
                    "toc_section_a_advertised": "A-1 - A-6",
                    "sections": {
                        "A": {
                            "printed_range": "A-1..A-5",
                            "nominal_printed_pages": 5,
                            "physical_pages_assigned": 5,
                            "physical_span_inclusive": [14, 18],
                            "excess_physical_positions": 0,
                        }
                    },
                },
                {
                    "source_id": "senate-2010-04-01-pdf-part-2",
                    "document_number": "S. Doc. 111-17",
                    "part_number": 2,
                    "original_sha256": _SHA_VOL_B,
                    "physical_pages": 1085,
                    "unprinted_blank_dividers": [19, 1067],
                    "toc_section_a_advertised": "A-1 - A-6",
                    "sections": {
                        "A": {
                            "printed_range": "A-1..A-5",
                            "nominal_printed_pages": 5,
                            "physical_pages_assigned": 5,
                            "physical_span_inclusive": [14, 18],
                            "excess_physical_positions": 0,
                        }
                    },
                },
            ],
            "publisher_and_structural_anomalies": [
                {
                    "id": "111-17-pt1-pt2-A6-contents-discrepancy",
                    "document_number": "S. Doc. 111-17",
                    "part_number": "1 & 2",
                    "source_id": "senate-2010-04-01-pdf-part-1 & part-2",
                    "status": "confirmed",
                    "summary": "Contents advertises A-1 - A-6 while actual Section A is A-1..A-5 + blank verso p. 19.",
                }
            ],
        }
        anomalies = extract_volume_anomaly_attestations(receipt_dict)
        assert len(anomalies) == 2
        assert {item.source_id for item in anomalies} == {
            "senate-2010-04-01-pdf-part-1",
            "senate-2010-04-01-pdf-part-2",
        }
        assert all(item.category == "toc_section_discrepancy" for item in anomalies)
        assert all(item.affected_physical_pages == (19,) for item in anomalies)

        # Unknown volume source_id in anomaly fails closed.
        bad_receipt = copy.deepcopy(receipt_dict)
        bad_receipt["publisher_and_structural_anomalies"][0]["source_id"] = "senate-2099-01-01-pdf-part-9"
        with pytest.raises(ValueError, match="unknown volume source_id"):
            extract_volume_anomaly_attestations(bad_receipt)


@pytest.mark.skipif(
    not _HAS_LOCAL_RECEIPT,
    reason="Local ss-4a8e 12-volume pagination receipt & page_maps scratch artifacts are not present in CI",
)
class TestReal12VolumePaginationReceipt:
    def test_verify_real_12vol_receipt_totals_and_critical_invariants(self) -> None:
        verified = verify_pagination_receipt(_LOCAL_RECEIPT_PATH, verify_evidence_files=True)

        assert verified.volume_count == 12
        assert verified.total_physical_pages == 12_857
        assert verified.total_canonical_financial_pages == 12_482
        assert verified.total_duplicate_rescan_pages == 156
        assert verified.total_non_financial_pages == 219
        assert verified.total_repeated_scan_intervals == 12

        # S. Doc. 111-2 Pt 1: keeps singleton B-468 (p. 511) & B-469 (p. 512) and excludes all 82 Pass-2 rescans.
        vol_111_2_pt1 = verified.volumes["senate-2008-10-01-pdf-part-1"]
        canon_111_2 = set(vol_111_2_pt1.canonical_reading_pages)
        assert 511 in canon_111_2
        assert 512 in canon_111_2
        assert vol_111_2_pt1.entry_for_physical_page(511).printed_label == "B-468"
        assert vol_111_2_pt1.entry_for_physical_page(512).printed_label == "B-469"
        assert len(vol_111_2_pt1.excluded_rescan_pages) == 82
        assert all(rec["repeat_pass"] == 2 for rec in vol_111_2_pt1.excluded_rescan_pages)
        assert len(vol_111_2_pt1.canonical_reading_pages) == 958

        # Build selection reading pages + audit for 111-2 Pt 1.
        src_111_2_pt1 = {
            "id": vol_111_2_pt1.source_id,
            "chamber": "senate",
            "format": "pdf",
            "kind": "part",
            "source_sha256": vol_111_2_pt1.source_sha256,
            "source_byte_size": vol_111_2_pt1.source_byte_size,
            "physical_page_count": vol_111_2_pt1.physical_page_count,
            "period_start": vol_111_2_pt1.period_start,
            "period_end": vol_111_2_pt1.period_end,
        }
        reading_pages, audit = build_canonical_reading_pages_for_source(src_111_2_pt1, vol_111_2_pt1)
        assert len(reading_pages) == 958
        assert audit.physical_pages == 1055
        assert audit.canonical_pages == 958
        assert audit.excluded_duplicate_rescan_pages == 82
        assert audit.excluded_non_financial_pages == 15

        # S. Doc. 111-12 Pt 2: keeps crisp Pass 2 (p. 861, pp. 863-882 incl. sole B-2-34 at p. 881) & excludes blurred Pass 1.
        vol_111_12_pt2 = verified.volumes["senate-2009-10-01-pdf-part-2"]
        canon_111_12 = set(vol_111_12_pt2.canonical_reading_pages)
        excluded_111_12 = {rec["physical_page"] for rec in vol_111_12_pt2.excluded_rescan_pages}
        assert 861 in canon_111_12
        assert vol_111_12_pt2.entry_for_physical_page(861).printed_label == "B-2-14"
        for p in range(863, 883):
            assert p in canon_111_12
        assert vol_111_12_pt2.entry_for_physical_page(881).printed_label == "B-2-34"
        assert vol_111_12_pt2.entry_for_physical_page(881).repeat_block_id is None
        expected_blurred_pass1 = {841, *range(843, 861), 862}
        assert excluded_111_12 == expected_blurred_pass1
        assert not (excluded_111_12 & canon_111_12)
        assert all(rec["repeat_pass"] == 1 for rec in vol_111_12_pt2.excluded_rescan_pages)

        # Both Section D publisher year errors normalize cleanly while preserving verbatim literal dates.
        atts = extract_mail_heading_attestations(_LOCAL_RECEIPT_PATH, verify_evidence_files=True)
        assert len(atts) == 10

        # 111-12 Pt 2: D-1..D-5 (pp. 1042-1046) print '12/31/10' -> normalize to 2009-12-31;
        #              D-6..D-10 (pp. 1047-1051) print '03/31/10' -> literal_in_period 2010-03-31.
        for offset, phys_page in enumerate(range(1042, 1047), start=1):
            res = normalize_senate_mail_heading_quarter_end(
                vol_111_12_pt2.source_sha256,
                phys_page,
                f"D-{offset}",
                "12/31/10",
                "2009-10-01",
                "2010-03-31",
                attested_anomalies=atts,
                verify_evidence_pin=True,
            )
            assert res.status == MAIL_STATUS_NORMALIZED_ATTESTED
            assert res.literal_heading_date == "12/31/10"
            assert res.normalized_quarter_end == "2009-12-31"
            assert res.anomaly_id == "111-12-pt2-NEW-future-mail-heading-year-12-31-10"
            assert res.evidence_pin is not None

        for offset, phys_page in enumerate(range(1047, 1052), start=6):
            res = normalize_senate_mail_heading_quarter_end(
                vol_111_12_pt2.source_sha256,
                phys_page,
                f"D-{offset}",
                "03/31/10",
                "2009-10-01",
                "2010-03-31",
                attested_anomalies=atts,
                verify_evidence_pin=True,
            )
            assert res.status == MAIL_STATUS_LITERAL_IN_PERIOD
            assert res.literal_heading_date == "03/31/10"
            assert res.normalized_quarter_end == "2010-03-31"

        # 112-2 Pt 2: D-1..D-5 (pp. 1048-1052) print '12/31/2010' -> literal_in_period 2010-12-31;
        #             D-6..D-10 (pp. 1053-1057) print '03/31/2010' -> normalize to 2011-03-31.
        vol_112_2_pt2 = verified.volumes["senate-2010-10-01-pdf-part-2"]
        for offset, phys_page in enumerate(range(1048, 1053), start=1):
            res = normalize_senate_mail_heading_quarter_end(
                vol_112_2_pt2.source_sha256,
                phys_page,
                f"D-{offset}",
                "12/31/2010",
                "2010-10-01",
                "2011-03-31",
                attested_anomalies=atts,
                verify_evidence_pin=True,
            )
            assert res.status == MAIL_STATUS_LITERAL_IN_PERIOD
            assert res.literal_heading_date == "12/31/2010"
            assert res.normalized_quarter_end == "2010-12-31"

        for offset, phys_page in enumerate(range(1053, 1058), start=6):
            res = normalize_senate_mail_heading_quarter_end(
                vol_112_2_pt2.source_sha256,
                phys_page,
                f"D-{offset}",
                "03/31/2010",
                "2010-10-01",
                "2011-03-31",
                attested_anomalies=atts,
                verify_evidence_pin=True,
            )
            assert res.status == MAIL_STATUS_NORMALIZED_ATTESTED
            assert res.literal_heading_date == "03/31/2010"
            assert res.normalized_quarter_end == "2011-03-31"
            assert res.anomaly_id == "112-2-pt2-stale-mail-heading-year-03-31-2010"
            assert res.evidence_pin is not None

        # All 12 volumes build exact selection reading pages summing to 12,482 canonical pages.
        total_selected = 0
        for vm in verified.volumes.values():
            src = {
                "id": vm.source_id,
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "source_sha256": vm.source_sha256,
                "source_byte_size": vm.source_byte_size,
                "physical_page_count": vm.physical_page_count,
                "period_start": vm.period_start,
                "period_end": vm.period_end,
            }
            pages, vol_audit = build_canonical_reading_pages_for_source(src, vm)
            assert pages == sorted(set(pages))
            assert len(pages) == vol_audit.canonical_pages
            total_selected += len(pages)
        assert total_selected == 12_482

        # Structural anomaly attestations surface S. Doc. 111-17 A-6 Contents typo & 111-2 Pt 1 title misprint.
        anomalies = extract_volume_anomaly_attestations(_LOCAL_RECEIPT_PATH, verify_evidence_files=True)
        a6_notes = [
            item
            for item in anomalies
            if item.anomaly_id == "111-17-pt1-pt2-A6-contents-discrepancy-and-full-interior-continuity"
        ]
        assert {item.source_id for item in a6_notes} == {
            "senate-2010-04-01-pdf-part-1",
            "senate-2010-04-01-pdf-part-2",
        }
        assert all(item.affected_physical_pages == (19,) for item in a6_notes)
        assert all(item.details["actual_section_a_printed_range"] == "A-1..A-5" for item in a6_notes)

        title_notes = [item for item in anomalies if item.anomaly_id == "111-2-pt1-cover-vs-title-designation-misprint"]
        assert len(title_notes) == 1
        assert title_notes[0].source_id == "senate-2008-10-01-pdf-part-1"
        assert title_notes[0].affected_physical_pages == (4,)
        assert title_notes[0].details["cover_designation"] == "Senate Document 111-2"
        assert title_notes[0].details["literal_title_page_designation"] == "SENATE REPORT 111-2"
