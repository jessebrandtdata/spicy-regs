"""Unit, planted-error, tamper-evident, and consumer readback tests for pre-2011 Senate summary OCR."""

from __future__ import annotations

import copy
import gzip
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pymupdf
import pytest

from spicy_regs import mcp_server
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.congressional_disbursement_pages import pin, processing_inputs, read_pages
from spicy_regs.pipelines.congressional_disbursement_tables import build
from spicy_regs.pipelines.congressional_disbursements import acquire_selection
from spicy_regs.pipelines.disbursement_page_profiles import validate_page_content
from spicy_regs.pipelines.senate_pre2011_summary_ocr import (
    APPROPRIATION_MONEY_ROLES,
    OVERRIDE_SCHEMA,
    PRINT_BLANK_SCHEMA,
    QUALIFICATION_SCHEMA,
    READING_METHOD,
    RULE,
    LocalOcrQaThresholds,
    build_externally_blocked_period_record,
    check_period_vertical_totals,
    parse_money_literal,
    parse_witness_capture,
    reconcile_senate_summary_page,
    validate_local_ocr_senate_summary_page,
)
from spicy_regs.schemas.disbursement_summaries import family_tables
from spicy_regs.source_evidence import verify_evidence
from spicy_regs.transforms.disbursement_pdf_tables import pages
from tests.generation_fakes import download_generation

_HEADER_HTML = (
    "<thead><tr>"
    "<th>APPROPRIATION TITLE</th><th>NO.</th>"
    "<th>FUNDS AVAILABLE AS OF April 1, 2010</th>"
    "<th>FUNDING ADJUSTMENTS</th><th></th><th></th>"
    "<th>NET EXPENDITURES</th><th>REVOLVING FUND RECEIPTS</th>"
    "<th>UNEXPENDED BALANCE AS OF September 30, 2010</th>"
    "</tr></thead>"
    "<tbody>"
    "<tr><td></td><td></td><td></td><td>SUPPLEMENTALS</td><td>TRANSFERS</td>"
    "<td>RESCISSIONS/ WITHDRAWALS</td><td></td><td></td><td></td></tr>"
)


def _html_capture(
    body_rows: list[str],
    *,
    printed_label: str = "A-1",
    p05_logprob: float = -0.0007,
    extra_after: str = "",
) -> bytes:
    html = (
        f"SUMMARY OF TRANSACTIONS BY APPROPRIATIONS ($)\n\n"
        f"<table>{_HEADER_HTML}{''.join(body_rows)}</tbody></table>\n\n"
        f"{extra_after}{printed_label}\n"
    )
    payload = {
        "printed_label": printed_label,
        "text": html,
        "metadata": {
            "logprob_confidence": {
                "p05_logprob": p05_logprob,
                "min_window_logprob": -0.08,
                "low_conf_frac": 0.0005,
            }
        },
    }
    return (json.dumps(payload, indent=2) + "\n").encode("utf-8")


def _make_pdf_bytes(label: str, num_pages: int = 2) -> bytes:
    with pymupdf.open() as doc:
        for i in range(num_pages):
            page = doc.new_page(width=792, height=612)
            page.insert_text((36, 48), f"Synthetic Senate Summary {label} physical page {i + 1}")
        return doc.tobytes()


def _source_descriptor(source_sha256: str = "sha256:" + "a" * 64) -> dict[str, Any]:
    return {
        "id": "senate-2010-04-01-pdf-part-1",
        "source_sha256": source_sha256,
        "source_byte_size": 1024,
        "physical_page_count": 20,
        "period_start": "2010-04-01",
        "period_end": "2010-09-30",
    }


def _write_pin(path: Path, body: bytes) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return pin(path)


def test_parse_money_literal_preserves_blank_zero_signs_and_clipped_dots():
    blank = parse_money_literal("")
    assert blank.is_blank and not blank.is_printed_zero and blank.amount is None and blank.is_valid

    zero = parse_money_literal("0.00")
    assert not zero.is_blank and zero.is_printed_zero and zero.amount == Decimal("0.00") and zero.decimal_text == "0.00"

    neg = parse_money_literal("-10,374.00")
    assert neg.amount == Decimal("-10374.00") and neg.decimal_text == "-10374.00"

    uni_neg = parse_money_literal("\u22121,234.56")
    assert uni_neg.amount == Decimal("-1234.56") and uni_neg.normalizations[0]["rule"] == "unicode-minus-sign"

    parens = parse_money_literal("($500.25)")
    assert parens.amount == Decimal("-500.25")

    clipped = parse_money_literal("28.749.98")
    assert clipped.amount == Decimal("28749.98")
    assert clipped.normalizations[0]["rule"] == "clipped-thousands-dot-separator"

    bad_leading_zero = parse_money_literal("01,234.56")
    assert not bad_leading_zero.is_valid and "leading_zero_grouped_amount" in bad_leading_zero.anomalies

    garbage = parse_money_literal("12,34.5")
    assert not garbage.is_valid


def test_parser_handles_combined_headings_trailing_years_gfm_and_duplicate_table_guard():
    body_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2009</td><td>0100</td>"
        "<td>1,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-250.00</td><td></td><td>750.00</td></tr>",
        "<tr><td>SETTLEMENTS AND AWARDS RESERVE X</td><td>0184</td>"
        "<td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>",
        "<tr><td></td><td></td><td>500.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td></td><td>500.00</td></tr>",
        "<tr><td>SENATE GIFT SHOP REVOLVING FUND X</td><td>4062</td>"
        "<td>200.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-50.00</td><td>75.00</td><td>225.00</td></tr>",
        # Col-7 shift: blank revolving_fund_receipts dropped so unexpended_balance landed in col 7.
        "<tr><td>2010</td><td></td><td>100.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-10.00</td><td>90.00</td><td></td></tr>",
        "<tr><td>TOTALS</td><td></td><td>1,800.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-310.00</td><td>75.00</td><td>1,565.00</td></tr>",
    ]
    parsed = parse_witness_capture("P1_full", _html_capture(body_rows), part_number=1)
    assert parsed.table_count == 1
    assert not parsed.duplicate_table_detected
    assert parsed.heading_unit == "USD"
    assert (parsed.header_period_start, parsed.header_period_end) == ("2010-04-01", "2010-09-30")
    assert len(parsed.rows) == 5
    assert all(row.balanced for row in parsed.rows)

    r0, r1, r2, r3, r4 = parsed.rows
    assert (r0.appropriation_title, r0.appropriation_number, r0.funding_year_literal) == (
        "COMPENSATION OF MEMBERS, SENATE",
        "0100",
        "2009",
    )
    assert (r1.appropriation_title, r1.appropriation_number, r1.funding_year_literal) == (
        "SETTLEMENTS AND AWARDS RESERVE",
        "0184",
        "X",
    )
    assert r2.values["revolving_fund_receipts"] == "75.00"
    assert (
        r3.col7_shifted and r3.values["unexpended_balance"] == "90.00" and r3.values["revolving_fund_receipts"] is None
    )
    assert r4.row_kind == "report_total" and r4.label == "TOTALS" and r4.appropriation_number is None

    # GFM pipe table parity
    gfm_text = (
        "SUMMARY OF TRANSACTIONS BY APPROPRIATIONS ($)\n\n"
        "| APPROPRIATION TITLE | NO. | FUNDS AVAILABLE AS OF April 1, 2010 | SUPPLEMENTALS | TRANSFERS | "
        "RESCISSIONS/ WITHDRAWALS | NET EXPENDITURES | REVOLVING FUND RECEIPTS | UNEXPENDED BALANCE AS OF September 30, 2010 |\n"
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
        "| TEST ACCOUNT 2010 | 0100 | 100.00 | 0.00 | 0.00 | 0.00 | -25.00 |  | 75.00 |\n"
    ).encode("utf-8")
    gfm_parsed = parse_witness_capture("P1_gfm", gfm_text)
    assert (
        len(gfm_parsed.rows) == 1
        and gfm_parsed.rows[0].balanced
        and gfm_parsed.rows[0].values["unexpended_balance"] == "75.00"
    )

    # Duplicate table (zoom_recover artifact) must be flagged and prevented from auto-balancing
    dup_html = _html_capture(
        body_rows[:2], extra_after=f"<table>{_HEADER_HTML}{''.join(body_rows[:2])}</tbody></table>\n"
    )
    dup_parsed = parse_witness_capture("P1_dup", dup_html)
    assert dup_parsed.duplicate_table_detected
    assert "duplicate_table_detected" in dup_parsed.parse_issues
    assert all(not row.balanced for row in dup_parsed.rows)


def test_planted_one_cent_mutation_and_sign_flip_quarantine_and_refuse_replay():
    # Planted 1-cent mutation: 1,000.00 - 250.00 = 750.00, mutated to 750.01.
    one_cent_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2010</td><td>0100</td>"
        "<td>1,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-250.00</td><td></td><td>750.01</td></tr>"
    ]
    page_cent = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(one_cent_rows)}],
    )
    assert page_cent["status"] == "ocr_quarantined_imbalanced"
    assert page_cent["records"] == []
    assert len(page_cent["quarantined_rows"]) == 1
    assert page_cent["quarantined_rows"][0]["witnesses"]["P1_full"]["balance_delta"] == "-0.01"
    validate_local_ocr_senate_summary_page(page_cent)

    # Planted sign flip: -250.00 flipped to +250.00 -> lhs=1250.00 != 750.00.
    sign_flip_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2010</td><td>0100</td>"
        "<td>1,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>250.00</td><td></td><td>750.00</td></tr>"
    ]
    page_flip = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(sign_flip_rows)}],
    )
    assert page_flip["status"] == "ocr_quarantined_imbalanced"
    assert page_flip["records"] == []
    assert page_flip["quarantined_rows"][0]["witnesses"]["P1_full"]["balance_delta"] == "500.00"

    # Planted post-reconciliation 1-cent mutation or blank-to-zero conflation must be refused by validator.
    good_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2010</td><td>0100</td>"
        "<td>1,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-250.00</td><td></td><td>750.00</td></tr>"
    ]
    clean_page = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(good_rows)}],
    )
    assert clean_page["status"] == "summary_read_from_local_ocr"
    validate_local_ocr_senate_summary_page(clean_page)

    # 1. Tampering without recomputing digest fails digest check.
    tampered = copy.deepcopy(clean_page)
    tampered["records"][0]["values"]["unexpended_balance"] = "750.01"
    with pytest.raises(ValueError, match="digest differs"):
        validate_local_ocr_senate_summary_page(tampered)

    # 2. Even if an attacker recomputes the page digest, blank-to-zero conflation still fails!
    from spicy_regs.pipelines.senate_pre2011_summary_ocr import _canonical_json_bytes, _sha256_bytes

    def _rehash(p: dict[str, Any]) -> dict[str, Any]:
        p["reconciliation_sha256"] = _sha256_bytes(
            _canonical_json_bytes(
                {
                    "source_sha256": p["source_sha256"],
                    "source_page": p["source_page"],
                    "printed_page": p["printed_page"],
                    "status": p["status"],
                    "records": p["records"],
                    "quarantined_rows": p["quarantined_rows"],
                    "ocr_reconciliation": p["ocr_reconciliation"],
                }
            )
        )
        return p

    blank_to_zero = copy.deepcopy(clean_page)
    blank_to_zero["records"][0]["values"]["revolving_fund_receipts"] = "0.00"
    _rehash(blank_to_zero)
    with pytest.raises(ValueError, match="conflates blank"):
        validate_local_ocr_senate_summary_page(blank_to_zero)

    zero_to_blank = copy.deepcopy(clean_page)
    zero_to_blank["records"][0]["values"]["supplementals"] = None
    _rehash(zero_to_blank)
    with pytest.raises(ValueError, match="conflates null"):
        validate_local_ocr_senate_summary_page(zero_to_blank)

    # 3. Wrong profile refusal.
    with pytest.raises(ValueError, match="cannot enter another reading profile"):
        validate_page_content(clean_page, "ledger")


def test_planted_zero_activity_double_misread_caught_by_vertical_totals_and_conflict_gate():
    # Horizontal balance passes on BOTH witnesses (opening==closing), but P1 has a $2,000.00 double misread.
    p1_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2007</td><td>0100</td>"
        "<td>1,858,767.94</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td></td><td>1,858,767.94</td></tr>",
        "<tr><td>TOTALS</td><td></td>"
        "<td>1,856,767.94</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>1,856,767.94</td></tr>",
    ]
    p2_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2007</td><td>0100</td>"
        "<td>1,856,767.94</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td></td><td>1,856,767.94</td></tr>",
        "<tr><td>TOTALS</td><td></td>"
        "<td>1,856,767.94</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>1,856,767.94</td></tr>",
    ]

    # Single-witness P1 passes horizontal balance, yet vertical TOTALS catches exact +$2,000.00!
    single_p1 = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(p1_rows)}],
    )
    vertical = check_period_vertical_totals([single_p1])
    assert vertical["status"] == "vertical_mismatch_detected"
    assert not vertical["all_nonblank_columns_exact"]
    assert vertical["columns"]["funds_available"]["delta"] == "2000.00"
    assert vertical["columns"]["unexpended_balance"]["delta"] == "2000.00"

    # Under strict_conflict_quarantine=True, a 1-vs-1 tie between two high-confidence balanced witnesses quarantines!
    tied = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[
            {"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(p1_rows, p05_logprob=-0.0007)},
            {"label": "P2_full", "part_number": 2, "capture_bytes": _html_capture(p2_rows, p05_logprob=-0.0007)},
        ],
        thresholds=LocalOcrQaThresholds(strict_conflict_quarantine=True),
    )
    assert tied["status"] == "ocr_quarantined_imbalanced"
    assert tied["records"] == []
    assert tied["quarantined_rows"][0]["status"] == "quarantined_witness_conflict"

    # Adding a 3rd witness (tight crop) resolves strict majority (2 vs 1) -> vertical check hits exact $0.00!
    resolved = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[
            {"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(p1_rows, p05_logprob=-0.0007)},
            {"label": "P2_full", "part_number": 2, "capture_bytes": _html_capture(p2_rows, p05_logprob=-0.0007)},
            {
                "label": "P1_tight",
                "part_number": 1,
                "capture_kind": "tight_crop",
                "capture_bytes": _html_capture(p2_rows, p05_logprob=-0.0006),
            },
        ],
        thresholds=LocalOcrQaThresholds(strict_conflict_quarantine=True),
    )
    assert resolved["status"] == "summary_read_from_local_ocr"
    assert resolved["records"][0]["values"]["funds_available"] == "1856767.94"
    assert "balanced_witness_majority_selected" in resolved["records"][0]["issues"]
    assert check_period_vertical_totals([resolved])["all_nonblank_columns_exact"] is True


def test_tamper_evident_visual_override_accepts_verified_and_refuses_tampering(tmp_path):
    broken_rows = [
        "<tr><td>SECRETARY OF THE SENATE 2009</td><td>0126</td>"
        "<td>1,148,604.81</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-239,128.60</td><td></td><td>907,476.21</td></tr>"
    ]
    w_bytes = _html_capture(broken_rows, printed_label="A-2")
    w_pin = _write_pin(tmp_path / "p1_a2.json", w_bytes)
    crop_pin = _write_pin(tmp_path / "crop.png", b"\x89PNG\r\n\x1a\nFAKECROP")
    review_pin = _write_pin(tmp_path / "review.json", b'{"reviewer":"independent-600dpi"}\n')
    source = _source_descriptor()

    valid_override = {
        "schema": OVERRIDE_SCHEMA,
        "method": "manual_visual_review",
        "source_sha256": source["source_sha256"],
        "source_page": 15,
        "printed_page": "A-2",
        "row_ordinal": 0,
        "basis": "visual_600dpi_and_next_period_carry_forward",
        "note": "Opening 1,146,604.81 ('6' ink-bridged to '8'); balances to $0.00.",
        "crop_pin": crop_pin,
        "independent_review_sha256": review_pin["sha256"],
        "independent_review_pin": review_pin,
        "witness_sha256s": {"P1_full": w_pin["sha256"]},
        "original_witness_values": {
            "funds_available": "1148604.81",
            "supplementals": "0.00",
            "transfers": "0.00",
            "rescissions_withdrawals": "0.00",
            "net_expenditures": "-239128.60",
            "revolving_fund_receipts": None,
            "unexpended_balance": "907476.21",
        },
        "resolved_values": {
            "funds_available": "1146604.81",
            "supplementals": "0.00",
            "transfers": "0.00",
            "rescissions_withdrawals": "0.00",
            "net_expenditures": "-239128.60",
            "revolving_fund_receipts": None,
            "unexpended_balance": "907476.21",
        },
    }

    page = reconcile_senate_summary_page(
        source=source,
        source_page=15,
        printed_page="A-2",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
        overrides=[valid_override],
    )
    assert page["status"] == "summary_read_from_local_ocr_with_reviewed_overrides"
    assert len(page["records"]) == 1
    assert page["records"][0]["values"]["funds_available"] == "1146604.81"
    # Original OCR error record is preserved in source_origin, never silently erased.
    assert page["records"][0]["source_origin"]["witness_values"]["P1_full"]["funds_available"] == "1148604.81"
    validate_local_ocr_senate_summary_page(page)

    # Every tamper vector must raise ValueError!
    tamper_cases: list[tuple[str, Any]] = [
        ("wrong_source_sha", lambda ov: ov.update(source_sha256="sha256:" + "0" * 64)),
        ("wrong_page", lambda ov: ov.update(source_page=16)),
        ("wrong_printed_page", lambda ov: ov.update(printed_page="A-3")),
        ("wrong_method", lambda ov: ov.update(method="automatic")),
        ("wrong_witness_sha", lambda ov: ov.update(witness_sha256s={"P1_full": "sha256:" + "0" * 64})),
        ("unknown_witness", lambda ov: ov.update(witness_sha256s={"P9_ghost": w_pin["sha256"]})),
        ("rewritten_original_ocr", lambda ov: ov["original_witness_values"].update(funds_available="1146604.81")),
        ("imbalanced_resolved_1cent", lambda ov: ov["resolved_values"].update(unexpended_balance="907476.22")),
        ("wrong_review_sha", lambda ov: ov.update(independent_review_sha256="sha256:" + "0" * 64)),
        ("dangling_row_ordinal", lambda ov: ov.update(row_ordinal=5)),
    ]
    for case_name, mutator in tamper_cases:
        bad = copy.deepcopy(valid_override)
        mutator(bad)
        with pytest.raises(ValueError, match=".") as exc_info:
            reconcile_senate_summary_page(
                source=source,
                source_page=15,
                printed_page="A-2",
                witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
                overrides=[bad],
            )
        assert exc_info.value, case_name

    # Mutating crop PNG bytes on disk after pinning must also refuse!
    (tmp_path / "crop.png").write_bytes(b"\x89PNG\r\n\x1a\nTAMPERED_PIXELS")
    with pytest.raises(ValueError, match="changed"):
        reconcile_senate_summary_page(
            source=source,
            source_page=15,
            printed_page="A-2",
            witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
            overrides=[valid_override],
        )


def test_gpo_print_blank_requires_attestation_and_preserves_blank_distinct_from_zero(tmp_path):
    blank_rows = [
        "<tr><td>SENATE COMPUTER CENTER REVOLVING FUND X</td><td>4046</td>"
        "<td>10,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td></td></tr>"
    ]
    w_pin = _write_pin(tmp_path / "p1_a4.json", _html_capture(blank_rows, printed_label="A-4"))
    img_pin = _write_pin(tmp_path / "p1_a4.png", b"\x89PNG\r\n\x1a\nA4BLANKPROOF")
    review_pin = _write_pin(tmp_path / "review.json", b'{"verified":"gpo-print-blank"}\n')
    source = _source_descriptor()

    # Without attestation, blank unexpended_balance MUST quarantine (never silently coerced to 0.00 or accepted).
    unverified = reconcile_senate_summary_page(
        source=source,
        source_page=17,
        printed_page="A-4",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
    )
    assert unverified["status"] == "ocr_quarantined_imbalanced"
    assert unverified["records"] == []
    assert unverified["quarantined_rows"][0]["status"] == "quarantined_unverified_blank"

    # With tamper-evident GPO print-blank attestation, cell stays literal blank (None / "").
    attestation = {
        "schema": PRINT_BLANK_SCHEMA,
        "method": "visual_source_print_verification",
        "source_sha256": source["source_sha256"],
        "source_page": 17,
        "printed_page": "A-4",
        "row_ordinal": 0,
        "blank_column": "unexpended_balance",
        "page_image_pin": img_pin,
        "independent_review_sha256": review_pin["sha256"],
        "independent_review_pin": review_pin,
        "witness_sha256s": {"P1_full": w_pin["sha256"]},
        "note": "Bottom-right cell literally blank in GPO source print.",
    }
    verified = reconcile_senate_summary_page(
        source=source,
        source_page=17,
        printed_page="A-4",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
        gpo_print_blanks=[attestation],
    )
    assert verified["status"] == "summary_read_from_local_ocr_with_reviewed_overrides"
    assert len(verified["records"]) == 1
    rec = verified["records"][0]
    assert rec["values"]["unexpended_balance"] is None
    assert rec["raw_fields"]["unexpended_balance"] == ""
    assert rec["values"]["revolving_fund_receipts"] == "0.00"
    assert rec["raw_fields"]["revolving_fund_receipts"] == "0.00"
    assert "gpo_print_blank" in rec["issues"]
    validate_local_ocr_senate_summary_page(verified)

    # Attestation MUST refuse if witness actually observed a printed zero ("0.00") instead of blank!
    nonblank_rows = [
        "<tr><td>SENATE COMPUTER CENTER REVOLVING FUND X</td><td>4046</td>"
        "<td>10,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>0.00</td></tr>"
    ]
    w_nonblank = _write_pin(tmp_path / "p1_a4_zero.json", _html_capture(nonblank_rows, printed_label="A-4"))
    bad_att = {**attestation, "witness_sha256s": {"P1_full": w_nonblank["sha256"]}}
    with pytest.raises(ValueError, match="observed non-blank"):
        reconcile_senate_summary_page(
            source=source,
            source_page=17,
            printed_page="A-4",
            witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_nonblank}],
            gpo_print_blanks=[bad_att],
        )

    # Attestation MUST refuse tampered page image pin, wrong source PDF SHA, or unsupported blank_column!
    for field, val in (
        ("source_sha256", "sha256:" + "0" * 64),
        ("blank_column", "funds_available"),
        ("method", "automatic"),
    ):
        tampered_att = {**attestation, field: val}
        with pytest.raises(ValueError):
            reconcile_senate_summary_page(
                source=source,
                source_page=17,
                printed_page="A-4",
                witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
                gpo_print_blanks=[tampered_att],
            )
    (tmp_path / "p1_a4.png").write_bytes(b"\x89PNG\r\n\x1a\nTAMPERED")
    with pytest.raises(ValueError, match="changed"):
        reconcile_senate_summary_page(
            source=source,
            source_page=17,
            printed_page="A-4",
            witnesses=[{"label": "P1_full", "part_number": 1, "capture_pin": w_pin}],
            gpo_print_blanks=[attestation],
        )


def test_cross_witness_metadata_healing_and_col7_shift_balance_guard():
    # P1 misreads account 0129 as 0120, while P2 and P2_tight agree on 0129.
    p1_rows = [
        "<tr><td>U.S. SENATE CAUCUS ON INTERNATIONAL NARCOTICS CONTROL</td><td>0120</td>"
        "<td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>",
        "<tr><td>2010</td><td></td><td>100.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-20.00</td><td></td><td>80.00</td></tr>",
    ]
    p2_rows = [
        "<tr><td>U.S. SENATE CAUCUS ON INTERNATIONAL NARCOTICS CONTROL</td><td>0129</td>"
        "<td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>",
        "<tr><td>2010</td><td></td><td>100.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-20.00</td><td></td><td>80.00</td></tr>",
    ]
    page = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=16,
        printed_page="A-3",
        witnesses=[
            {"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(p1_rows, printed_label="A-3")},
            {"label": "P2_full", "part_number": 2, "capture_bytes": _html_capture(p2_rows, printed_label="A-3")},
            {
                "label": "P2_tight",
                "part_number": 2,
                "capture_kind": "tight_crop",
                "capture_bytes": _html_capture(p2_rows, printed_label="A-3"),
            },
        ],
    )
    assert page["status"] == "summary_read_from_local_ocr"
    rec = page["records"][0]
    assert rec["appropriation_number"] == "0129"
    assert "witness_metadata_disagreement_resolved" in rec["issues"]
    assert rec["source_origin"]["metadata_disagreement"]["appropriation_number"] == ["0120", "0129"]

    # Col-7 shift must NOT fire if the shifted value is off by 1 cent!
    bad_col7 = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2010</td><td>0100</td>"
        "<td>100.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-10.00</td><td>90.01</td><td></td></tr>"
    ]
    parsed = parse_witness_capture("P1_full", _html_capture(bad_col7))
    assert not parsed.rows[0].balanced and not parsed.rows[0].col7_shifted


def test_jbig2_quarantine_and_externally_blocked_period_contract():
    # Over-inked 1-bit JBIG2 page with 1 balanced row + 1 imbalanced row quarantines the entire page.
    jbig2_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2008</td><td>0100</td>"
        "<td>100.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-20.00</td><td></td><td>80.00</td></tr>",
        "<tr><td>2009</td><td></td>"
        "<td>200.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-50.00</td><td></td><td>149.00</td></tr>",
    ]
    jbig2_page = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=14,
        printed_page="A-1",
        witnesses=[
            {"label": "P1_full", "part_number": 1, "capture_bytes": _html_capture(jbig2_rows, p05_logprob=-0.030)}
        ],
        scan_class="source_overinked_1bit_jbig2",
    )
    assert jbig2_page["status"] == "ocr_quarantined_jbig2"
    assert jbig2_page["records"] == []
    assert len(jbig2_page["quarantined_rows"]) == 1
    assert jbig2_page["ocr_reconciliation"]["auto_balanced_row_count"] == 1
    assert jbig2_page["ocr_reconciliation"]["quarantined_row_count"] == 1
    validate_local_ocr_senate_summary_page(jbig2_page)

    # Solid-black illegible JBIG2 scan (garbled header -> 0 recognized appropriation tables).
    illegible_capture = json.dumps(
        {
            "printed_label": "A-2",
            "text": (
                "<table><thead><tr><th>APPROPRIATION STYLE</th><th>NO.</th>"
                "<th>PURCHASE AVAILABLE AS OF April 1, 2000</th></tr></thead>"
                "<tbody><tr><td>2008</td><td></td><td>0,000,073.40</td></tr></tbody></table>"
            ),
            "metadata": {"logprob_confidence": {"p05_logprob": -0.246452}},
        }
    ).encode("utf-8")
    illegible_page = reconcile_senate_summary_page(
        source=_source_descriptor(),
        source_page=15,
        printed_page="A-2",
        witnesses=[{"label": "P1_full", "part_number": 1, "capture_bytes": illegible_capture}],
        scan_class="source_overinked_1bit_jbig2",
    )
    assert illegible_page["status"] == "ocr_quarantined_illegible_source"
    assert illegible_page["records"] == []
    assert "ocr_quarantined_illegible_source" in illegible_page["issues"]
    validate_local_ocr_senate_summary_page(illegible_page)

    # Externally blocked period contract (S. Doc. 110-15, ss-vc41).
    blocked = build_externally_blocked_period_record(
        document_number="S. Doc. 110-15",
        period_start="2007-10-01",
        period_end="2008-03-31",
        tracking_ticket="ss-vc41",
        reason="Print-only Serial Set / interlibrary loan required.",
    )
    assert blocked["status"] == "externally_blocked" and blocked["tracking_ticket"] == "ss-vc41"
    with pytest.raises(ValueError):
        build_externally_blocked_period_record(
            document_number="S. Doc. 110-15",
            period_start="2008-03-31",
            period_end="2007-10-01",
            tracking_ticket="ss-vc41",
            reason="inverted dates",
        )


def test_end_to_end_pipeline_parquet_generation_and_mcp_duckdb_readback(tmp_path, monkeypatch):
    """Full offline custody -> read_pages -> build -> verify_generation -> DuckDB/MCP readback."""
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    crisp_pdf = _make_pdf_bytes("crisp-2010-04", num_pages=2)
    jbig2_pdf = _make_pdf_bytes("jbig2-2009-04", num_pages=2)
    url_crisp = (
        "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=wEQTzPNPD8wC&output=pdf"
    )
    url_jbig2 = "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Fr.pdf?id=_JqMqHqpkc0C&output=pdf"

    base_selection = {
        "schema": "congressional-disbursement-selection/1",
        "files": [
            {
                "id": "senate-2010-04-01-pdf-part-1",
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": url_crisp,
                "period_start": "2010-04-01",
                "period_end": "2010-09-30",
            },
            {
                "id": "senate-2009-04-01-pdf-part-1",
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": url_jbig2,
                "period_start": "2009-04-01",
                "period_end": "2009-09-30",
            },
        ],
    }
    sel_path = tmp_path / "selection.json"
    sel_path.write_text(json.dumps(base_selection))
    body_map = {url_crisp: crisp_pdf, url_jbig2: jbig2_pdf}
    captured = acquire_selection(
        sel_path,
        tmp_path / "acquired",
        archive_root=tmp_path / "raw",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, content=body_map[str(req.url)], headers={"Content-Type": "application/pdf"})
        ),
    )

    crisp_src, jbig2_src = captured["files"]
    review_pin = _write_pin(tmp_path / "inputs/review.json", b'{"scope":"synthetic-end-to-end-audit"}\n')
    crop_pin = _write_pin(tmp_path / "inputs/override_crop.png", b"\x89PNG\r\n\x1a\nCROP")
    blank_img_pin = _write_pin(tmp_path / "inputs/blank_page.png", b"\x89PNG\r\n\x1a\nBLANK")

    # Crisp page 1 (A-1): 1 auto-balanced row + 1 visually-verified override row.
    crisp_p1_rows = [
        "<tr><td>COMPENSATION OF MEMBERS, SENATE 2010</td><td>0100</td>"
        "<td>1,000.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-250.00</td><td></td><td>750.00</td></tr>",
        "<tr><td>SECRETARY OF THE SENATE 2010</td><td>0126</td>"
        "<td>508.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-100.00</td><td></td><td>400.00</td></tr>",
    ]
    crisp_p1_p1 = _write_pin(tmp_path / "inputs/crisp_p1_w1.json", _html_capture(crisp_p1_rows, printed_label="A-1"))
    crisp_p1_p2 = _write_pin(tmp_path / "inputs/crisp_p1_w2.json", _html_capture(crisp_p1_rows, printed_label="A-1"))
    override_p1 = {
        "schema": OVERRIDE_SCHEMA,
        "method": "manual_visual_review",
        "source_sha256": crisp_src["source_sha256"],
        "source_page": 1,
        "printed_page": "A-1",
        "row_ordinal": 1,
        "basis": "visual_600dpi_and_horizontal_balance",
        "note": "500.00 misread as 508.00",
        "crop_pin": crop_pin,
        "independent_review_sha256": review_pin["sha256"],
        "independent_review_pin": review_pin,
        "witness_sha256s": {"P1_full": crisp_p1_p1["sha256"], "P2_full": crisp_p1_p2["sha256"]},
        "original_witness_values": {
            "funds_available": "508.00",
            "supplementals": "0.00",
            "transfers": "0.00",
            "rescissions_withdrawals": "0.00",
            "net_expenditures": "-100.00",
            "revolving_fund_receipts": None,
            "unexpended_balance": "400.00",
        },
        "resolved_values": {
            "funds_available": "500.00",
            "supplementals": "0.00",
            "transfers": "0.00",
            "rescissions_withdrawals": "0.00",
            "net_expenditures": "-100.00",
            "revolving_fund_receipts": None,
            "unexpended_balance": "400.00",
        },
    }
    q_crisp_1 = _write_pin(
        tmp_path / "inputs/q_crisp_1.json",
        json.dumps(
            {
                "schema": QUALIFICATION_SCHEMA,
                "status": "accepted_with_reviewed_overrides",
                "expected_page_status": "summary_read_from_local_ocr_with_reviewed_overrides",
                "source_sha256": crisp_src["source_sha256"],
                "source_byte_size": crisp_src["source_byte_size"],
                "page": 1,
                "physical_pages": 2,
                "printed_page": "A-1",
                "report_period_start": "2010-04-01",
                "report_period_end": "2010-09-30",
                "scan_class": "crisp_recoverable",
                "witnesses": {
                    "P1_full": {"sha256": crisp_p1_p1["sha256"], "bytes": crisp_p1_p1["bytes"]},
                    "P2_full": {"sha256": crisp_p1_p2["sha256"], "bytes": crisp_p1_p2["bytes"]},
                },
                "visual_overrides": [override_p1],
                "gpo_print_blanks": [],
                "counts": {
                    "records": 2,
                    "amounts": 12,
                    "blanks": 2,
                    "quarantined_rows": 0,
                    "gpo_print_blank_rows": 0,
                    "reviewed_override_rows": 1,
                },
                "review_evidence": [review_pin],
            }
        ).encode("utf-8"),
    )

    # Crisp page 2 (A-5): TOTALS row with GPO print-blank unexpended_balance.
    crisp_p2_rows = [
        "<tr><td>TOTALS</td><td></td>"
        "<td>1,500.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-350.00</td><td>0.00</td><td></td></tr>"
    ]
    crisp_p2_w1 = _write_pin(tmp_path / "inputs/crisp_p2_w1.json", _html_capture(crisp_p2_rows, printed_label="A-5"))
    pb_p2 = {
        "schema": PRINT_BLANK_SCHEMA,
        "method": "visual_source_print_verification",
        "source_sha256": crisp_src["source_sha256"],
        "source_page": 2,
        "printed_page": "A-5",
        "row_ordinal": 0,
        "blank_column": "unexpended_balance",
        "page_image_pin": blank_img_pin,
        "independent_review_sha256": review_pin["sha256"],
        "independent_review_pin": review_pin,
        "witness_sha256s": {"P1_full": crisp_p2_w1["sha256"]},
        "note": "TOTALS bottom-right cell literally blank in GPO print.",
    }
    q_crisp_2 = _write_pin(
        tmp_path / "inputs/q_crisp_2.json",
        json.dumps(
            {
                "schema": QUALIFICATION_SCHEMA,
                "status": "accepted_with_reviewed_overrides",
                "expected_page_status": "summary_read_from_local_ocr_with_reviewed_overrides",
                "source_sha256": crisp_src["source_sha256"],
                "source_byte_size": crisp_src["source_byte_size"],
                "page": 2,
                "physical_pages": 2,
                "printed_page": "A-5",
                "report_period_start": "2010-04-01",
                "report_period_end": "2010-09-30",
                "scan_class": "crisp_recoverable",
                "witnesses": {"P1_full": {"sha256": crisp_p2_w1["sha256"], "bytes": crisp_p2_w1["bytes"]}},
                "visual_overrides": [],
                "gpo_print_blanks": [pb_p2],
                "counts": {
                    "records": 1,
                    "amounts": 6,
                    "blanks": 1,
                    "quarantined_rows": 0,
                    "gpo_print_blank_rows": 1,
                    "reviewed_override_rows": 0,
                },
                "review_evidence": [review_pin],
            }
        ).encode("utf-8"),
    )

    crisp_src.update(
        physical_page_count=2,
        reading_pages=[1, 2],
        reading_scope="Synthetic crisp local OCR Senate appropriation pages",
        structured_observations=[
            {
                "page": 1,
                "qualification": q_crisp_1,
                "local_ocr_witnesses": [
                    {"label": "P1_full", "part_number": 1, "capture_kind": "full_page", "capture": crisp_p1_p1},
                    {"label": "P2_full", "part_number": 2, "capture_kind": "full_page", "capture": crisp_p1_p2},
                ],
                "evidence": [],
            },
            {
                "page": 2,
                "qualification": q_crisp_2,
                "local_ocr_witnesses": [
                    {"label": "P1_full", "part_number": 1, "capture_kind": "full_page", "capture": crisp_p2_w1},
                ],
                "evidence": [],
            },
        ],
    )

    # JBIG2 source: page 1 imbalanced JBIG2, page 2 illegible solid-black scan.
    jbig2_p1_w = _write_pin(
        tmp_path / "inputs/jbig2_p1.json",
        _html_capture(
            [
                "<tr><td>COMPENSATION OF MEMBERS, SENATE 2008</td><td>0100</td>"
                "<td>100.00</td><td>0.00</td><td>0.00</td><td>0.00</td><td>-10.00</td><td></td><td>89.00</td></tr>"
            ],
            printed_label="A-1",
            p05_logprob=-0.05,
        ),
    )
    jbig2_p2_w = _write_pin(
        tmp_path / "inputs/jbig2_p2.json",
        json.dumps(
            {
                "printed_label": "A-2",
                "text": "<table><tr><th>APPROPRIATION STYLE</th><th>PURCHASE AVAILABLE</th></tr></table>",
                "metadata": {"logprob_confidence": {"p05_logprob": -0.25}},
            }
        ).encode("utf-8"),
    )
    q_jbig2_1 = _write_pin(
        tmp_path / "inputs/q_jbig2_1.json",
        json.dumps(
            {
                "schema": QUALIFICATION_SCHEMA,
                "status": "quarantined_source_scan",
                "expected_page_status": "ocr_quarantined_jbig2",
                "source_sha256": jbig2_src["source_sha256"],
                "source_byte_size": jbig2_src["source_byte_size"],
                "page": 1,
                "physical_pages": 2,
                "printed_page": "A-1",
                "report_period_start": "2009-04-01",
                "report_period_end": "2009-09-30",
                "scan_class": "source_overinked_1bit_jbig2",
                "witnesses": {"P1_full": {"sha256": jbig2_p1_w["sha256"], "bytes": jbig2_p1_w["bytes"]}},
                "visual_overrides": [],
                "gpo_print_blanks": [],
                "counts": {
                    "records": 0,
                    "amounts": 0,
                    "blanks": 0,
                    "quarantined_rows": 1,
                    "gpo_print_blank_rows": 0,
                    "reviewed_override_rows": 0,
                },
                "review_evidence": [review_pin],
            }
        ).encode("utf-8"),
    )
    q_jbig2_2 = _write_pin(
        tmp_path / "inputs/q_jbig2_2.json",
        json.dumps(
            {
                "schema": QUALIFICATION_SCHEMA,
                "status": "quarantined_source_scan",
                "expected_page_status": "ocr_quarantined_illegible_source",
                "source_sha256": jbig2_src["source_sha256"],
                "source_byte_size": jbig2_src["source_byte_size"],
                "page": 2,
                "physical_pages": 2,
                "printed_page": "A-2",
                "report_period_start": "2009-04-01",
                "report_period_end": "2009-09-30",
                "scan_class": "source_overinked_1bit_jbig2",
                "witnesses": {"P1_full": {"sha256": jbig2_p2_w["sha256"], "bytes": jbig2_p2_w["bytes"]}},
                "visual_overrides": [],
                "gpo_print_blanks": [],
                "counts": {
                    "records": 0,
                    "amounts": 0,
                    "blanks": 0,
                    "quarantined_rows": 0,
                    "gpo_print_blank_rows": 0,
                    "reviewed_override_rows": 0,
                },
                "review_evidence": [review_pin],
            }
        ).encode("utf-8"),
    )
    jbig2_src.update(
        physical_page_count=2,
        reading_pages=[1, 2],
        reading_scope="Synthetic JBIG2 quarantined Senate appropriation pages",
        structured_observations=[
            {
                "page": 1,
                "qualification": q_jbig2_1,
                "local_ocr_witnesses": [
                    {"label": "P1_full", "part_number": 1, "capture_kind": "full_page", "capture": jbig2_p1_w},
                ],
                "evidence": [],
            },
            {
                "page": 2,
                "qualification": q_jbig2_2,
                "local_ocr_witnesses": [
                    {"label": "P1_full", "part_number": 1, "capture_kind": "full_page", "capture": jbig2_p2_w},
                ],
                "evidence": [],
            },
        ],
    )

    sel_path.write_text(json.dumps({**base_selection, "files": [crisp_src, jbig2_src]}))

    reading = read_pages(
        sel_path, tmp_path / "reading", chamber="senate", profile="financial-summary", archive_root=tmp_path / "raw"
    )
    assert reading["complete"] and reading["pages"] == 4 and reading["records"] == 3
    # Resume is idempotent and does not re-read unchanged sources.
    assert (
        read_pages(
            sel_path, tmp_path / "reading", chamber="senate", profile="financial-summary", archive_root=tmp_path / "raw"
        )
        == reading
    )

    # Build canonical Parquet generation and verify custody evidence.
    artifact, evidence = build(tmp_path / "reading/manifest.json", tmp_path / "typed")
    generation = tmp_path / "typed/generation"
    assert verify_generation(generation, expected_pin=artifact.pin).pin == artifact.pin
    admitted = verify_evidence(evidence, archive_root=tmp_path / "raw")
    assert admitted.pin.artifact_digest

    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    retained = {
        event.get(key) for event in events if event["event"] == "retained-file" for key in ("sha256", "local_sha256")
    }
    for src in (crisp_src, jbig2_src):
        for artifact_pin in processing_inputs(src):
            assert artifact_pin["sha256"] in retained

    # Consumer readback through download_generation + MCP DuckDB connection!
    _, tables, _ = family_tables("senate", "financial-summary")
    local = download_generation(monkeypatch, generation, evidence, tmp_path / "selected", tables)
    monkeypatch.setattr(mcp_server, "DATA_DIR", local)
    with mcp_server._build_connection() as con:
        page_statuses = con.execute(
            "SELECT report_year, printed_page, page_status, record_count, native_text, native_word_count "
            "FROM senate_financial_summary_pages ORDER BY report_year, source_page"
        ).fetchall()
        assert page_statuses == [
            (2009, "A-1", "ocr_quarantined_jbig2", 0, None, None),
            (2009, "A-2", "ocr_quarantined_illegible_source", 0, None, None),
            (2010, "A-1", "summary_read_from_local_ocr_with_reviewed_overrides", 2, None, None),
            (2010, "A-5", "summary_read_from_local_ocr_with_reviewed_overrides", 1, None, None),
        ]
        # Zero JBIG2 rows leaked into rows/values tables!
        assert con.execute(
            "SELECT COUNT(*) FROM senate_financial_summary_rows WHERE report_year = 2009"
        ).fetchone() == (0,)
        assert con.execute("SELECT COUNT(*) FROM senate_financial_summary_rows").fetchone() == (3,)
        assert con.execute("SELECT COUNT(*) FROM senate_financial_summary_values").fetchone() == (21,)

        # Verify exact signed amounts, units, blank-vs-zero separation, and GPO print blank!
        override_vals = con.execute(
            "SELECT value_name, value_decimal, value_scale, value_unit, value_status, raw_value "
            "FROM senate_financial_summary_values "
            "WHERE printed_page = 'A-1' AND summary_row_index = 2 ORDER BY value_index"
        ).fetchall()
        assert override_vals[0] == ("funds_available", Decimal("500.0000"), 2, "USD", "parsed", "500.00")
        assert override_vals[4] == ("net_expenditures", Decimal("-100.0000"), 2, "USD", "parsed", "-100.00")
        assert override_vals[5] == ("revolving_fund_receipts", None, 2, "USD", "blank", "")
        assert override_vals[6] == ("unexpended_balance", Decimal("400.0000"), 2, "USD", "parsed", "400.00")

        gpo_blank = con.execute(
            "SELECT value_name, value_decimal, value_status, raw_value, issue_codes "
            "FROM senate_financial_summary_values "
            "WHERE printed_page = 'A-5' AND value_name = 'unexpended_balance'"
        ).fetchone()
        assert gpo_blank == ("unexpended_balance", None, "blank", "", ["gpo_print_blank"])

        # Printed 0.00 stays parsed (never blank).
        printed_zero = con.execute(
            "SELECT value_decimal, value_status, raw_value FROM senate_financial_summary_values "
            "WHERE printed_page = 'A-5' AND value_name = 'revolving_fund_receipts'"
        ).fetchone()
        assert printed_zero == (Decimal("0.0000"), "parsed", "0.00")

    # Verify replay refuses a tampered page record inside pages.jsonl.gz!
    crisp_entry = reading["files"][0]
    with gzip.open(crisp_entry["output"]["path"], "rt") as stream:
        raw_pages = [json.loads(line) for line in stream]
    assert raw_pages[0]["rule"] == RULE and raw_pages[0]["reading_method"] == READING_METHOD
    raw_pages[0]["records"][0]["values"]["funds_available"] = "1000.01"
    changed = tmp_path / "tampered.pages.jsonl.gz"
    with gzip.open(changed, "wt") as stream:
        for p in raw_pages:
            stream.write(json.dumps(p) + "\n")
    crisp_entry = {**crisp_entry, "output": pin(changed)}
    with pytest.raises(ValueError, match="digest differs|exact retained input"):
        list(pages(crisp_src, crisp_entry))


_LOCAL_RUN_DIR = Path(
    "/Users/mikewolfd/.gemini/antigravity/brain/5a1b3bd1-e467-47ab-86e0-485c43a8c7b1/scratch/ss-p8da-run"
)
_LOCAL_ARCHIVE_ROOT = Path("/Users/mikewolfd/Work/corpora/spicyregs/raw")


@pytest.mark.skipif(
    not (_LOCAL_RUN_DIR / "senate_pre2011_summaries_68pg_final_receipt.json").is_file()
    or not (_LOCAL_ARCHIVE_ROOT / "objects").is_dir(),
    reason="Local 68-page pre-2011 fast-ocr scratch receipt is not present in CI",
)
def test_local_68pg_receipt_reconciles_exact_311_crisp_rows_and_honest_jbig2_quarantine():
    """Verify exact counts against the real 68-page $0 fast-ocr run without mutating scratch."""
    receipt = json.loads((_LOCAL_RUN_DIR / "senate_pre2011_summaries_68pg_final_receipt.json").read_text())
    render_manifest = json.loads((_LOCAL_RUN_DIR / "render_manifest.json").read_text())
    receipt_pin = pin(_LOCAL_RUN_DIR / "senate_pre2011_summaries_68pg_final_receipt.json")

    by_key: dict[tuple[str, str, str, str], dict[int, dict[str, Any]]] = {}
    for entry in render_manifest:
        key = (entry["period_start"], entry["period_end"], entry["document_number"], entry["printed_label"])
        by_key.setdefault(key, {})[int(entry["part_number"])] = entry

    scan_classes = {item["document_number"]: item["scan_class"] for item in receipt["by_period"]}
    ov_by_page: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ov in receipt["audited_crisp_resolutions"]:
        ov_by_page.setdefault((ov["document_number"], ov["printed_label"]), []).append(ov)
    pb_by_page: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for pb in receipt["gpo_source_print_blank_cells"]:
        pb_by_page.setdefault((pb["document_number"], pb["printed_label"]), []).append(pb)

    crisp_rows = 0
    crisp_pages = 0
    jbig2_pages = 0
    jbig2_illegible = 0
    jbig2_quarantined_rows = 0
    gpo_blank_rows = 0
    override_rows = 0

    for (p_start, p_end, docno, label), parts in sorted(by_key.items()):
        p1, p2 = parts[1], parts[2]
        wspecs: list[dict[str, Any]] = []
        wdigests: dict[str, str] = {}
        for wl, pnum, ckind, jpath in [
            ("P1_full", 1, "full_page", _LOCAL_RUN_DIR / "ocr_pages" / f"{p1['page_id']}.json"),
            ("P2_full", 2, "full_page", _LOCAL_RUN_DIR / "ocr_pages" / f"{p2['page_id']}.json"),
            ("P1_tight", 1, "tight_crop", _LOCAL_RUN_DIR / "ocr_pages_tight_crop" / f"{p1['page_id']}.json"),
            ("P2_tight", 2, "tight_crop", _LOCAL_RUN_DIR / "ocr_pages_tight_crop" / f"{p2['page_id']}.json"),
        ]:
            if jpath.is_file():
                wpin = pin(jpath)
                wspecs.append({"label": wl, "part_number": pnum, "capture_kind": ckind, "capture_pin": wpin})
                wdigests[wl] = wpin["sha256"]

        primary_parsed = parse_witness_capture(
            "P1_full", (_LOCAL_RUN_DIR / "ocr_pages" / f"{p1['page_id']}.json").read_bytes()
        )
        raw_sha = "sha256:" + p1["sha256"]
        phys = int(p1["physical_page"])
        ovs = [
            {
                "schema": OVERRIDE_SCHEMA,
                "method": "manual_visual_review",
                "source_sha256": raw_sha,
                "source_page": phys,
                "printed_page": label,
                "row_ordinal": int(ov["row_ordinal"]),
                "basis": ov["basis"],
                "note": ov.get("note", ""),
                "crop_pin": pin(Path(ov["crop_path"])),
                "independent_review_sha256": receipt_pin["sha256"],
                "independent_review_pin": receipt_pin,
                "witness_sha256s": dict(wdigests),
                "original_witness_values": dict(primary_parsed.rows[int(ov["row_ordinal"])].values),
                "gpo_print_blank": bool(ov.get("gpo_print_blank", False)),
                "resolved_values": {r: ov["resolved_values"][r] for r in APPROPRIATION_MONEY_ROLES},
            }
            for ov in ov_by_page.get((docno, label), ())
        ]
        ov_pb_ords = {int(ov["row_ordinal"]) for ov in ov_by_page.get((docno, label), ()) if ov.get("gpo_print_blank")}
        pbs = []
        for pb in pb_by_page.get((docno, label), ()):
            ords = [i for i, r in enumerate(primary_parsed.rows) if r.money_cells["unexpended_balance"].is_blank]
            assert len(ords) == 1
            if ords[0] in ov_pb_ords:
                continue
            pbs.append(
                {
                    "schema": PRINT_BLANK_SCHEMA,
                    "method": "visual_source_print_verification",
                    "source_sha256": raw_sha,
                    "source_page": phys,
                    "printed_page": label,
                    "row_ordinal": ords[0],
                    "blank_column": "unexpended_balance",
                    "page_image_pin": pin(Path(pb["png_proof"])),
                    "independent_review_sha256": receipt_pin["sha256"],
                    "independent_review_pin": receipt_pin,
                    "witness_sha256s": dict(wdigests),
                }
            )

        page = reconcile_senate_summary_page(
            source={
                "source_sha256": raw_sha,
                "source_byte_size": Path(p1["raw_object_path"]).stat().st_size,
                "physical_page_count": 2000,
                "period_start": p_start,
                "period_end": p_end,
            },
            source_page=phys,
            printed_page=label,
            witnesses=wspecs,
            overrides=ovs,
            gpo_print_blanks=pbs,
            scan_class=scan_classes[docno],
        )
        validate_local_ocr_senate_summary_page(page)
        if scan_classes[docno] == "crisp_recoverable":
            assert page["status"].startswith("summary_read_from_local_ocr")
            crisp_pages += 1
            crisp_rows += len(page["records"])
            gpo_blank_rows += page["ocr_reconciliation"]["gpo_print_blank_row_count"]
            override_rows += page["ocr_reconciliation"]["reviewed_override_row_count"]
        else:
            assert page["records"] == []
            jbig2_pages += 1
            if page["status"] == "ocr_quarantined_illegible_source":
                jbig2_illegible += 1
            else:
                assert page["status"] == "ocr_quarantined_jbig2"
                jbig2_quarantined_rows += len(page["quarantined_rows"])

    assert (crisp_pages, crisp_rows) == (22, 311)
    assert gpo_blank_rows + sum(1 for ov in receipt["audited_crisp_resolutions"] if ov.get("gpo_print_blank")) == 3
    assert override_rows == len(receipt["audited_crisp_resolutions"])
    assert (jbig2_pages, jbig2_illegible) == (12, 1)
    # Stricter leading-zero-grouped rejection catches 66 JBIG2 quarantined rows (>= 62 in receipt).
    assert jbig2_quarantined_rows >= 62
