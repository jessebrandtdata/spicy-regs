"""Unit, planted-error, tamper-evident, multipart, and DuckDB consumer tests for pre-2011 Senate ledger OCR."""

from __future__ import annotations

import copy
import gzip
import json
import os
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pymupdf
import pytest

from spicy_docs.reading.disbursement_ocr_tables import parse_disbursement_ocr_page
from spicy_regs import mcp_server
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.congressional_disbursement_pages import pin, processing_inputs, read_pages
from spicy_regs.pipelines.congressional_disbursement_tables import build
from spicy_regs.pipelines.congressional_disbursements import acquire_selection
from spicy_regs.pipelines.disbursement_page_profiles import read_retained_observation, validate_page_content
from spicy_regs.pipelines.senate_pre2011_ledger_ocr import (
    MULTIPART_COVERAGE_SCHEMA,
    QUALIFICATION_SCHEMA,
    QUALIFICATION_STATUS_ACCEPTED,
    QUALIFICATION_STATUS_EXCLUDED_ROLE,
    QUALIFICATION_STATUS_PENDING,
    QUALIFICATION_STATUS_QUARANTINED,
    READING_METHOD,
    RULE,
    STATUS_DUPLICATE_RESCAN,
    STATUS_LEDGER_READ,
    STATUS_NON_FINANCIAL,
    STATUS_OFFICE_SUMMARY_ONLY,
    STATUS_PENDING_LOCAL_OCR,
    STATUS_QUARANTINED,
    STATUS_SECTION_A,
    STATUS_SECTION_D,
    compute_page_counts,
    extract_senate_ocr_page_context,
    interpret_local_ocr_senate_ledger_page,
    read_retained_local_ocr_senate_ledger,
    thresholds_from_mapping,
    validate_local_ocr_senate_ledger_page,
    verify_local_ocr_ledger_stream_continuity,
    verify_multipart_disjoint_coverage,
    verify_source_part_coverage,
)
from spicy_regs.pipelines.senate_pre2011_pagination import (
    MAIL_STATUS_NORMALIZED_ATTESTED,
    MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD,
    MailHeadingAnomalyAttestation,
    load_and_verify_volume_page_map,
)
from spicy_regs.schemas.senate_disbursements import TABLES
from spicy_regs.source_evidence import verify_evidence
from spicy_regs.transforms.disbursement_pdf_tables import pages
from tests.generation_fakes import download_generation

_OFFICE_SUMMARY_TABLE = (
    "<table><thead><tr>"
    "<th>DESCRIPTION</th>"
    "<th>NET FUNDS AVAILABLE AS OF 04/01/2008 ($)</th>"
    "<th>NET EXPENDITURES FOR THE PERIOD OF 04/01/2008 THRU 09/30/2008 ($)</th>"
    "<th>TOTAL FUNDING YTD ($)</th>"
    "</tr></thead><tbody>"
    "<tr><td>Authorization</td><td>$1,000.00</td><td></td><td></td></tr>"
    "<tr><td>Supplementals</td><td>0.00</td><td></td><td></td></tr>"
    "<tr><td>Transfers</td><td>0.00</td><td></td><td></td></tr>"
    "<tr><td>Resc / Withdrawals</td><td>0.00</td><td></td><td></td></tr>"
    "<tr><td>Net Payroll Expenses</td><td></td><td>-400.00</td><td>-400.00</td></tr>"
    "<tr><td>Travel and Transportation of Persons</td><td></td><td>-150.00</td><td>-150.00</td></tr>"
    "<tr><td>ORGANIZATION TOTALS</td><td>$1,000.00</td><td>-$550.00</td><td>-$550.00</td></tr>"
    "<tr><td>UNEXPENDED BALANCE AS OF 09/30/2008</td><td></td><td></td><td>$450.00</td></tr>"
    "</tbody></table>"
)

_OFFICE_SUMMARY_IMBALANCED = _OFFICE_SUMMARY_TABLE.replace("$450.00", "$999.99")

_LEDGER_HEADER = (
    "<thead><tr>"
    "<th>DOCUMENT NO.</th><th>DATE POSTED</th><th>PAYEE NAME</th>"
    "<th>OBLIGATION/SERVICE DATES</th><th></th><th>DESCRIPTION</th><th>AMOUNT ($)</th>"
    "</tr></thead><tbody>"
    "<tr><td></td><td></td><td></td><td>START</td><td>END</td><td></td><td></td></tr>"
)


def _ocr_json_bytes(
    text: str,
    *,
    p05_logprob: float = -0.0005,
    min_window_logprob: float = -0.05,
    low_conf_frac: float = 0.0002,
    finish_reason: str | None = "stop",
    omit_confidence: bool = False,
) -> bytes:
    payload: dict[str, Any] = {"text": text, "metadata": {}}
    if finish_reason is not None:
        payload["finish_reason"] = finish_reason
    if not omit_confidence:
        payload["metadata"]["logprob_confidence"] = {
            "p05_logprob": p05_logprob,
            "min_window_logprob": min_window_logprob,
            "low_conf_frac": low_conf_frac,
        }
    return (json.dumps(payload, indent=2) + "\n").encode("utf-8")


def _write_pin(path: Path, body: bytes) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return pin(path)


def _make_pdf_bytes(label: str, num_pages: int) -> bytes:
    with pymupdf.open() as doc:
        for i in range(num_pages):
            page = doc.new_page(width=792, height=612)
            page.insert_text((36, 48), f"Synthetic Senate Ledger {label} physical page {i + 1}")
        return doc.tobytes()


def _pm_row(
    *,
    source_id: str,
    part_number: int,
    physical_page: int,
    printed_label: str | None,
    section: str,
    page_role: str = "ledger_or_summary",
    canonical_for_extraction: bool = True,
    repeat_block_id: str | None = None,
    repeat_pass: int | None = None,
) -> dict[str, Any]:
    return {
        "source_id": source_id,
        "document_number": "S. Doc. 110-19",
        "part_number": part_number,
        "physical_page": physical_page,
        "printed_label": printed_label,
        "printed_roman": None,
        "section": section,
        "page_role": page_role,
        "label_evidence": "vision_and_embedded_exact" if printed_label else "front_matter_unlabeled",
        "vision_label": printed_label,
        "embedded_label": printed_label,
        "repeat_block_id": repeat_block_id,
        "repeat_pass": repeat_pass,
        "canonical_for_extraction": canonical_for_extraction,
        "anomaly_flags": [],
    }


def _source_desc(
    *,
    source_id: str = "senate-2008-04-01-pdf-part-1",
    source_sha256: str = "sha256:" + "a" * 64,
    physical_page_count: int = 20,
    period_start: str = "2008-04-01",
    period_end: str = "2008-09-30",
) -> dict[str, Any]:
    return {
        "id": source_id,
        "source_sha256": source_sha256,
        "source_byte_size": 2048,
        "physical_page_count": physical_page_count,
        "period_start": period_start,
        "period_end": period_end,
    }


def test_context_extraction_handles_observed_ocr_orderings_and_fails_closed_on_missing_office():
    # 1. Observed OCR ordering where DETAILED AND SUMMARY sits between office and Funding Year.
    text1 = (
        "Digitized by Google\n\n"
        "SENATOR ORRIN G. HATCH\n\n"
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        "Funding Year 2008-2010\n\n"
        "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\n"
        "B-1076\n"
    )
    res1 = extract_senate_ocr_page_context(parse_disbursement_ocr_page(text1), authoritative_printed_page="B-1076")
    assert res1["stated"] is True
    assert res1["context_basis"] == "printed_on_page"
    assert res1["context"]["office"] == "SENATOR ORRIN G. HATCH"
    assert res1["context"]["funding_year"] == "2008"
    assert res1["context"]["funding_year_end"] == "2010"
    assert res1["context"]["appropriation_title"] == "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT"
    assert res1["issues"] == []

    # 2. Missing shaded office banner (like S. Doc. 112-2 Pt 1 p0124 / p0416): MUST fail closed!
    text2 = (
        "Digitized by Google\n\n"
        "Funding Year 2011\n\n"
        "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n\n"
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\n"
        "B-397\n"
    )
    res2 = extract_senate_ocr_page_context(parse_disbursement_ocr_page(text2), authoritative_printed_page="B-397")
    assert res2["stated"] is True
    assert res2["context_basis"] == "unresolved"
    assert res2["context"]["office"] is None
    assert res2["context"]["funding_year"] == "2011"
    assert res2["context"]["appropriation_title"] == "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT"
    assert "office_context_unresolved" in res2["issues"]

    # 3. Committee page without Funding Year line (EXPENSES OF INQUIRIES AND INVESTIGATIONS).
    text3 = (
        "COMMITTEE ON THE JUDICIARY\n\n"
        "S. RES. 89\n\n"
        "EXPENSES OF INQUIRIES AND INVESTIGATIONS\n\n"
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\n"
        "B-512\n"
    )
    res3 = extract_senate_ocr_page_context(parse_disbursement_ocr_page(text3), authoritative_printed_page="B-512")
    assert res3["stated"] is True
    assert res3["context_basis"] == "printed_on_page"
    assert res3["context"]["office"] == "COMMITTEE ON THE JUDICIARY"
    assert res3["context"]["account_label"] == "S. RES. 89"
    assert res3["context"]["funding_year"] is None
    assert res3["context"]["appropriation_title"] == "EXPENSES OF INQUIRIES AND INVESTIGATIONS"

    # 4. Continuation page without office header.
    text4 = (
        "Digitized by Google\n\n"
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D100</td><td>05/01/2008</td><td>ACME CORP</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>OFFICE SUPPLIES</td><td>42.50</td></tr></tbody></table>\n\nB-1077\n"
    )
    res4 = extract_senate_ocr_page_context(parse_disbursement_ocr_page(text4), authoritative_printed_page="B-1077")
    assert res4["stated"] is False
    assert res4["context_basis"] == "unresolved"


def test_ledger_interpretation_maps_payroll_vouchers_stacked_subtotals_credits_and_excludes_summary():
    ledger_rows = (
        # Payroll row with merged blank START/END column (6 cols -> repaired!)
        "<tr><td></td><td></td><td>DOE JANE A</td><td></td><td>STAFF ASSISTANT</td><td>400.00</td></tr>"
        # Payroll subtotal
        "<tr><td></td><td></td><td></td><td></td><td></td><td>PERSONNEL COMP. FULL-TIME PERMANENT</td><td>400.00</td></tr>"
        # Multi-line travel voucher header + two priced continuations + itinerary description continuation
        "<tr><td>DTRV20800101</td><td>05/12/2008</td><td>SMITH JOHN B</td>"
        "<td>05/01/2008</td><td>05/03/2008</td><td>WASHINGTON DC TO BOSTON AND RETURN</td><td></td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>STAFF PER DIEM</td><td>125.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>STAFF TRANSPORTATION</td><td>75.00</td></tr>"
        # Stacked single-voucher amount cell (2 lines)
        "<tr><td>DTRV20800102</td><td>05/15/2008</td><td>LEE ALICE C</td>"
        "<td>05/04/2008</td><td>05/05/2008</td><td>STAFF PER DIEM<br>STAFF TRANSPORTATION</td>"
        "<td>40.00<br>60.00</td></tr>"
        # Negative credit adjustment
        "<tr><td>DTRV20800103</td><td>05/20/2008</td><td>DELTA AIR LINES</td>"
        "<td>05/04/2008</td><td>05/05/2008</td><td>AIRLINE TICKET REFUND</td><td>-150.00</td></tr>"
        # Category subtotal
        "<tr><td></td><td></td><td></td><td></td><td></td><td>TRAVEL AND TRANSPORTATION OF PERSONS</td><td>150.00</td></tr>"
    )
    html = (
        "Digitized by Google\n\n"
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        "SENATOR JANE EXAMPLE\n\n"
        "Funding Year 2008\n\n"
        "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\n"
        f"<table>{_LEDGER_HEADER}{ledger_rows}</tbody></table>\n\n"
        "B-10\n"
    )
    page = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=5,
        printed_page="B-10",
        section="B",
        capture_bytes=_ocr_json_bytes(html),
    )
    validate_local_ocr_senate_ledger_page(page)

    assert page["status"] == STATUS_LEDGER_READ
    assert page["context_basis"] == "printed_on_page"
    assert page["context"]["office"] == "SENATOR JANE EXAMPLE"
    assert page["context"]["funding_year"] == "2008"
    assert page["ocr_audit"]["office_summary_tables_excluded"] == 1

    # Zero office summary rows leaked into records! Only the 7 priced ledger rows appear
    # (voucher_header opens group without emitting a null-amount row).
    recs = page["records"]
    assert len(recs) == 7
    assert [r["row_kind"] for r in recs] == [
        "payroll",
        "subtotal",
        "transaction",
        "transaction",
        "transaction",
        "transaction",
        "subtotal",
    ]
    assert [r["amount"] for r in recs] == ["400.00", "400.00", "125.00", "75.00", "100.00", "-150.00", "150.00"]

    # Payroll row repair preserved
    assert recs[0]["payee"] == "DOE JANE A"
    assert recs[0]["document"] is None and recs[0]["date_posted"] is None
    assert any(rep["rule"] == "senate-lower-ledger-start-end-blank-merge" for rep in recs[0]["repairs"])

    # Multi-line voucher header inheritance + group_notes + verbatim raw_fields!
    child1, child2 = recs[2], recs[3]
    assert child1["document"] == "DTRV20800101" and child2["document"] == "DTRV20800101"
    assert child1["date_posted"] == "2008-05-12" and child2["date_posted"] == "2008-05-12"
    assert child1["payee"] == "SMITH JOHN B" and child2["payee"] == "SMITH JOHN B"
    assert child1["service_start"] == "2008-05-01" and child1["service_end"] == "2008-05-03"
    assert child1["group_origin"] == child2["group_origin"] == {"source_page": 5, "line": 4}
    assert child1["payee_origin"]["rule"] == "voucher-group-inheritance"
    assert child1["raw_fields"]["document"] == "" and child1["raw_fields"]["payee"] == ""
    assert child1["group_notes"] == "WASHINGTON DC TO BOSTON AND RETURN"
    assert child2["group_notes"] == "WASHINGTON DC TO BOSTON AND RETURN"

    # Stacked voucher keeps summed exact Decimal and component_amounts witness in repairs!
    stacked = recs[4]
    assert stacked["document"] == "DTRV20800102" and stacked["amount"] == "100.00"
    assert any(
        rep["rule"] == "senate-ledger-stacked-voucher-amounts" and rep["component_amounts"] == "40.00|60.00"
        for rep in stacked["repairs"]
    )

    # Negative credit preserved verbatim
    assert recs[5]["amount"] == "-150.00" and recs[5]["payee"] == "DELTA AIR LINES"

    # Subtotals never inherit voucher metadata
    assert recs[1]["group_origin"] is None and recs[1]["document"] is None
    assert recs[6]["group_origin"] is None and recs[6]["description"] == "TRAVEL AND TRANSPORTATION OF PERSONS"


def test_strict_date_validation_flags_malformed_and_out_of_period_dates_without_guessing():
    ledger_rows = (
        # Single-digit day (missing digit -> NEVER guess 08 vs 18 vs 28!)
        "<tr><td>D1</td><td>06/2/2008</td><td>ACME</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>SUPPLIES</td><td>10.00</td></tr>"
        # Out-of-period posted date + service after report period + reversed service dates
        "<tr><td>D2</td><td>10/15/2008</td><td>ACME</td><td>10/20/2008</td><td>10/05/2008</td>"
        "<td>SUPPLIES</td><td>20.00</td></tr>"
        # OCR speck '.' in payroll service_start
        "<tr><td></td><td></td><td>BAUER THOMAS</td><td>.</td><td></td><td>STAFF</td><td>30.00</td></tr>"
    )
    html = f"<table>{_LEDGER_HEADER}{ledger_rows}</tbody></table>\n\nB-22\n"
    page = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=6,
        printed_page="B-22",
        section="B",
        capture_bytes=_ocr_json_bytes(html),
    )
    validate_local_ocr_senate_ledger_page(page)
    r0, r1, r2 = page["records"]
    assert r0["date_posted"] is None
    assert r0["raw_fields"]["date_posted"] == "06/2/2008"
    assert "invalid_date_posted" in r0["issues"]

    assert r1["date_posted"] == "2008-10-15"
    assert "posted_date_outside_report_period" in r1["issues"]
    assert "service_after_report_period" in r1["issues"]
    assert "reversed_service_dates" in r1["issues"]

    assert r2["service_start"] is None
    assert r2["raw_fields"]["service_start"] == "."
    assert "invalid_service_start" in r2["issues"]


def test_fail_closed_quarantine_and_office_summary_only_and_threshold_floors():
    clean_ledger_html = (
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D1</td><td>05/01/2008</td><td>ACME</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>SUPPLIES</td><td>50.00</td></tr></tbody></table>\n\nB-30\n"
    )

    # 1. Low OCR confidence -> quarantined, 0 records!
    q_low = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=7,
        printed_page="B-30",
        capture_bytes=_ocr_json_bytes(clean_ledger_html, p05_logprob=-0.02),
    )
    validate_local_ocr_senate_ledger_page(q_low)
    assert q_low["status"] == STATUS_QUARANTINED and q_low["records"] == []

    # 2. Non-stop finish_reason -> quarantined, 0 records!
    q_len = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=7,
        printed_page="B-30",
        capture_bytes=_ocr_json_bytes(clean_ledger_html, finish_reason="length"),
    )
    validate_local_ocr_senate_ledger_page(q_len)
    assert q_len["status"] == STATUS_QUARANTINED and q_len["records"] == []
    assert "ocr_finish_reason_length" in q_len["issues"]

    # 3. Missing logprob confidence metadata -> quarantined, 0 records!
    q_noconf = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=7,
        printed_page="B-30",
        capture_bytes=_ocr_json_bytes(clean_ledger_html, omit_confidence=True),
    )
    validate_local_ocr_senate_ledger_page(q_noconf)
    assert q_noconf["status"] == STATUS_QUARANTINED and q_noconf["records"] == []
    assert "missing_ocr_confidence_metadata" in q_noconf["issues"]

    # 4. Unknown table (corrupted PAYER NAME header) -> quarantined, 0 records!
    unknown_html = clean_ledger_html.replace("PAYEE NAME", "PAYER NAME")
    q_unk = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=7,
        printed_page="B-30",
        capture_bytes=_ocr_json_bytes(unknown_html),
    )
    validate_local_ocr_senate_ledger_page(q_unk)
    assert q_unk["status"] == STATUS_QUARANTINED and q_unk["records"] == []
    assert "unexpected_or_unclassified_table_kind" in q_unk["issues"]

    # 5. Imbalanced office summary on same page as clean ledger -> quarantined, 0 records!
    imbal_html = f"{_OFFICE_SUMMARY_IMBALANCED}\n\n{clean_ledger_html}"
    q_imbal = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=7,
        printed_page="B-30",
        capture_bytes=_ocr_json_bytes(imbal_html),
    )
    validate_local_ocr_senate_ledger_page(q_imbal)
    assert q_imbal["status"] == STATUS_QUARANTINED and q_imbal["records"] == []

    # 6. Office summary ONLY (zero lower-ledger activity) -> local_ocr_office_summary_only, 0 records!
    summary_only_html = (
        "MAJORITY WHIP (D)\n\nFunding Year 2008\n\nSALARIES, OFFICERS AND EMPLOYEES, SENATE\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\nB-63\n"
    )
    so = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=8,
        printed_page="B-63",
        capture_bytes=_ocr_json_bytes(summary_only_html),
    )
    validate_local_ocr_senate_ledger_page(so)
    assert so["status"] == STATUS_OFFICE_SUMMARY_ONLY and so["records"] == []
    assert so["context"]["office"] == "MAJORITY WHIP (D)"
    assert so["ocr_audit"]["office_summary_tables_excluded"] == 1

    # 7. Weakened thresholds MUST be refused!
    with pytest.raises(ValueError, match="weakened p05"):
        thresholds_from_mapping({"p05_logprob_quarantine_threshold": -0.05})
    with pytest.raises(ValueError, match="non-zero balance_tolerance"):
        thresholds_from_mapping({"balance_tolerance": "0.05"})
    with pytest.raises(ValueError, match="duplicate-table"):
        thresholds_from_mapping({"quarantine_on_duplicate_tables": False})
    with pytest.raises(ValueError, match="disabled min_window"):
        thresholds_from_mapping({"min_window_logprob_quarantine_threshold": None})


def test_carried_context_verification_and_tamper_refusals(tmp_path):
    origin_html = (
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        "SENATOR PATRICK LEAHY\n\n"
        "Funding Year 2008\n\n"
        "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\n"
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D1</td><td>05/01/2008</td><td>ACME</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>SUPPLIES</td><td>25.00</td></tr></tbody></table>\n\nB-10\n"
    )
    cont_html = (
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D2</td><td>05/02/2008</td><td>STAPLES</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>PAPER</td><td>15.00</td></tr></tbody></table>\n\nB-11\n"
    )
    origin_bytes = _ocr_json_bytes(origin_html)
    origin_pin = _write_pin(tmp_path / "origin.json", origin_bytes)
    cont_bytes = _ocr_json_bytes(cont_html)

    good_carry = {
        "origin_source_page": 5,
        "origin_printed_page": "B-10",
        "origin_witness": {"sha256": origin_pin["sha256"], "bytes": origin_pin["bytes"]},
        "office": "SENATOR PATRICK LEAHY",
        "account_label": None,
        "funding_year": "2008",
        "funding_year_end": None,
        "appropriation_title": "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT",
    }

    page = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(),
        source_page=6,
        printed_page="B-11",
        section="B",
        capture_bytes=cont_bytes,
        carried_context=good_carry,
        carried_context_origin_bytes=origin_bytes,
    )
    validate_local_ocr_senate_ledger_page(page)
    assert page["context_basis"] == "contiguous_local_ocr_section"
    assert page["context"]["office"] == "SENATOR PATRICK LEAHY"
    assert page["context_origin"]["origin_source_page"] == 5

    # Tampered office name in carried_context -> refused!
    with pytest.raises(ValueError, match="differ from re-parsed origin"):
        interpret_local_ocr_senate_ledger_page(
            source=_source_desc(),
            source_page=6,
            printed_page="B-11",
            capture_bytes=cont_bytes,
            carried_context={**good_carry, "office": "SENATOR FAKE"},
            carried_context_origin_bytes=origin_bytes,
        )

    # Attempting to attach carried_context to a page that declares a new office section -> refused!
    with pytest.raises(ValueError, match="declares its own Senate office section"):
        interpret_local_ocr_senate_ledger_page(
            source=_source_desc(),
            source_page=6,
            printed_page="B-11",
            capture_bytes=origin_bytes,
            carried_context=good_carry,
            carried_context_origin_bytes=origin_bytes,
        )

    # Quarantined origin page -> refused!
    bad_origin_bytes = _ocr_json_bytes(origin_html, p05_logprob=-0.05)
    bad_origin_pin = _write_pin(tmp_path / "bad_origin.json", bad_origin_bytes)
    with pytest.raises(ValueError, match="not auto_qualified"):
        interpret_local_ocr_senate_ledger_page(
            source=_source_desc(),
            source_page=6,
            printed_page="B-11",
            capture_bytes=cont_bytes,
            carried_context={
                **good_carry,
                "origin_witness": {"sha256": bad_origin_pin["sha256"], "bytes": bad_origin_pin["bytes"]},
            },
            carried_context_origin_bytes=bad_origin_bytes,
        )


def test_section_d_mail_heading_audit_normalizes_attested_and_quarantines_unattested(tmp_path):
    ev_pin = _write_pin(tmp_path / "evidence.json", b'{"verified": true}\n')
    src = _source_desc(period_start="2010-10-01", period_end="2011-03-31")
    sec_d_html = (
        "OFFICIAL MAIL ALLOCATIONS AND MASS MAIL VOLUMES AND COSTS FOR THE QUARTER ENDING 03/31/2010\n\n"
        "<table><thead><tr><th>OFFICE</th><th>TOTAL PIECES</th><th>TOTAL COSTS</th></tr></thead>"
        "<tbody><tr><td>SENATOR TEST</td><td>100</td><td>42.00</td></tr></tbody></table>\n\nD-6\n"
    )
    att = MailHeadingAnomalyAttestation(
        anomaly_id="sdoc112-2-pt2-d6-stale-year",
        source_sha256=src["source_sha256"],
        physical_page=10,
        printed_label="D-6",
        expected_literal_date="03/31/2010",
        normalized_quarter_end="2011-03-31",
        evidence_pin=ev_pin,
    )
    page_ok = interpret_local_ocr_senate_ledger_page(
        source=src,
        source_page=10,
        printed_page="D-6",
        section="D",
        capture_bytes=_ocr_json_bytes(sec_d_html),
        mail_heading_attestations=[att],
    )
    validate_local_ocr_senate_ledger_page(page_ok)
    assert page_ok["status"] == STATUS_SECTION_D and page_ok["records"] == []
    assert page_ok["ocr_audit"]["mail_heading_audit"]["status"] == MAIL_STATUS_NORMALIZED_ATTESTED
    assert page_ok["ocr_audit"]["mail_heading_audit"]["normalized_quarter_end"] == "2011-03-31"
    assert page_ok["ocr_audit"]["mail_heading_audit"]["literal_heading_date"] == "03/31/2010"

    # Without attestation -> fails closed with quarantined_date_outside_report_period!
    page_unatt = interpret_local_ocr_senate_ledger_page(
        source=src,
        source_page=10,
        printed_page="D-6",
        section="D",
        capture_bytes=_ocr_json_bytes(sec_d_html),
        mail_heading_attestations=[],
    )
    validate_local_ocr_senate_ledger_page(page_unatt)
    assert page_unatt["status"] == STATUS_SECTION_D and page_unatt["records"] == []
    assert page_unatt["ocr_audit"]["mail_heading_audit"]["status"] == MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD
    assert MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD in page_unatt["issues"]


def test_end_to_end_multipart_generation_verify_evidence_and_mcp_duckdb_readback(tmp_path, monkeypatch):
    """Part I and Part II sharing 2008-04-01..2008-09-30 pass full generation, custody, and DuckDB readback."""
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    pdf1_bytes = _make_pdf_bytes("Part1", 6)
    pdf2_bytes = _make_pdf_bytes("Part2", 4)
    url1 = "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=TESTPART0001&output=pdf"
    url2 = "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=TESTPART0002&output=pdf"

    raw_sel = tmp_path / "raw_selection.json"
    base_sel = {
        "schema": "congressional-disbursement-selection/1",
        "files": [
            {
                "id": "senate-2008-04-01-pdf-part-1",
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": url1,
                "period_start": "2008-04-01",
                "period_end": "2008-09-30",
            },
            {
                "id": "senate-2008-04-01-pdf-part-2",
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": url2,
                "period_start": "2008-04-01",
                "period_end": "2008-09-30",
            },
        ],
    }
    raw_sel.write_text(json.dumps(base_sel))
    acquired = acquire_selection(
        raw_sel,
        tmp_path / "acquired",
        archive_root=tmp_path / "raw",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                content=pdf1_bytes if "TESTPART0001" in str(req.url) else pdf2_bytes,
                headers={"Content-Type": "application/pdf"},
            )
        ),
    )
    src1, src2 = acquired["files"]
    src1["physical_page_count"] = 6
    src2["physical_page_count"] = 4

    # Part 1 map (6 physical pages):
    #   p1: front_matter (non-financial)
    #   p2: A-1 (Section A separate family)
    #   p3: B-1 canonical (office header + payroll + voucher + credit + subtotal)
    #   p4: B-2 canonical (contiguous continuation page inheriting office from p3!)
    #   p5: B-1 Pass 2 duplicate rescan (excluded_rescan!)
    #   p6: B-3 canonical (quarantined low-confidence OCR -> 0 rows!)
    pm1_rows = [
        _pm_row(
            source_id=src1["id"],
            part_number=1,
            physical_page=1,
            printed_label=None,
            section="front_matter",
            page_role="front_cover_or_prelim",
            canonical_for_extraction=False,
        ),
        _pm_row(source_id=src1["id"], part_number=1, physical_page=2, printed_label="A-1", section="A"),
        _pm_row(
            source_id=src1["id"],
            part_number=1,
            physical_page=3,
            printed_label="B-1",
            section="B",
            repeat_block_id="blk-1",
            repeat_pass=1,
        ),
        _pm_row(source_id=src1["id"], part_number=1, physical_page=4, printed_label="B-2", section="B"),
        _pm_row(
            source_id=src1["id"],
            part_number=1,
            physical_page=5,
            printed_label="B-1",
            section="B",
            canonical_for_extraction=False,
            repeat_block_id="blk-1",
            repeat_pass=2,
        ),
        _pm_row(source_id=src1["id"], part_number=1, physical_page=6, printed_label="B-3", section="B"),
    ]
    pm1_pin = _write_pin(tmp_path / "maps/part1.jsonl", ("\n".join(json.dumps(r) for r in pm1_rows) + "\n").encode())

    # Part 2 map (4 physical pages):
    #   p1: A-1 (overlapping Section A allowed because Section A emits 0 ledger rows!)
    #   p2: B-1001 canonical (office header + transaction)
    #   p3: B-1002 canonical (pending local OCR)
    #   p4: D-1 canonical (Section D mail allocations -> 0 ledger rows!)
    pm2_rows = [
        _pm_row(source_id=src2["id"], part_number=2, physical_page=1, printed_label="A-1", section="A"),
        _pm_row(source_id=src2["id"], part_number=2, physical_page=2, printed_label="B-1001", section="B"),
        _pm_row(source_id=src2["id"], part_number=2, physical_page=3, printed_label="B-1002", section="B"),
        _pm_row(source_id=src2["id"], part_number=2, physical_page=4, printed_label="D-1", section="D"),
    ]
    pm2_pin = _write_pin(tmp_path / "maps/part2.jsonl", ("\n".join(json.dumps(r) for r in pm2_rows) + "\n").encode())
    review_pin = _write_pin(tmp_path / "review.json", b'{"schema":"test-review/1"}\n')

    # Write OCR captures
    p1_b1_bytes = _ocr_json_bytes(
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        "SENATOR TEST ONE\n\nFunding Year 2008\n\nSENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n\n"
        f"{_OFFICE_SUMMARY_TABLE}\n\n"
        f"<table>{_LEDGER_HEADER}"
        "<tr><td></td><td></td><td>STAFF ONE</td><td></td><td>AIDE</td><td>1,000.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>PERSONNEL COMP. FULL-TIME PERMANENT</td><td>1,000.00</td></tr>"
        "<tr><td>DV001</td><td>05/10/2008</td><td>AIRLINE INC</td><td>05/01/2008</td><td>05/02/2008</td>"
        "<td>DC TO NYC AND RETURN</td><td></td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>STAFF TRANSPORTATION</td><td>250.00</td></tr>"
        "<tr><td>DV002</td><td>05/15/2008</td><td>AIRLINE INC</td><td>05/01/2008</td><td>05/02/2008</td>"
        "<td>REFUND</td><td>-50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>TRAVEL AND TRANSPORTATION OF PERSONS</td><td>200.00</td></tr>"
        "</tbody></table>\n\nB-1\n"
    )
    p1_b1_pin = _write_pin(tmp_path / "ocr/p1_b1.json", p1_b1_bytes)

    p1_b2_bytes = _ocr_json_bytes(
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>DV003</td><td>06/01/2008</td><td>OFFICE DEPOT</td><td>05/20/2008</td><td>05/21/2008</td>"
        "<td>SUPPLIES</td><td>75.25</td></tr></tbody></table>\n\nB-2\n"
    )
    p1_b2_pin = _write_pin(tmp_path / "ocr/p1_b2.json", p1_b2_bytes)

    p1_b3_bytes = _ocr_json_bytes(
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>DV004</td><td>06/02/2008</td><td>BAD OCR</td><td>05/20/2008</td><td>05/21/2008</td>"
        "<td>SUPPLIES</td><td>999.99</td></tr></tbody></table>\n\nB-3\n",
        p05_logprob=-0.05,
    )
    p1_b3_pin = _write_pin(tmp_path / "ocr/p1_b3.json", p1_b3_bytes)

    p2_b1001_bytes = _ocr_json_bytes(
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n\n"
        "SENATOR TEST TWO\n\nFunding Year 2008\n\nSENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n\n"
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>DV901</td><td>07/01/2008</td><td>VERIZON</td><td>06/01/2008</td><td>06/30/2008</td>"
        "<td>TELEPHONE</td><td>120.50</td></tr></tbody></table>\n\nB-1001\n"
    )
    p2_b1001_pin = _write_pin(tmp_path / "ocr/p2_b1001.json", p2_b1001_bytes)

    p2_d1_bytes = _ocr_json_bytes(
        "OFFICIAL MAIL ALLOCATIONS AND MASS MAIL VOLUMES AND COSTS FOR THE QUARTER ENDING 06/30/08\n\n"
        "<table><thead><tr><th>OFFICE</th><th>TOTAL PIECES</th><th>TOTAL COSTS</th></tr></thead>"
        "<tbody><tr><td>SENATOR TEST TWO</td><td>50</td><td>20.00</td></tr></tbody></table>\n\nD-1\n"
    )
    p2_d1_pin = _write_pin(tmp_path / "ocr/p2_d1.json", p2_d1_bytes)

    pm1_obj = load_and_verify_volume_page_map(
        Path(pm1_pin["path"]),
        source_id=src1["id"],
        source_sha256=src1["source_sha256"],
        physical_page_count=6,
    )
    pm2_obj = load_and_verify_volume_page_map(
        Path(pm2_pin["path"]),
        source_id=src2["id"],
        source_sha256=src2["source_sha256"],
        physical_page_count=4,
    )

    def _build_obs(
        src: dict[str, Any],
        pm_pin: dict[str, Any],
        pm_obj: Any,
        page_num: int,
        w_pin: dict[str, Any] | None,
        w_bytes: bytes | None,
        carried_ctx: dict[str, Any] | None = None,
        carried_pin: dict[str, Any] | None = None,
        carried_bytes: bytes | None = None,
        pending_reason: str | None = None,
    ) -> dict[str, Any]:
        entry = pm_obj.entry_for_physical_page(page_num)
        page = interpret_local_ocr_senate_ledger_page(
            source=src,
            source_page=page_num,
            printed_page=entry.printed_label,
            section=entry.section,
            capture_bytes=w_bytes,
            page_map=pm_obj,
            page_map_entry=entry,
            carried_context=carried_ctx,
            carried_context_origin_bytes=carried_bytes,
            pending_reason=pending_reason,
        )
        validate_local_ocr_senate_ledger_page(page)
        q_status = (
            QUALIFICATION_STATUS_ACCEPTED
            if page["status"] in {STATUS_LEDGER_READ, STATUS_OFFICE_SUMMARY_ONLY}
            else QUALIFICATION_STATUS_QUARANTINED
            if page["status"] == STATUS_QUARANTINED
            else QUALIFICATION_STATUS_PENDING
            if page["status"] == STATUS_PENDING_LOCAL_OCR
            else QUALIFICATION_STATUS_EXCLUDED_ROLE
        )
        qual: dict[str, Any] = {
            "schema": QUALIFICATION_SCHEMA,
            "status": q_status,
            "expected_page_status": page["status"],
            "source_id": src["id"],
            "source_sha256": src["source_sha256"],
            "source_byte_size": src["source_byte_size"],
            "page": page_num,
            "physical_pages": src["physical_page_count"],
            "printed_page": entry.printed_label,
            "section": entry.section,
            "report_period_start": src["period_start"],
            "report_period_end": src["period_end"],
            "page_map": {"sha256": pm_pin["sha256"], "bytes": pm_pin["bytes"]},
            "witness": {"sha256": w_pin["sha256"], "bytes": w_pin["bytes"]} if w_pin else None,
            "carried_context": carried_ctx,
            "mail_heading_attestations": [],
            "pending_reason": pending_reason,
            "counts": compute_page_counts(page),
            "review_evidence": [review_pin],
        }
        q_pin = _write_pin(
            tmp_path / f"quals/{src['id']}_p{page_num}.json",
            (json.dumps(qual, indent=2) + "\n").encode(),
        )
        return {
            "page": page_num,
            "qualification": q_pin,
            "local_ocr_ledger_witness": {"capture": w_pin, "image": None} if w_pin else None,
            "page_map": pm_pin,
            "carried_context_origin_witness": carried_pin,
            "evidence": [],
        }

    carried_b2 = {
        "origin_source_page": 3,
        "origin_printed_page": "B-1",
        "origin_witness": {"sha256": p1_b1_pin["sha256"], "bytes": p1_b1_pin["bytes"]},
        "office": "SENATOR TEST ONE",
        "account_label": None,
        "funding_year": "2008",
        "funding_year_end": None,
        "appropriation_title": "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT",
    }

    src1.update(
        part_coverage={
            "schema": MULTIPART_COVERAGE_SCHEMA,
            "part_number": 1,
            "period_start": "2008-04-01",
            "period_end": "2008-09-30",
            "page_map": pm1_pin,
        },
        reading_pages=[1, 2, 3, 4, 5, 6],
        reading_scope="Synthetic Part 1 Senate local OCR ledger",
        structured_observations=[
            _build_obs(src1, pm1_pin, pm1_obj, 1, None, None),
            _build_obs(src1, pm1_pin, pm1_obj, 2, None, None),
            _build_obs(src1, pm1_pin, pm1_obj, 3, p1_b1_pin, p1_b1_bytes),
            _build_obs(src1, pm1_pin, pm1_obj, 4, p1_b2_pin, p1_b2_bytes, carried_b2, p1_b1_pin, p1_b1_bytes),
            _build_obs(src1, pm1_pin, pm1_obj, 5, None, None),
            _build_obs(src1, pm1_pin, pm1_obj, 6, p1_b3_pin, p1_b3_bytes),
        ],
    )
    src2.update(
        part_coverage={
            "schema": MULTIPART_COVERAGE_SCHEMA,
            "part_number": 2,
            "period_start": "2008-04-01",
            "period_end": "2008-09-30",
            "page_map": pm2_pin,
        },
        reading_pages=[1, 2, 3, 4],
        reading_scope="Synthetic Part 2 Senate local OCR ledger",
        structured_observations=[
            _build_obs(src2, pm2_pin, pm2_obj, 1, None, None),
            _build_obs(src2, pm2_pin, pm2_obj, 2, p2_b1001_pin, p2_b1001_bytes),
            _build_obs(src2, pm2_pin, pm2_obj, 3, None, None, pending_reason="local_ocr_not_yet_captured"),
            _build_obs(src2, pm2_pin, pm2_obj, 4, p2_d1_pin, p2_d1_bytes),
        ],
    )

    sel_path = tmp_path / "selection.json"
    sel_path.write_text(json.dumps({**base_sel, "files": [src1, src2]}, indent=2))

    # Read pages + idempotent resume check
    reading = read_pages(sel_path, tmp_path / "reading", chamber="senate", archive_root=tmp_path / "raw")
    assert reading["complete"] and reading["pages"] == 10 and reading["records"] == 7
    assert read_pages(sel_path, tmp_path / "reading", chamber="senate", archive_root=tmp_path / "raw") == reading

    # Build Parquet generation + verify_generation + verify_evidence!
    artifact, evidence = build(tmp_path / "reading/manifest.json", tmp_path / "typed")
    generation = tmp_path / "typed/generation"
    assert verify_generation(generation, expected_pin=artifact.pin).pin == artifact.pin
    admitted = verify_evidence(evidence, archive_root=tmp_path / "raw")
    assert admitted.pin.artifact_digest

    # Both shard files exist inside report_year=2008/report_start_month=4/
    shards = sorted((generation / "senate_disbursements/report_year=2008/report_start_month=4").glob("part-*.parquet"))
    assert [s.name for s in shards] == ["part-000000.parquet", "part-000001.parquet"]

    # Every pinned processing input was retained in custody evidence!
    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    retained = {
        event.get(k) for event in events if event["event"] == "retained-file" for k in ("sha256", "local_sha256")
    }
    for src in (src1, src2):
        for art_pin in processing_inputs(src):
            assert art_pin["sha256"] in retained

    # Consumer readback through download_generation + MCP DuckDB connection!
    local = download_generation(monkeypatch, generation, evidence, tmp_path / "selected", TABLES)
    monkeypatch.setattr(mcp_server, "DATA_DIR", local)
    with mcp_server._build_connection() as con:
        page_rows = con.execute(
            "SELECT source_file_id, source_page, printed_page, page_status, record_count, native_text "
            "FROM senate_disbursement_pages ORDER BY source_file_id, source_page"
        ).fetchall()
        assert page_rows == [
            ("senate-2008-04-01-pdf-part-1", 1, None, STATUS_NON_FINANCIAL, 0, None),
            ("senate-2008-04-01-pdf-part-1", 2, "A-1", STATUS_SECTION_A, 0, None),
            ("senate-2008-04-01-pdf-part-1", 3, "B-1", STATUS_LEDGER_READ, 5, None),
            ("senate-2008-04-01-pdf-part-1", 4, "B-2", STATUS_LEDGER_READ, 1, None),
            ("senate-2008-04-01-pdf-part-1", 5, "B-1", STATUS_DUPLICATE_RESCAN, 0, None),
            ("senate-2008-04-01-pdf-part-1", 6, "B-3", STATUS_QUARANTINED, 0, None),
            ("senate-2008-04-01-pdf-part-2", 1, "A-1", STATUS_SECTION_A, 0, None),
            ("senate-2008-04-01-pdf-part-2", 2, "B-1001", STATUS_LEDGER_READ, 1, None),
            ("senate-2008-04-01-pdf-part-2", 3, "B-1002", STATUS_PENDING_LOCAL_OCR, 0, None),
            ("senate-2008-04-01-pdf-part-2", 4, "D-1", STATUS_SECTION_D, 0, None),
        ]
        # Zero rows from quarantined (999.99), duplicate rescan, non-fin, Section A, Section D, or pending!
        assert con.execute("SELECT COUNT(*) FROM senate_disbursements WHERE amount = 999.99").fetchone() == (0,)
        rows_out = con.execute(
            "SELECT source_file_id, printed_page, office, context_basis, row_kind, document, payee, "
            "date_posted, amount, group_notes "
            "FROM senate_disbursements ORDER BY source_file_id, source_page, source_line"
        ).fetchall()
        assert rows_out == [
            (
                "senate-2008-04-01-pdf-part-1",
                "B-1",
                "SENATOR TEST ONE",
                "printed_on_page",
                "payroll",
                None,
                "STAFF ONE",
                None,
                Decimal("1000.00"),
                None,
            ),
            (
                "senate-2008-04-01-pdf-part-1",
                "B-1",
                "SENATOR TEST ONE",
                "printed_on_page",
                "subtotal",
                None,
                None,
                None,
                Decimal("1000.00"),
                None,
            ),
            (
                "senate-2008-04-01-pdf-part-1",
                "B-1",
                "SENATOR TEST ONE",
                "printed_on_page",
                "transaction",
                "DV001",
                "AIRLINE INC",
                date(2008, 5, 10),
                Decimal("250.00"),
                "DC TO NYC AND RETURN",
            ),
            (
                "senate-2008-04-01-pdf-part-1",
                "B-1",
                "SENATOR TEST ONE",
                "printed_on_page",
                "transaction",
                "DV002",
                "AIRLINE INC",
                date(2008, 5, 15),
                Decimal("-50.00"),
                None,
            ),
            (
                "senate-2008-04-01-pdf-part-1",
                "B-1",
                "SENATOR TEST ONE",
                "printed_on_page",
                "subtotal",
                None,
                None,
                None,
                Decimal("200.00"),
                None,
            ),
            (
                "senate-2008-04-01-pdf-part-1",
                "B-2",
                "SENATOR TEST ONE",
                "contiguous_local_ocr_section",
                "transaction",
                "DV003",
                "OFFICE DEPOT",
                date(2008, 6, 1),
                Decimal("75.25"),
                None,
            ),
            (
                "senate-2008-04-01-pdf-part-2",
                "B-1001",
                "SENATOR TEST TWO",
                "printed_on_page",
                "transaction",
                "DV901",
                "VERIZON",
                date(2008, 7, 1),
                Decimal("120.50"),
                None,
            ),
        ]

    # Verify replay refuses a tampered page inside pages.jsonl.gz!
    entry1 = reading["files"][0]
    with gzip.open(entry1["output"]["path"], "rt") as stream:
        raw_pages = [json.loads(line) for line in stream]
    assert raw_pages[2]["rule"] == RULE and raw_pages[2]["reading_method"] == READING_METHOD
    raw_pages[2]["records"][0]["amount"] = "1000.01"
    changed = tmp_path / "tampered.pages.jsonl.gz"
    with gzip.open(changed, "wt") as stream:
        for p in raw_pages:
            stream.write(json.dumps(p) + "\n")
    with pytest.raises(ValueError, match="digest differs|exact retained input"):
        list(pages(src1, {**entry1, "output": pin(changed)}))

    # Wrong reading profile MUST reject qualified_local_ocr_ledger!
    with pytest.raises(ValueError, match="another reading profile"):
        validate_page_content(raw_pages[2], "financial-summary")


def test_multipart_disjoint_coverage_refuses_overlaps_full_mixtures_and_missing_pins(tmp_path):
    s1 = _source_desc(
        source_id="senate-2008-04-01-pdf-part-1", source_sha256="sha256:" + "1" * 64, physical_page_count=2
    )
    s2 = _source_desc(
        source_id="senate-2008-04-01-pdf-part-2", source_sha256="sha256:" + "2" * 64, physical_page_count=2
    )
    s1["chamber"] = "senate"
    s2["chamber"] = "senate"
    s1["kind"] = "part"
    s2["kind"] = "part"

    pm1 = _write_pin(
        tmp_path / "p1.jsonl",
        (
            "\n".join(
                json.dumps(r)
                for r in [
                    _pm_row(source_id=s1["id"], part_number=1, physical_page=1, printed_label="B-1", section="B"),
                    _pm_row(source_id=s1["id"], part_number=1, physical_page=2, printed_label="B-2", section="B"),
                ]
            )
            + "\n"
        ).encode(),
    )
    pm2_overlap = _write_pin(
        tmp_path / "p2_overlap.jsonl",
        (
            "\n".join(
                json.dumps(r)
                for r in [
                    _pm_row(source_id=s2["id"], part_number=2, physical_page=1, printed_label="B-2", section="B"),
                    _pm_row(source_id=s2["id"], part_number=2, physical_page=2, printed_label="B-3", section="B"),
                ]
            )
            + "\n"
        ).encode(),
    )

    # 1. Missing part_coverage -> refused!
    with pytest.raises(ValueError, match="Multiple Disbursement PDF originals share a report period"):
        verify_multipart_disjoint_coverage([s1, s2])

    # 2. Overlapping canonical ledger page B-2 -> refused!
    s1["part_coverage"] = {
        "schema": MULTIPART_COVERAGE_SCHEMA,
        "part_number": 1,
        "period_start": s1["period_start"],
        "period_end": s1["period_end"],
        "page_map": pm1,
    }
    s2["part_coverage"] = {
        "schema": MULTIPART_COVERAGE_SCHEMA,
        "part_number": 2,
        "period_start": s2["period_start"],
        "period_end": s2["period_end"],
        "page_map": pm2_overlap,
    }
    with pytest.raises(ValueError, match="overlapping canonical ledger page"):
        verify_multipart_disjoint_coverage([s1, s2])

    # 3. Full + part mixture -> refused!
    s1_full = {**s1, "kind": "full"}
    with pytest.raises(ValueError, match="Multiple Disbursement PDF originals share a report period"):
        verify_multipart_disjoint_coverage([s1_full, s2])

    # 4. Duplicate part_number (even when both page maps declare part_number=1) -> refused!
    pm2_dup_pnum = _write_pin(
        tmp_path / "p2_dup_pnum.jsonl",
        (
            "\n".join(
                json.dumps(r)
                for r in [
                    _pm_row(source_id=s2["id"], part_number=1, physical_page=1, printed_label="B-3", section="B"),
                    _pm_row(source_id=s2["id"], part_number=1, physical_page=2, printed_label="B-4", section="B"),
                ]
            )
            + "\n"
        ).encode(),
    )
    pm2_disjoint = _write_pin(
        tmp_path / "p2_disjoint.jsonl",
        (
            "\n".join(
                json.dumps(r)
                for r in [
                    _pm_row(source_id=s2["id"], part_number=2, physical_page=1, printed_label="B-3", section="B"),
                    _pm_row(source_id=s2["id"], part_number=2, physical_page=2, printed_label="B-4", section="B"),
                ]
            )
            + "\n"
        ).encode(),
    )
    s2_dup_num = {**s2, "part_coverage": {**s2["part_coverage"], "part_number": 1, "page_map": pm2_dup_pnum}}
    with pytest.raises(ValueError, match="Multiple Disbursement PDF originals share a report period"):
        verify_multipart_disjoint_coverage([s1, s2_dup_num])

    # 5. Disjoint parts with unique part numbers -> passes!
    s2_ok = {**s2, "part_coverage": {**s2["part_coverage"], "part_number": 2, "page_map": pm2_disjoint}}
    retained = verify_multipart_disjoint_coverage([s1, s2_ok])
    assert set(retained) == {s1["id"], s2["id"]}

    # 6. Non-Senate chamber refused!
    with pytest.raises(ValueError, match="Multiple Disbursement PDF originals share a report period"):
        verify_multipart_disjoint_coverage([{**s1, "chamber": "house"}, {**s2_ok, "chamber": "house"}])

    # 7. Identical source_sha256 across parts refused!
    s2_same_sha = {**s2_ok, "source_sha256": s1["source_sha256"]}
    with pytest.raises(ValueError):
        verify_multipart_disjoint_coverage([s1, s2_same_sha])

    # 8. part_number != page_map.part_number refused (even on a single part)!
    s2_bad_pnum = {**s2_ok, "part_coverage": {**s2_ok["part_coverage"], "part_number": 99}}
    with pytest.raises(ValueError, match="differs from pagination map part_number"):
        verify_source_part_coverage(s2_bad_pnum)

    # 9. Decoupled observation (page_map=None) on a part_coverage source refused!
    s2_decoupled = {**s2_ok, "structured_observations": [{"page": 1, "page_map": None}]}
    with pytest.raises(ValueError, match="must pin the exact source part_coverage.page_map"):
        verify_source_part_coverage(s2_decoupled)

    # 10. Unobserved native fallback on an A-section or excluded-rescan page refused!
    pm_with_a = _write_pin(
        tmp_path / "p2_with_a.jsonl",
        (
            "\n".join(
                json.dumps(r)
                for r in [
                    _pm_row(source_id=s2["id"], part_number=2, physical_page=1, printed_label="A-1", section="A"),
                    _pm_row(source_id=s2["id"], part_number=2, physical_page=2, printed_label="B-3", section="B"),
                ]
            )
            + "\n"
        ).encode(),
    )
    s2_unobs_a = {
        **s2_ok,
        "reading_pages": [1, 2],
        "structured_observations": [],
        "part_coverage": {**s2_ok["part_coverage"], "page_map": pm_with_a},
    }
    with pytest.raises(ValueError, match="non-canonical or Section A"):
        verify_source_part_coverage(s2_unobs_a)


def test_adversarial_nan_bool_thresholds_and_confidence_bypass_refusals():
    # NaN / Inf / bool / string / weakened RapidOCR / unknown threshold keys MUST all fail closed!
    for bad_cfg in [
        {"p05_logprob_quarantine_threshold": "nan"},
        {"p05_logprob_quarantine_threshold": float("nan")},
        {"p05_logprob_quarantine_threshold": float("inf")},
        {"min_window_logprob_quarantine_threshold": float("nan")},
        {"low_conf_frac_quarantine_threshold": float("nan")},
        {"p05_logprob_quarantine_threshold": True},
        {"low_conf_frac_quarantine_threshold": False},
        {"rapidocr_min_recall": 0.0},
        {"rapidocr_min_precision": 0.5},
        {"unknown_key": 1},
        {"quarantine_on_duplicate_tables": 1},
    ]:
        with pytest.raises(ValueError):
            thresholds_from_mapping(bad_cfg)

    clean_ledger_html = (
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D1</td><td>05/01/2008</td><td>ACME</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>SUPPLIES</td><td>50.00</td></tr></tbody></table>\n\nB-30\n"
    )
    # Non-standard JSON NaN in capture refused!
    nan_capture = (
        json.dumps(
            {
                "text": clean_ledger_html,
                "finish_reason": "stop",
                "metadata": {"logprob_confidence": {"p05_logprob": -0.0005}},
            }
        )
        .replace("-0.0005", "NaN")
        .encode()
    )
    with pytest.raises(ValueError, match="non-finite JSON"):
        interpret_local_ocr_senate_ledger_page(
            source=_source_desc(), source_page=2, printed_page="B-30", capture_bytes=nan_capture
        )

    # Boolean min_window_logprob / low_conf_frac quarantined as invalid confidence!
    bool_conf_bytes = json.dumps(
        {
            "text": clean_ledger_html,
            "finish_reason": "stop",
            "metadata": {
                "logprob_confidence": {"p05_logprob": -0.0005, "min_window_logprob": True, "low_conf_frac": False}
            },
        }
    ).encode()
    q_bool = interpret_local_ocr_senate_ledger_page(
        source=_source_desc(), source_page=2, printed_page="B-30", capture_bytes=bool_conf_bytes
    )
    validate_local_ocr_senate_ledger_page(q_bool)
    assert q_bool["status"] == STATUS_QUARANTINED and "missing_ocr_confidence_metadata" in q_bool["issues"]


def test_context_cleaning_strips_watermarks_img_tags_mixed_case_headings_and_stays_fail_closed():
    # 1. Mixed-case heading + Google Digital by + <img .../> + $^{*}$ + stray '2023' above heading
    for raw_text, expected_office in [
        (
            "Digitized by Google\n2023\nDETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n"
            "SGT @ ARMS - IT SUPPORT SERVICES\nFunding Year 1115\nSERGEANT AT ARMS\n"
            f"{_OFFICE_SUMMARY_TABLE}\nPost-table footnote should never leak\nB-352\n",
            "SGT @ ARMS - IT SUPPORT SERVICES",
        ),
        (
            'Digitized by Google\n<img src="images/bbox_312_0_627_62.jpg" />\n'
            "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\nSENATOR MICHAEL BENNET\n"
            f"Funding Year 2011\nSENATORS OFFICIAL PERSONNEL\n{_OFFICE_SUMMARY_TABLE}\nB-452\n",
            "SENATOR MICHAEL BENNET",
        ),
        (
            "Digitized by Google\n$^{*}$\nDETAILED AND SUMMARY STATEMENT OF EXPENDITURES\n"
            f"SENATOR MARK BEGICH\nFunding Year 2010\nSENATORS OFFICIAL PERSONNEL\n{_OFFICE_SUMMARY_TABLE}\nB-438\n",
            "SENATOR MARK BEGICH",
        ),
        (
            "Google Digital by\nDetailed and Summary Statement of Expenditures\n"
            f"SECRETARY OF THE SENATE - LEGISLATIVE SERVICES\nFunding Year 2011\nSECRETARY OF THE SENATE\n{_OFFICE_SUMMARY_TABLE}\nB-263\n",
            "SECRETARY OF THE SENATE - LEGISLATIVE SERVICES",
        ),
        (
            "Digitized by Google\nOFFICE OF THE VICE PRESIDENT (D) - BIDEN\n"
            "Detailed and Summary Statement of Expenditures\nFunding Year 2011\n"
            f"SALARIES, OFFICERS AND EMPLOYEES, SENATE\n{_OFFICE_SUMMARY_TABLE}\nB-67\n",
            "OFFICE OF THE VICE PRESIDENT (D) - BIDEN",
        ),
        (
            "Digitized by Google\nDETAILED AND SUMMARY STATEMENT OF THE\nSENATOR CARL LEVIN\n"
            f"Funding Year 2007\nSENATORS OFFICIAL PERSONNEL\n{_OFFICE_SUMMARY_TABLE}\nB-1279\n",
            "SENATOR CARL LEVIN",
        ),
    ]:
        ctx = extract_senate_ocr_page_context(parse_disbursement_ocr_page(raw_text), raw_text=raw_text)
        assert ctx["context_basis"] == "printed_on_page"
        assert ctx["context"]["office"] == expected_office
        assert "Post-table footnote" not in (ctx["context"]["appropriation_title"] or "")

    # 2. Bannerless new office page WITH noise above Funding Year MUST STILL fail closed!
    bannerless = (
        'Google Digital by\n<img src="images/x.jpg" />\n$^{*}$\n2023\n'
        "Detailed and Summary Statement of Expenditures\n"
        "Funding Year 2011\nSENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n"
        f"{_OFFICE_SUMMARY_TABLE}\nB-397\n"
    )
    ctx_fail = extract_senate_ocr_page_context(parse_disbursement_ocr_page(bannerless), raw_text=bannerless)
    assert ctx_fail["stated"] is True
    assert ctx_fail["context_basis"] == "unresolved"
    assert ctx_fail["context"]["office"] is None
    assert "office_context_unresolved" in ctx_fail["issues"]


def test_carried_context_refuses_printed_gaps_dividers_and_stream_quarantine_crossings(tmp_path):
    origin_html = (
        "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES\nSENATOR ALPHA\nFunding Year 2008\n"
        "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT\n"
        f"{_OFFICE_SUMMARY_TABLE}\n"
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D1</td><td>05/01/2008</td><td>ACME</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>SUPPLIES</td><td>25.00</td></tr></tbody></table>\n\nB-1\n"
    )
    cont_html = (
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D2</td><td>05/02/2008</td><td>STAPLES</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>PAPER</td><td>15.00</td></tr></tbody></table>\n\nB-2\n"
    )
    origin_bytes = _ocr_json_bytes(origin_html)
    origin_pin = _write_pin(tmp_path / "origin.json", origin_bytes)
    cont_bytes = _ocr_json_bytes(cont_html)

    src = _source_desc(physical_page_count=4)
    # Volume with an intentional_blank divider on p2 between B-1 (p1) and B-2 (p3), plus gap B-4 on p4.
    pm_gap_path = tmp_path / "pm_gap.jsonl"
    pm_gap_rows = [
        _pm_row(source_id=src["id"], part_number=1, physical_page=1, printed_label="B-1", section="B"),
        _pm_row(
            source_id=src["id"],
            part_number=1,
            physical_page=2,
            printed_label=None,
            section="blank",
            page_role="intentional_blank",
            canonical_for_extraction=False,
        ),
        _pm_row(source_id=src["id"], part_number=1, physical_page=3, printed_label="B-2", section="B"),
        _pm_row(source_id=src["id"], part_number=1, physical_page=4, printed_label="B-4", section="B"),
    ]
    pm_gap_path.write_text("\n".join(json.dumps(r) for r in pm_gap_rows) + "\n")
    pm_gap = load_and_verify_volume_page_map(
        pm_gap_path, source_id=src["id"], source_sha256=src["source_sha256"], physical_page_count=4
    )
    carry = {
        "origin_source_page": 1,
        "origin_printed_page": "B-1",
        "origin_witness": {"sha256": origin_pin["sha256"], "bytes": origin_pin["bytes"]},
        "office": "SENATOR ALPHA",
        "account_label": None,
        "funding_year": "2008",
        "funding_year_end": None,
        "appropriation_title": "SENATORS OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT",
    }
    # Crossing intentional_blank divider refused!
    with pytest.raises(ValueError, match="non-financial or non-canonical"):
        interpret_local_ocr_senate_ledger_page(
            source=src,
            source_page=3,
            printed_page="B-2",
            capture_bytes=cont_bytes,
            page_map=pm_gap,
            carried_context=carry,
            carried_context_origin_bytes=origin_bytes,
        )

    # Crossing B-1 -> B-3 printed gap refused!
    pm_jump_path = tmp_path / "pm_jump.jsonl"
    pm_jump_rows = [
        _pm_row(source_id=src["id"], part_number=1, physical_page=1, printed_label="B-1", section="B"),
        _pm_row(source_id=src["id"], part_number=1, physical_page=2, printed_label="B-3", section="B"),
    ]
    pm_jump_path.write_text("\n".join(json.dumps(r) for r in pm_jump_rows) + "\n")
    pm_jump = load_and_verify_volume_page_map(
        pm_jump_path, source_id=src["id"], source_sha256=src["source_sha256"], physical_page_count=2
    )
    with pytest.raises(ValueError, match="printed-page gap"):
        interpret_local_ocr_senate_ledger_page(
            source={**src, "physical_page_count": 2},
            source_page=2,
            printed_page="B-3",
            capture_bytes=cont_bytes,
            page_map=pm_jump,
            carried_context=carry,
            carried_context_origin_bytes=origin_bytes,
        )

    # Crossing duplicate rescan twin IS allowed when B-1 (p1), B-1 dup (p2), B-2 (p3)!
    pm_dup_path = tmp_path / "pm_dup.jsonl"
    pm_dup_rows = [
        _pm_row(
            source_id=src["id"],
            part_number=1,
            physical_page=1,
            printed_label="B-1",
            section="B",
            repeat_block_id="blk-1",
            repeat_pass=1,
        ),
        _pm_row(
            source_id=src["id"],
            part_number=1,
            physical_page=2,
            printed_label="B-1",
            section="B",
            canonical_for_extraction=False,
            repeat_block_id="blk-1",
            repeat_pass=2,
        ),
        _pm_row(source_id=src["id"], part_number=1, physical_page=3, printed_label="B-2", section="B"),
    ]
    pm_dup_path.write_text("\n".join(json.dumps(r) for r in pm_dup_rows) + "\n")
    pm_dup = load_and_verify_volume_page_map(
        pm_dup_path, source_id=src["id"], source_sha256=src["source_sha256"], physical_page_count=3
    )
    p_origin = interpret_local_ocr_senate_ledger_page(
        source={**src, "physical_page_count": 3},
        source_page=1,
        printed_page="B-1",
        capture_bytes=origin_bytes,
        page_map=pm_dup,
    )
    p_dup = interpret_local_ocr_senate_ledger_page(
        source={**src, "physical_page_count": 3},
        source_page=2,
        printed_page="B-1",
        page_map=pm_dup,
    )
    p_cont = interpret_local_ocr_senate_ledger_page(
        source={**src, "physical_page_count": 3},
        source_page=3,
        printed_page="B-2",
        capture_bytes=cont_bytes,
        page_map=pm_dup,
        carried_context=carry,
        carried_context_origin_bytes=origin_bytes,
    )
    assert p_cont["context_basis"] == "contiguous_local_ocr_section" and p_cont["context"]["office"] == "SENATOR ALPHA"
    state: dict[str, Any] = {}
    verify_local_ocr_ledger_stream_continuity(p_origin, state)
    verify_local_ocr_ledger_stream_continuity(p_dup, state)
    verify_local_ocr_ledger_stream_continuity(p_cont, state)

    # Stream continuity MUST refuse carry across a quarantined page!
    p_quar = interpret_local_ocr_senate_ledger_page(
        source={**src, "physical_page_count": 3},
        source_page=2,
        printed_page="B-2",
        capture_bytes=_ocr_json_bytes(cont_html, p05_logprob=-0.05),
    )
    bad_state: dict[str, Any] = {}
    verify_local_ocr_ledger_stream_continuity(p_origin, bad_state)
    verify_local_ocr_ledger_stream_continuity(p_quar, bad_state)
    with pytest.raises(ValueError, match="quarantined, pending, or unresolved boundary"):
        verify_local_ocr_ledger_stream_continuity(p_cont, bad_state)


def test_optional_witness_key_omission_and_status_consistency_and_financial_summary_multipart_refusal(tmp_path):
    # 1. Hand-crafted excluded_pagination_role item omitting optional local_ocr_ledger_witness key works via dispatch.
    src: dict[str, Any] = {**_source_desc(physical_page_count=1), "chamber": "senate", "reading_pages": [1]}
    pm_pin = _write_pin(
        tmp_path / "pm1.jsonl",
        (
            json.dumps(
                _pm_row(
                    source_id=src["id"],
                    part_number=1,
                    physical_page=1,
                    printed_label=None,
                    section="front_matter",
                    page_role="front_cover_or_prelim",
                    canonical_for_extraction=False,
                )
            )
            + "\n"
        ).encode(),
    )
    rev_pin = _write_pin(tmp_path / "rev.json", b"{}\n")
    qual = {
        "schema": QUALIFICATION_SCHEMA,
        "status": QUALIFICATION_STATUS_EXCLUDED_ROLE,
        "expected_page_status": STATUS_NON_FINANCIAL,
        "source_id": src["id"],
        "source_sha256": src["source_sha256"],
        "source_byte_size": src["source_byte_size"],
        "page": 1,
        "physical_pages": 1,
        "printed_page": None,
        "section": "front_matter",
        "report_period_start": src["period_start"],
        "report_period_end": src["period_end"],
        "page_map": {"sha256": pm_pin["sha256"], "bytes": pm_pin["bytes"]},
        "witness": None,
        "carried_context": None,
        "mail_heading_attestations": [],
        "pending_reason": None,
        "counts": {
            "records": 0,
            "transactions": 0,
            "payroll": 0,
            "subtotals": 0,
            "unassigned_amounts": 0,
            "negative_amounts": 0,
            "office_summary_tables_excluded": 0,
        },
        "review_evidence": [rev_pin],
    }
    q_pin = _write_pin(tmp_path / "q_excl.json", (json.dumps(qual) + "\n").encode())
    item_no_key = {"page": 1, "qualification": q_pin, "page_map": pm_pin}
    pg = read_retained_observation(item_no_key, chamber="senate", profile="ledger")
    assert pg["status"] == STATUS_NON_FINANCIAL and pg["records"] == []

    # 2. Inconsistent qualification.status vs expected_page_status refused!
    bad_q = {**qual, "status": QUALIFICATION_STATUS_QUARANTINED}
    bad_q_pin = _write_pin(tmp_path / "q_bad_status.json", (json.dumps(bad_q) + "\n").encode())
    with pytest.raises(ValueError, match="inconsistent with expected_page_status"):
        read_retained_local_ocr_senate_ledger({**item_no_key, "qualification": bad_q_pin})

    # 3. Missing evidence_pin in mail_heading_attestations refused!
    bad_att_q = {**qual, "mail_heading_attestations": [{"anomaly_id": "a1"}]}
    bad_att_pin = _write_pin(tmp_path / "q_bad_att.json", (json.dumps(bad_att_q) + "\n").encode())
    with pytest.raises(ValueError, match="requires an evidence_pin"):
        processing_inputs({**src, "structured_observations": [{**item_no_key, "qualification": bad_att_pin}]})

    # 4. Multi-part financial-summary build MUST STILL refuse two parts sharing a report period!
    pdf1_bytes = _make_pdf_bytes("FinSum1", 1)
    pdf2_bytes = _make_pdf_bytes("FinSum2", 1)
    raw_sel = tmp_path / "fs_raw.json"
    fs_base = {
        "schema": "congressional-disbursement-selection/1",
        "files": [
            {
                "id": "senate-2008-04-01-pdf-part-1",
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=FINSUM000001&output=pdf",
                "period_start": "2008-04-01",
                "period_end": "2008-09-30",
            },
            {
                "id": "senate-2008-04-01-pdf-part-2",
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=FINSUM000002&output=pdf",
                "period_start": "2008-04-01",
                "period_end": "2008-09-30",
            },
        ],
    }
    raw_sel.write_text(json.dumps(fs_base))
    acq = acquire_selection(
        raw_sel,
        tmp_path / "fs_acq",
        archive_root=tmp_path / "fs_raw_arch",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                content=pdf1_bytes if "FINSUM000001" in str(req.url) else pdf2_bytes,
                headers={"Content-Type": "application/pdf"},
            )
        ),
    )
    f1, f2 = acq["files"]
    f1.update(physical_page_count=1, reading_pages=[1], reading_scope="p1")
    f2.update(physical_page_count=1, reading_pages=[1], reading_scope="p2")
    fs_sel = tmp_path / "fs_sel.json"
    fs_sel.write_text(json.dumps({**fs_base, "files": [f1, f2]}))
    read_pages(
        fs_sel,
        tmp_path / "fs_reading",
        chamber="senate",
        profile="financial-summary",
        archive_root=tmp_path / "fs_raw_arch",
    )
    with pytest.raises(ValueError, match="Multiple Disbursement PDF originals share a report period"):
        build(tmp_path / "fs_reading/manifest.json", tmp_path / "fs_tables")


def test_processing_inputs_and_replay_refuse_tampered_pins_and_wrong_chamber(tmp_path):
    w_bytes = _ocr_json_bytes(
        f"<table>{_LEDGER_HEADER}"
        "<tr><td>D1</td><td>05/01/2008</td><td>ACME</td><td>04/01/2008</td><td>04/30/2008</td>"
        "<td>SUPPLIES</td><td>12.34</td></tr></tbody></table>\n\nB-1\n"
    )
    w_pin = _write_pin(tmp_path / "w.json", w_bytes)
    review_pin = _write_pin(tmp_path / "review.json", b"{}\n")
    src = {
        **_source_desc(),
        "chamber": "senate",
        "reading_pages": [3],
    }
    page = interpret_local_ocr_senate_ledger_page(source=src, source_page=3, printed_page="B-1", capture_bytes=w_bytes)
    qual: dict[str, Any] = {
        "schema": QUALIFICATION_SCHEMA,
        "status": QUALIFICATION_STATUS_ACCEPTED,
        "expected_page_status": page["status"],
        "source_id": src["id"],
        "source_sha256": src["source_sha256"],
        "source_byte_size": src["source_byte_size"],
        "page": 3,
        "physical_pages": src["physical_page_count"],
        "printed_page": "B-1",
        "section": "B",
        "report_period_start": src["period_start"],
        "report_period_end": src["period_end"],
        "page_map": None,
        "witness": {"sha256": w_pin["sha256"], "bytes": w_pin["bytes"]},
        "carried_context": None,
        "mail_heading_attestations": [],
        "pending_reason": None,
        "counts": compute_page_counts(page),
        "review_evidence": [review_pin],
    }
    q_pin = _write_pin(tmp_path / "q.json", (json.dumps(qual) + "\n").encode())
    item = {
        "page": 3,
        "qualification": q_pin,
        "local_ocr_ledger_witness": {"capture": w_pin, "image": None},
        "page_map": None,
        "carried_context_origin_witness": None,
        "evidence": [],
    }
    src["structured_observations"] = [item]

    assert processing_inputs(src)
    assert read_retained_local_ocr_senate_ledger(item) == page

    # Wrong chamber
    with pytest.raises(ValueError, match="accepted qualification"):
        processing_inputs({**src, "chamber": "house"})

    # Wrong source_sha256
    with pytest.raises(ValueError, match="different original"):
        processing_inputs({**src, "source_sha256": "sha256:" + "f" * 64})

    # Tampered witness counts in qualification
    bad_qual = copy.deepcopy(qual)
    bad_qual["counts"]["records"] = 99
    bad_q_pin = _write_pin(tmp_path / "q_bad.json", (json.dumps(bad_qual) + "\n").encode())
    with pytest.raises(ValueError, match="coverage .* differs"):
        read_retained_local_ocr_senate_ledger({**item, "qualification": bad_q_pin})

    # Excluded role without page_map -> refused!
    excl_qual = copy.deepcopy(qual)
    excl_qual["status"] = QUALIFICATION_STATUS_EXCLUDED_ROLE
    excl_qual["expected_page_status"] = STATUS_DUPLICATE_RESCAN
    excl_q_pin = _write_pin(tmp_path / "q_excl.json", (json.dumps(excl_qual) + "\n").encode())
    with pytest.raises(ValueError, match="pinned canonical page_map"):
        processing_inputs({**src, "structured_observations": [{**item, "qualification": excl_q_pin}]})


_LOCAL_OCR_ROOT = Path(
    os.environ.get(
        "SPICYREGS_LEDGER_OCR_SCRATCH_DIR",
        str(
            Path.home()
            / ".gemini/antigravity/brain/5a1b3bd1-e467-47ab-86e0-485c43a8c7b1/scratch/ss-lcii-reread/senate_ocr_pages"
        ),
    )
)


@pytest.mark.skipif(
    not (_LOCAL_OCR_ROOT / "senate-2010-10-01-pdf-part-1/p0416.json").is_file()
    or not (_LOCAL_OCR_ROOT / "senate-2008-04-01-pdf-part-1/p0565.json").is_file(),
    reason="Local pre-2011 Senate fast-ocr scratch captures are not present in CI",
)
def test_local_real_senate_ocr_controls_verify_summary_exclusion_vouchers_and_fail_closed_quarantine():
    """Verify representative real S. Doc. 110-19 and 112-2 captures without mutating scratch."""
    src_2008 = _source_desc(
        source_id="senate-2008-04-01-pdf-part-1",
        physical_page_count=1069,
        period_start="2008-04-01",
        period_end="2008-09-30",
    )
    src_2010 = _source_desc(
        source_id="senate-2010-10-01-pdf-part-1",
        physical_page_count=1045,
        period_start="2010-10-01",
        period_end="2011-03-31",
    )

    # 1. Office-summary-only page (zero lower-ledger activity): emits 0 rows!
    p_sum = interpret_local_ocr_senate_ledger_page(
        source=src_2010,
        source_page=82,
        printed_page="B-63",
        section="B",
        capture_bytes=(_LOCAL_OCR_ROOT / "senate-2010-10-01-pdf-part-1/p0082.json").read_bytes(),
    )
    validate_local_ocr_senate_ledger_page(p_sum)
    assert p_sum["status"] == STATUS_OFFICE_SUMMARY_ONLY and p_sum["records"] == []
    assert p_sum["context"]["office"] == "MAJORITY WHIP (D)"
    assert p_sum["ocr_audit"]["office_summary_tables_excluded"] == 1

    # 2. Stacked voucher page with upper office summary excluded from ledger rows.
    p_stack = interpret_local_ocr_senate_ledger_page(
        source=src_2008,
        source_page=179,
        printed_page="B-160",
        section="B",
        capture_bytes=(_LOCAL_OCR_ROOT / "senate-2008-04-01-pdf-part-1/p0179.json").read_bytes(),
    )
    validate_local_ocr_senate_ledger_page(p_stack)
    assert p_stack["status"] == STATUS_LEDGER_READ and len(p_stack["records"]) == 10
    assert p_stack["context"]["office"] == "MAJORITY POLICY COMMITTEE (D)"
    assert p_stack["ocr_audit"]["office_summary_tables_excluded"] == 1
    assert any(
        any(rep.get("rule") == "senate-ledger-stacked-voucher-amounts" for rep in r["repairs"])
        for r in p_stack["records"]
    )

    # 3. Multi-line travel voucher header + itinerary continuation page.
    p_trv = interpret_local_ocr_senate_ledger_page(
        source=src_2008,
        source_page=565,
        printed_page="B-546",
        section="B",
        capture_bytes=(_LOCAL_OCR_ROOT / "senate-2008-04-01-pdf-part-1/p0565.json").read_bytes(),
    )
    validate_local_ocr_senate_ledger_page(p_trv)
    assert p_trv["status"] == STATUS_LEDGER_READ and len(p_trv["records"]) == 36
    assert any(r["payee_origin"] is not None and r["group_notes"] is not None for r in p_trv["records"])

    # 4. Missing shaded office banner on new office section: fails closed with office=None!
    p_nobanner = interpret_local_ocr_senate_ledger_page(
        source=src_2010,
        source_page=416,
        printed_page="B-397",
        section="B",
        capture_bytes=(_LOCAL_OCR_ROOT / "senate-2010-10-01-pdf-part-1/p0416.json").read_bytes(),
    )
    validate_local_ocr_senate_ledger_page(p_nobanner)
    assert p_nobanner["status"] == STATUS_LEDGER_READ and len(p_nobanner["records"]) == 27
    assert p_nobanner["context"]["office"] is None and p_nobanner["context"]["funding_year"] == "2011"
    assert p_nobanner["context_basis"] == "unresolved" and "office_context_unresolved" in p_nobanner["issues"]

    # 5. Corrupted 'PAYER NAME' header classified as unknown table: quarantined fail-closed!
    p_unk = interpret_local_ocr_senate_ledger_page(
        source=src_2010,
        source_page=424,
        printed_page="B-405",
        section="B",
        capture_bytes=(_LOCAL_OCR_ROOT / "senate-2010-10-01-pdf-part-1/p0424.json").read_bytes(),
    )
    validate_local_ocr_senate_ledger_page(p_unk)
    assert p_unk["status"] == STATUS_QUARANTINED and p_unk["records"] == []
    assert "unexpected_or_unclassified_table_kind" in p_unk["issues"]
