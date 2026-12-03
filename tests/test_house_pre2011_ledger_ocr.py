"""Adversarial unit, multi-part, and DuckDB tests for pre-2011 House local-OCR ledger consumer."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pymupdf
import pytest

from spicy_regs import mcp_server
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.congressional_disbursement_pages import implementation, pin, processing_inputs
from spicy_regs.pipelines.disbursement_page_profiles import validate_page_content
from spicy_regs.pipelines.house_pre2011_ledger_ocr import (
    HOUSE_MULTIPART_COVERAGE_SCHEMA,
    READING_METHOD,
    RULE,
    STATUS_FRONT_BACK_OR_BLANK,
    STATUS_LEDGER_READ,
    STATUS_NON_FINANCIAL_INDEX,
    STATUS_PENDING_LOCAL_OCR,
    STATUS_QUARANTINED,
    build_house_pre2011_ledger_proof,
    read_local_ocr_house_ledger_page,
    validate_local_ocr_house_ledger_page,
    verify_house_multipart_disjoint_coverage,
    verify_house_source_part_coverage,
    verify_local_ocr_house_ledger_stream_continuity,
)
from spicy_regs.schemas.house_disbursement_pages import TABLES
from spicy_regs.source_evidence import verify_evidence
from spicy_regs.transforms.disbursement_pdf_tables import pages
from tests.generation_fakes import download_generation

PERIOD_START = date(2008, 1, 1)
PERIOD_END = date(2008, 3, 31)
SRC_SHA = "sha256:" + "a" * 64
SRC_BYTES = 123456


def _good_conf(
    *,
    p05: float = -0.0005,
    min_win: float = -0.02,
    low_frac: float = 0.0,
) -> dict[str, Any]:
    return {
        "p05_logprob": p05,
        "min_window_logprob": min_win,
        "low_conf_frac": low_frac,
        "n_tokens": 250,
    }


def _make_capture(
    text: str,
    *,
    finish_reason: str = "stop",
    conf: dict[str, Any] | None = None,
    include_conf: bool = True,
    top_p05: float | None = None,
    source_sha256: str | None = SRC_SHA,
    page: int | None = None,
) -> bytes:
    payload: dict[str, Any] = {
        "text": text,
        "finish_reason": finish_reason,
        "fast_silicon_head": "80e9870",
        "metadata": {},
    }
    if include_conf:
        c = _good_conf() if conf is None else conf
        payload["metadata"]["logprob_confidence"] = c
        payload["p05_logprob"] = c.get("p05_logprob") if top_p05 is None else top_p05
    if source_sha256 is not None:
        payload["source_sha256"] = source_sha256
    if page is not None:
        payload["page"] = page
    return json.dumps(payload, allow_nan=True).encode("utf-8")


def _sample_ledger_html(*, printed_page: str = "18", close_office: bool = False) -> str:
    closing = (
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>OFFICE TOTALS:</td><td>165.00</td></tr>"
        if close_office
        else ""
    )
    return (
        f"STATEMENT OF DISBURSEMENTS\n\n{printed_page}\n\n"
        "<table>\n"
        "<thead>\n"
        "<tr><th>DATE</th><th>VOUCHER NO.</th><th>PAYEE</th><th>SERVICE DATES</th>"
        "<th>DESCRIPTION</th><th>YTD AMOUNT</th><th>QUARTERLY AMOUNT</th></tr>\n"
        "</thead>\n"
        "<tbody>\n"
        "<tr><td>MEMBERS REPRESENTATION ALLOW—Con.</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>\n"
        "<tr><td>2008 HON. JANE DOE—Con.</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>\n"
        "<tr><td>OFFICIAL EXPENSES OF MEMBERS</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>\n"
        "<tr><td>SUPPLIES AND MATERIALS</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>\n"
        "<tr><td>01 15</td><td>P1</td><td>08VA0100001</td><td>STAPLES</td><td>01/05/08</td><td>01/05/08</td><td>OFFICE SUPPLIES</td><td>100.00</td></tr>\n"
        "<tr><td>01-16</td><td>P1</td><td>08VA0100002</td><td>DO</td><td>01/06/08</td><td>01/06/08</td><td>WATER</td><td>25.00</td></tr>\n"
        "<tr><td>01-17</td><td>P1</td><td>08VA0100003</td><td>D0</td><td>01/07/08</td><td>01/07/08</td><td>CREDIT</td><td>-10.00</td></tr>\n"
        "<tr><td>01-18</td><td>S1 DY080100099</td><td></td><td></td><td>01/01/08</td><td>01/31/08</td><td>OFFICE SUPPLY (TRANSFER)</td><td>50.00</td></tr>\n"
        "<tr><td></td><td></td><td>EQUIPMENT</td><td></td><td></td><td></td><td>SUPPLIES AND MATERIALS TOTALS:</td><td>165.00</td></tr>\n"
        "<tr><td>02-01</td><td>P9</td><td>OFFP08001</td><td>LOCKHEED MARTIN</td><td>02/01/08</td><td>02/29/08</td><td>MAINTENANCE PLAN</td><td>200.00</td></tr>\n"
        f"{closing}"
        "</tbody>\n</table>"
    )


def _sample_continuation_html(*, printed_page: str = "19", with_top_ditto: bool = True) -> str:
    first_payee = "DO" if with_top_ditto else "ACME CORP"
    return (
        f"STATEMENT OF DISBURSEMENTS\n\n{printed_page}\n\n"
        "<table>\n"
        "<tbody>\n"
        f"<tr><td>02-10</td><td>P1</td><td>08VA0100010</td><td>{first_payee}</td>"
        "<td>02/01/08</td><td>02/05/08</td><td>PRINTER TONER</td><td>75.50</td></tr>\n"
        "<tr><td>02-11</td><td>P1</td><td>08VA0100011</td><td>BETA SUPPLY</td>"
        "<td>02/06/08</td><td>02/06/08</td><td>PAPER</td><td>24.50</td></tr>\n"
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>EQUIPMENT TOTALS:</td><td>100.00</td></tr>\n"
        "</tbody>\n</table>"
    )


def _sample_index_html(*, printed_page: str = "3608") -> str:
    return (
        f"{printed_page}\n\n"
        "ALPHABETICAL INDEX OF HOUSE OFFICERS AND EMPLOYEES\n\n"
        "<table><thead><tr><th>NAME</th><th>PAGE</th></tr></thead>"
        "<tbody>"
        "<tr><td>ADAMS, ALICE A.</td><td>101, 104</td></tr>"
        "<tr><td>BAKER, BOB B.</td><td>205</td></tr>"
        "</tbody></table>"
    )


def _make_blank_pdf(path: Path, page_count: int) -> tuple[str, int]:
    doc = pymupdf.open()
    for i in range(page_count):
        page = doc.new_page(width=612, height=792)
        page.insert_text((72, 72), f"Historical scan placeholder page {i + 1}")
    data = doc.tobytes()
    doc.close()
    path.write_bytes(data)
    return "sha256:" + hashlib.sha256(data).hexdigest(), len(data)


def _archive_pdf(archive_root: Path, pdf_path: Path) -> tuple[str, int]:
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    store = CentralRawArchiveStore(archive_root, create=True)
    raw = pdf_path.read_bytes()
    digest = "sha256:" + hashlib.sha256(raw).hexdigest()
    store.put_blob(digest, len(raw), [raw])
    return digest, len(raw)


def test_clean_house_ledger_normalizations_ditto_and_merged_subtotal():
    cap = _make_capture(_sample_ledger_html(printed_page="18"), page=30)
    page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=30,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap,
    )
    validate_local_ocr_house_ledger_page(page)
    assert page["rule"] == RULE
    assert page["reading_method"] == READING_METHOD
    assert page["status"] == STATUS_LEDGER_READ
    assert page["printed_page"] == "18"
    assert page["header_basis"] == "printed_on_page"
    assert page["header"] is None

    recs = page["records"]
    assert len(recs) == 6
    assert [r["row_kind"] for r in recs] == [
        "transaction",
        "transaction",
        "transaction",
        "transaction",
        "subtotal",
        "transaction",
    ]
    assert [r["line"] for r in recs] == [1, 2, 3, 4, 5, 6]

    # Row 1: space-separated posted date normalized, raw preserved verbatim.
    r1 = recs[0]
    assert r1["organizational_group"] == "MEMBERS REPRESENTATION ALLOW"
    assert r1["organization"] == "HON. JANE DOE"
    assert r1["fiscal_or_legislative_year"] == "2008"
    assert r1["program"] == "OFFICIAL EXPENSES OF MEMBERS"
    assert r1["cost_category"] == "SUPPLIES AND MATERIALS"
    assert r1["transaction_date"] == "2008-01-15"
    assert r1["raw_fields"]["transaction_date"] == "01 15"
    assert any(n["rule"] == "house-posted-date-space-separator" for n in r1["normalizations"])
    assert r1["amount"] == "100.00"
    assert r1["qtd_amount"] == "100.00"
    assert r1["ytd_amount"] is None

    # Row 2: printed DO expanded to STAPLES with witness.
    r2 = recs[1]
    assert r2["vendor_name"] == "STAPLES"
    assert r2["raw_fields"]["vendor_name"] == "DO"
    assert any(n["rule"] == "printed-ditto-payee" and n["normalized_after"] == "STAPLES" for n in r2["normalizations"])

    # Row 3: OCR D0 expanded to STAPLES + negative credit amount preserved.
    r3 = recs[2]
    assert r3["vendor_name"] == "STAPLES"
    assert r3["raw_fields"]["vendor_name"] == "D0"
    assert r3["amount"] == "-10.00"
    assert any(n["rule"] == "printed-ditto-payee-ocr-zero" and n["raw_before"] == "D0" for n in r3["normalizations"])

    # Row 4: merged "S1 DY080100099" split cleanly while preserving verbatim raw_fields.
    r4 = recs[3]
    assert r4["data_source"] == "S1"
    assert r4["document"] == "DY080100099"
    assert r4["raw_fields"]["data_source"] == "S1 DY080100099"
    assert any(
        n["rule"] in {"house-split-merged-source-and-document", "house-detail-merged-source-and-document"}
        for n in r4["normalizations"]
    )

    # Row 5: merged subtotal keeps SUPPLIES AND MATERIALS, sets amount=None, advances cost_category -> EQUIPMENT.
    r5 = recs[4]
    assert r5["row_kind"] == "subtotal"
    assert r5["cost_category"] == "SUPPLIES AND MATERIALS"
    assert r5["description"] == "SUPPLIES AND MATERIALS TOTALS:"
    assert r5["amount"] is None
    assert r5["qtd_amount"] == "165.00"
    assert any(
        n["rule"] == "house-split-merged-subtotal-next-category" and n["next_cost_category"] == "EQUIPMENT"
        for n in r5["normalizations"]
    )

    # Row 6: inherits EQUIPMENT from the merged subtotal cell!
    r6 = recs[5]
    assert r6["cost_category"] == "EQUIPMENT"
    assert r6["vendor_name"] == "LOCKHEED MARTIN"
    assert r6["amount"] == "200.00"


def test_top_of_page_ditto_fails_closed_without_predecessor():
    cap = _make_capture(_sample_continuation_html(printed_page="19", with_top_ditto=True), page=31)
    page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=31,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap,
    )
    validate_local_ocr_house_ledger_page(page)
    assert page["status"] == STATUS_LEDGER_READ
    assert page["header_basis"] == "unresolved"
    first = page["records"][0]
    assert first["vendor_name"] is None
    assert first["raw_fields"]["vendor_name"] == "DO"
    assert "ditto_payee_unresolved_in_observation" in first["issues"]
    assert "office_context_unresolved" in first["issues"]
    assert "context_requires_original_continuity" in page["issues"]


def test_non_financial_index_emits_zero_records():
    cap = _make_capture(_sample_index_html(printed_page="3608"), page=1208)
    page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=1208,
        physical_pages=1260,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap,
    )
    validate_local_ocr_house_ledger_page(page)
    assert page["status"] == STATUS_NON_FINANCIAL_INDEX
    assert page["records"] == []
    assert page["printed_page"] == "3608"


def test_split_inline_summary_heading_accepted_while_monetary_heading_quarantined():
    # Valid merged inline summary program heading (like real p0049) must be accepted.
    valid_html = (
        "37\n\n<table><thead>"
        "<tr><th>PERSONNEL</th><th></th><th></th><th></th><th></th>"
        "<th>PERSONNEL COMPENSATION</th><th>1,000.00</th><th>500.00</th></tr>"
        "</thead><tbody>"
        "<tr><td></td><td></td><td></td><td></td><td></td>"
        "<td>PERSONNEL BENEFITS</td><td>200.00</td><td>100.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td>"
        "<td>PERSONNEL TOTALS:</td><td>1,200.00</td><td>600.00</td></tr>"
        "</tbody></table>"
    )
    ok_page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=49,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(valid_html, page=49),
    )
    validate_local_ocr_house_ledger_page(ok_page)
    assert ok_page["status"] == STATUS_LEDGER_READ
    assert ok_page["records"][0]["row_kind"] == "summary"
    assert ok_page["records"][0]["program"] == "PERSONNEL"
    assert ok_page["records"][0]["amount"] is None
    assert ok_page["records"][0]["ytd_amount"] == "1000.00"
    assert ok_page["records"][0]["qtd_amount"] == "500.00"

    # Space-corrupted subtotal misclassified as heading (like real p1232) must quarantine!
    bad_html = (
        "STATEMENT OF DISBURSEMENTS\n\n<table><tbody>"
        "<tr><td>2008 HON. JANE DOE—Con.</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>01-15</td><td>P1</td><td>08VA0100001</td><td>STAPLES</td><td>01/05/08</td><td>01/05/08</td><td>UTILITIES</td><td>50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>RENT, COMMUNICATION, UTILITIES TOTALS:</td><td>10 824 45</td><td></td></tr>"
        "</tbody></table>"
    )
    bad_page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=50,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(bad_html, page=50),
    )
    validate_local_ocr_house_ledger_page(bad_page)
    assert bad_page["status"] == STATUS_QUARANTINED
    assert bad_page["records"] == []
    assert "local_ocr_monetary_heading_row" in bad_page["structured_provenance"]["ocr_audit"]["quarantine_reasons"]


@pytest.mark.parametrize(
    "case,expected_reason",
    [
        ("non_stop", "local_ocr_non_stop_finish_reason"),
        ("missing_conf", "local_ocr_missing_confidence_metadata"),
        ("inconsistent_p05", "local_ocr_inconsistent_confidence_metadata"),
        ("low_p05", "low_ocr_confidence_p05_logprob"),
        ("unknown_table", "local_ocr_disallowed_table_kind"),
        ("detached_money", "local_ocr_detached_non_table_monetary_line"),
        ("detached_spaced_money", "local_ocr_detached_non_table_monetary_line"),
        ("shifted_date_prose", "local_ocr_shifted_date_column_prose"),
        ("subtotal_mismatch", "house_section_subtotal_mismatch"),
    ],
)
def test_adversarial_quarantine_gates_never_leak_rows(case: str, expected_reason: str):
    html = _sample_ledger_html()
    cap_kwargs: dict[str, Any] = {"page": 10}
    if case == "non_stop":
        cap_kwargs["finish_reason"] = "length"
    elif case == "missing_conf":
        cap_kwargs["include_conf"] = False
    elif case == "inconsistent_p05":
        cap_kwargs["top_p05"] = -0.5
    elif case == "low_p05":
        cap_kwargs["conf"] = _good_conf(p05=-0.05)
    elif case == "unknown_table":
        html += "\n<table><tbody><tr><td>PERSONNEL COMPENSATION</td><td></td></tr><tr><td>DOE, JANE</td><td>01/01/08</td></tr></tbody></table>"
    elif case == "detached_money":
        html = "OFFICE TOTALS: 349,715.31 349,715.31\n\n" + html
    elif case == "detached_spaced_money":
        html = html + "\n\n01-29 04 NW200802407 USPS\n12/01/07 12/01/07 FRANKED MAIL\n835 51"
    elif case == "shifted_date_prose":
        html = (
            "<table><tbody>"
            "<tr><td>02-08</td><td>P1</td><td>08PA1000297</td><td>ACME</td>"
            "<td>01/17/08</td><td>PRINTING AND REPRODUCTION</td><td></td><td>250.00</td></tr>"
            "</tbody></table>"
        )
    elif case == "subtotal_mismatch":
        html = html.replace("165.00", "999.99")

    page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=10,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(html, **cap_kwargs),
    )
    validate_local_ocr_house_ledger_page(page)
    assert page["status"] == STATUS_QUARANTINED
    assert page["records"] == []
    assert expected_reason in page["structured_provenance"]["ocr_audit"]["quarantine_reasons"]


def test_nan_and_digest_tamper_rejected():
    nan_cap = b'{"text": "<table></table>", "finish_reason": "stop", "metadata": {"logprob_confidence": {"p05_logprob": NaN, "min_window_logprob": -0.01, "low_conf_frac": 0.0}}}'
    with pytest.raises(ValueError, match="non-finite"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=10,
            physical_pages=100,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=nan_cap,
        )

    page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=10,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(_sample_ledger_html(), page=10),
    )
    page["records"][0]["amount"] = "999999.99"
    with pytest.raises(ValueError, match="digest differs"):
        validate_local_ocr_house_ledger_page(page)


def test_carried_context_chain_and_stream_continuity_guards():
    cap10 = _make_capture(_sample_ledger_html(printed_page="18", close_office=False), page=10)
    cap11 = _make_capture(_sample_continuation_html(printed_page="19", with_top_ditto=False), page=11)
    cap12 = _make_capture(_sample_continuation_html(printed_page="20", with_top_ditto=False), page=12)

    p10 = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=10,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap10,
    )
    carry_11 = {
        "organizational_group": "MEMBERS REPRESENTATION ALLOW",
        "organization": "HON. JANE DOE",
        "fiscal_or_legislative_year": "2008",
        "program": "OFFICIAL EXPENSES OF MEMBERS",
        "cost_category": "EQUIPMENT",
        "origin_source_page": 10,
        "origin_printed_page": "18",
        "origin_witness_sha256": "sha256:" + hashlib.sha256(cap10).hexdigest(),
        "origin_witness_bytes": len(cap10),
    }
    p11 = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=11,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap11,
        carried_context=carry_11,
        carried_context_origin_bytes=cap10,
    )
    assert p11["header_basis"] == "contiguous_local_ocr_section"
    assert p11["records"][0]["organization"] == "HON. JANE DOE"
    assert p11["records"][0]["cost_category"] == "EQUIPMENT"

    # Stream continuity accepts 10 -> 11 cleanly.
    stream_state: dict[str, Any] = {}
    verify_local_ocr_house_ledger_stream_continuity(p10, stream_state)
    verify_local_ocr_house_ledger_stream_continuity(p11, stream_state)

    # Stream continuity rejects p11 without preceding p10 (e.g. across a quarantine break).
    broken_state: dict[str, Any] = {}
    with pytest.raises(ValueError, match="breaks stream continuity"):
        verify_local_ocr_house_ledger_stream_continuity(p11, broken_state)

    # Refuses carried_context when page 10 already closed its office with OFFICE TOTALS:.
    cap10_closed = _make_capture(_sample_ledger_html(printed_page="18", close_office=True), page=10)
    carry_closed = {
        **carry_11,
        "origin_witness_sha256": "sha256:" + hashlib.sha256(cap10_closed).hexdigest(),
        "origin_witness_bytes": len(cap10_closed),
    }
    with pytest.raises(ValueError, match="no active organization"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=11,
            physical_pages=20,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=cap11,
            carried_context=carry_closed,
            carried_context_origin_bytes=cap10_closed,
        )

    # Refuses carried_context if current page declares its own office heading!
    with pytest.raises(ValueError, match="declares its own office/group heading"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=11,
            physical_pages=20,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=_make_capture(_sample_ledger_html(printed_page="19"), page=11),
            carried_context=carry_11,
            carried_context_origin_bytes=cap10,
        )

    # Refuses stale program/cost_category on a +2 span (must carry office-level only!).
    with pytest.raises(ValueError, match="without page_map requires strictly consecutive"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=12,
            physical_pages=20,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=cap12,
            carried_context=carry_11,
            carried_context_origin_bytes=cap10,
        )


def test_multipart_house_end_to_end_duckdb_and_overlap_refusal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    archive_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(archive_root))
    pdf1 = tmp_path / "house_2008q1_pt1.pdf"
    pdf2 = tmp_path / "house_2008q1_pt2.pdf"
    sha1, sz1 = _make_blank_pdf(pdf1, 4)
    sha2, sz2 = _make_blank_pdf(pdf2, 4)
    _archive_pdf(archive_root, pdf1)
    _archive_pdf(archive_root, pdf2)

    review_path = tmp_path / "independent_review.json"
    review_path.write_text(json.dumps({"reviewed_by": "test-suite", "verified": True}), encoding="utf-8")
    review_pin = pin(review_path)

    caps_dir = tmp_path / "captures"
    caps_dir.mkdir()
    c1_p2 = caps_dir / "pt1_p2.json"
    c1_p3 = caps_dir / "pt1_p3.json"
    c1_p4 = caps_dir / "pt1_p4.json"
    c2_p2 = caps_dir / "pt2_p2.json"
    c2_p3 = caps_dir / "pt2_p3.json"
    c1_p2.write_bytes(_make_capture(_sample_ledger_html(printed_page="1"), source_sha256=sha1, page=2))
    c1_p3.write_bytes(
        _make_capture(_sample_continuation_html(printed_page="2", with_top_ditto=False), source_sha256=sha1, page=3)
    )
    c1_p4.write_bytes(
        _make_capture(_sample_ledger_html(printed_page="3"), finish_reason="length", source_sha256=sha1, page=4)
    )
    c2_p2.write_bytes(_make_capture(_sample_ledger_html(printed_page="4"), source_sha256=sha2, page=2))
    c2_p3.write_bytes(_make_capture(_sample_index_html(printed_page="5"), source_sha256=sha2, page=3))

    vol1 = {
        "id": "house-2008-01-01-pdf-part-1",
        "url": "https://archive.org/download/statementofdisbu20081unit/statementofdisbu20081unit.pdf",
        "kind": "part",
        "part_number": 1,
        "source_sha256": sha1,
        "source_byte_size": sz1,
        "physical_page_count": 4,
        "period_start": "2008-01-01",
        "period_end": "2008-03-31",
        "page_map_entries": [
            {
                "physical_page": 1,
                "printed_page": "(III)",
                "section_role": "front_matter_portrait",
                "is_front_or_back_matter": True,
                "is_non_financial_index": False,
            },
            {
                "physical_page": 2,
                "printed_page": "1",
                "section_role": "house_ledger_sideways",
                "is_front_or_back_matter": False,
                "is_non_financial_index": False,
            },
            {
                "physical_page": 3,
                "printed_page": "2",
                "section_role": "house_ledger_sideways",
                "is_front_or_back_matter": False,
                "is_non_financial_index": False,
            },
            {
                "physical_page": 4,
                "printed_page": "3",
                "section_role": "house_ledger_sideways",
                "is_front_or_back_matter": False,
                "is_non_financial_index": False,
            },
        ],
        "captures_by_page": {2: c1_p2, 3: c1_p3, 4: c1_p4},
    }
    vol2 = {
        "id": "house-2008-01-01-pdf-part-2",
        "url": "https://archive.org/download/statementofdisbu20082unit/statementofdisbu20082unit.pdf",
        "kind": "part",
        "part_number": 2,
        "source_sha256": sha2,
        "source_byte_size": sz2,
        "physical_page_count": 4,
        "period_start": "2008-01-01",
        "period_end": "2008-03-31",
        "page_map_entries": [
            {
                "physical_page": 1,
                "printed_page": "(III)",
                "section_role": "front_matter_portrait",
                "is_front_or_back_matter": True,
                "is_non_financial_index": False,
            },
            {
                "physical_page": 2,
                "printed_page": "4",
                "section_role": "house_ledger_sideways",
                "is_front_or_back_matter": False,
                "is_non_financial_index": False,
            },
            {
                "physical_page": 3,
                "printed_page": "5",
                "section_role": "house_appendix_index_portrait",
                "is_front_or_back_matter": False,
                "is_non_financial_index": True,
            },
            {
                "physical_page": 4,
                "printed_page": "6",
                "section_role": "house_ledger_sideways",
                "is_front_or_back_matter": False,
                "is_non_financial_index": False,
            },
        ],
        "captures_by_page": {2: c2_p2, 3: c2_p3},
    }

    proof = build_house_pre2011_ledger_proof(
        volumes=[vol1, vol2],
        output_dir=tmp_path / "proof",
        archive_root=archive_root,
        review_evidence=[review_pin],
    )
    from rulespec_artifacts import ArtifactPin

    gen_dir = Path(proof["generation_dir"])
    ev_dir = Path(proof["evidence_dir"])
    expected_pin = ArtifactPin(**proof["generation_pin"])
    assert verify_generation(gen_dir, expected_pin=expected_pin).pin == expected_pin
    admitted = verify_evidence(ev_dir, archive_root=archive_root)
    assert admitted.pin.artifact_digest.startswith("sha256:")

    # Both parts coexist as distinct Parquet shards inside report_year=2008/report_start_month=1!
    part_dir = gen_dir / "house_disbursement_pdf_rows" / "report_year=2008" / "report_start_month=1"
    shards = sorted(p.name for p in part_dir.glob("*.parquet"))
    assert shards == ["part-000000.parquet", "part-000001.parquet"]

    selected_dir = download_generation(monkeypatch, gen_dir, ev_dir, tmp_path / "selected", TABLES)
    monkeypatch.setattr(mcp_server, "DATA_DIR", selected_dir)
    with mcp_server._build_connection() as conn:
        page_rows = conn.execute(
            "SELECT source_file_id, source_page, printed_page, page_status, header_basis, record_count "
            "FROM house_disbursement_pdf_pages ORDER BY source_file_id, source_page"
        ).fetchall()
        assert page_rows == [
            ("house-2008-01-01-pdf-part-1", 1, "(III)", STATUS_FRONT_BACK_OR_BLANK, None, 0),
            ("house-2008-01-01-pdf-part-1", 2, "1", STATUS_LEDGER_READ, "printed_on_page", 6),
            ("house-2008-01-01-pdf-part-1", 3, "2", STATUS_LEDGER_READ, "contiguous_local_ocr_section", 3),
            ("house-2008-01-01-pdf-part-1", 4, "3", STATUS_QUARANTINED, None, 0),
            ("house-2008-01-01-pdf-part-2", 1, "(III)", STATUS_FRONT_BACK_OR_BLANK, None, 0),
            ("house-2008-01-01-pdf-part-2", 2, "4", STATUS_LEDGER_READ, "printed_on_page", 6),
            ("house-2008-01-01-pdf-part-2", 3, "5", STATUS_NON_FINANCIAL_INDEX, None, 0),
            ("house-2008-01-01-pdf-part-2", 4, "6", STATUS_PENDING_LOCAL_OCR, None, 0),
        ]
        # Verify carried context on part-1 page 3 (printed page 2)!
        p3_rows = conn.execute(
            "SELECT organization, cost_category, vendor_name, amount, qtd_amount, row_kind "
            "FROM house_disbursement_pdf_rows "
            "WHERE source_file_id='house-2008-01-01-pdf-part-1' AND source_page=3 ORDER BY source_row_index"
        ).fetchall()
        assert p3_rows == [
            ("HON. JANE DOE", "EQUIPMENT", "ACME CORP", Decimal("75.50"), Decimal("75.50"), "transaction"),
            ("HON. JANE DOE", "EQUIPMENT", "BETA SUPPLY", Decimal("24.50"), Decimal("24.50"), "transaction"),
            ("HON. JANE DOE", "EQUIPMENT", None, None, Decimal("100.00"), "subtotal"),
        ]
        # Zero leaked rows from quarantined, front/back, index, or pending pages!
        assert conn.execute(
            "SELECT count(*) FROM house_disbursement_pdf_rows "
            "WHERE (source_file_id='house-2008-01-01-pdf-part-1' AND source_page IN (1, 4)) "
            "OR (source_file_id='house-2008-01-01-pdf-part-2' AND source_page IN (1, 3, 4))"
        ).fetchone() == (0,)

    # Verify implementation closure pins house_pre2011_ledger_ocr.py!
    impl = implementation("house", "ledger")
    assert any(f["path"].endswith("house_pre2011_ledger_ocr.py") for f in impl["files"])

    # Verify multi-part overlap refusal (overlapping printed page 3 across parts 1 and 2).
    sel = json.loads(Path(proof["selection"]["path"]).read_text())
    src1, src2 = sel["files"]
    verify_house_multipart_disjoint_coverage([src1, src2])

    overlap_pm_path = tmp_path / "overlap_pm.json"
    overlap_pm_data = json.loads(Path(src2["part_coverage"]["page_map"]["path"]).read_text())
    overlap_pm_data["entries"][1]["printed_page"] = "3"  # collides with part-1!
    overlap_pm_path.write_text(json.dumps(overlap_pm_data), encoding="utf-8")
    overlap_pm_pin = pin(overlap_pm_path)
    src2_overlap = {
        **src2,
        "part_coverage": {
            "schema": HOUSE_MULTIPART_COVERAGE_SCHEMA,
            "part_number": 2,
            "printed_page_start": 3,
            "printed_page_end": 6,
            "page_map": overlap_pm_pin,
        },
        "structured_observations": [{**obs, "page_map": overlap_pm_pin} for obs in src2["structured_observations"]],
    }
    with pytest.raises(ValueError, match="House multi-part overlap on printed page 3"):
        verify_house_multipart_disjoint_coverage([src1, src2_overlap])

    # Cross-chamber part_coverage mismatch fails closed in processing_inputs.
    wrong_chamber = {**src1, "chamber": "senate"}
    with pytest.raises(ValueError, match="restricted to chamber='house'"):
        processing_inputs(wrong_chamber)

    # Mismatched page_map part_number, duplicate part_number, kind='full' mixing, and mismatched item page_map all fail closed!
    with pytest.raises(ValueError, match="part_number 2 differs from expected 1"):
        verify_house_multipart_disjoint_coverage(
            [src1, {**src2, "part_number": 1, "part_coverage": {**src2["part_coverage"], "part_number": 1}}]
        )
    dup_pm_path = tmp_path / "dup_part_pm.json"
    dup_pm_data = json.loads(Path(src2["part_coverage"]["page_map"]["path"]).read_text())
    dup_pm_data["part_number"] = 1
    dup_pm_path.write_text(json.dumps(dup_pm_data), encoding="utf-8")
    dup_pm_pin = pin(dup_pm_path)
    src2_dup_part = {
        **src2,
        "part_number": 1,
        "part_coverage": {**src2["part_coverage"], "part_number": 1, "page_map": dup_pm_pin},
        "structured_observations": [{**obs, "page_map": dup_pm_pin} for obs in src2["structured_observations"]],
    }
    with pytest.raises(ValueError, match="Duplicate House part_number"):
        verify_house_multipart_disjoint_coverage([src1, src2_dup_part])
    with pytest.raises(ValueError, match="kind='part'"):
        verify_house_source_part_coverage({**src1, "kind": "full"})
    with pytest.raises(ValueError, match="page_map pin differs"):
        verify_house_source_part_coverage(
            {
                **src1,
                "structured_observations": [{**src1["structured_observations"][0], "page_map": overlap_pm_pin}],
            }
        )
    # Native fallback on front/back or index pages under part_coverage fails closed.
    with pytest.raises(ValueError, match="prohibits native fallback"):
        verify_house_source_part_coverage({**src1, "structured_observations": src1["structured_observations"][1:]})

    # Rehashed/tampered cached reading output fails exact replay in pages().
    import gzip

    manifest = json.loads(Path(proof["reading_manifest"]["path"]).read_text())
    entry1 = manifest["files"][0]
    with gzip.open(entry1["output"]["path"], "rt", encoding="utf-8") as stream:
        cached_pages = [json.loads(line) for line in stream]
    cached_pages[1]["records"][0]["amount"] = "999999.99"
    tampered_gz = tmp_path / "tampered.jsonl.gz"
    with gzip.open(tampered_gz, "wt", encoding="utf-8") as stream:
        for cp in cached_pages:
            stream.write(json.dumps(cp) + "\n")
    with pytest.raises(ValueError, match="digest differs|exact retained input"):
        list(pages(src1, {**entry1, "output": pin(tampered_gz)}))

    # Wrong reading profile rejected by validate_page_content.
    with pytest.raises(ValueError, match="cannot enter another reading profile"):
        validate_page_content(cached_pages[1], "financial-summary")


def test_midpage_office_switch_updates_stream_and_refuses_stale_carry(tmp_path: Path):
    """A continuation page that switches offices mid-page updates active_origin and blocks stale carry."""
    cap10 = _make_capture(_sample_ledger_html(printed_page="10", close_office=False), page=10)
    switch_html = (
        "STATEMENT OF DISBURSEMENTS\n\n11\n\n"
        "<table><tbody>"
        "<tr><td>02-10</td><td>P1</td><td>08VA0100010</td><td>ACME</td>"
        "<td>02/01/08</td><td>02/05/08</td><td>TONER</td><td>50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>OFFICE TOTALS:</td><td>50.00</td></tr>"
        "<tr><td>2008 HON. JOHN SMITH</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>OFFICIAL EXPENSES OF MEMBERS</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>TRAVEL</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>02-12</td><td>P1</td><td>08VA0200001</td><td>DELTA AIR</td>"
        "<td>02/08/08</td><td>02/09/08</td><td>AIRFARE</td><td>300.00</td></tr>"
        "</tbody></table>"
    )
    cap11 = _make_capture(switch_html, page=11)
    cap12 = _make_capture(_sample_continuation_html(printed_page="12", with_top_ditto=False), page=12)

    p10 = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=10,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap10,
    )
    carry_11 = {
        "organizational_group": "MEMBERS REPRESENTATION ALLOW",
        "organization": "HON. JANE DOE",
        "fiscal_or_legislative_year": "2008",
        "program": "OFFICIAL EXPENSES OF MEMBERS",
        "cost_category": "EQUIPMENT",
        "origin_source_page": 10,
        "origin_printed_page": "10",
        "origin_witness_sha256": "sha256:" + hashlib.sha256(cap10).hexdigest(),
        "origin_witness_bytes": len(cap10),
    }
    p11 = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=11,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap11,
        carried_context=carry_11,
        carried_context_origin_bytes=cap10,
    )
    assert p11["records"][0]["organization"] == "HON. JANE DOE"
    assert p11["records"][-1]["organization"] == "HON. JOHN SMITH"
    assert p11["records"][-1]["cost_category"] == "TRAVEL"

    # Page 12 carrying HON. JOHN SMITH from page 11 succeeds!
    carry_12_ok = {
        "organizational_group": None,
        "organization": "HON. JOHN SMITH",
        "fiscal_or_legislative_year": "2008",
        "program": "OFFICIAL EXPENSES OF MEMBERS",
        "cost_category": "TRAVEL",
        "origin_source_page": 11,
        "origin_printed_page": "11",
        "origin_witness_sha256": "sha256:" + hashlib.sha256(cap11).hexdigest(),
        "origin_witness_bytes": len(cap11),
    }
    p12_ok = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=12,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap12,
        carried_context=carry_12_ok,
        carried_context_origin_bytes=cap11,
    )
    stream_state: dict[str, Any] = {}
    verify_local_ocr_house_ledger_stream_continuity(p10, stream_state)
    verify_local_ocr_house_ledger_stream_continuity(p11, stream_state)
    verify_local_ocr_house_ledger_stream_continuity(p12_ok, stream_state)

    # Page 12 attempting to stale-carry HON. JANE DOE from page 10 across page 11's office switch FAILS CLOSED!
    stale_p12 = json.loads(json.dumps(p12_ok))
    stale_p12["structured_provenance"]["context_origin"]["origin_source_page"] = 10
    stale_p12["structured_provenance"]["context_origin"]["organization"] = "HON. JANE DOE"
    stream_state2: dict[str, Any] = {}
    verify_local_ocr_house_ledger_stream_continuity(p10, stream_state2)
    verify_local_ocr_house_ledger_stream_continuity(p11, stream_state2)
    with pytest.raises(ValueError, match="breaks stream continuity"):
        verify_local_ocr_house_ledger_stream_continuity(stale_p12, stream_state2)


def test_b1_continuation_ending_in_office_totals_still_validates_stream_continuity():
    """B1 regression: a continuation page closing with detail OFFICE TOTALS: MUST verify incoming carry first."""
    cap10 = _make_capture(_sample_ledger_html(printed_page="10", close_office=False), page=10)
    closing_cont_html = (
        "STATEMENT OF DISBURSEMENTS\n\n11\n\n"
        "<table><tbody>"
        "<tr><td>02-10</td><td>P1</td><td>08VA0100010</td><td>ACME</td>"
        "<td>02/01/08</td><td>02/05/08</td><td>TONER</td><td>50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>OFFICE TOTALS:</td><td>50.00</td></tr>"
        "</tbody></table>"
    )
    cap11 = _make_capture(closing_cont_html, page=11)
    p10 = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=10,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap10,
    )
    carry_11 = {
        "organizational_group": "MEMBERS REPRESENTATION ALLOW",
        "organization": "HON. JANE DOE",
        "fiscal_or_legislative_year": "2008",
        "program": "OFFICIAL EXPENSES OF MEMBERS",
        "cost_category": "EQUIPMENT",
        "origin_source_page": 10,
        "origin_printed_page": "10",
        "origin_witness_sha256": "sha256:" + hashlib.sha256(cap10).hexdigest(),
        "origin_witness_bytes": len(cap10),
    }
    p11 = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=11,
        physical_pages=20,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=cap11,
        carried_context=carry_11,
        carried_context_origin_bytes=cap10,
    )
    assert p11["structured_provenance"]["ending_context"] is None

    # Valid stream 10 -> 11 passes and clears stream_state after p11 closes the office.
    ok_state: dict[str, Any] = {}
    verify_local_ocr_house_ledger_stream_continuity(p10, ok_state)
    verify_local_ocr_house_ledger_stream_continuity(p11, ok_state)
    assert ok_state == {}

    # Broken stream (p11 directly after empty/quarantined stream) MUST raise ValueError!
    with pytest.raises(ValueError, match="breaks stream continuity"):
        verify_local_ocr_house_ledger_stream_continuity(p11, {})


def test_b2_carried_context_rejects_cross_volume_wrong_page_quarantined_and_index_origins(tmp_path: Path):
    """B2 regression: origin witness replay enforces volume SHA, page number, full quarantine, and ledger role."""
    from spicy_regs.pipelines.house_pre2011_ledger_ocr import HOUSE_PAGE_MAP_SCHEMA, load_and_verify_house_page_map

    cap11 = _make_capture(_sample_continuation_html(printed_page="11", with_top_ditto=False), page=11)

    # 1. Cross-volume origin capture stamped with wrong source_sha256
    wrong_vol_origin = _make_capture(
        _sample_ledger_html(printed_page="10"),
        source_sha256="sha256:" + "f" * 64,
        page=10,
    )
    carry_wrong_vol = {
        "organizational_group": "MEMBERS REPRESENTATION ALLOW",
        "organization": "HON. JANE DOE",
        "fiscal_or_legislative_year": "2008",
        "program": "OFFICIAL EXPENSES OF MEMBERS",
        "cost_category": "EQUIPMENT",
        "origin_source_page": 10,
        "origin_printed_page": "10",
        "origin_witness_sha256": "sha256:" + hashlib.sha256(wrong_vol_origin).hexdigest(),
        "origin_witness_bytes": len(wrong_vol_origin),
    }
    with pytest.raises(ValueError, match="source_sha256 differs"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=11,
            physical_pages=20,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=cap11,
            carried_context=carry_wrong_vol,
            carried_context_origin_bytes=wrong_vol_origin,
        )

    # 2. Wrong page stamp inside origin capture
    wrong_page_origin = _make_capture(_sample_ledger_html(printed_page="10"), source_sha256=SRC_SHA, page=99)
    with pytest.raises(ValueError, match="capture page differs"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=11,
            physical_pages=20,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=cap11,
            carried_context={
                **carry_wrong_vol,
                "origin_witness_sha256": "sha256:" + hashlib.sha256(wrong_page_origin).hexdigest(),
                "origin_witness_bytes": len(wrong_page_origin),
            },
            carried_context_origin_bytes=wrong_page_origin,
        )

    # 3. Quarantined origin capture (e.g. monetary heading row) rejected!
    bad_origin_html = (
        "STATEMENT OF DISBURSEMENTS\n\n10\n\n<table><tbody>"
        "<tr><td>2008 HON. JANE DOE—Con.</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>01-15</td><td>P1</td><td>08VA0100001</td><td>STAPLES</td><td>01/05/08</td><td>01/05/08</td><td>UTILITIES</td><td>50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>RENT, COMMUNICATION, UTILITIES TOTALS:</td><td>10 824 45</td><td></td></tr>"
        "</tbody></table>"
    )
    bad_origin = _make_capture(bad_origin_html, source_sha256=SRC_SHA, page=10)
    with pytest.raises(ValueError, match="did not qualify as ledger_read"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=11,
            physical_pages=20,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=cap11,
            carried_context={
                **carry_wrong_vol,
                "origin_witness_sha256": "sha256:" + hashlib.sha256(bad_origin).hexdigest(),
                "origin_witness_bytes": len(bad_origin),
            },
            carried_context_origin_bytes=bad_origin,
        )

    # 4. Non-ledger origin_page in page_map rejected!
    pm_path = tmp_path / "pm_idx_origin.json"
    entries = [
        {
            "physical_page": p,
            "printed_page": str(p),
            "section_role": "house_appendix_index_portrait" if p == 10 else "house_ledger_sideways",
            "is_front_or_back_matter": False,
            "is_non_financial_index": p == 10,
        }
        for p in range(1, 13)
    ]
    pm_path.write_text(
        json.dumps(
            {
                "schema": HOUSE_PAGE_MAP_SCHEMA,
                "source_id": "house-test-part-1",
                "source_sha256": SRC_SHA,
                "source_byte_size": SRC_BYTES,
                "physical_page_count": 12,
                "part_number": 1,
                "period_start": PERIOD_START.isoformat(),
                "period_end": PERIOD_END.isoformat(),
                "entries": entries,
            }
        ),
        encoding="utf-8",
    )
    pm = load_and_verify_house_page_map(
        pin(pm_path),
        expected_source_sha256=SRC_SHA,
        expected_physical_page_count=12,
        expected_source_id="house-test-part-1",
    )
    valid_origin = _make_capture(_sample_ledger_html(printed_page="10"), source_sha256=SRC_SHA, page=10)
    with pytest.raises(ValueError, match="origin page 10 is non-ledger"):
        read_local_ocr_house_ledger_page(
            source_sha256=SRC_SHA,
            source_byte_size=SRC_BYTES,
            source_page=11,
            physical_pages=12,
            report_period_start=PERIOD_START,
            report_period_end=PERIOD_END,
            capture_bytes=cap11,
            page_map=pm,
            carried_context={
                **carry_wrong_vol,
                "origin_witness_sha256": "sha256:" + hashlib.sha256(valid_origin).hexdigest(),
                "origin_witness_bytes": len(valid_origin),
            },
            carried_context_origin_bytes=valid_origin,
        )


def test_b3_intertable_headings_and_w1_summary_office_totals_preserve_attribution():
    """B3 & W1 regressions: inter-table Member headings switch office; 2-col summary OFFICE TOTALS: keeps Member."""
    html = (
        "STATEMENT OF DISBURSEMENTS\n\n250\n\n"
        "<table><tbody>"
        "<tr><td>MEMBERS REPRESENTATION ALLOW—Con.</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>2008 HON. ALICE ADAMS</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>TRAVEL</td><td>100.00</td><td>50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td>OFFICE TOTALS:</td><td>100.00</td><td>50.00</td></tr>"
        "<tr><td>OFFICIAL EXPENSES OF MEMBERS</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>TRAVEL</td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>"
        "<tr><td>01-10</td><td>P1</td><td>08CA0100001</td><td>UNITED AIR</td><td>01/05/08</td><td>01/05/08</td><td>AIRFARE</td><td>50.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>TRAVEL TOTALS:</td><td>50.00</td></tr>"
        "</tbody></table>\n\n"
        "2008 HON. BOB BAKER\n"
        "OFFICIAL EXPENSES OF MEMBERS\n"
        "SUPPLIES AND MATERIALS\n\n"
        "<table><tbody>"
        "<tr><td>02-10</td><td>P1</td><td>08TX0200001</td><td>STAPLES</td><td>02/05/08</td><td>02/05/08</td><td>PAPER</td><td>75.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>SUPPLIES AND MATERIALS TOTALS:</td><td>75.00</td></tr>"
        "</tbody></table>"
    )
    page = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=262,
        physical_pages=500,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(html, page=262),
    )
    validate_local_ocr_house_ledger_page(page)
    assert page["status"] == STATUS_LEDGER_READ
    tx_rows = [r for r in page["records"] if r["row_kind"] == "transaction"]
    # W1: Alice Adams's detail transaction AFTER 2-column summary OFFICE TOTALS: keeps HON. ALICE ADAMS!
    assert tx_rows[0]["organization"] == "HON. ALICE ADAMS"
    assert tx_rows[0]["cost_category"] == "TRAVEL"
    # B3: Bob Baker's Table 1 transaction picks up the inter-table heading HON. BOB BAKER (not Alice Adams)!
    assert tx_rows[1]["organization"] == "HON. BOB BAKER"
    assert tx_rows[1]["program"] == "OFFICIAL EXPENSES OF MEMBERS"
    assert tx_rows[1]["cost_category"] == "SUPPLIES AND MATERIALS"
    assert page["structured_provenance"]["ending_context"]["organization"] == "HON. BOB BAKER"


def test_b4_and_w2_w3_w4_w6_standalone_replay_and_edge_hardening(tmp_path: Path):
    """B4, W2, W3, W4, W6 regressions: standalone replay pin coupling, clipped-dot money, positive logprobs, bools."""
    from spicy_regs.pipelines.house_pre2011_ledger_ocr import (
        QUALIFICATION_SCHEMA,
        read_retained_local_ocr_house_ledger,
    )

    # W2: clipped-thousands-dot detached money ("28.749.98") is quarantined fail-closed!
    clipped_html = "CARRYOVER 28.749.98\n\n" + _sample_ledger_html(printed_page="40")
    p_clipped = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=40,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(clipped_html, page=40),
    )
    assert p_clipped["status"] == STATUS_QUARANTINED
    assert (
        "local_ocr_detached_non_table_monetary_line"
        in p_clipped["structured_provenance"]["ocr_audit"]["quarantine_reasons"]
    )

    # W3: positive logprobs (+5.0) are quarantined as invalid confidence metadata!
    p_pos = read_local_ocr_house_ledger_page(
        source_sha256=SRC_SHA,
        source_byte_size=SRC_BYTES,
        source_page=40,
        physical_pages=100,
        report_period_start=PERIOD_START,
        report_period_end=PERIOD_END,
        capture_bytes=_make_capture(_sample_ledger_html(printed_page="40"), conf=_good_conf(p05=5.0), page=40),
    )
    assert p_pos["status"] == STATUS_QUARANTINED
    assert "local_ocr_invalid_confidence_metadata" in p_pos["structured_provenance"]["ocr_audit"]["quarantine_reasons"]

    # B4 & W6: standalone read_retained_local_ocr_house_ledger refuses swapped capture, empty review_evidence, and capture_binding!
    cap_a = tmp_path / "cap_a.json"
    cap_b = tmp_path / "cap_b.json"
    cap_a.write_bytes(_make_capture(_sample_ledger_html(printed_page="18"), page=30))
    cap_b.write_bytes(
        _make_capture(_sample_ledger_html(printed_page="18").replace("JANE DOE", "EVIL SWAPPED"), page=30)
    )
    rev = tmp_path / "rev.json"
    rev.write_text('{"ok": true}', encoding="utf-8")
    pin_a, pin_b, pin_rev = pin(cap_a), pin(cap_b), pin(rev)

    qual = {
        "schema": QUALIFICATION_SCHEMA,
        "status": "accepted_local_ocr",
        "expected_page_status": STATUS_LEDGER_READ,
        "source_id": "house-2008-01-01-pdf-part-1",
        "source_sha256": SRC_SHA,
        "source_byte_size": SRC_BYTES,
        "page": 30,
        "physical_pages": 100,
        "report_period_start": PERIOD_START.isoformat(),
        "report_period_end": PERIOD_END.isoformat(),
        "two_digit_year_century": 2000,
        "capture": {"sha256": pin_a["sha256"], "bytes": pin_a["bytes"]},
        "review_evidence": [pin_rev],
    }
    q_path = tmp_path / "qual.json"
    q_path.write_text(json.dumps(qual), encoding="utf-8")
    q_pin = pin(q_path)

    # Swapped capture fails closed on standalone replay!
    with pytest.raises(ValueError, match="capture digest differs"):
        read_retained_local_ocr_house_ledger({"page": 30, "qualification": q_pin, "capture": pin_b})

    # capture_binding forbidden on local-OCR House item (W6)!
    with pytest.raises(ValueError, match="capture_binding"):
        read_retained_local_ocr_house_ledger(
            {"page": 30, "qualification": q_pin, "capture": pin_a, "capture_binding": {"x": 1}}
        )

    # Empty review_evidence fails closed on standalone replay!
    q_no_rev = tmp_path / "qual_no_rev.json"
    q_no_rev.write_text(json.dumps({**qual, "review_evidence": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="omits its independent source review"):
        read_retained_local_ocr_house_ledger({"page": 30, "qualification": pin(q_no_rev), "capture": pin_a})

    # W4: validate_local_ocr_house_ledger_page rejects ledger_read with header_basis=None or bad ocr_audit!
    good_page = read_retained_local_ocr_house_ledger({"page": 30, "qualification": q_pin, "capture": pin_a})
    from spicy_regs.pipelines.house_pre2011_ledger_ocr import _reconciliation_digest

    bad_basis = json.loads(json.dumps(good_page))
    bad_basis["header_basis"] = None
    bad_basis["structured_provenance"]["reconciliation_sha256"] = _reconciliation_digest(bad_basis)
    with pytest.raises(ValueError, match="requires non-None header_basis"):
        validate_local_ocr_house_ledger_page(bad_basis)
