"""Adversarial unit, cross-lane continuity, and end-to-end DuckDB tests for retained Flex OCR replay."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pymupdf
import pytest

from spicy_docs.storage.raw_archive import CentralRawArchiveStore
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.congressional_disbursement_pages import (
    implementation,
    pin,
    processing_inputs,
    read_pages,
)
from spicy_regs.pipelines.congressional_disbursement_tables import build
from spicy_regs.pipelines.house_pre2011_ledger_ocr import (
    QUALIFICATION_SCHEMA as HOUSE_QUAL_SCHEMA,
    QUALIFICATION_STATUS_PENDING as HOUSE_Q_PENDING,
    STATUS_LEDGER_READ as HOUSE_STATUS_LEDGER_READ,
    STATUS_NON_FINANCIAL_INDEX as HOUSE_STATUS_INDEX,
    STATUS_QUARANTINED as HOUSE_STATUS_QUARANTINED,
    HousePageMapEntry,
    HouseVolumePageMap,
    build_house_pre2011_ledger_proof,
    read_local_ocr_house_ledger_page,
    read_retained_local_ocr_house_ledger,
    validate_local_ocr_house_ledger_page,
    verify_local_ocr_house_ledger_stream_continuity,
)
from spicy_regs.pipelines.retained_flex_ledger_ocr import (
    CAPTURE_KIND_LOCAL_FAST_OCR,
    CAPTURE_KIND_RETAINED_FLEX,
    MAX_FLEX_ARTIFACT_BYTES,
    flex_capture_digest_summary,
    project_house_flex_outcome_to_html,
    project_senate_flex_outcome_to_html,
    validate_flex_audit_mapping,
    verify_and_decode_retained_flex_bundle,
    verify_bounded_pin,
)
from spicy_regs.pipelines.senate_pre2011_ledger_ocr import (
    QUALIFICATION_SCHEMA as SENATE_QUAL_SCHEMA,
    QUALIFICATION_STATUS_ACCEPTED as SENATE_Q_ACCEPTED,
    STATUS_LEDGER_READ as SENATE_STATUS_LEDGER_READ,
    STATUS_QUARANTINED as SENATE_STATUS_QUARANTINED,
    STATUS_SECTION_D as SENATE_STATUS_SECTION_D,
    compute_page_counts,
    interpret_local_ocr_senate_ledger_page,
    read_retained_local_ocr_senate_ledger,
    validate_local_ocr_senate_ledger_page,
    verify_local_ocr_ledger_stream_continuity,
)
from spicy_regs.pipelines.senate_pre2011_pagination import (
    PageMapEntry,
    SenateVolumePageMap,
    load_and_verify_volume_page_map,
)
from spicy_regs.schemas.senate_disbursements import TABLES as SENATE_TABLES
from spicy_regs.source_evidence import verify_evidence


def _sha256(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _hex_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _make_pdf(num_pages: int = 4) -> bytes:
    with pymupdf.open() as doc:
        for idx in range(num_pages):
            page = doc.new_page()
            page.insert_text((72, 72), f"Historical Disbursements Page {idx + 1}")
        return doc.tobytes()


def _local_ocr_bytes(
    text: str,
    *,
    source_sha256: str | None = None,
    page: int | None = None,
    finish_reason: str = "stop",
) -> bytes:
    payload: dict[str, Any] = {
        "text": text,
        "finish_reason": finish_reason,
        "metadata": {
            "finish_reason": finish_reason,
            "logprob_confidence": {
                "p05_logprob": -0.0005,
                "min_window_logprob": -0.05,
                "low_conf_frac": 0.0002,
            },
        },
    }
    if source_sha256 is not None:
        payload["source_sha256"] = source_sha256
    if page is not None:
        payload["page"] = page
    return (json.dumps(payload, indent=2) + "\n").encode("utf-8")


def _make_flex_bundle_bytes(
    *,
    source_id: str,
    source_sha256: str,
    page: int,
    outcome: dict[str, Any],
    clockwise_degrees: int = 90,
    status_code: int = 200,
    resp_status: str = "completed",
    resp_error: Any = None,
    incomplete_details: Any = None,
    obs_status: str = "observed_unqualified",
    obs_issues: list[Any] | None = None,
    model: str = "gpt-6.1-terra",
    response_id: str = "resp_test_001",
    tamper_text: str | None = None,
    extra_output_chunks: int = 0,
    tamper_request_key: str | None = None,
) -> dict[str, bytes]:
    plan_sha = _hex_sha256(f"plan:{source_id}".encode())
    req_sha = _hex_sha256(f"req:{source_id}:p{page}".encode())
    req_key = f"{source_id}-p{page}"

    page_record = {
        "source_id": source_id,
        "source_sha256": source_sha256,
        "page": page,
        "key": req_key,
        "plan_sha256": plan_sha,
        "request_sha256": req_sha,
        "orientation": {"clockwise_degrees": clockwise_degrees},
        "image": {"sha256": _hex_sha256(b"img"), "bytes": 3},
        "request": {"sha256": req_sha, "bytes": 10},
    }
    page_record_bytes = (json.dumps(page_record, indent=2) + "\n").encode("utf-8")

    output_text = json.dumps(outcome, ensure_ascii=False)
    content = [{"type": "output_text", "text": output_text}]
    for i in range(extra_output_chunks):
        content.append({"type": "output_text", "text": f"extra-{i}"})
    response_doc = {
        "request": {
            "key": tamper_request_key or req_key,
            "plan_sha256": plan_sha,
            "request_sha256": req_sha,
        },
        "transport": {
            "status_code": status_code,
            "headers": {"x-request-id": "req_test_001"},
        },
        "response": {
            "id": response_id,
            "model": model,
            "status": resp_status,
            "error": resp_error,
            "incomplete_details": incomplete_details,
            "output": [{"type": "message", "content": content}],
        },
    }
    response_bytes = (json.dumps(response_doc, indent=2) + "\n").encode("utf-8")

    observation = {
        "status": obs_status,
        "issues": [] if obs_issues is None else obs_issues,
        "page": {
            "path": f"/virtual/page-{page:05d}.json",
            "sha256": _hex_sha256(page_record_bytes),
            "bytes": len(page_record_bytes),
        },
        "response": {
            "path": f"/virtual/response-{page:05d}.json",
            "sha256": _hex_sha256(response_bytes),
            "bytes": len(response_bytes),
        },
        "configuration": {"model": model},
        "model_geometry": {"width": 1000, "height": 800},
        "text": output_text if tamper_text is None else tamper_text,
        "outcome": outcome,
    }
    observation_bytes = (json.dumps(observation, indent=2) + "\n").encode("utf-8")
    return {
        "observation": observation_bytes,
        "page_record": page_record_bytes,
        "response": response_bytes,
    }


def _write_flex_bundle(directory: Path, prefix: str, bundle_bytes: dict[str, bytes]) -> dict[str, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}
    for key in ("observation", "page_record", "response"):
        p = directory / f"{prefix}_{key}.json"
        p.write_bytes(bundle_bytes[key])
        paths[key] = p
    return paths


def _pin_flex_bundle(paths: dict[str, Path]) -> dict[str, dict[str, Any]]:
    return {key: pin(paths[key]) for key in ("observation", "page_record", "response")}


def _senate_ledger_outcome(
    *,
    page_label: str = "B-10",
    with_header: bool = True,
    funding_year_in_other: bool = False,
    uncertainties: list[str] | None = None,
    other_text: list[str] | None = None,
    payee: str = "ACME OFFICE SUPPLIES",
    amount: str = "125.50",
) -> dict[str, Any]:
    headings: list[str] = []
    extra_other = list(other_text or [])
    if with_header:
        headings = [
            "DETAILED AND SUMMARY STATEMENT OF EXPENDITURES",
            "OFFICE OF SENATOR TEST (D)",
            "SENATORS' OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT",
        ]
        if funding_year_in_other:
            extra_other.insert(0, "Funding Year 2008")
        else:
            headings.insert(2, "Funding Year 2008")
    tables: list[dict[str, Any]] = []
    if with_header:
        tables.append(
            {
                "title": "",
                "columns": [
                    "DESCRIPTION",
                    "NET FUNDS AVAILABLE AS OF 04/01/2008 ($)",
                    "NET EXPENDITURES FOR THE PERIOD OF 04/01/2008 THRU 09/30/2008 ($)",
                    "TOTAL FUNDING YTD ($)",
                ],
                "rows": [
                    {"cells": ["Authorization", "10,000.00", "", ""]},
                    {"cells": ["Supplementals", "0.00", "", ""]},
                    {"cells": ["Transfers", "0.00", "", ""]},
                    {"cells": ["Resc / Withdrawals", "0.00", "", ""]},
                    {"cells": ["Net Payroll Expenses", "", f"-{amount}", f"-{amount}"]},
                    {"cells": ["ORGANIZATION TOTALS", "10,000.00", f"-{amount}", f"-{amount}"]},
                    {"cells": ["UNEXPENDED BALANCE AS OF 09/30/2008", "", "", "9,874.50"]},
                ],
            }
        )
    tables.append(
        {
            "title": "",
            "columns": [
                "DOCUMENT NO.",
                "DATE POSTED",
                "PAYEE NAME",
                "OBLIGATION/SERVICE DATES START",
                "OBLIGATION/SERVICE DATES END",
                "DESCRIPTION",
                "AMOUNT ($)",
            ],
            "rows": [
                {
                    "cells": [
                        "DOC1001",
                        "05/15/2008",
                        payee,
                        "05/01/2008",
                        "05/15/2008",
                        "OFFICE SUPPLIES",
                        amount,
                    ]
                }
            ],
        }
    )
    return {
        "page_label": page_label,
        "headings": headings,
        "tables": tables,
        "other_text": extra_other,
        "uncertainties": list(uncertainties or []),
    }


def _house_ledger_outcome(
    *,
    page_label: str = "10",
    with_header: bool = True,
    office_heading: str = "2008 HON. JANE DOE",
    uncertainties: list[str] | None = None,
    payee: str = "VERIZON WIRELESS",
    amount: str = "250.00",
    close_office: bool = False,
) -> dict[str, Any]:
    headings: list[str] = []
    if with_header:
        headings = ["MEMBERS REPRESENTATIONAL ALLOW", office_heading, "OFFICIAL EXPENSES OF MEMBERS"]
    rows: list[dict[str, Any]] = [
        {
            "cells": [
                "02-15",
                "P1",
                "08VA0100001",
                payee,
                "01/01/08",
                "01/31/08",
                "TELECOMSRV/EQ/TOLL CHARGE",
                amount,
            ],
            "context": f"{office_heading}; OFFICIAL EXPENSES OF MEMBERS; RENT, COMMUNICATION, UTILITIES"
            if with_header
            else "",
        }
    ]
    if close_office:
        rows.append({"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", amount], "context": ""})
    return {
        "page_label": page_label,
        "headings": headings,
        "tables": [
            {
                "title": "RENT, COMMUNICATION, UTILITIES" if with_header else "",
                "columns": [
                    "DATE",
                    "SOURCE",
                    "VOUCHER NO.",
                    "PAYEE",
                    "SERVICE DATES",
                    "",
                    "DESCRIPTION",
                    "QUARTERLY AMOUNT",
                ],
                "rows": rows,
            }
        ],
        "other_text": [],
        "uncertainties": list(uncertainties or []),
    }


# ---------------------------------------------------------------------------
# 1. Cryptographic 3-file bundle verification & tamper rejection matrix
# ---------------------------------------------------------------------------


def test_retained_flex_bundle_tamper_matrix():
    src_sha = _sha256(b"fake-pdf-bytes")
    outcome = _senate_ledger_outcome()
    valid = _make_flex_bundle_bytes(
        source_id="senate-2008-04-01-pdf-part-1",
        source_sha256=src_sha,
        page=10,
        outcome=outcome,
    )
    verified = verify_and_decode_retained_flex_bundle(
        observation_bytes=valid["observation"],
        page_record_bytes=valid["page_record"],
        response_bytes=valid["response"],
        source_sha256=src_sha,
        source_page=10,
        source_id="senate-2008-04-01-pdf-part-1",
        expected_clockwise_degrees=90,
    )
    assert verified.quarantine_reasons == ()
    assert verified.warning_codes == ()
    assert verified.model == "gpt-6.1-terra"
    assert verified.orientation_clockwise_degrees == 90

    # Mutated page_record bytes -> ValueError
    with pytest.raises(ValueError, match="observation.page"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=valid["observation"],
            page_record_bytes=valid["page_record"] + b" ",
            response_bytes=valid["response"],
            source_sha256=src_sha,
            source_page=10,
        )

    # Mutated response bytes -> ValueError
    with pytest.raises(ValueError, match="observation.response"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=valid["observation"],
            page_record_bytes=valid["page_record"],
            response_bytes=valid["response"] + b" ",
            source_sha256=src_sha,
            source_page=10,
        )

    # Wrong source_sha256 / source_page / source_id
    with pytest.raises(ValueError, match="source_sha256"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=valid["observation"],
            page_record_bytes=valid["page_record"],
            response_bytes=valid["response"],
            source_sha256=_sha256(b"other-pdf"),
            source_page=10,
        )
    with pytest.raises(ValueError, match="page_record.page"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=valid["observation"],
            page_record_bytes=valid["page_record"],
            response_bytes=valid["response"],
            source_sha256=src_sha,
            source_page=11,
        )
    with pytest.raises(ValueError, match="source_id"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=valid["observation"],
            page_record_bytes=valid["page_record"],
            response_bytes=valid["response"],
            source_sha256=src_sha,
            source_page=10,
            source_id="senate-2008-04-01-pdf-part-2",
        )

    # Request envelope mismatch, HTTP != 200, status != completed, error != None, text mismatch, extra chunks, NaN
    bad_cases: list[tuple[dict[str, Any], str]] = [
        ({"tamper_request_key": "wrong-key"}, "request envelope"),
        ({"status_code": 500}, "HTTP status_code"),
        ({"resp_status": "incomplete"}, "completed"),
        ({"resp_error": {"message": "fail"}}, "error or incomplete_details"),
        ({"incomplete_details": {"reason": "max_output_tokens"}}, "error or incomplete_details"),
        ({"tamper_text": "{}"}, "observation.text"),
        ({"obs_status": "corrupted"}, "observation.status"),
        ({"extra_output_chunks": 1}, "exactly 1 output_text"),
        ({"clockwise_degrees": 45}, "clockwise_degrees"),
    ]
    for kwargs, match in bad_cases:
        bad = _make_flex_bundle_bytes(
            source_id="senate-2008-04-01-pdf-part-1",
            source_sha256=src_sha,
            page=10,
            outcome=outcome,
            **kwargs,
        )
        with pytest.raises(ValueError, match=match):
            verify_and_decode_retained_flex_bundle(
                observation_bytes=bad["observation"],
                page_record_bytes=bad["page_record"],
                response_bytes=bad["response"],
                source_sha256=src_sha,
                source_page=10,
            )

    # Non-finite JSON constant (NaN) -> ValueError
    nan_obs = valid["observation"].replace(b'"width": 1000', b'"width": NaN')
    with pytest.raises(ValueError, match="non-finite"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=nan_obs,
            page_record_bytes=valid["page_record"],
            response_bytes=valid["response"],
            source_sha256=src_sha,
            source_page=10,
        )


# ---------------------------------------------------------------------------
# 2. Fail-closed OCR quality & uncertainty quarantine gates (Senate & House)
# ---------------------------------------------------------------------------


def test_retained_flex_quality_gates_quarantine_zero_records():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    senate_src = {
        "id": "senate-2008-04-01-pdf-part-1",
        "source_sha256": src_sha,
        "source_byte_size": len(pdf),
        "physical_page_count": 4,
        "period_start": "2008-04-01",
        "period_end": "2008-09-30",
    }

    # Wrong orientation (0 instead of 90) -> quarantined, records=[]
    b_orient = _make_flex_bundle_bytes(
        source_id=senate_src["id"],
        source_sha256=src_sha,
        page=2,
        outcome=_senate_ledger_outcome(),
        clockwise_degrees=0,
    )
    p_orient = interpret_local_ocr_senate_ledger_page(
        source=senate_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_orient
    )
    assert p_orient["status"] == SENATE_STATUS_QUARANTINED
    assert p_orient["records"] == []
    assert "retained_flex_orientation_mismatch" in p_orient["issues"]
    validate_local_ocr_senate_ledger_page(p_orient)

    # Non-empty observation.issues -> quarantined
    b_issues = _make_flex_bundle_bytes(
        source_id=senate_src["id"],
        source_sha256=src_sha,
        page=2,
        outcome=_senate_ledger_outcome(),
        obs_issues=["partial_parse"],
    )
    p_issues = interpret_local_ocr_senate_ledger_page(
        source=senate_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_issues
    )
    assert p_issues["status"] == SENATE_STATUS_QUARANTINED
    assert p_issues["records"] == []
    assert "retained_flex_observation_issues" in p_issues["issues"]

    # Null table cell -> quarantined
    null_outcome = _senate_ledger_outcome()
    null_outcome["tables"][1]["rows"][0]["cells"][2] = None
    b_null = _make_flex_bundle_bytes(source_id=senate_src["id"], source_sha256=src_sha, page=2, outcome=null_outcome)
    p_null = interpret_local_ocr_senate_ledger_page(
        source=senate_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_null
    )
    assert p_null["status"] == SENATE_STATUS_QUARANTINED
    assert p_null["records"] == []
    assert "retained_flex_null_or_non_string_cell" in p_null["issues"]

    # Money-mentioning uncertainty AND dropped-row uncertainty -> quarantined on BOTH chambers
    for bad_unc in (
        "Several small-print amounts in the detailed table are blurred.",
        "The sign of the 2006 equipment credit is indistinct.",
        "A preceding row is clipped at the top edge and cannot be reliably transcribed.",
    ):
        b_sen = _make_flex_bundle_bytes(
            source_id=senate_src["id"],
            source_sha256=src_sha,
            page=2,
            outcome=_senate_ledger_outcome(uncertainties=[bad_unc]),
        )
        p_sen = interpret_local_ocr_senate_ledger_page(
            source=senate_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_sen
        )
        assert p_sen["status"] == SENATE_STATUS_QUARANTINED
        assert p_sen["records"] == []
        assert "retained_flex_financial_or_dropped_uncertainty" in p_sen["issues"]

        b_hse = _make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1",
            source_sha256=src_sha,
            page=2,
            outcome=_house_ledger_outcome(uncertainties=[bad_unc]),
        )
        p_hse = read_local_ocr_house_ledger_page(
            source_sha256=src_sha,
            source_byte_size=len(pdf),
            source_page=2,
            physical_pages=4,
            report_period_start=date(2008, 1, 1),
            report_period_end=date(2008, 3, 31),
            flex_capture_bytes=b_hse,
            source_id="house-2008-01-01-pdf-part-1",
        )
        assert p_hse["status"] == HOUSE_STATUS_QUARANTINED
        assert p_hse["records"] == []
        assert "retained_flex_financial_or_dropped_uncertainty" in p_hse["issues"]

    # Benign prose-only uncertainty passes with explicit warning & verbatim audit retention!
    benign = "The sideways page label may read B-11 rather than B-10."
    b_ok = _make_flex_bundle_bytes(
        source_id=senate_src["id"],
        source_sha256=src_sha,
        page=2,
        outcome=_senate_ledger_outcome(funding_year_in_other=True, uncertainties=[benign]),
    )
    p_ok = interpret_local_ocr_senate_ledger_page(
        source=senate_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_ok
    )
    assert p_ok["status"] == SENATE_STATUS_LEDGER_READ
    assert len(p_ok["records"]) == 1
    assert p_ok["context"]["office"] == "OFFICE OF SENATOR TEST (D)"
    assert p_ok["context"]["funding_year"] == "2008"
    assert p_ok["context"]["appropriation_title"] == "SENATORS' OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT"
    assert p_ok["ocr_audit"]["capture_kind"] == CAPTURE_KIND_RETAINED_FLEX
    assert p_ok["ocr_audit"]["finish_reason"] == "completed"
    assert p_ok["ocr_audit"]["office_summary_tables_excluded"] == 1
    assert "retained_flex_prose_uncertainty_noted" in p_ok["issues"]
    assert p_ok["ocr_audit"]["flex_audit"]["uncertainties"] == [benign]
    assert any(
        n["rule"] == "senate-flex-funding-year-from-other-text"
        for n in p_ok["ocr_audit"]["flex_audit"]["projection_normalizations"]
    )
    validate_local_ocr_senate_ledger_page(p_ok)

    # Detached monetary text remaining in other_text STILL quarantines!
    b_det = _make_flex_bundle_bytes(
        source_id=senate_src["id"],
        source_sha256=src_sha,
        page=2,
        outcome=_senate_ledger_outcome(other_text=["9,999.99"]),
    )
    p_det = interpret_local_ocr_senate_ledger_page(
        source=senate_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_det
    )
    assert p_det["status"] == SENATE_STATUS_QUARANTINED
    assert p_det["records"] == []


# ---------------------------------------------------------------------------
# 3. House Flex mid-table splits, heading anchoring, canonical shapes & index
# ---------------------------------------------------------------------------


def test_house_flex_midtable_office_split_heading_filter_and_ambiguous_fail_closed():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)

    # Multi-office single table + multiple cost categories in outcome["headings"]!
    multi_outcome = {
        "page_label": "30",
        "headings": [
            "STATEMENT OF DISBURSEMENTS",
            "HOUSE LEADERSHIP—Con.",
            "FISCAL YEAR 2008 REPUBLICAN POLICY COMMITTEE—Con.",
            "FISCAL YEAR 2007 REPUBLICAN POLICY COMMITTEE",
            "LEADERSHIP LUMP SUM NONPERS.",
            "TRAVEL",
            "SUPPLIES AND MATERIALS",
            "FISCAL YEAR 2008 REPUBLICAN STEERING COMMITTEE",
        ],
        "tables": [
            {
                "title": "",
                "columns": [
                    "DATE",
                    "SOURCE",
                    "VOUCHER NO.",
                    "PAYEE",
                    "SERVICE DATES",
                    "",
                    "DESCRIPTION",
                    "QUARTERLY AMOUNT",
                ],
                "rows": [
                    {
                        "cells": [
                            "03-12",
                            "P1",
                            "08RC0200025",
                            "VENDOR A",
                            "02/11/08",
                            "02/11/08",
                            "TRAINING",
                            "100.00",
                        ],
                        "context": "FISCAL YEAR 2008 REPUBLICAN POLICY COMMITTEE—Con. / OTHER SERVICES",
                    },
                    {
                        "cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "100.00"],
                        "context": "FISCAL YEAR 2008 REPUBLICAN POLICY COMMITTEE—Con.",
                    },
                    {
                        "cells": [
                            "02-28",
                            "P1",
                            "08RC0200023",
                            "VENDOR B",
                            "01/05/08",
                            "01/05/08",
                            "TAXI/PARKING",
                            "50.00",
                        ],
                        "context": "FISCAL YEAR 2007 REPUBLICAN POLICY COMMITTEE / LEADERSHIP LUMP SUM NONPERS. / TRAVEL",
                    },
                    {
                        "cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "50.00"],
                        "context": "FISCAL YEAR 2007 REPUBLICAN POLICY COMMITTEE",
                    },
                    {
                        "cells": [
                            "01-15",
                            "P1",
                            "08RS0100001",
                            "VENDOR C",
                            "01/01/08",
                            "01/15/08",
                            "OFFICE SUPPLIES",
                            "75.00",
                        ],
                        "context": "FISCAL YEAR 2008 REPUBLICAN STEERING COMMITTEE / SUPPLIES AND MATERIALS",
                    },
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b_multi = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=2,
        outcome=multi_outcome,
    )
    page = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b_multi,
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert page["status"] == HOUSE_STATUS_LEDGER_READ
    validate_local_ocr_house_ledger_page(page)

    txs = [r for r in page["records"] if r["row_kind"] == "transaction"]
    assert len(txs) == 3
    assert (txs[0]["organization"], txs[0]["fiscal_or_legislative_year"]) == (
        "REPUBLICAN POLICY COMMITTEE",
        "FISCAL YEAR 2008",
    )
    # Row 0 of second office MUST receive TRAVEL (NOT overwritten by SUPPLIES AND MATERIALS)!
    assert (txs[1]["organization"], txs[1]["fiscal_or_legislative_year"], txs[1]["cost_category"]) == (
        "REPUBLICAN POLICY COMMITTEE",
        "FISCAL YEAR 2007",
        "TRAVEL",
    )
    assert (txs[2]["organization"], txs[2]["fiscal_or_legislative_year"], txs[2]["cost_category"]) == (
        "REPUBLICAN STEERING COMMITTEE",
        "FISCAL YEAR 2008",
        "SUPPLIES AND MATERIALS",
    )
    assert page["structured_provenance"]["ending_context"]["organization"] == "REPUBLICAN STEERING COMMITTEE"
    assert page["structured_provenance"]["ending_context"]["printed_on_page"] is True

    # Ambiguous multi-office unmatched headings -> MUST fail closed to quarantine!
    ambig_outcome = {
        "page_label": "40",
        "headings": ["2008 HON. ALPHA MEMBER", "2008 HON. BETA MEMBER"],
        "tables": [
            {
                "title": "",
                "columns": [
                    "DATE",
                    "SOURCE",
                    "VOUCHER NO.",
                    "PAYEE",
                    "SERVICE DATES",
                    "",
                    "DESCRIPTION",
                    "QUARTERLY AMOUNT",
                ],
                "rows": [
                    {
                        "cells": ["02-15", "P1", "08AA0100001", "ACME", "01/01/08", "01/31/08", "SUPPLIES", "25.00"],
                        "context": "",
                    }
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    _, _, ambig_reasons = project_house_flex_outcome_to_html(ambig_outcome)
    assert "retained_flex_ambiguous_heading_placement" in ambig_reasons
    b_ambig = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=2,
        outcome=ambig_outcome,
    )
    p_ambig = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b_ambig,
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_ambig["status"] == HOUSE_STATUS_QUARANTINED
    assert p_ambig["records"] == []
    assert "retained_flex_ambiguous_heading_placement" in p_ambig["issues"]

    # Canonical 5-col payroll + 2-col trailing totals + 3-col summary table projections!
    shapes_outcome = {
        "page_label": "17",
        "headings": ["FISCAL YEAR 2008 OFFICE OF THE MAJORITY WHIP"],
        "tables": [
            {
                "title": "",
                "columns": ["", ""],
                "rows": [
                    {"cells": ["SUPPLIES AND MATERIALS TOTALS:", "100.00"], "context": ""},
                    {"cells": ["OFFICE TOTALS:", "100.00"], "context": ""},
                ],
            },
            {
                "title": "FISCAL YEAR 2008 OFFICE OF THE MAJORITY WHIP",
                "columns": ["DESCRIPTION", "YTD AMOUNT", "QUARTERLY AMOUNT"],
                "rows": [
                    {"cells": ["PERSONNEL COMPENSATION", "500.00", "500.00"], "context": "LEADERSHIP STATUTORY"},
                    {
                        "cells": ["OFFICE TOTALS:", "500.00", "500.00"],
                        "context": "FISCAL YEAR 2008 OFFICE OF THE MAJORITY WHIP",
                    },
                ],
            },
            {
                "title": "PERSONNEL COMPENSATION",
                "columns": ["", "", "", "", ""],
                "rows": [
                    {"cells": ["SMITH, ALEX", "01/01/08", "03/31/08", "PRESS SECRETARY", "500.00"], "context": ""},
                ],
            },
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b_shapes = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=3,
        outcome=shapes_outcome,
    )
    p_shapes = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=3,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b_shapes,
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_shapes["status"] == HOUSE_STATUS_LEDGER_READ
    validate_local_ocr_house_ledger_page(p_shapes)
    norms = {
        n["rule"] for n in p_shapes["structured_provenance"]["ocr_audit"]["flex_audit"]["projection_normalizations"]
    }
    assert {"house-flex-2col-totals", "house-flex-3col-summary", "house-flex-5col-payroll"} <= norms
    # Table 0 closed prior office; Table 1 summary kept Member for Table 2 payroll!
    payroll_rows = [r for r in p_shapes["records"] if r["row_kind"] == "transaction"]
    assert len(payroll_rows) == 1
    assert payroll_rows[0]["organization"] == "OFFICE OF THE MAJORITY WHIP"
    assert payroll_rows[0]["vendor_name"] == "SMITH, ALEX"
    assert payroll_rows[0]["amount"] == "500.00"

    # 8-col merged CODE+VOUCHER with blank payee (internal GPO TRANSFER) + '|' / '>' context delimiters
    transfer_outcome = {
        "page_label": "60",
        "headings": ["2008 HON. HENRY E. BROWN, JR. | OFFICIAL EXPENSES OF MEMBERS |"],
        "tables": [
            {
                "title": "SALARIES, OFFICERS & EMPLOYEES > SUPPLIES AND MATERIALS",
                "columns": [
                    "DATE",
                    "VOUCHER NO.",
                    "PAYEE",
                    "SERVICE DATES",
                    "",
                    "DESCRIPTION",
                    "YTD AMOUNT",
                    "QUARTERLY AMOUNT",
                ],
                "rows": [
                    {
                        "cells": [
                            "01-31",
                            "S1 DY080100018",
                            "",
                            "01/01/08",
                            "01/31/08",
                            "OFFICE SUPPLY (TRANSFER)",
                            "",
                            "22.58",
                        ],
                        "context": "2008 HON. HENRY E. BROWN, JR. | OFFICIAL EXPENSES OF MEMBERS | SUPPLIES AND MATERIALS",
                    },
                    {
                        "cells": [
                            "02-27",
                            "S8 MA000779625",
                            "",
                            "02/01/08",
                            "02/29/08",
                            "EQUIPMENT MAINT (TRANSFER)",
                            "",
                            "-14.00",
                        ],
                        "context": "2008 HON. HENRY E. BROWN, JR. | OFFICIAL EXPENSES OF MEMBERS | SUPPLIES AND MATERIALS",
                    },
                    {
                        "cells": ["", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "8.58"],
                        "context": "",
                    },
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b_xfer = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=3,
        outcome=transfer_outcome,
    )
    p_xfer = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=3,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b_xfer,
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_xfer["status"] == HOUSE_STATUS_LEDGER_READ
    validate_local_ocr_house_ledger_page(p_xfer)
    xfer_txs = [r for r in p_xfer["records"] if r["row_kind"] == "transaction"]
    assert len(xfer_txs) == 2
    assert xfer_txs[0]["organization"] == "HON. HENRY E. BROWN, JR."
    assert xfer_txs[0]["data_source"] == "S1"
    assert xfer_txs[0]["document"] == "DY080100018"
    assert xfer_txs[0]["service_start_date"] == "2008-01-01"
    assert xfer_txs[0]["service_end_date"] == "2008-01-31"
    assert xfer_txs[0]["description"] == "OFFICE SUPPLY (TRANSFER)"
    assert xfer_txs[1]["amount"] == "-14.00"
    assert any(
        n["rule"] == "house-flex-8col-merged-voucher-to-9col"
        for n in p_xfer["structured_provenance"]["ocr_audit"]["flex_audit"]["projection_normalizations"]
    )

    # Portrait House employee index (clockwise_degrees=0) emits non_financial_index with records=[]
    pm = HouseVolumePageMap(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        physical_page_count=4,
        part_number=1,
        period_start="2008-01-01",
        period_end="2008-03-31",
        entries=(
            HousePageMapEntry(1, None, "front_matter", is_front_or_back_matter=True),
            HousePageMapEntry(2, "1", "ledger"),
            HousePageMapEntry(3, "2", "ledger"),
            HousePageMapEntry(4, "3608", "alphabetical_index", is_non_financial_index=True),
        ),
    )
    idx_outcome = {
        "page_label": "3608",
        "headings": ["ALPHABETICAL INDEX OF HOUSE OFFICERS AND EMPLOYEES"],
        "tables": [
            {
                "title": "",
                "columns": ["NAME", "PAGE"],
                "rows": [{"cells": ["ADAMS, JOHN", "12"], "context": ""}],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b_idx = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=4,
        outcome=idx_outcome,
        clockwise_degrees=0,
    )
    p_idx = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=4,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b_idx,
        page_map=pm,
    )
    assert p_idx["status"] == HOUSE_STATUS_INDEX
    assert p_idx["records"] == []
    assert p_idx["structured_provenance"]["ocr_audit"]["capture_kind"] == CAPTURE_KIND_RETAINED_FLEX
    validate_local_ocr_house_ledger_page(p_idx)


# ---------------------------------------------------------------------------
# 4. Cross-lane carried_context, stream continuity, validator & closure checks
# ---------------------------------------------------------------------------


def test_cross_lane_carried_context_senate_and_house_plus_validators():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)

    # --- SENATE: Flex page 2 (printed header) -> local fast-ocr page 3 -> Flex page 4 ---
    sen_src = {
        "id": "senate-2008-04-01-pdf-part-1",
        "source_sha256": src_sha,
        "source_byte_size": len(pdf),
        "physical_page_count": 4,
        "period_start": "2008-04-01",
        "period_end": "2008-09-30",
    }
    sen_pm = SenateVolumePageMap(
        source_id=sen_src["id"],
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        physical_page_count=4,
        part_number=1,
        period_start="2008-04-01",
        period_end="2008-09-30",
        entries=(
            PageMapEntry(sen_src["id"], 1, "front_matter", "front_cover", False, printed_label=None),
            PageMapEntry(sen_src["id"], 2, "B", "ledger_or_summary", True, printed_label="B-10"),
            PageMapEntry(sen_src["id"], 3, "B", "ledger_or_summary", True, printed_label="B-11"),
            PageMapEntry(sen_src["id"], 4, "B", "ledger_or_summary", True, printed_label="B-12"),
        ),
        excluded_rescan_records=(),
        page_map_pin={"path": "/virtual/pm.json", "sha256": _sha256(b"pm"), "bytes": 2},
    )
    b_p2 = _make_flex_bundle_bytes(
        source_id=sen_src["id"],
        source_sha256=src_sha,
        page=2,
        outcome=_senate_ledger_outcome(page_label="B-10", with_header=True),
    )
    p2 = interpret_local_ocr_senate_ledger_page(
        source=sen_src, source_page=2, printed_page="B-10", flex_capture_bytes=b_p2, page_map=sen_pm
    )
    assert p2["status"] == SENATE_STATUS_LEDGER_READ
    assert p2["context_basis"] == "printed_on_page"
    assert p2["context_origin"]["source_kind"] == "retained_flex_page"

    origin_flex_digests = {
        k: {"sha256": _sha256(b_p2[k]), "bytes": len(b_p2[k])} for k in ("observation", "page_record", "response")
    }
    sen_carried = {
        "origin_source_page": 2,
        "origin_printed_page": "B-10",
        "origin_witness": {
            "sha256": p2["ocr_audit"]["witness_sha256"],
            "bytes": p2["ocr_audit"]["witness_bytes"],
        },
        "origin_flex_capture": origin_flex_digests,
        "office": p2["context"]["office"],
        "account_label": p2["context"]["account_label"],
        "funding_year": p2["context"]["funding_year"],
        "funding_year_end": p2["context"]["funding_year_end"],
        "appropriation_title": p2["context"]["appropriation_title"],
    }

    local_p3_html = (
        "B-11\n\n<table><tr><th>DOCUMENT NO.</th><th>DATE POSTED</th><th>PAYEE NAME</th>"
        "<th>OBLIGATION/SERVICE DATES START</th><th>OBLIGATION/SERVICE DATES END</th>"
        "<th>DESCRIPTION</th><th>AMOUNT ($)</th></tr>"
        "<tr><td>DOC1002</td><td>05/20/2008</td><td>BETA CORP</td><td>05/01/2008</td><td>05/20/2008</td>"
        "<td>TRAVEL</td><td>45.00</td></tr></table>"
    )
    p3 = interpret_local_ocr_senate_ledger_page(
        source=sen_src,
        source_page=3,
        printed_page="B-11",
        capture_bytes=_local_ocr_bytes(local_p3_html),
        page_map=sen_pm,
        carried_context=sen_carried,
        carried_context_origin_flex_bytes=b_p2,
    )
    assert p3["status"] == SENATE_STATUS_LEDGER_READ
    assert p3["context_basis"] == "contiguous_local_ocr_section"
    assert p3["context"]["office"] == "OFFICE OF SENATOR TEST (D)"
    assert p3["context_origin"]["source_kind"] == "retained_flex_origin_page"
    assert p3["ocr_audit"]["capture_kind"] == CAPTURE_KIND_LOCAL_FAST_OCR

    b_p4 = _make_flex_bundle_bytes(
        source_id=sen_src["id"],
        source_sha256=src_sha,
        page=4,
        outcome=_senate_ledger_outcome(page_label="B-12", with_header=False, payee="GAMMA LLC", amount="88.00"),
    )
    p4 = interpret_local_ocr_senate_ledger_page(
        source=sen_src,
        source_page=4,
        printed_page="B-12",
        flex_capture_bytes=b_p4,
        page_map=sen_pm,
        carried_context=sen_carried,
        carried_context_origin_flex_bytes=b_p2,
    )
    assert p4["status"] == SENATE_STATUS_LEDGER_READ
    assert p4["context_basis"] == "contiguous_local_ocr_section"
    assert p4["context"]["office"] == "OFFICE OF SENATOR TEST (D)"

    # Whole-stream continuity verifies Flex -> local -> Flex seamlessly!
    sen_stream: dict[str, Any] = {}
    for pg in (p2, p3, p4):
        verify_local_ocr_ledger_stream_continuity(pg, sen_stream)

    # Mutual exclusivity check on Senate
    with pytest.raises(ValueError, match="both capture_bytes and flex_capture_bytes"):
        interpret_local_ocr_senate_ledger_page(
            source=sen_src,
            source_page=2,
            printed_page="B-10",
            capture_bytes=_local_ocr_bytes(local_p3_html),
            flex_capture_bytes=b_p2,
        )

    # Validator rejects tampered finish_reason or missing flex_audit on Flex Senate page
    tampered_sen = json.loads(json.dumps(p2))
    tampered_sen["ocr_audit"]["finish_reason"] = "stop"
    with pytest.raises(ValueError):
        validate_local_ocr_senate_ledger_page(tampered_sen)

    # --- HOUSE: Flex page 2 -> local fast-ocr page 3 (with detail OFFICE TOTALS:) -> page 4 refused ---
    hse_pm = HouseVolumePageMap(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        physical_page_count=4,
        part_number=1,
        period_start="2008-01-01",
        period_end="2008-03-31",
        entries=(
            HousePageMapEntry(1, None, "front_matter", is_front_or_back_matter=True),
            HousePageMapEntry(2, "10", "ledger"),
            HousePageMapEntry(3, "11", "ledger"),
            HousePageMapEntry(4, "12", "ledger"),
        ),
    )
    hb_p2 = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=2,
        outcome=_house_ledger_outcome(page_label="10", with_header=True),
    )
    hp2 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=hb_p2,
        page_map=hse_pm,
    )
    assert hp2["status"] == HOUSE_STATUS_LEDGER_READ
    h_origin_flex = {
        k: {"sha256": _sha256(hb_p2[k]), "bytes": len(hb_p2[k])} for k in ("observation", "page_record", "response")
    }
    h_ending = hp2["structured_provenance"]["ending_context"]
    h_carried = {
        "organizational_group": h_ending["organizational_group"],
        "organization": h_ending["organization"],
        "fiscal_or_legislative_year": h_ending["fiscal_or_legislative_year"],
        "program": h_ending["program"],
        "cost_category": h_ending["cost_category"],
        "origin_source_page": 2,
        "origin_printed_page": "10",
        "origin_witness_sha256": hp2["structured_provenance"]["ocr_audit"]["witness_sha256"],
        "origin_witness_bytes": hp2["structured_provenance"]["ocr_audit"]["witness_bytes"],
        "origin_flex_capture": h_origin_flex,
    }
    local_hp3_html = (
        "11\n\n<table><tr><th>DATE</th><th>SOURCE</th><th>VOUCHER NO.</th><th>PAYEE</th>"
        "<th>SERVICE DATES</th><th></th><th>DESCRIPTION</th><th>QUARTERLY AMOUNT</th></tr>"
        "<tr><td>02-20</td><td>P1</td><td>08VA0100002</td><td>AT&amp;T</td><td>01/01/08</td><td>01/31/08</td>"
        "<td>TELECOMSRV/EQ/TOLL CHARGE</td><td>120.00</td></tr>"
        "<tr><td></td><td></td><td></td><td></td><td></td><td></td><td>OFFICE TOTALS:</td><td>370.00</td></tr>"
        "</table>"
    )
    hp3 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=3,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        capture_bytes=_local_ocr_bytes(local_hp3_html, source_sha256=src_sha, page=3),
        page_map=hse_pm,
        carried_context=h_carried,
        carried_context_origin_flex_bytes=hb_p2,
    )
    assert hp3["status"] == HOUSE_STATUS_LEDGER_READ
    assert hp3["header_basis"] == "contiguous_local_ocr_section"
    assert hp3["records"][0]["organization"] == "HON. JANE DOE"
    assert hp3["structured_provenance"]["ending_context"] is None  # closed by detail OFFICE TOTALS:

    hse_stream: dict[str, Any] = {}
    verify_local_ocr_house_ledger_stream_continuity(hp2, hse_stream)
    verify_local_ocr_house_ledger_stream_continuity(hp3, hse_stream)
    assert hse_stream == {}  # closed cleanly after detail OFFICE TOTALS:!

    # Implementation closure pins retained_flex_ledger_ocr.py for BOTH chambers!
    for ch in ("senate", "house"):
        impl_files = {Path(item["path"]).name for item in implementation(ch, "ledger")["files"]}
        assert "retained_flex_ledger_ocr.py" in impl_files


# ---------------------------------------------------------------------------
# 5. End-to-end mixed-lane DuckDB Parquet proofs (Senate & House)
# ---------------------------------------------------------------------------


def test_mixed_lane_senate_and_house_end_to_end_duckdb_readback(tmp_path: Path):
    archive_root = tmp_path / "archive"
    store = CentralRawArchiveStore(archive_root, create=True)
    review_path = tmp_path / "review.json"
    review_path.write_text('{"reviewed": true}\n', encoding="utf-8")
    review_pin = pin(review_path)

    # --- A. Mixed-lane Senate volume: page 1 front_matter, page 2 Flex, page 3 fast-ocr (carried!), page 4 Sec D Flex ---
    sen_pdf = _make_pdf(4)
    sen_sha = _sha256(sen_pdf)
    store.put_blob(sen_sha, len(sen_pdf), [sen_pdf])

    sen_pm_path = tmp_path / "senate_pm.jsonl"
    sen_pm_rows = [
        {
            "source_id": "senate-2008-04-01-pdf-part-1",
            "document_number": "S. Doc. 110-19",
            "part_number": 1,
            "physical_page": 1,
            "printed_label": None,
            "printed_roman": None,
            "section": "front_matter",
            "page_role": "front_cover_or_prelim",
            "label_evidence": "front_matter_unlabeled",
            "vision_label": None,
            "embedded_label": None,
            "repeat_block_id": None,
            "repeat_pass": None,
            "canonical_for_extraction": False,
            "anomaly_flags": [],
        },
        {
            "source_id": "senate-2008-04-01-pdf-part-1",
            "document_number": "S. Doc. 110-19",
            "part_number": 1,
            "physical_page": 2,
            "printed_label": "B-10",
            "printed_roman": None,
            "section": "B",
            "page_role": "ledger_or_summary",
            "label_evidence": "vision_and_embedded_exact",
            "vision_label": "B-10",
            "embedded_label": "B-10",
            "repeat_block_id": None,
            "repeat_pass": None,
            "canonical_for_extraction": True,
            "anomaly_flags": [],
        },
        {
            "source_id": "senate-2008-04-01-pdf-part-1",
            "document_number": "S. Doc. 110-19",
            "part_number": 1,
            "physical_page": 3,
            "printed_label": "B-11",
            "printed_roman": None,
            "section": "B",
            "page_role": "ledger_or_summary",
            "label_evidence": "vision_and_embedded_exact",
            "vision_label": "B-11",
            "embedded_label": "B-11",
            "repeat_block_id": None,
            "repeat_pass": None,
            "canonical_for_extraction": True,
            "anomaly_flags": [],
        },
        {
            "source_id": "senate-2008-04-01-pdf-part-1",
            "document_number": "S. Doc. 110-19",
            "part_number": 1,
            "physical_page": 4,
            "printed_label": "D-1",
            "printed_roman": None,
            "section": "D",
            "page_role": "ledger_or_summary",
            "label_evidence": "vision_and_embedded_exact",
            "vision_label": "D-1",
            "embedded_label": "D-1",
            "repeat_block_id": None,
            "repeat_pass": None,
            "canonical_for_extraction": True,
            "anomaly_flags": [],
        },
    ]
    sen_pm_path.write_text("\n".join(json.dumps(r) for r in sen_pm_rows) + "\n", encoding="utf-8")
    sen_pm_pin = pin(sen_pm_path)

    # Flex bundle for page 2
    b2 = _make_flex_bundle_bytes(
        source_id="senate-2008-04-01-pdf-part-1",
        source_sha256=sen_sha,
        page=2,
        outcome=_senate_ledger_outcome(page_label="B-10", with_header=True, funding_year_in_other=True),
    )
    b2_paths = _write_flex_bundle(tmp_path / "sen_flex", "p0002", b2)
    b2_pins = _pin_flex_bundle(b2_paths)

    # Local fast-ocr capture for page 3 (continuation carrying from Flex page 2!)
    p3_local_path = tmp_path / "sen_local_p3.json"
    p3_local_bytes = _local_ocr_bytes(
        "B-11\n\n<table><tr><th>DOCUMENT NO.</th><th>DATE POSTED</th><th>PAYEE NAME</th>"
        "<th>OBLIGATION/SERVICE DATES START</th><th>OBLIGATION/SERVICE DATES END</th>"
        "<th>DESCRIPTION</th><th>AMOUNT ($)</th></tr>"
        "<tr><td>DOC1002</td><td>06/01/2008</td><td>DELTA TRAVEL</td><td>05/20/2008</td><td>05/22/2008</td>"
        "<td>AIRFARE</td><td>310.25</td></tr></table>"
    )
    p3_local_path.write_bytes(p3_local_bytes)
    p3_local_pin = pin(p3_local_path)

    # Flex bundle for Section D page 4 (zero ledger rows!)
    sec_d_outcome = {
        "page_label": "D-1",
        "headings": ["OFFICIAL MAIL ALLOCATIONS FOR QUARTER ENDING 06/30/2008"],
        "tables": [
            {
                "title": "",
                "columns": [
                    "OFFICE",
                    "ALLOCATION ($)",
                    "TOTAL PIECES",
                    "PIECES PER CAPITA",
                    "TOTAL COSTS ($)",
                    "COST PER CAPITA",
                ],
                "rows": [{"cells": ["SENATOR TEST", "1,000.00", "500", "0.01", "200.00", "0.01"]}],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b4 = _make_flex_bundle_bytes(
        source_id="senate-2008-04-01-pdf-part-1",
        source_sha256=sen_sha,
        page=4,
        outcome=sec_d_outcome,
    )
    b4_paths = _write_flex_bundle(tmp_path / "sen_flex", "p0004", b4)
    b4_pins = _pin_flex_bundle(b4_paths)

    sen_src_desc = {
        "id": "senate-2008-04-01-pdf-part-1",
        "source_sha256": sen_sha,
        "source_byte_size": len(sen_pdf),
        "physical_page_count": 4,
        "period_start": "2008-04-01",
        "period_end": "2008-09-30",
    }
    sen_pm_obj = load_and_verify_volume_page_map(
        sen_pm_path,
        source_id=sen_src_desc["id"],
        source_sha256=sen_sha,
        physical_page_count=4,
        source_byte_size=len(sen_pdf),
        period_start="2008-04-01",
        period_end="2008-09-30",
    )
    sp1 = interpret_local_ocr_senate_ledger_page(
        source=sen_src_desc, source_page=1, printed_page=None, page_map=sen_pm_obj
    )
    sp2 = interpret_local_ocr_senate_ledger_page(
        source=sen_src_desc, source_page=2, printed_page="B-10", flex_capture_bytes=b2, page_map=sen_pm_obj
    )
    sen_carry_ctx = {
        "origin_source_page": 2,
        "origin_printed_page": "B-10",
        "origin_witness": {
            "sha256": sp2["ocr_audit"]["witness_sha256"],
            "bytes": sp2["ocr_audit"]["witness_bytes"],
        },
        "origin_flex_capture": flex_capture_digest_summary(b2_pins),
        "office": sp2["context"]["office"],
        "account_label": sp2["context"]["account_label"],
        "funding_year": sp2["context"]["funding_year"],
        "funding_year_end": sp2["context"]["funding_year_end"],
        "appropriation_title": sp2["context"]["appropriation_title"],
    }
    sp3 = interpret_local_ocr_senate_ledger_page(
        source=sen_src_desc,
        source_page=3,
        printed_page="B-11",
        capture_bytes=p3_local_bytes,
        page_map=sen_pm_obj,
        carried_context=sen_carry_ctx,
        carried_context_origin_flex_bytes=b2,
    )
    sp4 = interpret_local_ocr_senate_ledger_page(
        source=sen_src_desc, source_page=4, printed_page="D-1", flex_capture_bytes=b4, page_map=sen_pm_obj
    )
    assert sp4["status"] == SENATE_STATUS_SECTION_D and sp4["records"] == []

    sen_obs: list[dict[str, Any]] = []
    for pno, pg, qstat, local_pin, flex_p, cctx, cflex in (
        (1, sp1, "excluded_pagination_role", None, None, None, None),
        (2, sp2, SENATE_Q_ACCEPTED, None, b2_pins, None, None),
        (3, sp3, SENATE_Q_ACCEPTED, p3_local_pin, None, sen_carry_ctx, b2_pins),
        (4, sp4, "excluded_pagination_role", None, b4_pins, None, None),
    ):
        qp = tmp_path / f"sen_q_{pno}.json"
        qdoc: dict[str, Any] = {
            "schema": SENATE_QUAL_SCHEMA,
            "status": qstat,
            "expected_page_status": pg["status"],
            "source_id": sen_src_desc["id"],
            "source_sha256": sen_sha,
            "source_byte_size": len(sen_pdf),
            "page": pno,
            "physical_pages": 4,
            "printed_page": pg["printed_page"],
            "section": sen_pm_rows[pno - 1]["section"],
            "report_period_start": "2008-04-01",
            "report_period_end": "2008-09-30",
            "page_map": {"sha256": sen_pm_pin["sha256"], "bytes": sen_pm_pin["bytes"]},
            "witness": {"sha256": local_pin["sha256"], "bytes": local_pin["bytes"]} if local_pin else None,
            "carried_context": cctx,
            "mail_heading_attestations": [],
            "pending_reason": None,
            "counts": compute_page_counts(pg),
            "review_evidence": [review_pin],
        }
        if flex_p is not None:
            qdoc["flex_capture"] = flex_capture_digest_summary(flex_p)
        qp.write_text(json.dumps(qdoc, indent=2) + "\n", encoding="utf-8")
        item: dict[str, Any] = {
            "page": pno,
            "qualification": pin(qp),
            "local_ocr_ledger_witness": {"capture": local_pin, "image": None} if local_pin else None,
            "page_map": sen_pm_pin,
            "carried_context_origin_witness": None,
            "evidence": [],
        }
        if flex_p is not None:
            item["flex_capture"] = flex_p
        if cflex is not None:
            item["carried_context_origin_flex_capture"] = cflex
        sen_obs.append(item)

    # Verify negative pin-closure check: supplying BOTH witness and flex_capture raises ValueError!
    bad_sen_item = {**sen_obs[1], "local_ocr_ledger_witness": {"capture": p3_local_pin, "image": None}}
    with pytest.raises(ValueError, match="both local_ocr_ledger_witness and flex_capture"):
        read_retained_local_ocr_senate_ledger(bad_sen_item)

    sen_sel_path = tmp_path / "sen_selection.json"
    sen_sel = {
        "schema": "congressional-disbursement-selection/1",
        "files": [
            {
                **sen_src_desc,
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=oNBdgDMqdJEC&output=pdf",
                "part_coverage": {
                    "schema": "disbursement-multipart-coverage/1",
                    "part_number": 1,
                    "period_start": "2008-04-01",
                    "period_end": "2008-09-30",
                    "page_map": sen_pm_pin,
                },
                "reading_pages": [1, 2, 3, 4],
                "reading_scope": "Mixed-lane local fast-ocr + retained Flex Senate proof",
                "structured_observations": sen_obs,
            }
        ],
    }
    sen_sel_path.write_text(json.dumps(sen_sel, indent=2) + "\n", encoding="utf-8")
    assert processing_inputs(sen_sel["files"][0])

    sen_read_dir = tmp_path / "sen_reading"
    sen_manifest = read_pages(sen_sel_path, sen_read_dir, chamber="senate", archive_root=archive_root, profile="ledger")
    assert sen_manifest["complete"] is True
    sen_tables_dir = tmp_path / "sen_tables"
    sen_art, sen_ev = build(sen_read_dir / "manifest.json", sen_tables_dir)
    verify_generation(sen_tables_dir / "generation", expected_pin=sen_art.pin)
    verify_evidence(sen_ev, archive_root=archive_root)

    with duckdb.connect(":memory:") as con:
        s_rows = con.execute(
            f"SELECT source_page, office, funding_year, payee, amount::VARCHAR, context_basis "
            f"FROM read_parquet('{sen_tables_dir / 'generation' / SENATE_TABLES[0] / '**' / '*.parquet'}', hive_partitioning=true) "
            f"ORDER BY source_page, source_line"
        ).fetchall()
    assert s_rows == [
        (2, "OFFICE OF SENATOR TEST (D)", "2008", "ACME OFFICE SUPPLIES", "125.50", "printed_on_page"),
        (3, "OFFICE OF SENATOR TEST (D)", "2008", "DELTA TRAVEL", "310.25", "contiguous_local_ocr_section"),
    ]

    # --- B. Mixed-lane House volume via build_house_pre2011_ledger_proof (Flex p2 -> local fast-ocr p3 -> Flex p4) ---
    hse_pdf = _make_pdf(4)
    hse_sha = _sha256(hse_pdf)
    store.put_blob(hse_sha, len(hse_pdf), [hse_pdf])

    hb2_paths = _write_flex_bundle(
        tmp_path / "hse_flex",
        "p0002",
        _make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1",
            source_sha256=hse_sha,
            page=2,
            outcome=_house_ledger_outcome(page_label="10", with_header=True, payee="VENDOR ONE", amount="100.00"),
        ),
    )
    hp3_local_path = tmp_path / "hse_local_p3.json"
    hp3_local_path.write_bytes(
        _local_ocr_bytes(
            "11\n\n<table><tr><th>DATE</th><th>SOURCE</th><th>VOUCHER NO.</th><th>PAYEE</th>"
            "<th>SERVICE DATES</th><th></th><th>DESCRIPTION</th><th>QUARTERLY AMOUNT</th></tr>"
            "<tr><td>02-20</td><td>P1</td><td>08VA0100002</td><td>VENDOR TWO</td><td>01/01/08</td><td>01/31/08</td>"
            "<td>TELECOMSRV/EQ/TOLL CHARGE</td><td>200.00</td></tr></table>",
            source_sha256=hse_sha,
            page=3,
        )
    )
    hb4_paths = _write_flex_bundle(
        tmp_path / "hse_flex",
        "p0004",
        _make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1",
            source_sha256=hse_sha,
            page=4,
            outcome=_house_ledger_outcome(
                page_label="12", with_header=False, payee="VENDOR THREE", amount="300.00", close_office=True
            ),
        ),
    )

    hse_proof = build_house_pre2011_ledger_proof(
        volumes=[
            {
                "id": "house-2008-01-01-pdf-part-1",
                "url": "https://archive.org/download/statementofdisbu20081unit/statementofdisbu20081unit.pdf",
                "kind": "part",
                "part_number": 1,
                "source_sha256": hse_sha,
                "source_byte_size": len(hse_pdf),
                "physical_page_count": 4,
                "period_start": "2008-01-01",
                "period_end": "2008-03-31",
                "page_map_entries": [
                    {
                        "physical_page": 1,
                        "printed_page": None,
                        "section_role": "front_matter",
                        "is_front_or_back_matter": True,
                        "is_non_financial_index": False,
                    },
                    {
                        "physical_page": 2,
                        "printed_page": "10",
                        "section_role": "ledger",
                        "is_front_or_back_matter": False,
                        "is_non_financial_index": False,
                    },
                    {
                        "physical_page": 3,
                        "printed_page": "11",
                        "section_role": "ledger",
                        "is_front_or_back_matter": False,
                        "is_non_financial_index": False,
                    },
                    {
                        "physical_page": 4,
                        "printed_page": "12",
                        "section_role": "ledger",
                        "is_front_or_back_matter": False,
                        "is_non_financial_index": False,
                    },
                ],
                "captures_by_page": {3: hp3_local_path},
                "flex_captures_by_page": {2: hb2_paths, 4: hb4_paths},
            }
        ],
        output_dir=tmp_path / "hse_proof",
        archive_root=archive_root,
        review_evidence=[review_pin],
    )
    gen_dir = Path(hse_proof["generation_dir"])
    ev_dir = Path(hse_proof["evidence_dir"])
    verify_generation(gen_dir)
    verify_evidence(ev_dir, archive_root=archive_root)

    with duckdb.connect(":memory:") as con:
        h_rows = con.execute(
            f"SELECT source_page, row_kind, organization, vendor_name, COALESCE(amount, qtd_amount)::VARCHAR "
            f"FROM read_parquet('{gen_dir / 'house_disbursement_pdf_rows' / '**' / '*.parquet'}', hive_partitioning=true) "
            f"ORDER BY source_page, source_line"
        ).fetchall()
    assert h_rows == [
        (2, "transaction", "HON. JANE DOE", "VENDOR ONE", "100.00"),
        (3, "transaction", "HON. JANE DOE", "VENDOR TWO", "200.00"),
        (4, "transaction", "HON. JANE DOE", "VENDOR THREE", "300.00"),
        (4, "organization_total", "HON. JANE DOE", None, "300.00"),
    ]

    # Verify negative pin-closure check on House: pending with flex_capture OR both capture + flex_capture raises ValueError!
    hse_sel = json.loads(Path(hse_proof["selection"]["path"]).read_text())
    p2_item = hse_sel["files"][0]["structured_observations"][1]
    p3_item = hse_sel["files"][0]["structured_observations"][2]
    with pytest.raises(ValueError, match="both capture and flex_capture"):
        read_retained_local_ocr_house_ledger({**p2_item, "capture": p3_item["capture"]})

    # Verify House pending qualification rejects flex_capture
    q_pend_path = tmp_path / "hse_pending_q.json"
    q_p2_doc = json.loads(Path(p2_item["qualification"]["path"]).read_text())
    q_pend_path.write_text(
        json.dumps(
            {
                **q_p2_doc,
                "schema": HOUSE_QUAL_SCHEMA,
                "status": HOUSE_Q_PENDING,
                "expected_page_status": "pending_local_ocr_house_ledger",
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Pending House observation"):
        read_retained_local_ocr_house_ledger({**p2_item, "qualification": pin(q_pend_path)})


# ---------------------------------------------------------------------------
# 5. Adversarial regression tests for B1-B4 and W1-W6
# ---------------------------------------------------------------------------


def test_adversarial_b1_strict_orientation_cannot_be_overridden_or_nulled(tmp_path: Path):
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    sen_src = {
        "id": "senate-2008-04-01-pdf-part-1",
        "source_sha256": src_sha,
        "source_byte_size": len(pdf),
        "physical_page_count": 4,
        "period_start": "2008-04-01",
        "period_end": "2008-09-30",
    }
    b_sen_180 = _make_flex_bundle_bytes(
        source_id=sen_src["id"],
        source_sha256=src_sha,
        page=2,
        outcome=_senate_ledger_outcome(),
        clockwise_degrees=180,
    )
    # Direct API refuses None, 0, 180, True on Senate
    for bad_deg in (None, 0, 180, True):
        with pytest.raises(ValueError, match="expected_flex_clockwise_degrees"):
            interpret_local_ocr_senate_ledger_page(
                source=sen_src,
                source_page=2,
                printed_page="B-10",
                flex_capture_bytes=b_sen_180,
                expected_flex_clockwise_degrees=bad_deg,  # type: ignore[arg-type]
            )
    # Valid default 90 quarantines an upside-down 180-degree Senate bundle
    p_sen_180 = interpret_local_ocr_senate_ledger_page(
        source=sen_src,
        source_page=2,
        printed_page="B-10",
        flex_capture_bytes=b_sen_180,
    )
    assert p_sen_180["status"] == SENATE_STATUS_QUARANTINED
    assert p_sen_180["records"] == []
    assert "retained_flex_orientation_mismatch" in p_sen_180["issues"]

    # Qualification replay refuses null/180/bool expected_flex_clockwise_degrees on Senate
    review_path = tmp_path / "review.md"
    review_path.write_text("reviewed\n", encoding="utf-8")
    review_pin = pin(review_path)
    sen_paths = _write_flex_bundle(tmp_path / "sen_b1", "p2", b_sen_180)
    sen_pins = _pin_flex_bundle(sen_paths)
    for bad_deg in (None, 180, True):
        q_path = tmp_path / f"sen_q_{bad_deg}.json"
        q_path.write_text(
            json.dumps(
                {
                    "schema": SENATE_QUAL_SCHEMA,
                    "status": SENATE_Q_ACCEPTED,
                    "expected_page_status": SENATE_STATUS_LEDGER_READ,
                    "source_id": sen_src["id"],
                    "source_sha256": src_sha,
                    "source_byte_size": len(pdf),
                    "page": 2,
                    "physical_pages": 4,
                    "printed_page": "B-10",
                    "report_period_start": "2008-04-01",
                    "report_period_end": "2008-09-30",
                    "flex_capture": flex_capture_digest_summary(sen_pins),
                    "expected_flex_clockwise_degrees": bad_deg,
                    "review_evidence": [review_pin],
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="expected_flex_clockwise_degrees"):
            read_retained_local_ocr_senate_ledger({"page": 2, "qualification": pin(q_path), "flex_capture": sen_pins})

    # House: direct API refuses 180/bool and page_map-role conflicts; quarantines 0-deg financial ledger!
    hse_pm = HouseVolumePageMap(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        physical_page_count=4,
        part_number=1,
        period_start="2008-01-01",
        period_end="2008-03-31",
        entries=(
            HousePageMapEntry(1, None, "front_matter", is_front_or_back_matter=True),
            HousePageMapEntry(2, "1", "ledger"),
            HousePageMapEntry(3, "2", "ledger"),
            HousePageMapEntry(4, "3608", "alphabetical_index", is_non_financial_index=True),
        ),
    )
    b_hse_0 = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        page=2,
        outcome=_house_ledger_outcome(),
        clockwise_degrees=0,
    )
    for bad_deg in (180, True):
        with pytest.raises(ValueError, match="expected_flex_clockwise_degrees"):
            read_local_ocr_house_ledger_page(
                source_sha256=src_sha,
                source_byte_size=len(pdf),
                source_page=2,
                physical_pages=4,
                report_period_start=date(2008, 1, 1),
                report_period_end=date(2008, 3, 31),
                flex_capture_bytes=b_hse_0,
                source_id="house-2008-01-01-pdf-part-1",
                expected_flex_clockwise_degrees=bad_deg,  # type: ignore[arg-type]
            )
    with pytest.raises(ValueError, match="conflicts with page_map"):
        read_local_ocr_house_ledger_page(
            source_sha256=src_sha,
            source_byte_size=len(pdf),
            source_page=2,
            physical_pages=4,
            report_period_start=date(2008, 1, 1),
            report_period_end=date(2008, 3, 31),
            flex_capture_bytes=b_hse_0,
            page_map=hse_pm,
            expected_flex_clockwise_degrees=0,
        )
    # Even without page_map, a 0-degree financial ledger page cannot sneak through when caller passes 0!
    p_hse_0 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b_hse_0,
        source_id="house-2008-01-01-pdf-part-1",
        expected_flex_clockwise_degrees=0,
    )
    assert p_hse_0["status"] == HOUSE_STATUS_QUARANTINED
    assert p_hse_0["records"] == []
    assert "retained_flex_unexpected_orientation" in p_hse_0["issues"]

    # House qualification replay refuses null/0/180/bool expected_flex_clockwise_degrees on ledger
    hse_paths = _write_flex_bundle(tmp_path / "hse_b1", "p2", b_hse_0)
    hse_pins = _pin_flex_bundle(hse_paths)
    for bad_deg in (None, 0, 180, True):
        q_path = tmp_path / f"hse_q_{bad_deg}.json"
        q_path.write_text(
            json.dumps(
                {
                    "schema": HOUSE_QUAL_SCHEMA,
                    "status": "accepted_local_ocr",
                    "expected_page_status": HOUSE_STATUS_LEDGER_READ,
                    "source_id": "house-2008-01-01-pdf-part-1",
                    "source_sha256": src_sha,
                    "source_byte_size": len(pdf),
                    "page": 2,
                    "physical_pages": 4,
                    "report_period_start": "2008-01-01",
                    "report_period_end": "2008-03-31",
                    "flex_capture": flex_capture_digest_summary(hse_pins),
                    "expected_flex_clockwise_degrees": bad_deg,
                    "review_evidence": [review_pin],
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="expected_flex_clockwise_degrees"):
            read_retained_local_ocr_house_ledger({"page": 2, "qualification": pin(q_path), "flex_capture": hse_pins})


def test_adversarial_b2_house_multi_office_misattribution_loopholes_closed():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    cols = [
        "DATE",
        "SOURCE",
        "VOUCHER",
        "PAYEE",
        "SERVICE START",
        "SERVICE END",
        "DESCRIPTION",
        "YTD AMOUNT",
        "QUARTERLY AMOUNT",
    ]

    # Loophole 1: Both offices in outcome["headings"], 2nd office appears as in-table heading row at row_idx > 0
    in_table_outcome = {
        "page_label": "40",
        "headings": ["2008 HON. ALPHA", "2008 HON. BETA"],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": [
                            "01-10",
                            "AP",
                            "V10001",
                            "ALPHA VENDOR",
                            "01/01/08",
                            "01/10/08",
                            "SUPPLIES",
                            "",
                            "50.00",
                        ],
                        "context": "2008 HON. ALPHA | SUPPLIES AND MATERIALS",
                    },
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "50.00"], "context": ""},
                    {"cells": ["2008 HON. BETA", "", "", "", "", "", "", "", ""], "context": ""},
                    {"cells": ["TRAVEL", "", "", "", "", "", "", "", ""], "context": ""},
                    {
                        "cells": [
                            "01-15",
                            "AP",
                            "V10002",
                            "BETA VENDOR",
                            "01/01/08",
                            "01/15/08",
                            "AIRFARE",
                            "",
                            "75.00",
                        ],
                        "context": "",
                    },
                    {"cells": ["", "", "", "", "", "", "TRAVEL TOTALS:", "", "75.00"], "context": ""},
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "75.00"], "context": ""},
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b1 = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=in_table_outcome
    )
    p1 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b1,
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p1["status"] == HOUSE_STATUS_LEDGER_READ
    tx1 = [r for r in p1["records"] if r["row_kind"] == "transaction"]
    assert [(r["vendor_name"], r["organization"]) for r in tx1] == [
        ("ALPHA VENDOR", "HON. ALPHA"),
        ("BETA VENDOR", "HON. BETA"),
    ]

    # Loophole 2: Continuation Row 0 (context="") -> OFFICE TOTALS: -> Row 2 introduces 2008 HON. BETA
    cont_split_outcome = {
        "page_label": "41",
        "headings": ["2008 HON. BETA"],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": [
                            "01-10",
                            "AP",
                            "V20001",
                            "PRIOR OFFICE PAYEE",
                            "01/01/08",
                            "01/10/08",
                            "SUPPLIES",
                            "",
                            "40.00",
                        ],
                        "context": "",
                    },
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "40.00"], "context": ""},
                    {
                        "cells": ["01-20", "AP", "V20002", "BETA PAYEE", "01/01/08", "01/20/08", "TRAVEL", "", "60.00"],
                        "context": "2008 HON. BETA | TRAVEL",
                    },
                    {"cells": ["", "", "", "", "", "", "TRAVEL TOTALS:", "", "60.00"], "context": ""},
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "60.00"], "context": ""},
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    b2 = _make_flex_bundle_bytes(
        source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=cont_split_outcome
    )
    p2 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=b2,
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p2["status"] == HOUSE_STATUS_LEDGER_READ
    tx2 = [r for r in p2["records"] if r["row_kind"] == "transaction"]
    # Row 0 MUST NOT be misattributed to HON. BETA; Row 2 gets HON. BETA cleanly!
    assert [(r["vendor_name"], r["organization"]) for r in tx2] == [
        ("PRIOR OFFICE PAYEE", None),
        ("BETA PAYEE", "HON. BETA"),
    ]


def test_adversarial_b3_house_post_map_accounting_gates_catch_corrupted_totals():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    cols = [
        "DATE",
        "SOURCE",
        "VOUCHER",
        "PAYEE",
        "SERVICE START",
        "SERVICE END",
        "DESCRIPTION",
        "YTD AMOUNT",
        "QUARTERLY AMOUNT",
    ]

    # 1. Fresh detail table with gap headings + corrupted section subtotal -> quarantined!
    bad_detail = {
        "page_label": "50",
        "headings": ["2008 HON. ALICE", "OFFICIAL EXPENSES OF MEMBERS", "SUPPLIES AND MATERIALS"],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-10", "AP", "V30001", "ACME", "01/01/08", "01/10/08", "PAPER", "", "100.00"],
                        "context": "",
                    },
                    {
                        "cells": ["", "", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "999,999.99"],
                        "context": "",
                    },
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_bad_detail = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=bad_detail
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_bad_detail["status"] == HOUSE_STATUS_QUARANTINED
    assert p_bad_detail["records"] == []
    assert "house_section_subtotal_mismatch" in p_bad_detail["issues"]

    # 2. Fresh 3-col summary table with gap headings + corrupted summary subtotal -> quarantined!
    bad_summary_sub = {
        "page_label": "51",
        "headings": ["2008 HON. ALICE", "OFFICIAL EXPENSES OF MEMBERS"],
        "tables": [
            {
                "title": "",
                "columns": ["DESCRIPTION", "YTD AMOUNT", "QUARTERLY AMOUNT"],
                "rows": [
                    {"cells": ["TRAVEL", "50.00", "50.00"], "context": ""},
                    {"cells": ["SUPPLIES AND MATERIALS", "75.00", "75.00"], "context": ""},
                    {"cells": ["OFFICIAL EXPENSES OF MEMBERS TOTALS:", "500.00", "500.00"], "context": ""},
                    {"cells": ["OFFICE TOTALS:", "500.00", "500.00"], "context": ""},
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_bad_sum = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=bad_summary_sub
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_bad_sum["status"] == HOUSE_STATUS_QUARANTINED
    assert p_bad_sum["records"] == []
    assert "house_summary_subtotal_mismatch" in p_bad_sum["issues"]

    # 3. Fresh 3-col summary table with valid program subtotal + corrupted OFFICE TOTALS: -> quarantined!
    bad_sum_office = {
        "page_label": "52",
        "headings": ["2008 HON. ALICE", "OFFICIAL EXPENSES OF MEMBERS"],
        "tables": [
            {
                "title": "",
                "columns": ["DESCRIPTION", "YTD AMOUNT", "QUARTERLY AMOUNT"],
                "rows": [
                    {"cells": ["TRAVEL", "50.00", "50.00"], "context": ""},
                    {"cells": ["OFFICIAL EXPENSES OF MEMBERS TOTALS:", "50.00", "50.00"], "context": ""},
                    {"cells": ["OFFICE TOTALS:", "999.00", "999.00"], "context": ""},
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_bad_sum_off = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=bad_sum_office
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_bad_sum_off["status"] == HOUSE_STATUS_QUARANTINED
    assert p_bad_sum_off["records"] == []
    assert "house_office_total_mismatch" in p_bad_sum_off["issues"]

    # 4. Complete same-page office (summary + detail): detail subtotal balances rows (100.00)
    #    but contradicts same-page summary QTD (200.00) -> quarantined!
    bad_cross = {
        "page_label": "53",
        "headings": ["2008 HON. ALICE", "OFFICIAL EXPENSES OF MEMBERS"],
        "tables": [
            {
                "title": "",
                "columns": ["DESCRIPTION", "YTD AMOUNT", "QUARTERLY AMOUNT"],
                "rows": [
                    {"cells": ["SUPPLIES AND MATERIALS", "200.00", "200.00"], "context": ""},
                    {"cells": ["OFFICIAL EXPENSES OF MEMBERS TOTALS:", "200.00", "200.00"], "context": ""},
                    {"cells": ["OFFICE TOTALS:", "200.00", "200.00"], "context": ""},
                ],
            },
            {
                "title": "SUPPLIES AND MATERIALS",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-10", "AP", "V30002", "ACME", "01/01/08", "01/10/08", "PAPER", "", "100.00"],
                        "context": "",
                    },
                    {"cells": ["", "", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "100.00"], "context": ""},
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "100.00"], "context": ""},
                ],
            },
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_bad_cross = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=bad_cross
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_bad_cross["status"] == HOUSE_STATUS_QUARANTINED
    assert p_bad_cross["records"] == []
    assert "house_detail_vs_summary_mismatch" in p_bad_cross["issues"]
    assert "house_office_total_mismatch" in p_bad_cross["issues"]

    # 5. Legitimate continuation (—Con.) page with larger multi-page subtotal MUST STILL PASS!
    valid_cont = {
        "page_label": "54",
        "headings": ["2008 HON. ALICE—Con.", "OFFICIAL EXPENSES OF MEMBERS—Con."],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-10", "AP", "V30003", "ACME", "01/01/08", "01/10/08", "PAPER", "", "100.00"],
                        "context": "",
                    },
                    {
                        "cells": ["", "", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "450.00"],
                        "context": "",
                    },
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_cont = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=valid_cont
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_cont["status"] == HOUSE_STATUS_LEDGER_READ


def test_adversarial_b4_spaced_em_dash_and_con_colon_normalization():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    cols = [
        "DATE",
        "SOURCE",
        "VOUCHER",
        "PAYEE",
        "SERVICE START",
        "SERVICE END",
        "DESCRIPTION",
        "YTD AMOUNT",
        "QUARTERLY AMOUNT",
    ]
    outcome = {
        "page_label": "60",
        "headings": [
            "MEMBERS REPRESENTATION ALLOW—Con:",
            "2008 HON. MARSHA BLACKBURN — OFFICIAL EXPENSES OF MEMBERS —",
            "SUPPLIES AND MATERIALS",
        ],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-10", "AP", "V40001", "VENDOR A", "01/01/08", "01/10/08", "SUPPLIES", "", "25.00"],
                        "context": "2008 HON. MARSHA BLACKBURN — OFFICIAL EXPENSES OF MEMBERS — SUPPLIES AND MATERIALS",
                    },
                    {"cells": ["", "", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "25.00"], "context": ""},
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "25.00"], "context": ""},
                    {
                        "cells": ["01-12", "AP", "V40002", "VENDOR B", "01/01/08", "01/12/08", "TRAVEL", "", "35.00"],
                        "context": "2008 HON. RANDY NEUGEBAUER—Con: — OFFICIAL EXPENSES OF MEMBERS — TRAVEL",
                    },
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=outcome
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p["status"] == HOUSE_STATUS_LEDGER_READ
    tx = [r for r in p["records"] if r["row_kind"] == "transaction"]
    assert [(r["organization"], r["program"], r["cost_category"]) for r in tx] == [
        ("HON. MARSHA BLACKBURN", "OFFICIAL EXPENSES OF MEMBERS", "SUPPLIES AND MATERIALS"),
        ("HON. RANDY NEUGEBAUER", "OFFICIAL EXPENSES OF MEMBERS", "TRAVEL"),
    ]
    for r in tx:
        assert "—" not in (r["organization"] or "")
        assert "Con" not in (r["organization"] or "")

    # Bare-space "Con" strips cleanly without touching real surnames ending in CON (e.g. MELANCON),
    # and mid-table row["context"] category transitions do NOT hoist over continuation Row 0!
    mid_cat_outcome = {
        "page_label": "61",
        "headings": ["2008 HON. CHARLIE MELANCON—Con.", "RENT, COMMUNICATION, UTILITIES"],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": [
                            "01-10",
                            "AP",
                            "V50001",
                            "AIRLINE",
                            "01/01/08",
                            "01/10/08",
                            "TRAVEL SUBSISTENCE",
                            "",
                            "100.00",
                        ],
                        "context": "",
                    },
                    {"cells": ["", "", "", "", "", "", "TRAVEL TOTALS:", "", "5,000.00"], "context": ""},
                    {
                        "cells": ["01-12", "AP", "V50002", "TELCO", "01/01/08", "01/12/08", "UTILITIES", "", "50.00"],
                        "context": "RENT, COMMUNICATION, UTILITIES",
                    },
                    {
                        "cells": ["", "", "", "", "", "", "RENT, COMMUNICATION, UTILITIES TOTALS:", "", "50.00"],
                        "context": "",
                    },
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "5,050.00"], "context": ""},
                    {
                        "cells": ["01-15", "AP", "V50003", "SUPPLIER", "01/01/08", "01/15/08", "SUPPLIES", "", "10.00"],
                        "context": "2008 COMMITTEE ON JUDICIARY Con | SUPPLIES AND MATERIALS",
                    },
                    {"cells": ["", "", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "10.00"], "context": ""},
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_mid = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=mid_cat_outcome
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_mid["status"] == HOUSE_STATUS_LEDGER_READ
    tx_mid = [r for r in p_mid["records"] if r["row_kind"] == "transaction"]
    assert [(r["organization"], r["cost_category"], r["vendor_name"]) for r in tx_mid] == [
        ("HON. CHARLIE MELANCON", None, "AIRLINE"),
        ("HON. CHARLIE MELANCON", "RENT, COMMUNICATION, UTILITIES", "TELCO"),
        ("COMMITTEE ON JUDICIARY", "SUPPLIES AND MATERIALS", "SUPPLIER"),
    ]
    assert any(
        n["rule"] == "house-flex-context-section-heading"
        for n in p_mid["structured_provenance"]["ocr_audit"]["flex_audit"]["projection_normalizations"]
    )


def test_adversarial_w1_to_w6_hardening(tmp_path: Path):
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    sen_src = {
        "id": "senate-2008-04-01-pdf-part-1",
        "source_sha256": src_sha,
        "source_byte_size": len(pdf),
        "physical_page_count": 4,
        "period_start": "2008-04-01",
        "period_end": "2008-09-30",
    }

    # W1: Forged/garbage flex_capture bytes on excluded front/back pages raise ValueError in BOTH chambers
    garbage_flex = {"observation": b"{bad", "page_record": b"{bad", "response": b"{bad"}
    sen_pm = SenateVolumePageMap(
        source_id=sen_src["id"],
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        physical_page_count=4,
        part_number=1,
        period_start="2008-04-01",
        period_end="2008-09-30",
        entries=(
            PageMapEntry(sen_src["id"], 1, "front_matter", "front_cover", False, printed_label=None),
            PageMapEntry(sen_src["id"], 2, "B", "ledger_or_summary", True, printed_label="B-10"),
            PageMapEntry(sen_src["id"], 3, "B", "ledger_or_summary", True, printed_label="B-11"),
            PageMapEntry(sen_src["id"], 4, "B", "ledger_or_summary", True, printed_label="B-12"),
        ),
        excluded_rescan_records=(),
        page_map_pin={"path": "/virtual/pm.json", "sha256": _sha256(b"pm"), "bytes": 2},
    )
    with pytest.raises(ValueError):
        interpret_local_ocr_senate_ledger_page(
            source=sen_src, source_page=1, printed_page=None, flex_capture_bytes=garbage_flex, page_map=sen_pm
        )
    hse_pm = HouseVolumePageMap(
        source_id="house-2008-01-01-pdf-part-1",
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        physical_page_count=4,
        part_number=1,
        period_start="2008-01-01",
        period_end="2008-03-31",
        entries=(
            HousePageMapEntry(1, None, "front_matter", is_front_or_back_matter=True),
            HousePageMapEntry(2, "1", "ledger"),
            HousePageMapEntry(3, "2", "ledger"),
            HousePageMapEntry(4, "3", "ledger"),
        ),
    )
    with pytest.raises(ValueError):
        read_local_ocr_house_ledger_page(
            source_sha256=src_sha,
            source_byte_size=len(pdf),
            source_page=1,
            physical_pages=4,
            report_period_start=date(2008, 1, 1),
            report_period_end=date(2008, 3, 31),
            flex_capture_bytes=garbage_flex,
            page_map=hse_pm,
        )

    # W2: OpenAI refusal part AND message status="incomplete" raise ValueError
    base = _make_flex_bundle_bytes(
        source_id=sen_src["id"], source_sha256=src_sha, page=2, outcome=_senate_ledger_outcome()
    )
    for tamper_fn in (
        lambda r: r["response"]["output"][0]["content"].append({"type": "refusal", "refusal": "nope"}),
        lambda r: r["response"]["output"][0].__setitem__("status", "incomplete"),
    ):
        resp_doc = json.loads(base["response"])
        tamper_fn(resp_doc)
        resp_b = (json.dumps(resp_doc) + "\n").encode("utf-8")
        obs_doc = json.loads(base["observation"])
        obs_doc["response"]["sha256"] = _hex_sha256(resp_b)
        obs_doc["response"]["bytes"] = len(resp_b)
        obs_b = (json.dumps(obs_doc) + "\n").encode("utf-8")
        with pytest.raises(ValueError, match="refusal|status must be 'completed'"):
            verify_and_decode_retained_flex_bundle(
                observation_bytes=obs_b,
                page_record_bytes=base["page_record"],
                response_bytes=resp_b,
                source_sha256=src_sha,
                source_page=2,
                source_id=sen_src["id"],
            )

    # W3: validate_flex_audit_mapping rejects mismatched witness digest, disqualifying uncertainty, bad norm schema
    valid_audit = {
        "model": "gpt-6.1-terra",
        "response_id": "resp_1",
        "observation_sha256": _sha256(base["observation"]),
        "observation_bytes": len(base["observation"]),
        "page_record_sha256": _sha256(base["page_record"]),
        "page_record_bytes": len(base["page_record"]),
        "response_sha256": _sha256(base["response"]),
        "response_bytes": len(base["response"]),
        "orientation_clockwise_degrees": 90,
        "uncertainties": [],
        "projection_normalizations": [{"rule": "ok"}],
    }
    with pytest.raises(ValueError, match="witness_sha256"):
        validate_flex_audit_mapping(valid_audit, expected_witness_sha256="sha256:" + "0" * 64)
    with pytest.raises(ValueError, match="disqualifying"):
        validate_flex_audit_mapping(
            {**valid_audit, "uncertainties": ["Amount digit is blurred."]},
            require_no_disqualifying_uncertainties=True,
        )
    with pytest.raises(ValueError, match="projection_normalizations"):
        validate_flex_audit_mapping({**valid_audit, "projection_normalizations": ["not-a-dict"]})
    with pytest.raises(ValueError, match="orientation_clockwise_degrees"):
        validate_flex_audit_mapping(valid_audit, expected_clockwise_degrees=0)

    # W4: Ragged empty row in Shape 4 (house-flex-3col-summary) must not crash with IndexError
    ragged_summary = {
        "page_label": "70",
        "headings": ["2008 HON. ALICE"],
        "tables": [
            {
                "title": "",
                "columns": ["DESCRIPTION", "YTD AMOUNT", "QUARTERLY AMOUNT"],
                "rows": [
                    {"cells": [], "context": ""},
                    {"cells": ["TRAVEL", "50.00", "50.00"], "context": ""},
                    {"cells": ["OFFICE TOTALS:", "50.00", "50.00"], "context": ""},
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    html_ragged, _, _ = project_house_flex_outcome_to_html(ragged_summary)
    assert "TRAVEL" in html_ragged

    # W5: Oversized pin fails BEFORE hashing in verify_bounded_pin; non-string table title raises ValueError
    with pytest.raises(ValueError, match="exceeds bound"):
        verify_bounded_pin(
            {
                "path": str(tmp_path / "does_not_exist.json"),
                "sha256": "sha256:" + "a" * 64,
                "bytes": MAX_FLEX_ARTIFACT_BYTES + 1,
            },
            label="oversized_test",
        )
    bad_title_outcome = _senate_ledger_outcome()
    bad_title_outcome["tables"][0]["title"] = 12345
    b_bad_title = _make_flex_bundle_bytes(
        source_id=sen_src["id"], source_sha256=src_sha, page=2, outcome=bad_title_outcome
    )
    with pytest.raises(ValueError, match="title must be a string"):
        verify_and_decode_retained_flex_bundle(
            observation_bytes=b_bad_title["observation"],
            page_record_bytes=b_bad_title["page_record"],
            response_bytes=b_bad_title["response"],
            source_sha256=src_sha,
            source_page=2,
            source_id=sen_src["id"],
        )

    # W6: Senate multi-line office keeps FY immediately before appropriation title and does not duplicate tables[0].title
    sen_multi = _senate_ledger_outcome()
    sen_multi["headings"] = [
        "DETAILED AND SUMMARY STATEMENT OF DISBURSEMENTS",
        "OFFICE OF SENATOR",
        "JANE Q. PUBLIC",
        "SENATORS' OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT",
    ]
    sen_multi["tables"][0]["title"] = "Funding Summary"
    sen_multi["other_text"] = ["Funding Year 2008"]
    sen_html, sen_norms, _ = project_senate_flex_outcome_to_html(sen_multi)
    lines = [ln for ln in sen_html.splitlines() if ln.strip()]
    idx_office1 = lines.index("OFFICE OF SENATOR")
    idx_office2 = lines.index("JANE Q. PUBLIC")
    idx_fy = lines.index("Funding Year 2008")
    idx_approp = lines.index("SENATORS' OFFICIAL PERSONNEL AND OFFICE EXPENSE ACCOUNT")
    assert idx_office1 < idx_office2 < idx_fy < idx_approp
    assert "Funding Summary" not in lines
    assert any(n["rule"] == "senate-flex-funding-year-from-other-text" for n in sen_norms)


def test_adversarial_r2_exact_segment_anchoring_internal_ot_and_con_semantics():
    pdf = _make_pdf(4)
    src_sha = _sha256(pdf)
    cols = [
        "DATE",
        "SOURCE",
        "VOUCHER",
        "PAYEE",
        "SERVICE START",
        "SERVICE END",
        "DESCRIPTION",
        "YTD AMOUNT",
        "QUARTERLY AMOUNT",
    ]

    # R2-B1a: Exact segment anchoring prevents "PERSONNEL" from matching substring "PERSONNEL BENEFITS"
    # and prevents "EQUIPMENT" from matching description cell "EQUIPMENT RENTAL"
    seg_outcome = {
        "page_label": "80",
        "headings": ["2008 HON. ALICE", "PERSONNEL BENEFITS", "PERSONNEL", "PERSONNEL COMPENSATION", "EQUIPMENT"],
        "tables": [
            {
                "title": "RENT, COMMUNICATION, UTILITIES",
                "columns": cols,
                "rows": [
                    {
                        "cells": [
                            "01-10",
                            "AP",
                            "V80001",
                            "TELCO",
                            "01/01/08",
                            "01/10/08",
                            "EQUIPMENT RENTAL",
                            "",
                            "40.00",
                        ],
                        "context": "RENT, COMMUNICATION, UTILITIES",
                    },
                    {
                        "cells": ["", "", "", "", "", "", "RENT, COMMUNICATION, UTILITIES TOTALS:", "", "40.00"],
                        "context": "",
                    },
                ],
            },
            {
                "title": "PERSONNEL BENEFITS",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-12", "AP", "V80002", "BENEFITS", "01/01/08", "01/12/08", "TRANSIT", "", "100.00"],
                        "context": "PERSONNEL BENEFITS / PERSONNEL BENEFITS",
                    },
                    {"cells": ["", "", "", "", "", "", "PERSONNEL BENEFITS TOTALS:", "", "100.00"], "context": ""},
                ],
            },
            {
                "title": "PERSONNEL COMPENSATION",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["", "", "", "SMITH, JANE", "01/01/08", "03/31/08", "ENGINEER", "", "500.00"],
                        "context": "PERSONNEL / PERSONNEL COMPENSATION",
                    },
                    {"cells": ["", "", "", "", "", "", "PERSONNEL COMPENSATION TOTALS:", "", "500.00"], "context": ""},
                ],
            },
            {
                "title": "EQUIPMENT",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-15", "AP", "V80003", "CDW", "01/01/08", "01/15/08", "LAPTOP", "", "900.00"],
                        "context": "EQUIPMENT",
                    },
                    {"cells": ["", "", "", "", "", "", "EQUIPMENT TOTALS:", "", "900.00"], "context": ""},
                ],
            },
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_seg = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=seg_outcome
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_seg["status"] == HOUSE_STATUS_LEDGER_READ
    tx_seg = [r for r in p_seg["records"] if r["row_kind"] == "transaction"]
    assert [(r["vendor_name"], r["program"], r["cost_category"]) for r in tx_seg] == [
        ("TELCO", None, "RENT, COMMUNICATION, UTILITIES"),
        ("BENEFITS", None, "PERSONNEL BENEFITS"),
        ("SMITH, JANE", "PERSONNEL", "PERSONNEL COMPENSATION"),
        ("CDW", "PERSONNEL", "EQUIPMENT"),
    ]

    # R2-B1b: "OFFICIAL EXPENSES OF MEMBERS" must NOT match trailing totals table cell "... TOTALS:"
    totals_steal_outcome = {
        "page_label": "81",
        "headings": ["2008 HON. NICK LAMPSON", "OFFICIAL EXPENSES OF MEMBERS", "SUPPLIES AND MATERIALS"],
        "tables": [
            {
                "title": "",
                "columns": ["", ""],
                "rows": [
                    {"cells": ["OFFICIAL EXPENSES OF MEMBERS TOTALS:", "50,933.26"], "context": ""},
                    {"cells": ["OFFICE TOTALS:", "50,933.26"], "context": ""},
                ],
            },
            {
                "title": "2008 HON. NICK LAMPSON",
                "columns": cols,
                "rows": [
                    {
                        "cells": ["01-10", "AP", "V81001", "ACME", "01/01/08", "01/10/08", "PAPER", "", "25.00"],
                        "context": "2008 HON. NICK LAMPSON | OFFICIAL EXPENSES OF MEMBERS | SUPPLIES AND MATERIALS",
                    },
                    {"cells": ["", "", "", "", "", "", "SUPPLIES AND MATERIALS TOTALS:", "", "25.00"], "context": ""},
                ],
            },
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_tot = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=totals_steal_outcome
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_tot["status"] == HOUSE_STATUS_LEDGER_READ
    tx_tot = [r for r in p_tot["records"] if r["row_kind"] == "transaction"]
    assert [(r["organization"], r["program"], r["cost_category"]) for r in tx_tot] == [
        ("HON. NICK LAMPSON", "OFFICIAL EXPENSES OF MEMBERS", "SUPPLIES AND MATERIALS")
    ]

    # R2-B2 (B2-Twist5): Single table with internal detail OFFICE TOTALS: + trailing unnamed rows +
    # unmatched non-Con office heading MUST fail closed (never misattribute Member A's tail to Member B!)
    twist5 = {
        "page_label": "82",
        "headings": ["2008 HON. BETA"],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {
                        "cells": [
                            "01-10",
                            "AP",
                            "V82001",
                            "ALPHA TAIL",
                            "01/01/08",
                            "01/10/08",
                            "SUPPLIES",
                            "",
                            "100.00",
                        ],
                        "context": "",
                    },
                    {"cells": ["", "", "", "", "", "", "OFFICE TOTALS:", "", "100.00"], "context": ""},
                    {
                        "cells": [
                            "01-15",
                            "AP",
                            "V82002",
                            "BETA VENDOR",
                            "01/01/08",
                            "01/15/08",
                            "SUPPLIES",
                            "",
                            "200.00",
                        ],
                        "context": "",
                    },
                ],
            }
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_t5 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=twist5
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_t5["status"] == HOUSE_STATUS_QUARANTINED
    assert p_t5["records"] == []
    assert "retained_flex_ambiguous_heading_placement" in p_t5["issues"]

    # R2-W1 + R2-W2: (a) Con. office + leading heading rows + continuation category passes while subsequent
    # section IS verified; (b) program-named title "SUPPLIES AND MATERIALS" does NOT shadow Row 0's "FRANKED MAIL"
    w1_w2_outcome = {
        "page_label": "83",
        "headings": ["2008 HON. ALICE—Con.", "OFFICIAL EXPENSES OF MEMBERS", "SUPPLIES AND MATERIALS"],
        "tables": [
            {
                "title": "",
                "columns": cols,
                "rows": [
                    {"cells": ["2008 HON. ALICE—Con.", "", "", "", "", "", "", "", ""], "context": ""},
                    {
                        "cells": ["01-10", "AP", "V83001", "AIRLINE", "01/01/08", "01/10/08", "AIRFARE", "", "100.00"],
                        "context": "TRAVEL",
                    },
                    {"cells": ["", "", "", "", "", "", "TRAVEL TOTALS:", "", "900.00"], "context": ""},
                    {
                        "cells": ["", "", "", "", "", "", "OFFICIAL EXPENSES OF MEMBERS TOTALS:", "", "2,000.00"],
                        "context": "",
                    },
                ],
            },
            {
                "title": "SUPPLIES AND MATERIALS",
                "columns": cols,
                "rows": [
                    {
                        "cells": [
                            "01-29",
                            "O4",
                            "NW200802407",
                            "USPS",
                            "01/01/08",
                            "01/29/08",
                            "FRANKED MAIL",
                            "",
                            "58.35",
                        ],
                        "context": "FRANKED MAIL",
                    },
                    {"cells": ["", "", "", "", "", "", "FRANKED MAIL TOTALS:", "", "58.35"], "context": ""},
                ],
            },
        ],
        "other_text": [],
        "uncertainties": [],
    }
    p_w12 = read_local_ocr_house_ledger_page(
        source_sha256=src_sha,
        source_byte_size=len(pdf),
        source_page=2,
        physical_pages=4,
        report_period_start=date(2008, 1, 1),
        report_period_end=date(2008, 3, 31),
        flex_capture_bytes=_make_flex_bundle_bytes(
            source_id="house-2008-01-01-pdf-part-1", source_sha256=src_sha, page=2, outcome=w1_w2_outcome
        ),
        source_id="house-2008-01-01-pdf-part-1",
    )
    assert p_w12["status"] == HOUSE_STATUS_LEDGER_READ
    tx_w12 = [r for r in p_w12["records"] if r["row_kind"] == "transaction"]
    assert tx_w12[1]["vendor_name"] == "USPS"
    assert tx_w12[1]["cost_category"] == "FRANKED MAIL"
