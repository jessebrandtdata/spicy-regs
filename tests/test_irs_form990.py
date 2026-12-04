"""IRS Form 990 streaming transform, multi-year sync-build, carry-forward, and CI workflow checks."""

from __future__ import annotations

import csv
from decimal import Decimal
import hashlib
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch
from zipfile import ZIP_STORED, ZipFile, ZipInfo

import httpx
import inflate64
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import LocalMemberSource, Producer, admit_artifact, build_artifact_root, canonical_json_bytes
import yaml

from spicy_docs.sources import irs_form990 as source
from spicy_docs.storage.raw_archive import CentralRawArchiveStore
from spicy_docs.transport.credentials import CredentialRefusedError
from spicy_regs import data_dictionary, generations, local_publication, mcp_server
from spicy_regs.pipelines import irs_form990 as pipeline
from spicy_regs.source_evidence import EvidenceMemberSource
from spicy_regs.sources import irs990_reposts, publication
from spicy_regs.transforms import build_irs_form990 as transform

OID = "202300019349300001"
OID_AMENDED = "202300019349300002"
OID_RUTH = "202330199349301313"
OID_TRUSTEE = "202300129349300400"

INDEX = {
    "RETURN_ID": "0001",
    "FILING_TYPE": "EFILE",
    "EIN": "012345678",
    "TAX_PERIOD": "202112",
    "SUB_DATE": "2023",
    "TAXPAYER_NAME": "Synthetic control",
    "RETURN_TYPE": "990",
    "DLN": "0012",
    "OBJECT_ID": OID,
}


_DEFAULT_SCHEDULE_I = (
    "<IRS990ScheduleI>"
    "<RecipientTable><RecipientBusinessName><BusinessNameLine1Txt>Recipient</BusinessNameLine1Txt>"
    "</RecipientBusinessName><RecipientEIN>001234567</RecipientEIN>"
    "<CashGrantAmt>9007199254740993</CashGrantAmt><NonCashAssistanceAmt>0</NonCashAssistanceAmt>"
    "<PurposeOfGrantTxt>Program</PurposeOfGrantTxt></RecipientTable>"
    "<RecipientTable><RecipientBusinessName><BusinessNameLine1Txt>Recipient</BusinessNameLine1Txt>"
    "</RecipientBusinessName><CashGrantAmt>5</CashGrantAmt></RecipientTable>"
    "</IRS990ScheduleI>"
)


def _make_xml(
    *,
    return_version: str = "2021v4.2",
    ein: str = "012345678",
    tax_yr: str = "2021",
    period_begin: str = "2021-01-01",
    period_end: str = "2021-12-31",
    doc_cnt: str | None = "2",
    amended: str | None = "true",
    revenue: str | None = "00100",
    revenue_part8: str | None = "100",
    expenses: str | None = "-50",
    expenses_part9: str | None = "-50",
    grants_paid: str | None = "0",
    part_vii: str = (
        "<Form990PartVIISectionAGrp><PersonNm>A</PersonNm><TitleTxt>Trustee</TitleTxt>"
        "<ReportableCompFromOrgAmt>0</ReportableCompFromOrgAmt><ReportableCompFromRltdOrgAmt/>"
        "</Form990PartVIISectionAGrp>"
        "<Form990PartVIISectionAGrp><PersonNm>A</PersonNm><TitleTxt>Trustee</TitleTxt>"
        "</Form990PartVIISectionAGrp>"
    ),
    schedule_i: str | None = _DEFAULT_SCHEDULE_I,
) -> bytes:
    doc_attr = f' documentCnt="{doc_cnt}"' if doc_cnt is not None else ""
    amended_xml = f"<AmendedReturnInd>{amended}</AmendedReturnInd>" if amended is not None else ""
    rev_xml = f"<CYTotalRevenueAmt>{revenue}</CYTotalRevenueAmt>" if revenue is not None else ""
    exp_xml = f"<CYTotalExpensesAmt>{expenses}</CYTotalExpensesAmt>" if expenses is not None else ""
    gp_xml = f"<CYGrantsAndSimilarPaidAmt>{grants_paid}</CYGrantsAndSimilarPaidAmt>" if grants_paid is not None else ""
    p8_xml = f"<TotalRevenueGrp><TotalRevenueColumnAmt>{revenue_part8}</TotalRevenueColumnAmt></TotalRevenueGrp>" if revenue_part8 is not None else ""
    p9_xml = f"<TotalFunctionalExpensesGrp><TotalAmt>{expenses_part9}</TotalAmt></TotalFunctionalExpensesGrp>" if expenses_part9 is not None else ""
    sched_xml = schedule_i or ""
    return (
        f'<Return xmlns="http://www.irs.gov/efile" returnVersion="{return_version}">'
        f"<ReturnHeader><Filer><EIN>{ein}</EIN></Filer><ReturnTypeCd>990</ReturnTypeCd>"
        f"<TaxYr>{tax_yr}</TaxYr><TaxPeriodBeginDt>{period_begin}</TaxPeriodBeginDt>"
        f"<TaxPeriodEndDt>{period_end}</TaxPeriodEndDt></ReturnHeader>"
        f"<ReturnData{doc_attr}><IRS990>{amended_xml}{rev_xml}{exp_xml}{gp_xml}{p8_xml}{p9_xml}{part_vii}</IRS990>"
        f"{sched_xml}</ReturnData></Return>"
    ).encode("utf-8")


XML = _make_xml()


def record(body: bytes = XML, *, streaming: bool = True, oid: str = OID, submission_year: int = 2023, index_row: dict | None = None):
    filing = {
        "object_id": oid,
        "submission_year": submission_year,
        "index_row": 1,
        "native_index": index_row or {**INDEX, "OBJECT_ID": oid},
    }
    locator = {"archive_sha256": "sha256:" + "a" * 64, "member_name": oid + "_public.xml"}
    fn = source.scan_form990_return if streaming else source.parse_return
    return fn(body, filing=filing, locator=locator)


def _csv_bytes(rows: list[dict[str, str]]) -> bytes:
    buf = StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(INDEX.keys()))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _zip_bytes(members: dict[str, bytes], *, compression: int = ZIP_STORED) -> bytes:
    buf = BytesIO()
    with ZipFile(buf, "w", compression=compression) as zf:
        for name, content in members.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _deflate64_zip_bytes(members: dict[str, bytes]) -> bytes:
    def make_compressor(*_args):
        deflater = inflate64.Deflater()
        return SimpleNamespace(compress=deflater.deflate, flush=deflater.flush)

    # Let ZipFile write the headers and CRC using the Deflate64 compressor.
    with patch("zipfile._check_compression"), patch("zipfile._get_compressor", side_effect=make_compressor):
        return _zip_bytes(members, compression=9)


@pytest.mark.parametrize("streaming", [True, False])
def test_money_reconciliation_repetitions_and_missing_are_distinct(tmp_path, streaming):
    paths = transform.build_irs_form990([record(streaming=streaming)], tmp_path)
    filings, officers, grants = [pq.read_table(p).to_pylist() for p in paths]
    assert "native_xml_json" not in filings[0]
    assert filings[0]["document_cnt_status"] == "matched"
    assert filings[0]["revenue_raw"] == "00100" and filings[0]["revenue_usd"] == Decimal(100)
    assert filings[0]["expenses_usd"] == Decimal(-50)
    assert filings[0]["revenue_reconciliation"] == filings[0]["expenses_reconciliation"] == "matched"
    assert filings[0]["amended_raw"] == "true" and filings[0]["amended_status"] == "reported"
    assert len(officers) == len(grants) == 2
    assert officers[0]["submission_year"] == 2023 and grants[0]["submission_year"] == 2023
    assert officers[0]["business_name"] is None
    assert officers[0]["compensation_usd"] == Decimal(0) and officers[1]["compensation_status"] == "absent"
    assert officers[0]["related_compensation_status"] == "empty" and officers[0]["related_compensation_usd"] is None
    assert grants[0]["cash_usd"] == Decimal("9007199254740993") and grants[0]["recipient_ein"] == "001234567"
    assert grants[1]["recipient_ein"] is None
    assert officers[0]["source_xpath"] != officers[1]["source_xpath"]
    assert all(pq.read_schema(p).equals(s) for p, s in zip(paths, transform.SCHEMAS.values()))


@pytest.mark.parametrize(
    "version",
    [
        "2016v3.0",
        "2016v3.1",
        "2017v2.2",
        "2017v2.3",
        "2018v3.0",
        "2018v3.1",
        "2018v3.2",
        "2018v3.3",
        "2019v5.0",
        "2019v5.1",
        "2020v4.0",
        "2020v4.1",
        "2020v4.2",
        "2021v4.0",
        "2021v4.1",
        "2021v4.2",
        "2022v4.1",
        "2022v5.0",
        "2023v4.0",
        "2023v5.0",
        "2023v5.1",
        "2023v6.0",
        "2024v5.0",
        "2024v5.1",
        "2024v5.2",
        "2024v5.5",
        "2025v4.0",
    ],
)
def test_qualified_version_specs_admit_all_visually_reviewed_cohorts(version):
    assert transform.is_qualified_version(version)
    filing, officers, grants = transform.interpret(record(_make_xml(return_version=version)))
    assert filing["return_version"] == version
    assert len(officers) == 2 and len(grants) == 2


@pytest.mark.parametrize("unqualified", ["2015v2.0", "2019v4.0", "2025v5.0", "2026v1.0", "2026v4.0", "2023v6.bad", ""])
def test_unqualified_versions_refuse_in_interpret(unqualified):
    assert not transform.is_qualified_version(unqualified)
    rec = record(_make_xml(return_version=unqualified or "2026v1.0"))
    rec["return_version"] = unqualified
    with pytest.raises(transform.UnsupportedReturnVersionError):
        transform.interpret(rec)


def test_unknown_version_quarantines_within_bound_and_fails_above_ratio(tmp_path):
    good = [
        record(_make_xml(return_version="2023v6.0"), oid=f"20230001934930{i:04d}")
        for i in range(10)
    ]
    bad = record(_make_xml(return_version="2026v1.0"), oid="202300019349399999")

    # 1/11 (~9.1%) exceeds default max_quarantined_ratio=0.001 -> fails closed atomically with no Parquet written.
    with pytest.raises(ValueError, match="quarantined anomaly ratio"):
        transform.build_irs_form990_year(2023, [*good, bad], tmp_path / "fail")
    assert not list((tmp_path / "fail").rglob("*.parquet"))

    # Raising ratio bound admits the 10 good filings and writes quarantined-anomalies.json for the 1 unknown version.
    q_path = tmp_path / "ok" / "quarantined.json"
    summary = transform.build_irs_form990_year(
        2023,
        [*good, bad],
        tmp_path / "ok",
        max_quarantined_ratio=0.1,
        quarantined_out=q_path,
    )
    assert summary["rows"][transform.FILINGS] == 10
    assert summary["quarantined_count"] == 1
    assert summary["quarantined_by_reason"] == {"unsupported_return_version": 1}
    q_doc = json.loads(q_path.read_text(encoding="utf-8"))
    assert q_doc["count"] == 1 and q_doc["rows"][0]["return_version"] == "2026v1.0"


def test_document_cnt_status_corporate_trustee_amendments_and_ruth_asawa_gap(tmp_path):
    # 1. Ruth Asawa $8,000 unallocated gap witness + redacted_fewer documentCnt (decl=3, obs=2)
    ruth_index = {
        **INDEX,
        "EIN": "943231120",
        "TAXPAYER_NAME": "RUTH ASAWA LANIER INC",
        "TAX_PERIOD": "202209",
        "OBJECT_ID": OID_RUTH,
    }
    ruth_xml = _make_xml(
        return_version="2021v4.2",
        ein="943231120",
        tax_yr="2021",
        period_begin="2021-10-01",
        period_end="2022-09-30",
        doc_cnt="3",
        amended=None,
        revenue="42610",
        revenue_part8="42610",
        expenses="30070",
        expenses_part9="30070",
        grants_paid="28000",
        part_vii=(
            "<Form990PartVIISectionAGrp><PersonNm>PAUL LANIER</PersonNm><TitleTxt>PRESIDENT</TitleTxt>"
            "<ReportableCompFromOrgAmt>0</ReportableCompFromOrgAmt></Form990PartVIISectionAGrp>"
        ),
        schedule_i=(
            "<IRS990ScheduleI><RecipientTable>"
            "<RecipientBusinessName><BusinessNameLine1Txt>FRIENDS OF SCRAP INC</BusinessNameLine1Txt></RecipientBusinessName>"
            "<RecipientEIN>942566798</RecipientEIN>"
            "<CashGrantAmt>20000</CashGrantAmt><NonCashAssistanceAmt>0</NonCashAssistanceAmt>"
            "<PurposeOfGrantTxt>GENERAL SUPPORT</PurposeOfGrantTxt>"
            "</RecipientTable></IRS990ScheduleI>"
        ),
    )

    # 2. Corporate Part VII trustee with <BusinessName> and no <PersonNm> (2021v4.1) + absent documentCnt
    trustee_index = {
        **INDEX,
        "EIN": "436936657",
        "TAXPAYER_NAME": "EL SAIGH PUB SCH DIST OF CUBA MO TR",
        "TAX_PERIOD": "202208",
        "OBJECT_ID": OID_TRUSTEE,
    }
    trustee_xml = _make_xml(
        return_version="2021v4.1",
        ein="436936657",
        tax_yr="2021",
        period_begin="2021-09-01",
        period_end="2022-08-31",
        doc_cnt=None,
        amended=None,
        revenue="177663",
        revenue_part8="177663",
        expenses="180625",
        expenses_part9="180625",
        grants_paid="150000",
        part_vii=(
            "<Form990PartVIISectionAGrp>"
            "<BusinessName><BusinessNameLine1Txt>COMMERCE TRUST COMPANY</BusinessNameLine1Txt>"
            "<BusinessNameLine2Txt>INSTITUTIONAL DIVISION</BusinessNameLine2Txt></BusinessName>"
            "<TitleTxt>CO-TRUSTEE</TitleTxt>"
            "<ReportableCompFromOrgAmt>12500</ReportableCompFromOrgAmt>"
            "</Form990PartVIISectionAGrp>"
        ),
        schedule_i=None,
    )

    # 3. Original + Amended filing for SAME (EIN, TAX_PERIOD) with distinct OBJECT_IDs -> NEVER collapsed!
    orig_xml = _make_xml(return_version="2025v4.0", amended=None, revenue="50000", revenue_part8="50000")
    amend_xml = _make_xml(return_version="2025v4.0", amended="X", revenue="52000", revenue_part8="52000")

    records = [
        record(ruth_xml, oid=OID_RUTH, index_row=ruth_index),
        record(trustee_xml, oid=OID_TRUSTEE, index_row=trustee_index),
        record(orig_xml, oid=OID),
        record(amend_xml, oid=OID_AMENDED),
    ]
    summary = transform.build_irs_form990_year(2023, records, tmp_path / "out")
    assert summary["rows"][transform.FILINGS] == 4
    assert summary["document_cnt_status_counts"] == {"absent": 1, "matched": 2, "redacted_fewer": 1}

    filings = {
        r["filing_id"]: r
        for r in pq.ParquetFile(tmp_path / "out/irs990_filings/submission_year=2023/part-000000.parquet").read().to_pylist()
    }
    officers = pq.ParquetFile(tmp_path / "out/irs990_officers/submission_year=2023/part-000000.parquet").read().to_pylist()
    grants = pq.ParquetFile(tmp_path / "out/irs990_grants/submission_year=2023/part-000000.parquet").read().to_pylist()

    # Ruth Asawa witness + explicit $8,000 unallocated gap
    ruth_f = filings[OID_RUTH]
    ruth_grants = [g for g in grants if g["filing_id"] == OID_RUTH]
    assert ruth_f["revenue_usd"] == Decimal(42610)
    assert ruth_f["expenses_usd"] == Decimal(30070)
    assert ruth_f["grants_paid_usd"] == Decimal(28000)
    assert ruth_f["document_cnt_status"] == "redacted_fewer"
    assert len(ruth_grants) == 1
    assert ruth_grants[0]["recipient_ein"] == "942566798"
    assert ruth_grants[0]["cash_usd"] == Decimal(20000) and ruth_grants[0]["noncash_usd"] == Decimal(0)
    assert ruth_f["grants_paid_usd"] - ruth_grants[0]["cash_usd"] == Decimal(8000)

    # Corporate trustee witness
    corp_officers = [o for o in officers if o["filing_id"] == OID_TRUSTEE]
    assert len(corp_officers) == 1
    assert corp_officers[0]["person_name"] is None
    assert corp_officers[0]["business_name"] == "COMMERCE TRUST COMPANY INSTITUTIONAL DIVISION"
    assert corp_officers[0]["compensation_usd"] == Decimal(12500)
    assert filings[OID_TRUSTEE]["document_cnt_status"] == "absent"
    assert filings[OID_TRUSTEE]["schedule_i_status"] == "absent"

    # Both original and amended survive as distinct rows
    assert filings[OID]["amended_status"] == "absent" and filings[OID]["revenue_usd"] == Decimal(50000)
    assert filings[OID_AMENDED]["amended_raw"] == "X" and filings[OID_AMENDED]["amended_status"] == "reported"
    assert filings[OID_AMENDED]["revenue_usd"] == Decimal(52000)


def test_duplicate_identical_oid_deduplicates_while_conflicting_bytes_quarantines(tmp_path):
    r1 = record(_make_xml(revenue="100", revenue_part8="100"), oid=OID)
    r1_identical = record(_make_xml(revenue="100", revenue_part8="100"), oid=OID)
    summary = transform.build_irs_form990_year(2023, [r1, r1_identical], tmp_path / "dedup")
    assert summary["rows"][transform.FILINGS] == 1
    assert summary["duplicate_identical_oids"] == 1
    assert summary["quarantined_count"] == 0

    r1_conflicting = record(_make_xml(revenue="999", revenue_part8="999"), oid=OID)
    # Conflicting bytes for same OBJECT_ID fails above default 0.1% ratio
    with pytest.raises(ValueError, match="quarantined anomaly ratio"):
        transform.build_irs_form990_year(2023, [r1, r1_conflicting], tmp_path / "conflict-fail")
    # Within ratio cap, quarantined with reason=conflicting_duplicate_oid
    q_path = tmp_path / "conflict-ok" / "q.json"
    summary2 = transform.build_irs_form990_year(
        2023,
        [r1, r1_conflicting],
        tmp_path / "conflict-ok",
        max_quarantined_ratio=0.5,
        quarantined_out=q_path,
    )
    assert summary2["rows"][transform.FILINGS] == 1
    assert summary2["quarantined_by_reason"] == {"conflicting_duplicate_oid": 1}


@pytest.mark.parametrize("defect", ["version", "form", "amount", "duplicate"])
def test_unsupported_change_refuses_before_any_table(tmp_path, defect):
    r = record()
    if defect == "version":
        r["return_version"] = "2026v1.0"
    if defect == "form":
        r["native_index"] = {**r["native_index"], "RETURN_TYPE": "990EZ"}
    if defect == "amount":
        r = record(XML.replace(b">00100<", b">1.50<"))
    records = [r, r] if defect == "duplicate" else [r]
    with pytest.raises(ValueError):
        transform.build_irs_form990(records, tmp_path)
    assert not list(tmp_path.glob("*.parquet"))


def test_absent_schedule_and_summary_and_mismatch_are_explicit():
    body = _make_xml(expenses=None, revenue_part8="99", schedule_i=None)
    f, _, g = transform.interpret(record(body))
    assert f["schedule_i_status"] == "absent" and g == []
    assert f["expenses_status"] == "absent" and f["expenses_reconciliation"] == "missing_field"
    assert f["revenue_reconciliation"] == "different"


def test_discover_sequential_pacing_and_immediate_403_abort():
    url_idx = source.BASE_URL + "2025/index_2025.csv"
    url_zip_a = source.BASE_URL + "2025/2025_TEOS_XML_01A.zip"
    url_zip_b = source.BASE_URL + "2025/2025_TEOS_XML_02A.zip"
    html = (
        f'<html><body><a href="{url_idx}">idx</a>'
        f'<a href="{url_zip_b}">b</a><a href="{url_zip_a}">a</a></body></html>'
    ).encode()

    calls: list[tuple[str, str, str | None]] = []
    sleeps: list[float] = []
    now = [0.0]

    def fake_clock() -> float:
        return now[0]

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    def ok_handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, str(request.url), request.headers.get("user-agent")))
        if str(request.url) == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=html)
        return httpx.Response(
            200,
            headers={
                "content-length": "12345",
                "etag": f'"{Path(request.url.path).name}"',
                "last-modified": "Wed, 05 Mar 2025 15:12:42 GMT",
            },
        )

    manifest = pipeline.discover(
        [2025],
        transport=httpx.MockTransport(ok_handler),
        min_interval=1.5,
        clock=fake_clock,
        sleeper=fake_sleep,
    )
    assert [c[:2] for c in calls] == [
        ("GET", source.DOWNLOADS_PAGE_URL),
        ("HEAD", url_idx),
        ("HEAD", url_zip_a),
        ("HEAD", url_zip_b),
    ]
    assert all(ua == pipeline.DEFAULT_USER_AGENT for _, _, ua in calls)
    assert sleeps == [1.5, 1.5, 1.5]
    assert len(manifest["years"]["2025"]["archives"]) == 2

    # HTTP 403 aborts immediately without retrying or probing remaining URLs.
    refused_calls: list[str] = []

    def deny_handler(request: httpx.Request) -> httpx.Response:
        refused_calls.append(f"{request.method} {request.url}")
        if str(request.url) == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=html)
        return httpx.Response(403, content=b"Access Denied")

    with pytest.raises(CredentialRefusedError):
        pipeline.discover([2025], transport=httpx.MockTransport(deny_handler), min_interval=0)
    assert refused_calls == [f"GET {source.DOWNLOADS_PAGE_URL}", f"HEAD {url_idx}"]


@pytest.fixture
def dry_run_headroom(monkeypatch):
    """Supply a disk size for tiny publish fixtures; publication tests cover floor refusals."""
    gib = 1024**3
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(total=100 * gib, used=20 * gib, free=80 * gib))


@pytest.mark.usefixtures("dry_run_headroom")
def test_sync_build_dual_tier_hash_only_carry_forward_and_mcp_query(tmp_path, monkeypatch):
    """End-to-end sync-build: full CSV + hash_only ZIP + dry-run publish + closed-year carry-forward."""
    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    # Year 2024: 1 Form 990 (2023v6.0) + 1 Form 990T (fast-skipped!)
    oid_2024 = "202400019349300001"
    oid_2024_t = "202400019349300002"
    idx_2024_rows = [
        {**INDEX, "OBJECT_ID": oid_2024, "TAX_PERIOD": "202312", "SUB_DATE": "2024", "RETURN_TYPE": "990"},
        {**INDEX, "OBJECT_ID": oid_2024_t, "TAX_PERIOD": "202312", "SUB_DATE": "2024", "RETURN_TYPE": "990T"},
    ]
    csv_2024 = _csv_bytes(idx_2024_rows)
    xml_2024 = _make_xml(return_version="2023v6.0", tax_yr="2023", period_begin="2023-01-01", period_end="2023-12-31")
    zip_2024 = _zip_bytes({
        f"2024_TEOS_XML_01A/{oid_2024}_public.xml": xml_2024,
        f"2024_TEOS_XML_01A/{oid_2024_t}_public.xml": b"<NotEvenParsed990T/>",
    })

    # Year 2025: 1 Form 990 (2025v4.0)
    oid_2025 = "202500019349300001"
    csv_2025 = _csv_bytes([{**INDEX, "OBJECT_ID": oid_2025, "TAX_PERIOD": "202412", "SUB_DATE": "2025"}])
    xml_2025 = _make_xml(return_version="2025v4.0", tax_yr="2024", period_begin="2024-01-01", period_end="2024-12-31")
    zip_2025 = _zip_bytes({f"2025_TEOS_XML_01A/{oid_2025}_public.xml": xml_2025})

    url_idx_24 = source.BASE_URL + "2024/index_2024.csv"
    url_zip_24 = source.BASE_URL + "2024/2024_TEOS_XML_01A.zip"
    url_idx_25 = source.BASE_URL + "2025/index_2025.csv"
    url_zip_25 = source.BASE_URL + "2025/2025_TEOS_XML_01A.zip"
    payloads = {
        url_idx_24: (csv_2024, '"idx24"'),
        url_zip_24: (zip_2024, '"zip24"'),
        url_idx_25: (csv_2025, '"idx25"'),
        url_zip_25: (zip_2025, '"zip25"'),
    }
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        body, etag = payloads[str(request.url)]
        return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})

    manifest_24 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": url_idx_24, "content_length": len(csv_2024), "etag": '"idx24"'},
                "archives": [{"url": url_zip_24, "content_length": len(zip_2024), "etag": '"zip24"'}],
            }
        },
    }

    out1 = tmp_path / "run1"
    art1, ev1, summary1 = pipeline.sync_build(
        manifest_24,
        out1,
        archive_root=shared_raw,
        min_interval=0,
        transport=httpx.MockTransport(handler),
    )
    assert "etlReceipts" not in art1.root["spec"]
    assert all(
        t["partitionColumns"] == ["submission_year"] for t in art1.root["spec"]["tables"].values()
    )
    assert summary1["rows"] == {"irs990_filings": 1, "irs990_officers": 2, "irs990_grants": 2}
    assert summary1["years"]["2024"]["excluded_by_return_type"] == {"990T": 1}
    assert (out1 / "checkpoints" / "2024.json").is_file()
    # Temp ZIP spool was cleaned immediately and ZIP blob is NOT stored in CentralRawArchiveStore.
    assert not list(out1.glob(".zip-spool-*"))
    csv24_sha = "sha256:" + hashlib.sha256(csv_2024).hexdigest()
    zip24_sha = "sha256:" + hashlib.sha256(zip_2024).hexdigest()
    assert local_publication._cited_originals(ev1) == {csv24_sha}
    assert zip24_sha not in local_publication._cited_originals(ev1)

    # Local publish dry-run passes against shared raw archive (NOT --scratch-raw) with mixed full + hash_only evidence!
    live_path = tmp_path / "live.v2.json"
    live_path.write_text(json.dumps(publication.empty_index()))
    local_publication.main([
        "--generation", str(out1 / "generation"),
        "--family", "irs-form990",
        "--evidence", str(ev1),
        "--output", str(tmp_path / "dry1"),
        "--dry-run",
        "--live-index", str(live_path),
    ])
    receipt1 = json.loads((tmp_path / "dry1/dry-run.json").read_text())
    assert receipt1["status"] == "dry_run_accepted" and receipt1["raw_archive"] == "shared"

    # Run 2: request 2024 + 2025 with carry-forward from Run 1 -> 2024 carried forward (ZERO HTTP for 2024!), 2025 built!
    requested_urls.clear()
    manifest_24_25 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            **manifest_24["years"],
            "2025": {
                "submission_year": 2025,
                "index": {"url": url_idx_25, "content_length": len(csv_2025), "etag": '"idx25"'},
                "archives": [{"url": url_zip_25, "content_length": len(zip_2025), "etag": '"zip25"'}],
            },
        },
    }
    out2 = tmp_path / "run2"
    art2, _ev2, summary2 = pipeline.sync_build(
        manifest_24_25,
        out2,
        archive_root=shared_raw,
        carry_forward_generation=out1 / "generation",
        carry_forward_summary=out1 / "irs990-population-summary.json",
        min_interval=0,
        transport=httpx.MockTransport(handler),
    )
    assert requested_urls == [url_idx_25, url_zip_25]
    assert summary2["submission_years"] == [2024, 2025]
    assert summary2["years"]["2024"]["mode"] == "carried_forward"
    assert summary2["years"]["2025"]["mode"] == "built"
    assert summary2["rows"]["irs990_filings"] == 2

    # Verify MCP DuckDB SQL reads both split partitions cleanly through a published download selection
    serve_dir = _mount_split_generation_for_mcp(tmp_path / "serve2", out2 / "generation", _ev2)
    monkeypatch.setattr(mcp_server, "DATA_DIR", serve_dir)
    with mcp_server._build_connection() as con:
        years = con.execute("SELECT submission_year, return_version FROM irs990_filings ORDER BY submission_year").fetchall()
        assert years == [(2024, "2023v6.0"), (2025, "2025v4.0")]


def _mount_split_generation_for_mcp(dest_dir: Path, generation_dir: Path, evidence_dir: Path) -> Path:
    """Publish a split generation to a private DiskStore and materialize a verified local download.json batch."""
    from spicy_regs.local_data import selection_record
    from spicy_regs.sources.disk_store import DiskStore

    store = DiskStore(dest_dir / ".store", bucket="local")
    published = publication.publish_generation(
        generation_dir,
        client=store,
        bucket="local",
        prior_index=publication.empty_index(),
        evidence_directories=(evidence_dir,),
    )
    hydrated = publication.hydrate_index(published, client=store, bucket="local")
    batch_dir = dest_dir / "batch"
    batch_dir.mkdir(parents=True)
    selected = {}
    for table_name in transform.SCHEMAS:
        selected[table_name] = selection_record(hydrated, table_name)
        shutil.copytree(generation_dir / table_name, batch_dir / table_name)
    (batch_dir / "download.json").write_text(
        json.dumps({"version": 1, "status": "complete", "publication": hydrated, "selected": selected}) + "\n",
        encoding="utf-8",
    )
    return batch_dir


def originals(tmp_path):
    store = CentralRawArchiveStore(tmp_path / "raw")
    bodies = [_csv_bytes([INDEX]), _zip_bytes({OID + "_public.xml": XML})]
    descriptors = []
    for kind, body in zip(("index", "archive"), bodies):
        digest = "sha256:" + hashlib.sha256(body).hexdigest()
        store.put_blob(digest, len(body), [body])
        descriptors.append(
            {
                "request_url": source.BASE_URL
                + "2023/"
                + ("index_2023.csv" if kind == "index" else "2023_TEOS_XML_01A.zip"),
                "response_sha256": digest,
                "observed_at": "2026-11-13T00:00:00+00:00",
                "byte_size": len(body),
            }
        )
    return {"submission_year": 2023, "index": descriptors[0], "archive": descriptors[1], "object_ids": [OID]}


def test_ordinary_local_generation_and_consumer_lookup(tmp_path, monkeypatch):
    selection = originals(tmp_path)
    out = tmp_path / "build"
    artifact, evidence = pipeline.build(selection, out, archive_root=tmp_path / "raw")
    assert artifact.root["spec"]["family"] == "irs-form990"
    assert "etlReceipts" not in artifact.root["spec"]
    assert all(
        table["partitionColumns"] == ["submission_year"] for table in artifact.root["spec"]["tables"].values()
    )
    assert evidence.joinpath("artifact.json").exists()
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    serve_dir = _mount_split_generation_for_mcp(tmp_path / "serve-local", out / "generation", evidence)
    monkeypatch.setattr(mcp_server, "DATA_DIR", serve_dir)
    with mcp_server._build_connection() as con:
        rows = con.execute(
            "SELECT f.ein,f.filing_id,f.submission_year,f.revenue_usd,g.recipient_ein,g.cash_usd "
            "FROM irs990_filings f JOIN irs990_grants g USING(filing_id,ein,submission_year) "
            "WHERE f.ein=? ORDER BY g.entry_ordinal",
            ["012345678"],
        ).fetchall()
        assert rows == [
            ("012345678", OID, 2023, Decimal(100), "001234567", Decimal("9007199254740993")),
            ("012345678", OID, 2023, Decimal(100), None, Decimal(5)),
        ]
        assert con.execute("SELECT * FROM irs990_filings WHERE ein=?", ["999999999"]).fetchall() == []
    assert set(transform.SCHEMAS) <= data_dictionary.MCP_QUERYABLE


def test_changed_selected_original_refuses_before_generation(tmp_path):
    selection = originals(tmp_path)
    selection["index"]["response_sha256"] = "sha256:" + "b" * 64
    with pytest.raises(FileNotFoundError):
        pipeline.build(selection, tmp_path / "build", archive_root=tmp_path / "raw")
    assert not (tmp_path / "build/generation").exists()


def test_credential_refusal_is_retained_and_aborts_remaining_acquisitions(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    requests = []

    def deny(request):
        requests.append(str(request.url))
        return httpx.Response(403, content=b"Forbidden")

    selected = [
        {"url": source.BASE_URL + "2023/index_2023.csv", "expected_size": 50, "etag": '"pin"'},
        {"url": source.BASE_URL + "2023/2023_TEOS_XML_01A.zip", "expected_size": 100, "etag": '"pin"'},
    ]
    with pytest.raises(CredentialRefusedError):
        pipeline.acquire(selected, tmp_path / "capture", transport=httpx.MockTransport(deny))
    assert requests == [selected[0]["url"]]
    roots = list((tmp_path / "capture/source-evidence").glob("*/artifact/artifact.json"))
    assert len(roots) == 1
    assert '"failed"' in roots[0].read_text()


def _irs_workflow():
    path = Path(__file__).parents[1] / ".github/workflows/refresh-irs-form990.yml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _irs_workflow_step(step_id):
    return next(step for step in _irs_workflow()["jobs"]["run"]["steps"] if step.get("id") == step_id)


def test_refresh_irs_form990_workflow_structure_and_safety(tmp_path):
    workflow = _irs_workflow()
    on_block = workflow.get("on", workflow.get(True))
    inputs = on_block["workflow_dispatch"]["inputs"]
    assert inputs["years"]["default"] == "2026"
    assert inputs["max_zips"]["default"] == "0"
    assert inputs["expect_prior"]["default"] == ""
    assert inputs["skip_upload"]["default"] is True

    steps = workflow["jobs"]["run"]["steps"]
    names = [step.get("name") for step in steps]
    free_step = next(step for step in steps if step.get("name") == "Free preinstalled toolchains on Linux runners")
    validate_step = next(step for step in steps if step.get("name") == "Validate inputs")
    live_step = next(step for step in steps if step.get("name") == "Read live publication index and mirror prior partitions")
    discover_step = next(step for step in steps if step.get("name") == "Discover official IRS TEOS index and archive URLs")
    build_step = next(step for step in steps if step.get("name") == "Stream build and validate candidate generation")
    publish_step = next(step for step in steps if step.get("name") == "Publish candidate generation")

    assert free_step["if"] == "runner.os == 'Linux'"
    assert "/usr/share/dotnet" in free_step["run"] and "/usr/local/lib/android" in free_step["run"]
    assert "secrets." not in json.dumps(free_step) and "R2_" not in json.dumps(free_step)
    assert names.index(free_step["name"]) < names.index(discover_step["name"]) < names.index(build_step["name"]) < names.index(publish_step["name"])
    assert names.index(live_step["name"]) < names.index(discover_step["name"])

    # Finding 1: Validate inputs MUST reject max_zips > 0 when skip_upload == false
    assert validate_step["env"]["SKIP_UPLOAD"] == "${{ inputs.skip_upload }}"
    py_block = validate_step["run"].split("<<'PY'\n", 1)[1].split("\nPY", 1)[0]
    py_script = "\n".join(line[10:] if line.startswith(" " * 10) else line for line in py_block.splitlines())
    gh_out = tmp_path / "github_output.txt"
    gh_out.write_text("", encoding="utf-8")
    base_env = {
        **os.environ,
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_OUTPUT": str(gh_out),
        "IRS990_YEARS": "2026",
        "IRS990_EXPECT_PRIOR": "",
    }
    rejected = subprocess.run(
        [sys.executable, "-c", py_script],
        env={**base_env, "IRS990_MAX_ZIPS": "1", "SKIP_UPLOAD": "false"},
        text=True,
        capture_output=True,
    )
    assert rejected.returncode != 0
    assert "Refusing live publish" in rejected.stderr
    allowed = subprocess.run(
        [sys.executable, "-c", py_script],
        env={**base_env, "IRS990_YEARS": "2019,2020", "IRS990_MAX_ZIPS": "1", "SKIP_UPLOAD": "true"},
        text=True,
        capture_output=True,
    )
    assert allowed.returncode == 0, allowed.stderr
    assert "years_csv=2019,2020" in gh_out.read_text()

    # Finding 2: CARRY_GEN comes from mirror-output.jsonl, summary verifies blob_member + sha256 + JSON and fails closed
    live_run = live_step["run"]
    assert 'item.get("family") == "irs-form990"' in live_run
    assert live_step["env"]["EXPECT_PRIOR"] == "${{ inputs.expect_prior }}"
    assert r'blobs/sha256/[0-9a-f]{64}' in live_run
    assert "hashlib.sha256(sresp.content).hexdigest()" in live_run
    assert "except Exception:" not in live_run

    # Finding 3: live-mirror is removed after sync-build and before publish-local-generation --dry-run,
    # while tiny prior externalized manifests are preserved for --prior-root.
    build_run = build_step["run"]
    assert 'rm -rf "$WORK_DIR/live-mirror"' in build_run
    assert 'prior-manifests' in build_run
    assert '--prior-root "$WORK_DIR/prior-manifests"' in build_run
    assert (
        build_run.index("sync-build")
        < build_run.index("prior-manifests")
        < build_run.index('rm -rf "$WORK_DIR/live-mirror"')
        < build_run.index("publish-local-generation")
    )
    assert '[ "$SKIP_UPLOAD" = "true" ] && [ "$MAX_ZIPS" = "0" ]' in build_run
    assert '--live-index "$WORK_DIR/live-publication.v2.json"' in build_run
    assert build_step["env"]["PRIOR_DIGEST"] == "${{ steps.live.outputs.prior_digest }}"

    assert publish_step["if"] == "inputs.skip_upload == false"
    assert "unset SPICYGOV_RAW_ROOT R2_ALLOW_SHRINK R2_MIN_SIZE_RATIO" in publish_step["run"]
    assert "live-before-publish.v2.json" in publish_step["run"]
    assert "publish-local-generation" in publish_step["run"]
    assert "--carry-forward-generation" in build_run
    assert "sync-build" in build_run
    assert (
        'uv run --frozen python -m spicy_regs.pipelines.irs990_candidate_validation'
        in build_run
    )
    assert '--build-result "$WORK_DIR/build-result.json" --generation "$WORK_DIR/build/generation"' in build_run
    audit = next(step for step in steps if step.get("uses", "").startswith("actions/upload-artifact@"))
    assert "output/irs990-reviewed-2020-reposts.jsonl" in audit["with"]["path"].splitlines()
    assert "output/candidate-validation.json" in audit["with"]["path"].splitlines()


@pytest.mark.parametrize(
    ("scenario", "error"),
    [
        ("full_digest", None),
        ("hex_prefix", None),
        ("blank_with_prior", None),
        ("mismatch", "does not match expect_prior"),
        ("absent", "No prior irs-form990 generation"),
        ("blank_without_prior", None),
        ("unrelated_family_update", None),
        ("pointer_race", "selection differs from the index captured for the dry run"),
        ("corrupt_snapshot", "snapshot differs from its pinned hash"),
        ("wrong_prefix", "prefix differs from the publication snapshot"),
        ("corrupt_root", "Pinned root differs from its captured pin"),
    ],
)
def test_irs_workflow_guards_mirrored_prior_before_discovery(tmp_path, scenario, error):
    family = "irs-form990"
    implementation = "urn:fixture:implementation:" + _sha(b"fixture")
    root = build_artifact_root(
        kind="spicy-regs-rollup-generation",
        spec={"family": family},
        producer=Producer("fixture", implementation, "urn:fixture:verifier", "1", implementation),
    )
    digest = root["artifactDigest"]
    prefix = f"generations/{family}/{digest.removeprefix('sha256:')}"
    present = scenario not in {"absent", "blank_without_prior"}
    index = publication.empty_index()
    mirror = tmp_path / "live-mirror"
    report = tmp_path / "fixture-report.jsonl"
    if present:
        entry = {
            "prefix": prefix,
            "artifactDigest": digest,
            "logicalId": root["logicalId"],
            "tables": {"irs990_filings.parquet": {
                "sha256": _sha(b"table"), "rows": 1, "byteSize": 1, "columns": [["filing_id", "VARCHAR"]],
            }},
        }
        index["families"][family] = entry
        mirrored_index = index
        if scenario == "pointer_race":
            mirrored_index = {**index, "families": {family: {**entry, "publishedAt": "2026-01-01T00:00:00Z"}}}
        elif scenario == "unrelated_family_update":
            other = {
                **entry,
                "prefix": prefix.replace(family, "other-family"),
                "tables": {"other_records.parquet": entry["tables"]["irs990_filings.parquet"]},
            }
            mirrored_index = {**index, "families": {family: entry, "other-family": other}}
        snapshot = publication.mirror_index(mirror, canonical_json_bytes(mirrored_index))
        if scenario == "corrupt_snapshot":
            snapshot.write_bytes(canonical_json_bytes(publication.empty_index()))
        generation = mirror / prefix
        generation.mkdir(parents=True)
        if scenario == "corrupt_root":
            root["spec"]["family"] = "wrong-family"
        (generation / "artifact.json").write_bytes(canonical_json_bytes(root))
        report.write_text(
            json.dumps({"family": family, "prefix": "wrong-prefix" if scenario == "wrong_prefix" else prefix})
            + "\n" + json.dumps({"snapshot": snapshot.relative_to(mirror).as_posix()}) + "\n"
        )
    live_index = tmp_path / "fixture-index.json"
    live_index.write_bytes(canonical_json_bytes(index))
    expected = {
        "hex_prefix": digest.removeprefix("sha256:")[:8],
        "mismatch": "sha256:" + ("0" if digest[7] != "0" else "1") * 8,
        "blank_with_prior": "",
        "blank_without_prior": "",
    }.get(scenario, digest)
    output = tmp_path / "github-output"
    stubs = """
curl() { cp "$FIXTURE_INDEX" "$WORK_DIR/live-publication.v2.json"; }
uv() {
    shift 2
    case "$1" in
        python) shift; "$TEST_PYTHON" "$@" ;;
        spicy-regs) cat "$FIXTURE_MIRROR_REPORT" ;;
        *) return 1 ;;
    esac
}
"""
    run = subprocess.run(
        ["bash", "-c", stubs + _irs_workflow_step("live")["run"]],
        cwd=tmp_path,
        env={
            **os.environ, "WORK_DIR": str(tmp_path), "RUNNER_TEMP": str(tmp_path),
            "R2_PUBLIC_URL": "https://fixture.invalid", "WORKFLOW_USER_AGENT": "fixture",
            "EXPECT_PRIOR": expected, "GITHUB_OUTPUT": str(output), "TEST_PYTHON": sys.executable,
            "FIXTURE_INDEX": str(live_index), "FIXTURE_MIRROR_REPORT": str(report),
        },
        text=True,
        capture_output=True,
    )
    if error:
        assert run.returncode != 0 and error in run.stderr
        assert not output.exists()
    else:
        assert run.returncode == 0, run.stderr
        outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
        assert outputs == {
            "read_index": str(snapshot) if present else "",
            "carry_gen": str(generation) if present else "",
            "carry_summary": "",
            "prior_digest": digest if present else "",
        }


def _year_fixture(
    year: int, *, oid_suffix: str = "0001", return_version: str = "2023v6.0", extra_zips: int = 1,
    with_grants: bool = True,
):
    tax_yr = str(year - 1)
    idx_rows = []
    archives: dict[str, bytes] = {}
    for z_idx in range(1, extra_zips + 1):
        oid = f"{year}000{z_idx}934930{oid_suffix}"
        idx_rows.append({
            **INDEX,
            "OBJECT_ID": oid,
            "TAX_PERIOD": f"{tax_yr}12",
            "SUB_DATE": str(year),
            "RETURN_TYPE": "990",
        })
        xml = _make_xml(
            return_version=return_version,
            tax_yr=tax_yr,
            period_begin=f"{tax_yr}-01-01",
            period_end=f"{tax_yr}-12-31",
            schedule_i=_DEFAULT_SCHEDULE_I if with_grants else None,
        )
        zip_name = f"{year}_TEOS_XML_{z_idx:02d}A.zip"
        archives[source.BASE_URL + f"{year}/{zip_name}"] = _zip_bytes({
            f"{year}_TEOS_XML_{z_idx:02d}A/{oid}_public.xml": xml,
        })
    idx_url = source.BASE_URL + f"{year}/index_{year}.csv"
    return idx_url, _csv_bytes(idx_rows), archives


def test_carry_forward_unlisted_preserves_metadata_and_fails_closed_without_summary(tmp_path, monkeypatch):
    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    idx_24_url, idx_24, zips_24 = _year_fixture(2024, return_version="2023v6.0")
    idx_25_url, idx_25, zips_25 = _year_fixture(2025, return_version="2025v4.0")
    zip_24_url, zip_24 = next(iter(zips_24.items()))
    zip_25_url, zip_25 = next(iter(zips_25.items()))
    payloads = {
        idx_24_url: (idx_24, '"idx24"'),
        zip_24_url: (zip_24, '"zip24"'),
        idx_25_url: (idx_25, '"idx25"'),
        zip_25_url: (zip_25, '"zip25"'),
    }
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        body, etag = payloads[str(request.url)]
        return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})

    m24 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_24_url, "content_length": len(idx_24), "etag": '"idx24"'},
                "archives": [{"url": zip_24_url, "content_length": len(zip_24), "etag": '"zip24"'}],
            }
        },
    }
    out1 = tmp_path / "run1"
    pipeline.sync_build(m24, out1, archive_root=shared_raw, min_interval=0, transport=httpx.MockTransport(handler))

    # Request ONLY 2025 with carry_forward_unlisted=True -> 2024 carried forward with full fingerprints preserved!
    m25 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2025": {
                "submission_year": 2025,
                "index": {"url": idx_25_url, "content_length": len(idx_25), "etag": '"idx25"'},
                "archives": [{"url": zip_25_url, "content_length": len(zip_25), "etag": '"zip25"'}],
            }
        },
    }
    requested.clear()
    out2 = tmp_path / "run2"
    _art2, _ev2, summary2 = pipeline.sync_build(
        m25,
        out2,
        archive_root=shared_raw,
        carry_forward_generation=out1 / "generation",
        carry_forward_summary=out1 / "irs990-population-summary.json",
        carry_forward_unlisted=True,
        min_interval=0,
        transport=httpx.MockTransport(handler),
    )
    assert requested == [idx_25_url, zip_25_url]
    assert summary2["submission_years"] == [2024, 2025]
    assert summary2["years"]["2024"]["mode"] == "carried_forward_unlisted"
    assert summary2["years"]["2024"]["source_index"]["url"] == idx_24_url
    assert summary2["years"]["2024"]["source_archives"][0]["url"] == zip_24_url
    assert summary2["years"]["2024"]["return_version_counts"] == {"2023v6.0": 1}

    # Missing carry_forward_summary MUST fail closed rather than erasing 2024 fingerprints!
    with pytest.raises(ValueError, match="Cannot carry forward unlisted closed year 2024"):
        pipeline.sync_build(
            m25,
            tmp_path / "run-no-summary",
            archive_root=shared_raw,
            carry_forward_generation=out1 / "generation",
            carry_forward_summary=None,
            carry_forward_unlisted=True,
            min_interval=0,
            transport=httpx.MockTransport(handler),
        )


def test_carry_forward_schema_mismatch_fails_closed(tmp_path, monkeypatch):
    import pyarrow as pa

    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    idx_24_url, idx_24, zips_24 = _year_fixture(2024)
    idx_25_url, idx_25, zips_25 = _year_fixture(2025)
    zip_24_url, zip_24 = next(iter(zips_24.items()))
    zip_25_url, zip_25 = next(iter(zips_25.items()))
    payloads = {
        idx_24_url: (idx_24, '"idx24"'),
        zip_24_url: (zip_24, '"zip24"'),
        idx_25_url: (idx_25, '"idx25"'),
        zip_25_url: (zip_25, '"zip25"'),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body, etag = payloads[str(request.url)]
        return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})

    m24 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_24_url, "content_length": len(idx_24), "etag": '"idx24"'},
                "archives": [{"url": zip_24_url, "content_length": len(zip_24), "etag": '"zip24"'}],
            }
        },
    }
    out1 = tmp_path / "run1"
    pipeline.sync_build(m24, out1, archive_root=shared_raw, min_interval=0, transport=httpx.MockTransport(handler))

    # Overwrite carried-forward filing partition with a drifted schema
    drifted = out1 / "generation/irs990_filings/submission_year=2024/part-000000.parquet"
    pq.write_table(pa.table({"submission_year": pa.array([2024], type=pa.int32()), "wrong": ["x"]}), drifted)

    m25 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2025": {
                "submission_year": 2025,
                "index": {"url": idx_25_url, "content_length": len(idx_25), "etag": '"idx25"'},
                "archives": [{"url": zip_25_url, "content_length": len(zip_25), "etag": '"zip25"'}],
            }
        },
    }
    with pytest.raises(ValueError, match="failed schema verification"):
        pipeline.sync_build(
            m25,
            tmp_path / "run-drifted",
            archive_root=shared_raw,
            carry_forward_generation=out1 / "generation",
            carry_forward_summary=out1 / "irs990-population-summary.json",
            carry_forward_unlisted=True,
            min_interval=0,
            transport=httpx.MockTransport(handler),
        )


@pytest.mark.usefixtures("dry_run_headroom")
def test_all_years_carried_forward_with_read_index_and_dry_run_copies_all_members(tmp_path, monkeypatch):
    from spicy_regs.sources.disk_store import DiskStore

    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    idx_24_url, idx_24, zips_24 = _year_fixture(2024)
    zip_24_url, zip_24 = next(iter(zips_24.items()))
    payloads = {idx_24_url: (idx_24, '"idx24"'), zip_24_url: (zip_24, '"zip24"')}
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        body, etag = payloads[str(request.url)]
        return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})

    m24 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_24_url, "content_length": len(idx_24), "etag": '"idx24"'},
                "archives": [{"url": zip_24_url, "content_length": len(zip_24), "etag": '"zip24"'}],
            }
        },
    }
    out1 = tmp_path / "run1"
    _art1, ev1, _sum1 = pipeline.sync_build(
        m24, out1, archive_root=shared_raw, min_interval=0, transport=httpx.MockTransport(handler)
    )

    # Publish Run 1 to a DiskStore and build a local mirror layout with read_index
    store = DiskStore(tmp_path / "live-store", bucket="live")
    published = publication.publish_generation(
        out1 / "generation",
        client=store,
        bucket="live",
        prior_index=publication.empty_index(),
        evidence_directories=(ev1,),
    )
    live_bytes = store.objects[publication.INDEX_V2_KEY].read_bytes()
    mirror_root = tmp_path / "mirror"
    read_index = mirror_root / "publication.v2" / "live.json"
    read_index.parent.mkdir(parents=True)
    read_index.write_bytes(live_bytes)
    prior_prefix = published["families"]["irs-form990"]["prefix"]
    mirrored_gen = mirror_root / prior_prefix
    shutil.copytree(out1 / "generation", mirrored_gen)

    # Run 2 carries forward ALL years (zero HTTP, used_inputs == []) while binding read_index
    calls.clear()
    out2 = tmp_path / "run2"
    _art2, ev2, summary2 = pipeline.sync_build(
        m24,
        out2,
        archive_root=shared_raw,
        read_index=read_index,
        carry_forward_generation=mirrored_gen,
        carry_forward_summary=out1 / "irs990-population-summary.json",
        min_interval=0,
        transport=httpx.MockTransport(handler),
    )
    assert calls == []
    assert summary2["years"]["2024"]["mode"] == "carried_forward"

    local_publication.main([
        "--generation", str(out2 / "generation"),
        "--family", "irs-form990",
        "--evidence", str(ev2),
        "--output", str(tmp_path / "dry-cf"),
        "--dry-run",
        "--live-index", str(read_index),
    ])
    receipt = json.loads((tmp_path / "dry-cf/dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["store_members_copied"] == 3


@pytest.mark.usefixtures("dry_run_headroom")
def test_offline_local_reuse_by_sha256_and_by_etag_and_missing_asset_refusal(tmp_path, monkeypatch):
    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    idx_url, idx_bytes, zips = _year_fixture(2024)
    zip_url, zip_bytes = next(iter(zips.items()))
    idx_sha = "sha256:" + hashlib.sha256(idx_bytes).hexdigest()
    zip_sha = "sha256:" + hashlib.sha256(zip_bytes).hexdigest()

    # Seed CentralRawArchiveStore with both blobs + an ETag-bearing acquisition receipt (via online run for index + retain for zip)
    def seed_handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == idx_url:
            return httpx.Response(200, content=idx_bytes, headers={"etag": '"idx24"', "content-length": str(len(idx_bytes))})
        return httpx.Response(200, content=zip_bytes, headers={"etag": '"zip24"', "content-length": str(len(zip_bytes))})

    seed_manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_url, "content_length": len(idx_bytes), "etag": '"idx24"'},
                "archives": [{"url": zip_url, "content_length": len(zip_bytes), "etag": '"zip24"'}],
            }
        },
    }
    pipeline.sync_build(seed_manifest, tmp_path / "seed", archive_root=shared_raw, min_interval=0, transport=httpx.MockTransport(seed_handler))
    # Also store zip_bytes in CentralRawArchiveStore with a receipt matching (url, etag, byte_size)
    store = CentralRawArchiveStore(shared_raw)
    store.put_blob(zip_sha, len(zip_bytes), [zip_bytes])
    zip_hex = zip_sha.removeprefix("sha256:")
    receipt_path = shared_raw / "acquisitions/sha256" / zip_hex[:2] / zip_hex
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    receipt_path.write_text(
        json.dumps({
            "format": "spicygov-acquisition-1",
            "receipt": {
                "event": "capture",
                "status_code": 200,
                "response_complete": True,
                "requested_url": zip_url,
                "byte_size": len(zip_bytes),
                "sha256": zip_sha,
                "response_headers": [["etag", '"zip24"']],
                "observed_at": "2026-11-28T00:00:00+00:00",
            },
        }),
        encoding="utf-8",
    )

    # 1. Offline reuse via explicit sha256 manifest -> local ZIP reused under hash_only (NOT in _cited_originals!)
    pinned_manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_url, "sha256": idx_sha, "byte_size": len(idx_bytes), "observed_at": "2026-11-28T00:00:00+00:00"},
                "archives": [{"url": zip_url, "sha256": zip_sha, "byte_size": len(zip_bytes), "observed_at": "2026-11-28T00:00:00+00:00"}],
            }
        },
    }
    out_sha = tmp_path / "offline-sha"
    _art_s, ev_s, sum_s = pipeline.sync_build(pinned_manifest, out_sha, archive_root=shared_raw, offline=True)
    assert sum_s["years"]["2024"]["source_archives"][0]["evidence_mode"] == "hash_only_local_reuse"
    assert local_publication._cited_originals(ev_s) == {idx_sha}
    assert zip_sha not in local_publication._cited_originals(ev_s)

    # Verify dry-run against shared raw succeeds and does NOT upload the ZIP blob
    live_path = tmp_path / "live-empty.json"
    live_path.write_text(json.dumps(publication.empty_index()))
    local_publication.main([
        "--generation", str(out_sha / "generation"),
        "--family", "irs-form990",
        "--evidence", str(ev_s),
        "--output", str(tmp_path / "dry-offline"),
        "--dry-run",
        "--live-index", str(live_path),
    ])
    assert json.loads((tmp_path / "dry-offline/dry-run.json").read_text())["status"] == "dry_run_accepted"

    # 2. Offline reuse via discover()-style manifest (NO sha256, ONLY url + etag + content_length!)
    out_etag = tmp_path / "offline-etag"
    _art_e, _ev_e, sum_e = pipeline.sync_build(seed_manifest, out_etag, archive_root=shared_raw, offline=True)
    assert sum_e["rows"]["irs990_filings"] == 1
    assert sum_e["years"]["2024"]["source_archives"][0]["evidence_mode"] == "hash_only_local_reuse"

    # 3. Missing local asset in offline=True mode fails closed with FileNotFoundError
    missing_idx_manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_url, "content_length": len(idx_bytes), "etag": '"different-etag"'},
                "archives": [{"url": zip_url, "content_length": len(zip_bytes), "etag": '"zip24"'}],
            }
        },
    }
    with pytest.raises(FileNotFoundError, match="missing retained annual index"):
        pipeline.sync_build(missing_idx_manifest, tmp_path / "offline-miss-idx", archive_root=shared_raw, offline=True)

    missing_zip_manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_url, "content_length": len(idx_bytes), "etag": '"idx24"'},
                "archives": [{"url": zip_url, "content_length": len(zip_bytes), "etag": '"different-zip-etag"'}],
            }
        },
    }
    with pytest.raises(FileNotFoundError, match="missing retained archive"):
        pipeline.sync_build(missing_zip_manifest, tmp_path / "offline-miss-zip", archive_root=shared_raw, offline=True)


@pytest.mark.usefixtures("dry_run_headroom")
def test_max_zips_truncates_and_seals_local_partial_refused_by_publish(tmp_path, monkeypatch):
    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    idx_url, idx_bytes, zips = _year_fixture(2024, extra_zips=2)
    zip_items = sorted(zips.items())
    payloads = {idx_url: (idx_bytes, '"idx"'), zip_items[0][0]: (zip_items[0][1], '"z1"'), zip_items[1][0]: (zip_items[1][1], '"z2"')}
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        body, etag = payloads[str(request.url)]
        return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})

    manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_url, "content_length": len(idx_bytes), "etag": '"idx"'},
                "archives": [
                    {"url": zip_items[0][0], "content_length": len(zip_items[0][1]), "etag": '"z1"'},
                    {"url": zip_items[1][0], "content_length": len(zip_items[1][1]), "etag": '"z2"'},
                ],
            }
        },
    }
    out = tmp_path / "partial"
    art, ev, summary = pipeline.sync_build(
        manifest, out, archive_root=shared_raw, max_zips=1, min_interval=0, transport=httpx.MockTransport(handler)
    )
    assert requested == [idx_url, zip_items[0][0]]
    assert summary["max_zips"] == 1 and summary["truncated"] is True
    assert summary["rows"]["irs990_filings"] == 1
    assert art.root["spec"]["publicationStatus"] == "local-partial"

    live_path = tmp_path / "live.json"
    live_path.write_text(json.dumps(publication.empty_index()))
    with pytest.raises(publication.PublicationError, match="local partial candidate cannot be published"):
        local_publication.main([
            "--generation", str(out / "generation"),
            "--family", "irs-form990",
            "--evidence", str(ev),
            "--output", str(tmp_path / "dry-partial"),
            "--dry-run",
            "--live-index", str(live_path),
        ])


@pytest.mark.parametrize(
    ("defect", "expected_exc", "match"),
    [
        ("index_403", CredentialRefusedError, "HTTP 403"),
        ("zip_403", CredentialRefusedError, "HTTP 403"),
        ("index_etag", source.IRS990Error, "ETag changed"),
        ("zip_etag", source.IRS990Error, "ETag changed"),
        ("index_size", source.IRS990Error, "size differs"),
        ("zip_size", source.IRS990Error, "size differs"),
    ],
)
def test_sync_build_download_refuses_403_etag_and_size_mismatches(tmp_path, defect, expected_exc, match):
    idx_url, idx_bytes, zips = _year_fixture(2024)
    zip_url, zip_bytes = next(iter(zips.items()))
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        calls.append(url)
        if url == idx_url:
            if defect == "index_403":
                return httpx.Response(403, content=b"Denied")
            etag = '"wrong-idx"' if defect == "index_etag" else '"idx"'
            body = idx_bytes + b"\n" if defect == "index_size" else idx_bytes
            return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})
        if defect == "zip_403":
            return httpx.Response(403, content=b"Denied")
        etag = '"wrong-zip"' if defect == "zip_etag" else '"zip"'
        body = zip_bytes + b"x" if defect == "zip_size" else zip_bytes
        return httpx.Response(200, content=body, headers={"etag": etag, "content-length": str(len(body))})

    manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": idx_url, "content_length": len(idx_bytes), "etag": '"idx"'},
                "archives": [{"url": zip_url, "content_length": len(zip_bytes), "etag": '"zip"'}],
            }
        },
    }
    out = tmp_path / f"fail-{defect}"
    with pytest.raises(expected_exc, match=match):
        pipeline.sync_build(manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=httpx.MockTransport(handler))
    if defect == "index_403":
        assert calls == [idx_url]
    assert not list(out.glob(".zip-spool-*"))
    assert not (out / "generation").exists()


def test_fatal_anomalies_quarantine_row_ceiling_and_zero_row_child_tables(tmp_path):
    # 1. Fatal archive anomalies raise immediately even with max_quarantined_rows=500
    for reason in ("unsafe_member_path", "encrypted_member"):
        anomaly = source.IRS990Anomaly(
            member_name="../evil.xml",
            object_id=None,
            reason=reason,
            detail="unsafe",
            archive_sha256="sha256:" + "a" * 64,
        )
        with pytest.raises(ValueError, match=f"Fatal IRS Form 990 archive anomaly \\({reason}\\)"):
            transform.build_irs_form990_year(2023, [record(), anomaly], tmp_path / f"fatal-{reason}")
        assert not list((tmp_path / f"fatal-{reason}").rglob("*.parquet"))

    # 2. max_quarantined_rows ceiling aborts immediately on overflow
    bad_anomalies = [
        source.IRS990Anomaly(
            member_name=f"bad_{i}.xml",
            object_id=f"20230001934930{i:04d}",
            reason="parse_error",
            detail="malformed",
            archive_sha256="sha256:" + "a" * 64,
        )
        for i in range(3)
    ]
    with pytest.raises(ValueError, match="max_quarantined_rows=2"):
        transform.build_irs_form990_year(
            2023,
            [record(), *bad_anomalies],
            tmp_path / "row-cap",
            max_quarantined_rows=2,
            max_quarantined_ratio=1.0,
        )

    # 3. Filing with 0 Part VII officers and 0 Schedule I grants produces valid 0-row schema-exact child partitions
    bare_xml = _make_xml(part_vii="", schedule_i=None, doc_cnt="1")
    out_zero = tmp_path / "zero-children"
    summary = transform.build_irs_form990_year(2023, [record(bare_xml)], out_zero)
    assert summary["rows"] == {"irs990_filings": 1, "irs990_officers": 0, "irs990_grants": 0}
    for name, expected_schema in transform.SCHEMAS.items():
        part = out_zero / name / "submission_year=2023/part-000000.parquet"
        assert part.is_file()
        assert pq.read_schema(part).equals(expected_schema)
        assert pq.read_metadata(part).num_rows == summary["rows"][name]


def test_discover_head_omitted_content_length_and_fail_closed_validation():
    url_idx = source.BASE_URL + "2021/index_2021.csv"
    url_zip = source.BASE_URL + "2021/2021_TEOS_XML_01A.zip"
    html = f'<html><body><a href="{url_idx}">idx</a><a href="{url_zip}">zip</a></body></html>'.encode()

    # 1. Akamai/Apache HEAD omits Content-Length while providing ETag -> accepted with content_length=None
    def omitted_cl_handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=html)
        if str(request.url) == url_idx:
            return httpx.Response(
                200,
                headers={"etag": '"idx2021-akamai"', "last-modified": "Wed, 12 Jul 2023 04:01:25 GMT"},
            )
        return httpx.Response(
            200,
            headers={"etag": '"zip2021-akamai"', "last-modified": "Wed, 12 Jul 2023 04:01:25 GMT"},
        )

    manifest = pipeline.discover([2021], transport=httpx.MockTransport(omitted_cl_handler), min_interval=0)
    idx_entry = manifest["years"]["2021"]["index"]
    zip_entry = manifest["years"]["2021"]["archives"][0]
    assert idx_entry["content_length"] is None and idx_entry["etag"] == '"idx2021-akamai"'
    assert zip_entry["content_length"] is None and zip_entry["etag"] == '"zip2021-akamai"'

    # 2. Malformed, non-ASCII, comma-separated, or duplicate Content-Length refuses even when ETag is present
    for bad_cl in (b"not-a-number", b"", b"-123", b"12.34", b"123, 123", b"\xb2"):
        def malformed_handler(request: httpx.Request, cl: bytes = bad_cl) -> httpx.Response:
            if str(request.url) == source.DOWNLOADS_PAGE_URL:
                return httpx.Response(200, content=html)
            return httpx.Response(200, headers=[(b"content-length", cl), (b"etag", b'"idx2021"')])

        with pytest.raises(source.IRS990Error, match="malformed Content-Length"):
            pipeline.discover([2021], transport=httpx.MockTransport(malformed_handler), min_interval=0)

    def dup_cl_handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=html)
        return httpx.Response(
            200,
            headers=[("content-length", "100"), ("content-length", "100"), ("etag", '"idx2021"')],
        )

    with pytest.raises(source.IRS990Error, match="multiple Content-Length"):
        pipeline.discover([2021], transport=httpx.MockTransport(dup_cl_handler), min_interval=0)

    # HTTP 401 aborts immediately with CredentialRefusedError
    def auth_401_handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=html)
        return httpx.Response(401, content=b"Unauthorized")

    with pytest.raises(CredentialRefusedError):
        pipeline.discover([2021], transport=httpx.MockTransport(auth_401_handler), min_interval=0)

    # 3. Zero or oversized Content-Length refuses for both index and archive
    for target_url, bad_size in (
        (url_idx, "0"),
        (url_idx, str(source.MAX_INDEX_BYTES + 1)),
        (url_zip, str(source.MAX_ARCHIVE_BYTES + 1)),
    ):
        def bound_handler(request: httpx.Request, target=target_url, size=bad_size) -> httpx.Response:
            if str(request.url) == source.DOWNLOADS_PAGE_URL:
                return httpx.Response(200, content=html)
            if str(request.url) == target:
                return httpx.Response(200, headers={"content-length": size, "etag": '"pin"'})
            return httpx.Response(200, headers={"content-length": "1024", "etag": '"ok"'})

        with pytest.raises(source.IRS990Error, match="outside allowed .* bound"):
            pipeline.discover([2021], transport=httpx.MockTransport(bound_handler), min_interval=0)

    # 4. Missing BOTH Content-Length and ETag (or whitespace-only ETag) refuses
    for bad_headers in ({}, {"etag": ""}, {"etag": "   "}):
        def missing_both_handler(request: httpx.Request, hdrs=bad_headers) -> httpx.Response:
            if str(request.url) == source.DOWNLOADS_PAGE_URL:
                return httpx.Response(200, content=html)
            return httpx.Response(200, headers=hdrs)

        with pytest.raises(source.IRS990Error, match="omitted both Content-Length and ETag"):
            pipeline.discover([2021], transport=httpx.MockTransport(missing_both_handler), min_interval=0)


class _ChunkedByteStream(httpx.SyncByteStream):
    """Streaming HTTPX body without a Content-Length header."""

    def __init__(self, payload: bytes, *, chunk_size: int = 16) -> None:
        self._payload = payload
        self._chunk_size = chunk_size

    def __iter__(self):
        for offset in range(0, len(self._payload), self._chunk_size):
            yield self._payload[offset : offset + self._chunk_size]


def test_sync_build_omitted_content_length_bounds_and_local_reuse(tmp_path, monkeypatch):
    from spicy_regs.source_evidence import SourceEvidenceError

    shared_raw = tmp_path / "shared-raw"
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr("spicy_docs.storage.raw_archive.default_raw_archive_root", lambda: shared_raw)

    idx_url, idx_bytes, zips = _year_fixture(2021, return_version="2019v5.1")
    zip_url, zip_bytes = next(iter(zips.items()))
    html = f'<html><body><a href="{idx_url}">idx</a><a href="{zip_url}">zip</a></body></html>'.encode()

    def akamai_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=html)
        if request.method == "HEAD":
            etag = '"idx2021"' if url == idx_url else '"zip2021"'
            return httpx.Response(200, headers={"etag": etag, "last-modified": "Wed, 12 Jul 2023 04:01:25 GMT"})
        if url == idx_url:
            return httpx.Response(200, headers={"etag": '"idx2021"'}, stream=_ChunkedByteStream(idx_bytes))
        return httpx.Response(200, headers={"etag": '"zip2021"'}, stream=_ChunkedByteStream(zip_bytes))

    manifest = pipeline.discover([2021], transport=httpx.MockTransport(akamai_handler), min_interval=0)
    assert manifest["years"]["2021"]["index"]["content_length"] is None
    assert manifest["years"]["2021"]["archives"][0]["content_length"] is None

    # 1. sync_build downloads chunked bodies without Content-Length and records exact verified byte_size
    out1 = tmp_path / "run1"
    _art1, ev1, sum1 = pipeline.sync_build(
        manifest, out1, archive_root=shared_raw, min_interval=0, transport=httpx.MockTransport(akamai_handler)
    )
    assert sum1["rows"]["irs990_filings"] == 1
    assert sum1["years"]["2021"]["return_version_counts"] == {"2019v5.1": 1}
    assert sum1["years"]["2021"]["source_index"]["byte_size"] == len(idx_bytes)
    assert sum1["years"]["2021"]["source_index"]["content_length"] == len(idx_bytes)
    assert sum1["years"]["2021"]["source_archives"][0]["byte_size"] == len(zip_bytes)
    assert sum1["years"]["2021"]["source_archives"][0]["content_length"] == len(zip_bytes)
    chk = json.loads((out1 / "checkpoints/2021.json").read_text(encoding="utf-8"))
    assert chk["index"]["byte_size"] == len(idx_bytes)
    assert chk["completed_zips"][0]["byte_size"] == len(zip_bytes)
    assert not list(out1.glob(".zip-spool-*"))

    # 2. CentralRawArchiveStore offline reuse works cleanly when manifest has content_length=None + matching ETag
    store = CentralRawArchiveStore(shared_raw)
    zip_sha = "sha256:" + hashlib.sha256(zip_bytes).hexdigest()
    store.put_blob(zip_sha, len(zip_bytes), [zip_bytes])
    zip_hex = zip_sha.removeprefix("sha256:")
    receipt_path = shared_raw / "acquisitions/sha256" / zip_hex[:2] / zip_hex
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    receipt_path.write_text(
        json.dumps({
            "format": "spicygov-acquisition-1",
            "receipt": {
                "event": "capture",
                "status_code": 200,
                "response_complete": True,
                "requested_url": zip_url,
                "byte_size": len(zip_bytes),
                "sha256": zip_sha,
                "response_headers": [["etag", '"zip2021"']],
                "observed_at": "2026-11-28T00:00:00+00:00",
            },
        }),
        encoding="utf-8",
    )
    out_offline = tmp_path / "run-offline"
    _art_off, _ev_off, sum_off = pipeline.sync_build(manifest, out_offline, archive_root=shared_raw, offline=True)
    assert sum_off["rows"]["irs990_filings"] == 1
    assert sum_off["years"]["2021"]["source_index"]["byte_size"] == len(idx_bytes)
    assert sum_off["years"]["2021"]["source_archives"][0]["evidence_mode"] == "hash_only_local_reuse"

    # 3. Carry-forward with omitted HEAD Content-Length matches prior summary on (url, etag) with ZERO HTTP calls!
    cf_calls: list[str] = []

    def fail_if_called(request: httpx.Request) -> httpx.Response:
        cf_calls.append(str(request.url))
        raise AssertionError(f"Unexpected HTTP call during carry-forward: {request.url}")

    out_cf = tmp_path / "run-cf"
    _art_cf, _ev_cf, sum_cf = pipeline.sync_build(
        manifest,
        out_cf,
        archive_root=shared_raw,
        carry_forward_generation=out1 / "generation",
        carry_forward_summary=out1 / "irs990-population-summary.json",
        min_interval=0,
        transport=httpx.MockTransport(fail_if_called),
    )
    assert cf_calls == []
    assert sum_cf["years"]["2021"]["mode"] == "carried_forward"

    # 4. Enforce MAX_INDEX_BYTES / MAX_ARCHIVE_BYTES even when manifest content_length is None (both chunked and declared)
    with monkeypatch.context() as mp:
        mp.setattr(source, "MAX_INDEX_BYTES", len(idx_bytes) - 1)
        out_idx_bound = tmp_path / "fail-idx-chunked"
        with pytest.raises(SourceEvidenceError, match="exceeds its retention byte bound"):
            pipeline.sync_build(
                manifest,
                out_idx_bound,
                archive_root=tmp_path / "raw-idx-bound",
                min_interval=0,
                transport=httpx.MockTransport(akamai_handler),
            )
        assert not (out_idx_bound / "generation").exists()

        def declared_cl_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=idx_bytes, headers={"etag": '"idx2021"'})

        with pytest.raises(source.IRS990Error, match="GET Content-Length .* outside allowed bound"):
            pipeline.sync_build(
                manifest,
                tmp_path / "fail-idx-declared",
                archive_root=tmp_path / "raw-idx-declared",
                min_interval=0,
                transport=httpx.MockTransport(declared_cl_handler),
            )

    with monkeypatch.context() as mp:
        mp.setattr(source, "MAX_ARCHIVE_BYTES", len(zip_bytes) - 1)
        out_zip_bound = tmp_path / "fail-zip-chunked"
        with pytest.raises(SourceEvidenceError, match="exceeds its retention byte bound"):
            pipeline.sync_build(
                manifest,
                out_zip_bound,
                archive_root=tmp_path / "raw-zip-bound",
                min_interval=0,
                transport=httpx.MockTransport(akamai_handler),
            )
        assert not list(out_zip_bound.glob(".zip-spool-*"))
        assert not (out_zip_bound / "generation").exists()

    # 5. Ambiguous (url, etag) receipts in CentralRawArchiveStore fail closed when content_length is None
    alt_zip = zip_bytes + b"\x00"
    alt_sha = "sha256:" + hashlib.sha256(alt_zip).hexdigest()
    store.put_blob(alt_sha, len(alt_zip), [alt_zip])
    alt_hex = alt_sha.removeprefix("sha256:")
    alt_receipt = shared_raw / "acquisitions/sha256" / alt_hex[:2] / alt_hex
    alt_receipt.parent.mkdir(parents=True, exist_ok=True)
    alt_receipt.write_text(
        json.dumps({
            "format": "spicygov-acquisition-1",
            "receipt": {
                "event": "capture",
                "status_code": 200,
                "response_complete": True,
                "requested_url": zip_url,
                "byte_size": len(alt_zip),
                "sha256": alt_sha,
                "response_headers": [["etag", '"zip2021"']],
                "observed_at": "2026-11-28T00:00:01+00:00",
            },
        }),
        encoding="utf-8",
    )
    with pytest.raises(FileNotFoundError, match="missing retained archive"):
        pipeline.sync_build(manifest, tmp_path / "fail-ambiguous-reuse", archive_root=shared_raw, offline=True)

    # 6. Empty 0-byte 200 OK body refuses when content_length is None
    def empty_index_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"etag": '"idx2021"'}, stream=_ChunkedByteStream(b""))

    with pytest.raises(source.IRS990Error, match="empty body"):
        pipeline.sync_build(
            manifest,
            tmp_path / "fail-empty",
            archive_root=tmp_path / "raw-empty",
            min_interval=0,
            transport=httpx.MockTransport(empty_index_handler),
        )


def test_year_fingerprint_matches_handles_omitted_content_length_strictly():
    idx_url = source.BASE_URL + "2020/index_2020.csv"
    zip_url = source.BASE_URL + "2020/2020_TEOS_XML_CT1.zip"
    prior_summary = {
        "source_index": {"url": idx_url, "byte_size": 1000, "content_length": 1000, "etag": '"idx-etag"'},
        "source_archives": [{"url": zip_url, "byte_size": 5000, "content_length": 5000, "etag": '"zip-etag"'}],
    }

    # Exact (url, etag, size) match
    assert pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": 1000, "etag": '"idx-etag"'},
            "archives": [{"url": zip_url, "content_length": 5000, "etag": '"zip-etag"'}],
        },
        prior_summary,
    )

    # HEAD omitted content_length on index and/or archive -> matches on non-empty (url, etag)
    assert pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": None, "etag": '"idx-etag"'},
            "archives": [{"url": zip_url, "content_length": None, "etag": '"zip-etag"'}],
        },
        prior_summary,
    )

    # Mismatching ETag refuses even when content_length is None
    assert not pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": None, "etag": '"idx-changed"'},
            "archives": [{"url": zip_url, "content_length": None, "etag": '"zip-etag"'}],
        },
        prior_summary,
    )

    # Missing or empty ETag refuses when content_length is None
    assert not pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": None, "etag": None},
            "archives": [{"url": zip_url, "content_length": None, "etag": '"zip-etag"'}],
        },
        prior_summary,
    )

    # Present content_length that differs from prior byte_size refuses even when ETag matches
    assert not pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": 1001, "etag": '"idx-etag"'},
            "archives": [{"url": zip_url, "content_length": 5000, "etag": '"zip-etag"'}],
        },
        prior_summary,
    )
    assert not pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": None, "etag": '"idx-etag"'},
            "archives": [{"url": zip_url, "content_length": 5001, "etag": '"zip-etag"'}],
        },
        prior_summary,
    )

    # Missing prior byte_size refuses
    assert not pipeline._year_fingerprint_matches(
        {
            "index": {"url": idx_url, "content_length": None, "etag": '"idx-etag"'},
            "archives": [{"url": zip_url, "content_length": None, "etag": '"zip-etag"'}],
        },
        {
            "source_index": {"url": idx_url, "byte_size": None, "etag": '"idx-etag"'},
            "source_archives": prior_summary["source_archives"],
        },
    )


def test_omitted_content_length_get_requires_etag_and_rejects_tampered_manifests(tmp_path, monkeypatch):
    from spicy_regs.source_evidence import CaptureEvidence

    idx_url, idx_bytes, zips = _year_fixture(2021, return_version="2019v5.0")
    zip_url, zip_bytes = next(iter(zips.items()))

    omitted_cl_manifest = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2021": {
                "submission_year": 2021,
                "index": {"url": idx_url, "content_length": None, "etag": '"idx2021"'},
                "archives": [{"url": zip_url, "content_length": None, "etag": '"zip2021"'}],
            }
        },
    }

    # W1: GET omitting ETag when manifest has content_length=None MUST refuse (index and archive)
    def idx_no_etag(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=_ChunkedByteStream(idx_bytes))

    with pytest.raises(source.IRS990Error, match="index GET omitted ETag"):
        pipeline.sync_build(
            omitted_cl_manifest,
            tmp_path / "fail-idx-no-etag",
            archive_root=tmp_path / "raw-w1-idx",
            min_interval=0,
            transport=httpx.MockTransport(idx_no_etag),
        )

    def zip_no_etag(request: httpx.Request) -> httpx.Response:
        if str(request.url) == idx_url:
            return httpx.Response(200, headers={"etag": '"idx2021"'}, stream=_ChunkedByteStream(idx_bytes))
        return httpx.Response(200, stream=_ChunkedByteStream(zip_bytes))

    with pytest.raises(source.IRS990Error, match="archive GET omitted ETag"):
        pipeline.sync_build(
            omitted_cl_manifest,
            tmp_path / "fail-zip-no-etag",
            archive_root=tmp_path / "raw-w1-zip",
            min_interval=0,
            transport=httpx.MockTransport(zip_no_etag),
        )

    # Archive GET declared oversized Content-Length, duplicate Content-Length, and empty body all refuse
    with monkeypatch.context() as mp:
        mp.setattr(source, "MAX_ARCHIVE_BYTES", len(zip_bytes) - 1)

        def zip_declared_over(request: httpx.Request) -> httpx.Response:
            if str(request.url) == idx_url:
                return httpx.Response(200, headers={"etag": '"idx2021"'}, stream=_ChunkedByteStream(idx_bytes))
            return httpx.Response(200, content=zip_bytes, headers={"etag": '"zip2021"'})

        with pytest.raises(source.IRS990Error, match="archive GET Content-Length .* outside allowed bound"):
            pipeline.sync_build(
                omitted_cl_manifest,
                tmp_path / "fail-zip-declared-over",
                archive_root=tmp_path / "raw-zip-over",
                min_interval=0,
                transport=httpx.MockTransport(zip_declared_over),
            )

    def zip_dup_cl(request: httpx.Request) -> httpx.Response:
        if str(request.url) == idx_url:
            return httpx.Response(200, headers={"etag": '"idx2021"'}, stream=_ChunkedByteStream(idx_bytes))
        return httpx.Response(
            200,
            headers=[("etag", '"zip2021"'), ("content-length", "10"), ("content-length", "10")],
            stream=_ChunkedByteStream(zip_bytes),
        )

    with pytest.raises(source.IRS990Error, match="archive GET returned multiple Content-Length"):
        pipeline.sync_build(
            omitted_cl_manifest,
            tmp_path / "fail-zip-dup-cl",
            archive_root=tmp_path / "raw-zip-dup",
            min_interval=0,
            transport=httpx.MockTransport(zip_dup_cl),
        )

    # Direct _stream_download_hash_only_zip cleans up dest_path on failure (empty body)
    direct_out = tmp_path / "direct-zip-fail"
    ev = CaptureEvidence(direct_out, pipeline.FAMILY, archive_root=tmp_path / "raw-direct")
    zip_owner = ev.for_source(
        pipeline.XML_ARCHIVES_PUBLISHER_ID,
        "hash_only",
        parser_version="test-v1",
        policy_decision_id=pipeline.XML_ARCHIVES_POLICY_DECISION,
    )
    dest_zip = direct_out / "should-not-remain.zip"
    with pytest.raises(source.IRS990Error, match="archive GET returned empty body"):
        pipeline._stream_download_hash_only_zip(
            zip_owner,
            ev,
            {"url": zip_url, "content_length": None, "etag": '"zip2021"'},
            dest_zip,
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, headers={"etag": '"zip2021"'}, stream=_ChunkedByteStream(b""))
            ),
            pacer=pipeline._RequestPacer(0),
            user_agent=pipeline.DEFAULT_USER_AGENT,
        )
    assert not dest_zip.exists()

    # Tampered manifests: both content_length=None and etag=None, or invalid types/sizes, refuse before HTTP
    tampered_cases = [
        ({"url": idx_url, "content_length": None, "etag": None}, "omitted both Content-Length and ETag"),
        ({"url": idx_url, "content_length": "100", "etag": '"idx2021"'}, "must be an integer"),
        ({"url": idx_url, "content_length": True, "etag": '"idx2021"'}, "must be an integer"),
        ({"url": idx_url, "content_length": 0, "etag": '"idx2021"'}, "outside allowed bound"),
        ({"url": idx_url, "byte_size": 100, "content_length": 200, "etag": '"idx2021"'}, "disagrees with content_length"),
    ]
    for case_idx, (idx_entry, pattern) in enumerate(tampered_cases):
        bad_manifest = {
            "format": "spicy-irs-form990-discovery",
            "version": 1,
            "years": {
                "2021": {
                    "submission_year": 2021,
                    "index": idx_entry,
                    "archives": [{"url": zip_url, "content_length": len(zip_bytes), "etag": '"zip2021"'}],
                }
            },
        }
        with pytest.raises(source.IRS990Error, match=pattern):
            pipeline.sync_build(
                bad_manifest,
                tmp_path / f"tampered-{case_idx}",
                archive_root=tmp_path / "raw-tampered",
                min_interval=0,
                transport=httpx.MockTransport(lambda req: (_ for _ in ()).throw(AssertionError(f"Unexpected HTTP {req.url}"))),
            )


def test_find_local_raw_match_explicit_sha_never_falls_through_and_filters_bad_receipts(tmp_path):
    store = CentralRawArchiveStore(tmp_path / "raw")
    url_idx = source.BASE_URL + "2020/index_2020.csv"
    body1 = b"good-index-body-v1"
    sha1 = "sha256:" + hashlib.sha256(body1).hexdigest()
    body2 = b"different-body-v2"
    sha2 = "sha256:" + hashlib.sha256(body2).hexdigest()
    store.put_blob(sha1, len(body1), [body1])

    def write_receipt(sha: str, byte_size: int, receipt_fields: dict) -> None:
        digest_hex = sha.removeprefix("sha256:")
        path = store.root / "acquisitions/sha256" / digest_hex[:2] / f"{digest_hex}-{len(receipt_fields)}-{receipt_fields.get('status_code', 'none')}-{receipt_fields.get('event', 'ev')}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps({"format": "spicygov-acquisition-1", "receipt": receipt_fields}),
            encoding="utf-8",
        )

    # W4: Non-200, refused, incomplete, and compressed receipts MUST NOT be reused
    bad_receipts = [
        {
            "event": "capture",
            "status_code": 404,
            "response_complete": True,
            "requested_url": url_idx,
            "byte_size": len(body1),
            "sha256": sha1,
            "response_headers": [["etag", '"idx2020"']],
        },
        {
            "event": "capture",
            "status_code": 200,
            "response_complete": True,
            "source_validation": "refused",
            "requested_url": url_idx,
            "byte_size": len(body1),
            "sha256": sha1,
            "response_headers": [["etag", '"idx2020"']],
        },
        {
            "event": "capture",
            "status_code": 200,
            "response_complete": False,
            "requested_url": url_idx,
            "byte_size": len(body1),
            "sha256": sha1,
            "response_headers": [["etag", '"idx2020"']],
        },
        {
            "event": "capture-incomplete",
            "status_code": 200,
            "response_complete": False,
            "requested_url": url_idx,
            "byte_size": len(body1),
            "sha256": sha1,
            "response_headers": [["etag", '"idx2020"']],
        },
        {
            "event": "capture",
            "status_code": 200,
            "response_complete": True,
            "content_encoding": "gzip",
            "requested_url": url_idx,
            "byte_size": len(body1),
            "sha256": sha1,
            "response_headers": [["etag", '"idx2020"']],
        },
    ]
    for bad in bad_receipts:
        write_receipt(sha1, len(body1), bad)

    assert pipeline._find_local_raw_match(store, {"url": url_idx, "content_length": None, "etag": '"idx2020"'}) is None

    # Adding a valid completed HTTP 200 capture receipt makes (url, etag) match cleanly
    write_receipt(
        sha1,
        len(body1),
        {
            "event": "capture",
            "status_code": 200,
            "response_complete": True,
            "content_encoding": "identity",
            "requested_url": url_idx,
            "byte_size": len(body1),
            "sha256": sha1,
            "response_headers": [["etag", '"idx2020"']],
            "observed_at": "2026-11-28T00:00:00+00:00",
        },
    )
    matched = pipeline._find_local_raw_match(store, {"url": url_idx, "content_length": None, "etag": '"idx2020"'})
    assert matched is not None and matched[1] == sha1 and matched[2] == len(body1)

    # W2: Explicit sha256=sha2 with content_length=None MUST NOT fall through to (url, etag) returning sha1!
    assert (
        pipeline._find_local_raw_match(
            store,
            {"url": url_idx, "sha256": sha2, "content_length": None, "etag": '"idx2020"'},
        )
        is None
    )
    # Explicit sha256=sha1 with content_length=None resolves sha1 directly with verified byte size
    direct = pipeline._find_local_raw_match(
        store,
        {"url": url_idx, "sha256": sha1, "content_length": None, "etag": '"different-etag"'},
    )
    assert direct is not None and direct[1] == sha1 and direct[2] == len(body1)


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.parametrize("submission_year", [2019, 2020])
def test_legacy_990o_alias_admitted_in_2019_2020_and_preserves_raw_index(streaming, submission_year):
    oid = f"{submission_year}00019349300001"
    raw_index = {**INDEX, "OBJECT_ID": oid, "SUB_DATE": str(submission_year), "RETURN_TYPE": "990O"}
    xml = _make_xml(return_version="2018v3.1", tax_yr=str(submission_year - 1))
    rec = record(xml, streaming=streaming, oid=oid, submission_year=submission_year, index_row=raw_index)

    filing, officers, grants = transform.interpret(rec)
    assert filing["return_type"] == "990"
    assert json.loads(filing["index_native_json"])["RETURN_TYPE"] == "990O"
    assert filing["submission_year"] == submission_year
    assert len(officers) == 2 and len(grants) == 2


@pytest.mark.parametrize("streaming", [True, False])
def test_legacy_990o_alias_refused_outside_2019_2020_and_non_990_aliases_refused(streaming):
    rec_2021 = {
        "object_id": "202100019349300001",
        "submission_year": 2021,
        "return_version": "2020v4.1",
        "native_index": {**INDEX, "OBJECT_ID": "202100019349300001", "RETURN_TYPE": "990O"},
        "source_locator": {"archive_sha256": "sha256:" + "a" * 64, "member_name": "202100019349300001_public.xml"},
        "header": {"TaxYr": "2020"},
        "form_fields": {},
    }
    if not streaming:
        rec_2021 = {
            "object_id": "202100019349300001",
            "submission_year": 2021,
            "return_version": "2020v4.1",
            "native_index": {**INDEX, "OBJECT_ID": "202100019349300001", "RETURN_TYPE": "990O"},
            "source_locator": {"archive_sha256": "sha256:" + "a" * 64, "member_name": "202100019349300001_public.xml"},
            "native_xml": {},
        }
    with pytest.raises(ValueError, match="Unsupported IRS form type"):
        transform.interpret(rec_2021)

    for legacy_code in ("990EO", "990PR"):
        rec_non_990 = {**rec_2021, "submission_year": 2020, "native_index": {**INDEX, "RETURN_TYPE": legacy_code}}
        with pytest.raises(ValueError, match="Unsupported IRS form type"):
            transform.interpret(rec_non_990)


def test_build_irs_form990_year_streams_2020_legacy_aliases_and_excludes_990eo_990pr(tmp_path):
    oid_990o = "202000019349300001"
    oid_990eo = "202000019349300002"
    oid_990pr = "202000019349300003"
    idx_bytes = _csv_bytes(
        [
            {**INDEX, "OBJECT_ID": oid_990o, "SUB_DATE": "2020", "RETURN_TYPE": "990O"},
            {**INDEX, "OBJECT_ID": oid_990eo, "SUB_DATE": "2020", "RETURN_TYPE": "990EO"},
            {**INDEX, "OBJECT_ID": oid_990pr, "SUB_DATE": "2020", "RETURN_TYPE": "990PR"},
        ]
    )
    zip_bytes = _zip_bytes(
        {
            f"{oid_990o}_public.xml": _make_xml(return_version="2018v3.1", tax_yr="2019"),
            f"{oid_990eo}_public.xml": b"<Return/>",
            f"{oid_990pr}_public.xml": b"<Return/>",
        }
    )
    zip_path = tmp_path / "2020_TEOS_XML_01A.zip"
    zip_path.write_bytes(zip_bytes)
    zip_sha = "sha256:" + hashlib.sha256(zip_bytes).hexdigest()

    index_map = source.load_index_map(BytesIO(idx_bytes), submission_year=2020)
    stream = source.iter_archive_returns(
        zip_path,
        index_by_oid=index_map,
        archive_sha256=zip_sha,
        return_types=("990",),
        on_anomaly="yield",
        yield_skipped=True,
    )
    summary = transform.build_irs_form990_year(2020, stream, tmp_path / "out")
    assert summary["rows"][transform.FILINGS] == 1
    assert stream.disposition.excluded_by_return_type == {"990EZ": 1, "990PF": 1}
    assert summary["excluded_by_return_type"] == {"990EZ": 1, "990PF": 1}
    assert summary["quarantined_count"] == 0
    rows = pq.ParquetFile(tmp_path / "out" / summary["partition_files"][transform.FILINGS]).read().to_pylist()
    assert len(rows) == 1
    assert rows[0]["filing_id"] == oid_990o
    assert rows[0]["return_type"] == "990"
    assert json.loads(rows[0]["index_native_json"])["RETURN_TYPE"] == "990O"


def _official_asset(year: int, name: str) -> str:
    return f"{source.BASE_URL}{year}/{name}"


def _teos_transport(payloads: dict[str, bytes], calls: list[tuple[str, str]] | None = None) -> httpx.MockTransport:
    page = "".join(f'<a href="{url}">TEOS</a>' for url in payloads).encode()

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if calls is not None:
            calls.append((request.method, url))
        if url == source.DOWNLOADS_PAGE_URL:
            return httpx.Response(200, content=page)
        body = payloads[url]
        return httpx.Response(
            200,
            content=b"" if request.method == "HEAD" else body,
            headers={"etag": f'"{hashlib.sha256(body).hexdigest()}"', "content-length": str(len(body))},
        )

    return httpx.MockTransport(handler)


LEGACY_SAME = "201900019349300001"
LEGACY_ADJACENT = "202000019349300002"
LEGACY_XML_ONLY_NAMED = "202000019349300003"
LEGACY_XML_ONLY_UNNAMED = "202000019349300004"
LEGACY_INDEX_2019 = _official_asset(2019, "index_2019.csv")
LEGACY_INDEX_2020 = _official_asset(2020, "index_2020.csv")
LEGACY_ZIP_2019 = _official_asset(2019, "download990xml_2019_1.zip")
LEGACY_REPOST_2019 = _official_asset(2019, "download990xml_2019_2.zip")
LEGACY_ZIP_2020 = _official_asset(2020, "2020_TEOS_XML_CT1.zip")


def _legacy_xml() -> bytes:
    return _make_xml(return_version="2018v3.1", tax_yr="2018", period_begin="2018-01-01", period_end="2018-12-31")


def _legacy_row(oid: str, **fields: str) -> dict[str, str]:
    return {**INDEX, "OBJECT_ID": oid, "RETURN_TYPE": "990O", "TAX_PERIOD": "201812", **fields}


@pytest.fixture
def legacy_payloads() -> dict[str, bytes]:
    xml = _legacy_xml()
    named = xml.replace(
        b"</Filer>",
        b"<BusinessName><BusinessNameLine1Txt>FIRST</BusinessNameLine1Txt>"
        b"<BusinessNameLine2Txt>SECOND</BusinessNameLine2Txt></BusinessName></Filer>",
    ).replace(b"<ReturnHeader>", b"<ReturnHeader><ReturnTs>2019-09-30T11:22:33</ReturnTs>")
    excluded = {
        f"20200001934930000{ordinal}_public.xml": (
            xml.replace(b">990</ReturnTypeCd>", f">{form}</ReturnTypeCd>".encode())
            .replace(b"<IRS990>", f"<IRS{form}>".encode())
            .replace(b"</IRS990>", f"</IRS{form}>".encode())
        )
        for ordinal, form in enumerate(("990EZ", "990PF", "990T"), start=5)
    }
    return {
        LEGACY_INDEX_2019: _csv_bytes([_legacy_row(LEGACY_SAME)]),
        LEGACY_INDEX_2020: _csv_bytes([
            _legacy_row("202000019349300001"),
            _legacy_row(LEGACY_ADJACENT, TAXPAYER_NAME="Literal CSV name  ", RETURN_ID="0007", SUB_DATE="7/15/2020"),
        ]),
        LEGACY_ZIP_2019: _zip_bytes({
            f"{LEGACY_SAME}_public.xml": xml,
            f"{LEGACY_ADJACENT}_public.xml": named,
        }),
        LEGACY_REPOST_2019: _zip_bytes({f"{LEGACY_ADJACENT}_public.xml": named}),
        LEGACY_ZIP_2020: _zip_bytes({
            f"{LEGACY_XML_ONLY_NAMED}_public.xml": named,
            f"{LEGACY_XML_ONLY_UNNAMED}_public.xml": xml,
            **excluded,
        }),
    }


@pytest.mark.parametrize("years", [(2019,), (2020,), (2019, 2020)])
def test_legacy_discover_probes_both_indexes_and_only_requested_archives(legacy_payloads, years):
    calls = []
    transport = _teos_transport(legacy_payloads, calls)
    manifest = pipeline.discover(years, min_interval=0, transport=transport)
    assert set(manifest["years"]) == {str(year) for year in years}
    assert set(manifest["legacy_indexes"]) == {"2019", "2020"}
    expected = [LEGACY_INDEX_2019, LEGACY_INDEX_2020]
    if 2019 in years:
        expected += [LEGACY_ZIP_2019, LEGACY_REPOST_2019]
    if 2020 in years:
        expected += [LEGACY_ZIP_2020]
    assert sorted(url for method, url in calls if method == "HEAD") == sorted(expected)


def _partition_paths(directory: Path, year: int) -> dict[str, Path]:
    return {
        table: directory / "generation" / table / f"submission_year={year}" / "part-000000.parquet"
        for table in transform.SCHEMAS
    }


def _read_partitions(directory: Path, year: int) -> dict[str, list[dict]]:
    return {table: pq.ParquetFile(path).read().to_pylist() for table, path in _partition_paths(directory, year).items()}


@pytest.mark.parametrize("use_reviewed_digest", [False, True])
def test_legacy_year_only_index_period_requires_review_and_stays_indexed(
    tmp_path, legacy_payloads, monkeypatch, use_reviewed_digest,
):
    # The 2019 archive member is present in the 2020 index, but its month is missing.
    del legacy_payloads[LEGACY_REPOST_2019]
    idx = _csv_bytes([
        _legacy_row("202000019349300001"),
        _legacy_row(LEGACY_ADJACENT, RETURN_TYPE="990", TAX_PERIOD="2018"),
    ])
    legacy_payloads[LEGACY_INDEX_2020] = idx
    digest = "sha256:" + hashlib.sha256(idx).hexdigest()
    if use_reviewed_digest:
        monkeypatch.setattr(pipeline, "_REVIEWED_2020_INDEX_SHA256", digest)
    calls = []
    transport = _teos_transport(legacy_payloads, calls)
    manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    out = tmp_path / "out"
    raw = tmp_path / "raw"
    if not use_reviewed_digest:
        with pytest.raises(source.IRS990Error, match="tax period is malformed"):
            pipeline.sync_build(manifest, out, archive_root=raw, min_interval=0, transport=transport)
        assert ("GET", LEGACY_ZIP_2019) not in calls
        return

    _, _, result = pipeline.sync_build(
        manifest, out, archive_root=raw, min_interval=0, transport=transport, max_quarantined_ratio=1,
    )
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    with CentralRawArchiveStore(raw).open(digest) as retained:
        assert retained.read() == idx
    assert result["quarantined_count"] == 1
    [quarantine] = json.loads((out / "quarantined-anomalies.json").read_text())["rows"]
    assert quarantine["object_id"] == LEGACY_ADJACENT
    assert quarantine["reason"] == "index_tax_period_year_only"
    assert "index row 2 states 2018" in quarantine["detail"]
    rows = _read_partitions(out, 2019)[transform.FILINGS]
    assert [row["filing_id"] for row in rows] == [LEGACY_SAME]


REPOST_OID = "202013009349300241"
REPOST_NUMBERED = _official_asset(2020, "download990xml_2020_2.zip")
REPOST_RANGE = _official_asset(2020, "download990xml_2020_3.zip")


def _sha(body: bytes) -> str:
    return "sha256:" + hashlib.sha256(body).hexdigest()


def _repost_xml() -> tuple[bytes, bytes]:
    first = _legacy_xml().replace(b"<ReturnHeader>", b"<ReturnHeader><BuildTS>first build</BuildTS>\n")
    later = first.replace(b"first build", b"second build").replace(
        b"</ReturnHeader>",
        b"<FilingSecurityInformation><IPAddress>192.0.2.190</IPAddress>"
        b"<DeviceId>fixture-device-identifier</DeviceId></FilingSecurityInformation>\n</ReturnHeader>",
    )
    return first, later


def _repost_sources(monkeypatch, first, later, *, numbered=REPOST_NUMBERED, label="990", match="same_year",
                    zip_bytes=_zip_bytes, extra_first=None, extra_later=None, extra_archives=None, index_extra=(), calls=None):
    member = f"{REPOST_OID}_public.xml"
    first_rows = [_legacy_row(LEGACY_SAME)]
    index_rows: list[dict[str, str]] = list(index_extra)
    if match == "same_year":
        index_rows.append(_legacy_row(REPOST_OID, RETURN_TYPE=label))
    if match == "adjacent_year":
        first_rows.append(_legacy_row(REPOST_OID, RETURN_TYPE=label))
    payloads = {
        LEGACY_INDEX_2019: _csv_bytes(first_rows),
        LEGACY_INDEX_2020: _csv_bytes(index_rows),
        LEGACY_ZIP_2020: zip_bytes({member: first, **(extra_first or {})}),
        numbered: zip_bytes({member: later, **(extra_later or {})}),
        **{url: zip_bytes(members) for url, members in (extra_archives or {}).items()},
    }
    transport = _teos_transport(payloads, calls)
    manifest = pipeline.discover([2020], min_interval=0, transport=transport)
    monkeypatch.setattr(pipeline, "_REVIEWED_2020_INDEX_SHA256", _sha(payloads[LEGACY_INDEX_2020]))
    monkeypatch.setattr(irs990_reposts, "_ARCHIVES", {
        entry["url"]: (
            entry["etag"], entry["content_length"],
            None if entry["url"] == REPOST_RANGE else _sha(payloads[entry["url"]]).removeprefix("sha256:"),
        )
        for entry in manifest["years"]["2020"]["archives"]
    })
    return payloads, transport, manifest


def _reviewed_events(evidence_dir):
    events = map(json.loads, (evidence_dir / "journal.jsonl").read_text().splitlines())
    return [event for event in events if event["event"] == "irs990-reviewed-2020-reposts"]


def _candidate_result(artifact, evidence, summary):
    return {
        "artifactDigest": artifact.pin.artifact_digest,
        "sourceEvidence": str(evidence),
        "rows": summary["rows"],
        "submissionYears": summary["submission_years"],
        "telemetry": summary["telemetry"],
    }


def _run_irs_workflow_candidate_validation(run_dir, build_dir, build_result, *, prior_digest="", pythonpath=None):
    run_dir.mkdir(parents=True, exist_ok=True)
    result_path = run_dir / "build-result.json"
    result_path.write_text(build_result)
    env = {
        **os.environ, "GITHUB_OUTPUT": str(run_dir / "github-output"),
        "SKIP_UPLOAD": "true", "PRIOR_DIGEST": prior_digest,
    }
    if pythonpath is not None:
        env["PYTHONPATH"] = os.pathsep.join([str(pythonpath), env.get("PYTHONPATH", "")])
    return subprocess.run(
        [
            sys.executable, "-m", "spicy_regs.pipelines.irs990_candidate_validation",
            "--build-result", str(result_path), "--generation", str(build_dir / "generation"),
        ],
        cwd=run_dir,
        env=env,
        text=True,
        capture_output=True,
    )


def _assert_validation_refused(run, run_dir, message):
    assert run.returncode != 0 and message in run.stderr, run.stderr
    assert not (run_dir / "output/candidate-validation.json").exists()
    assert not (run_dir / "output/irs990-reviewed-2020-reposts.jsonl").exists()
    assert not (run_dir / "github-output").exists()


def test_workflow_candidate_validation_accepts_2026_only_build(tmp_path):
    index_url, index, archives = _year_fixture(2026)
    transport = _teos_transport({index_url: index, **archives})
    manifest = pipeline.discover([2026], min_interval=0, transport=transport)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    result = json.dumps(_candidate_result(artifact, evidence, summary))
    run = _run_irs_workflow_candidate_validation(tmp_path, out, result)
    assert run.returncode == 0, run.stderr
    validation = json.loads((tmp_path / "output/candidate-validation.json").read_text())
    assert validation["submission_years"] == [2026]
    assert validation["reviewed_2020_repost_batches"] == validation["reviewed_2020_repost_pairs"] == 0
    assert validation["reviewed_2020_filing_parts"] == []
    assert validation["retained_original_provenance"] == "no_current_comparisons"
    assert validation["discarded_member_provenance"] == "no_current_comparisons"
    assert not (tmp_path / "output/irs990-reviewed-2020-reposts.jsonl").exists()


def test_workflow_candidate_validation_rejects_sealed_wrong_year(tmp_path, monkeypatch):
    index_url, index, archives = _year_fixture(2026)
    transport = _teos_transport({index_url: index, **archives})
    manifest = pipeline.discover([2026], min_interval=0, transport=transport)
    retain = pipeline.CaptureEvidence.retain_control

    def retain_mislabeled_summary(self, path, *, stage, **fields):
        if stage == "irs990-population-summary":
            summary = json.loads(path.read_bytes())
            summary["years"]["2025"] = summary["years"].pop("2026")
            summary["submission_years"] = [2025]
            path.write_text(json.dumps(summary))
        return retain(self, path, stage=stage, **fields)

    monkeypatch.setattr(pipeline.CaptureEvidence, "retain_control", retain_mislabeled_summary)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    assert _partition_paths(out, 2026)[transform.FILINGS].is_file()
    summary_raw = (out / "irs990-population-summary.json").read_bytes()
    events = map(json.loads, (evidence / pipeline.JOURNAL).read_text().splitlines())
    assert [
        event["local_sha256"] for event in events
        if event.get("event") == "retained-file" and event.get("stage") == "irs990-population-summary"
    ] == [_sha(summary_raw)]
    result = {**_candidate_result(artifact, evidence, summary), "submissionYears": [2025]}
    run = _run_irs_workflow_candidate_validation(tmp_path, out, json.dumps(result))
    _assert_validation_refused(run, tmp_path, "submission_years differ from admitted irs990_filings.parquet partitions")


@pytest.mark.parametrize("omit_empty_grants", [False, True], ids=["intact", "missing-empty-grants"])
def test_workflow_candidate_validation_requires_each_table_year(tmp_path, monkeypatch, omit_empty_grants):
    payloads = {}
    for year in (2025, 2026):
        url, index, archives = _year_fixture(year, with_grants=year == 2025)
        payloads.update({url: index, **archives})
    transport = _teos_transport(payloads)
    manifest = pipeline.discover([2025, 2026], min_interval=0, transport=transport)
    build = generations.build_generation

    def stage(directory, **kwargs):
        [grants] = [path for path in kwargs["files"] if path.name == transform.GRANTS]
        [empty_part] = (grants / "submission_year=2026").glob("part-*.parquet")
        assert pq.read_metadata(empty_part).num_rows == 0
        if omit_empty_grants:
            empty_part.unlink()
        return build(directory, **kwargs)

    monkeypatch.setattr(generations, "build_generation", stage)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    assert _partition_paths(out, 2026)[transform.GRANTS].is_file() is not omit_empty_grants
    run = _run_irs_workflow_candidate_validation(tmp_path, out, json.dumps(_candidate_result(artifact, evidence, summary)))
    if omit_empty_grants:
        _assert_validation_refused(run, tmp_path, "submission_years differ from admitted irs990_grants.parquet partitions")
        return
    assert run.returncode == 0, run.stderr
    validation = json.loads((tmp_path / "output/candidate-validation.json").read_text())
    assert validation["submission_years"] == [2025, 2026]


def test_reviewed_2020_repost_through_offline_sync_build_cli(tmp_path, monkeypatch, capsys):
    first, later = _repost_xml()
    identical_oid, separate_oid, year_only_oid, ez_oid = (
        f"20201300934930024{i}" for i in (2, 3, 4, 5)
    )
    ez = first.replace(b">990</ReturnTypeCd>", b">990EZ</ReturnTypeCd>").replace(b"IRS990>", b"IRS990EZ>")
    payloads, _, manifest = _repost_sources(
        monkeypatch, first, later, zip_bytes=_deflate64_zip_bytes,
        extra_first={f"{oid}_public.xml": xml for oid, xml in (
            (identical_oid, first), (year_only_oid, first), (ez_oid, ez),
        )},
        extra_later={f"{identical_oid}_public.xml": first, f"{separate_oid}_public.xml": later},
        index_extra=[
            _legacy_row(identical_oid, RETURN_TYPE="990"),
            _legacy_row(separate_oid, RETURN_TYPE="990"),
            _legacy_row(year_only_oid, RETURN_TYPE="990", TAX_PERIOD="2018"),
            _legacy_row(ez_oid, RETURN_TYPE="990EO"),
        ],
    )
    raw = tmp_path / "raw"
    store = CentralRawArchiveStore(raw)
    for entry in [*manifest["legacy_indexes"].values(), *manifest["years"]["2020"]["archives"]]:
        body = payloads[entry["url"]]
        entry["sha256"] = _sha(body)
        store.put_blob(entry["sha256"], len(body), [body])
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    out = tmp_path / "cli"
    build_args = [
        "sync-build", "--manifest", str(manifest_path),
        "--archive-root", str(raw), "--offline", "--max-quarantined-ratio", "1",
    ]
    pipeline.main([*build_args, "--output-dir", str(out)])
    build_result = capsys.readouterr().out
    summary = json.loads((out / "irs990-population-summary.json").read_text())["years"]["2020"]
    assert summary["duplicate_identical_oids"] == summary["duplicate_reviewed_repost_oids"] == 1
    assert summary["quarantined_by_reason"] == {"index_tax_period_year_only": 1}
    assert summary["excluded_by_return_type"] == {"990EZ": 1}
    ct1, numbered = summary["archives"]
    assert ct1["admitted_form990"] == 2 and numbered["admitted_form990"] == 1
    assert numbered["duplicate_identical_oids"] == numbered["duplicate_reviewed_repost_oids"] == 1
    partitions = _read_partitions(out, 2020)
    assert {row["filing_id"] for row in partitions[transform.FILINGS]} == {REPOST_OID, identical_oid, separate_oid}
    for table, expected_count in [(transform.FILINGS, 1), (transform.OFFICERS, 2), (transform.GRANTS, 2)]:
        kept = [row for row in partitions[table] if row["filing_id"] == REPOST_OID]
        assert len(kept) == expected_count
        for row in kept:
            locator = json.loads(row["source_locator_json"])
            assert locator["archive"]["request_url"] == LEGACY_ZIP_2020
            assert locator["member_sha256"] == _sha(first)
    [journal] = list(out.rglob("journal.jsonl"))
    [event] = _reviewed_events(journal.parent)
    assert event["classification"] == "reviewed_ct1_repost_two_header_fields"
    assert event["index_sha256"] == _sha(payloads[LEGACY_INDEX_2020])
    for side, url in [("first", LEGACY_ZIP_2020), ("repost", REPOST_NUMBERED)]:
        assert event[f"{side}_archive"]["request_url"] == url
        assert event[f"{side}_archive"]["response_sha256"] == _sha(payloads[url])
    assert event["pairs"] == [{
        "object_id": REPOST_OID,
        "first_member_name": f"{REPOST_OID}_public.xml",
        "first_member_sha256": _sha(first),
        "repost_member_name": f"{REPOST_OID}_public.xml",
        "repost_member_sha256": _sha(later),
    }]
    for value in (b"first build", b"second build", b"192.0.2.190", b"fixture-device-identifier"):
        assert value not in journal.read_bytes()
    for url in (LEGACY_ZIP_2020, REPOST_NUMBERED):
        with store.open(_sha(payloads[url])) as original:
            assert original.read() == payloads[url]

    prior_digest = _sha(b"verified prior")
    run = _run_irs_workflow_candidate_validation(tmp_path, out, build_result, prior_digest=prior_digest)
    assert run.returncode == 0, run.stderr
    export_name = "irs990-reviewed-2020-reposts.jsonl"
    [exported] = map(json.loads, (tmp_path / "output" / export_name).read_text().splitlines())
    locator_keys = ("request_url", "response_sha256", "byte_size", "observed_at", "etag")
    assert exported == {
        "event": "irs990-reviewed-2020-reposts",
        "submission_year": 2020,
        "classification": event["classification"],
        "index_sha256": event["index_sha256"],
        "first_archive": {key: event["first_archive"][key] for key in locator_keys},
        "repost_archive": {key: event["repost_archive"][key] for key in locator_keys},
        "pairs": event["pairs"],
    }
    validation = json.loads((tmp_path / "output/candidate-validation.json").read_text())
    assert validation["reviewed_2020_repost_pairs"] == summary["duplicate_reviewed_repost_oids"]
    assert validation["retained_original_provenance"] == "independent_admitted_parquet_readback"
    assert validation["discarded_member_provenance"] == "producer_comparison_batch_digest"
    assert validation["prior_artifact_digest"] == prior_digest

    prior_summary = out / "irs990-population-summary.json"
    carried = tmp_path / "carried"
    pipeline.main([
        *build_args, "--output-dir", str(carried), "--carry-forward-generation", str(out / "generation"),
        "--carry-forward-summary", str(prior_summary),
    ])
    carried_result = capsys.readouterr().out
    carried_year = json.loads((carried / prior_summary.name).read_text())["years"]["2020"]
    assert carried_year["mode"] == "carried_forward" and carried_year["duplicate_reviewed_repost_oids"] == 1
    assert carried_year["archives"] == summary["archives"]
    assert carried_year["reviewed_repost_batches"] == []
    run = _run_irs_workflow_candidate_validation(carried, carried, carried_result)
    assert run.returncode == 0, run.stderr
    assert not (carried / "output" / export_name).exists()
    validation = json.loads((carried / "output/candidate-validation.json").read_text())
    assert validation["reviewed_2020_repost_batches"] == validation["reviewed_2020_repost_pairs"] == 0
    assert validation["retained_original_provenance"] == "no_current_comparisons"
    assert validation["discarded_member_provenance"] == "no_current_comparisons"
    assert validation["prior_artifact_digest"] is None

    index_url, index, archives = _year_fixture(2026)
    transport = _teos_transport({**payloads, index_url: index, **archives})
    unlisted = tmp_path / "unlisted"
    manifest_2026 = pipeline.discover([2026], min_interval=0, transport=transport)
    artifact, evidence, unlisted_summary = pipeline.sync_build(
        manifest_2026, unlisted, archive_root=raw, min_interval=0, transport=transport,
        carry_forward_generation=out / "generation", carry_forward_summary=prior_summary,
    )
    unlisted_year = unlisted_summary["years"]["2020"]
    assert unlisted_year["mode"] == "carried_forward_unlisted"
    assert unlisted_year["duplicate_reviewed_repost_oids"] == 1
    assert unlisted_year["archives"] == summary["archives"] and unlisted_year["reviewed_repost_batches"] == []
    result = json.dumps(_candidate_result(artifact, evidence, unlisted_summary))
    run = _run_irs_workflow_candidate_validation(unlisted, unlisted, result)
    assert run.returncode == 0, run.stderr
    validation = json.loads((unlisted / "output/candidate-validation.json").read_text())
    assert validation["reviewed_2020_repost_batches"] == validation["reviewed_2020_repost_pairs"] == 0
    assert validation["retained_original_provenance"] == "no_current_comparisons"
    assert validation["discarded_member_provenance"] == "no_current_comparisons"
    assert not (unlisted / "output" / export_name).exists()

    original_summary = prior_summary.read_bytes()
    for case, field, value in (
        ("wrong-count", "duplicate_reviewed_repost_oids", 2),
        ("same-count", "duplicate_identical_oids", 0),
    ):
        changed_summary = json.loads(original_summary)
        changed_summary["years"]["2020"][field] = value
        prior_summary.write_text(json.dumps(changed_summary))
        run_dir = tmp_path / case
        run = _run_irs_workflow_candidate_validation(run_dir, out, build_result)
        _assert_validation_refused(run, run_dir, "population summary differs from its retained source evidence pin")
    prior_summary.write_bytes(original_summary)

    with journal.open("ab") as stream:
        stream.write(b'{"event":"extra"}\n')
    run_dir = tmp_path / "changed-journal"
    run = _run_irs_workflow_candidate_validation(run_dir, out, build_result)
    _assert_validation_refused(run, run_dir, "journal differs from its pin")


@pytest.mark.parametrize(
    ("hash_fault", "refusal"),
    [
        pytest.param(None, None, id="intact"),
        pytest.param("omit", "repost_member_sha256", id="pre-digest-omission"),
        pytest.param("unknown", "repost_member_sha256", id="pre-digest-unknown-member-hash"),
        pytest.param("index", "differs from the captured source index", id="pre-digest-wrong-index-hash"),
        pytest.param("first_archive", "first_archive differs", id="pre-digest-wrong-original-archive-hash"),
        pytest.param("repost_archive", "repost_archive differs", id="pre-digest-wrong-repost-archive-hash"),
        pytest.param("range_substitute", "differs from the pinned range member pair", id="pre-digest-range-substitution"),
        pytest.param("substitute", "batch digest mismatch", id="post-digest-substitution"),
    ],
)
def test_reviewed_2020_batch_handoff(tmp_path, monkeypatch, hash_fault, refusal):
    first, full_repost = _repost_xml()
    range_repost = full_repost.replace(b"second build", b"third build")
    member = f"{REPOST_OID}_public.xml"

    def fixed_zip(members):
        buf = BytesIO()
        with ZipFile(buf, "w") as archive:
            for name, body in members.items():
                archive.writestr(ZipInfo(name), body)
        return buf.getvalue()

    payloads, transport, manifest = _repost_sources(
        monkeypatch, first, full_repost, zip_bytes=fixed_zip, extra_archives={REPOST_RANGE: {member: range_repost}},
    )
    reviewed_hash = _sha(full_repost)
    substituted_hash = _sha(b"well-formed substituted discarded member hash")
    range_pins = {REPOST_OID: (_sha(first), _sha(range_repost))}
    if hash_fault == "substitute":
        retain = pipeline.CaptureEvidence.retain_control

        def retain_then_substitute(self, path, *, stage, **fields):
            retained = retain(self, path, stage=stage, **fields)
            if stage == "irs990-population-summary":
                [full_batch, _] = json.loads(path.read_bytes())["years"]["2020"]["reviewed_repost_batches"]
                assert full_batch["repost_url"] == REPOST_NUMBERED and full_batch["pair_count"] == 1
                journal = self.artifact_dir / pipeline.JOURNAL
                raw = journal.read_bytes()
                assert raw.count(reviewed_hash.encode()) == 1
                journal.write_bytes(raw.replace(reviewed_hash.encode(), substituted_hash.encode()))
            return retained

        monkeypatch.setattr(pipeline.CaptureEvidence, "retain_control", retain_then_substitute)

    out = tmp_path / "build"
    pre_digest_batches = {}
    with monkeypatch.context() as producer:
        producer.setattr(irs990_reposts, "_RANGE_PAIRS", range_pins)
        if hash_fault not in (None, "substitute"):
            canonical_batch = irs990_reposts.canonical_repost_batch
            altered_url = REPOST_RANGE if hash_fault == "range_substitute" else REPOST_NUMBERED

            def change_before_digest(event):
                record = canonical_batch(event)
                if record["repost_archive"]["request_url"] == altered_url:
                    if hash_fault == "omit":
                        del record["pairs"][0]["repost_member_sha256"]
                    elif hash_fault == "unknown":
                        record["pairs"][0]["repost_member_sha256"] = "unknown"
                    elif hash_fault == "index":
                        record["index_sha256"] = _sha(b"other index")
                    elif hash_fault == "range_substitute":
                        record["pairs"][0]["repost_member_sha256"] = substituted_hash
                    else:
                        record[hash_fault]["response_sha256"] = _sha(b"other archive")
                    if hash_fault in ("omit", "unknown"):
                        with pytest.raises(ValueError, match="repost_member_sha256"):
                            canonical_batch(record)
                    else:
                        assert canonical_batch(record) == record
                    pre_digest_batches[altered_url] = record
                # Simulate a producer that binds and seals the altered batch.
                return record

            producer.setattr(irs990_reposts, "canonical_repost_batch", change_before_digest)
        artifact, evidence, summary = pipeline.sync_build(
            manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
        )

    year = summary["years"]["2020"]
    assert year["duplicate_reviewed_repost_oids"] == 2
    assert {
        entry["url"]: entry["duplicate_reviewed_repost_oids"]
        for entry in year["archives"] if "duplicate_reviewed_repost_oids" in entry
    } == {REPOST_NUMBERED: 1, REPOST_RANGE: 1}
    assert admit_artifact(LocalMemberSource(out / "generation")).pin == artifact.pin
    admitted_evidence = admit_artifact(EvidenceMemberSource(evidence, archive_root=tmp_path / "raw"))
    assert admitted_evidence.pin.artifact_digest in {
        pin["artifactDigest"] for pin in artifact.root["inputs"]
    }

    bound_batches = []
    for event in _reviewed_events(evidence):
        url = event["repost_archive"]["request_url"]
        if url in pre_digest_batches:
            record = pre_digest_batches[url]
            assert all(event[key] == value for key, value in record.items())
        else:
            record = irs990_reposts.canonical_repost_batch(event)
            if url == REPOST_NUMBERED:
                expected_hash = substituted_hash if hash_fault == "substitute" else reviewed_hash
                assert record["pairs"][0]["repost_member_sha256"] == expected_hash
                # Restore the value the producer bound before any journal substitution.
                record["pairs"][0]["repost_member_sha256"] = reviewed_hash
        bound_batches.append(record)
    assert year["reviewed_repost_batches"] == [
        {
            "repost_url": record["repost_archive"]["request_url"],
            "pair_count": 1,
            "batch_sha256": _sha(canonical_json_bytes({"version": 1, **record})),
        }
        for record in bound_batches
    ]
    assert year["source_index"]["sha256"] == _sha(payloads[LEGACY_INDEX_2020])
    assert {archive["url"]: archive["sha256"] for archive in year["source_archives"]} == {
        url: _sha(payloads[url]) for url in (LEGACY_ZIP_2020, REPOST_NUMBERED, REPOST_RANGE)
    }
    path = _partition_paths(out, 2020)[transform.FILINGS]
    [row] = pq.ParquetFile(path).read().to_pylist()
    locator = json.loads(row["source_locator_json"])
    assert row["filing_id"] == REPOST_OID
    assert locator["archive"]["request_url"] == LEGACY_ZIP_2020 and locator["member_sha256"] == _sha(first)

    # Observe source ZIP opens, including reopen through the raw archive's digest paths.
    guard = tmp_path / "zip-guard"
    guard.mkdir()
    zip_digests = sorted(_sha(body).removeprefix("sha256:") for url, body in payloads.items() if url.endswith(".zip"))
    (guard / "sitecustomize.py").write_text(
        "import os\n"
        "import sys\n"
        f"fixture_root = {str(tmp_path)!r}\n"
        f"zip_digests = {zip_digests!r}\n"
        "def observe_source_open(event, args):\n"
        "    if event != 'open' or isinstance(args[0], int):\n"
        "        return\n"
        "    path = os.path.abspath(os.fsdecode(args[0]))\n"
        "    digest = os.path.basename(path).removesuffix('.gz')\n"
        "    if digest in zip_digests or (path.startswith(fixture_root + os.sep) and path.endswith('.zip')):\n"
        "        print('source ZIP opened', file=sys.stderr)\n"
        "        raise AssertionError('candidate validator opened a ZIP')\n"
        "sys.addaudithook(observe_source_open)\n"
        "from spicy_regs.sources import irs990_reposts\n"
        f"irs990_reposts._RANGE_PAIRS = {range_pins!r}\n"
        "print('ZIP guard active', file=sys.stderr)\n"
    )
    run_dir = tmp_path / "validation"
    result = json.dumps(_candidate_result(artifact, evidence, summary))
    run = _run_irs_workflow_candidate_validation(run_dir, out, result, pythonpath=guard)
    assert "ZIP guard active" in run.stderr and "source ZIP opened" not in run.stderr
    if refusal:
        _assert_validation_refused(run, run_dir, refusal)
        return

    assert run.returncode == 0, run.stderr
    validation = json.loads((run_dir / "output/candidate-validation.json").read_bytes())
    assert validation["reviewed_2020_repost_batches"] == validation["reviewed_2020_repost_pairs"] == 2
    assert validation["discarded_member_provenance"] == "producer_comparison_batch_digest"
    assert validation["retained_original_provenance"] == "independent_admitted_parquet_readback"
    [part] = validation["reviewed_2020_filing_parts"]
    [match] = part["matches"]
    assert path == out / "generation" / part["object_key"]
    assert part["sha256"] == _sha(path.read_bytes())
    assert match == {"object_id": row["filing_id"], "row_index": 0, "member_name": member, "member_sha256": _sha(first)}
    exported = (run_dir / "output/irs990-reviewed-2020-reposts.jsonl").read_text().splitlines()
    records = list(map(json.loads, exported))
    assert records == bound_batches
    for record, repost_url, body in zip(records, (REPOST_NUMBERED, REPOST_RANGE), (full_repost, range_repost), strict=True):
        assert record["repost_archive"]["request_url"] == repost_url
        assert record["repost_archive"]["response_sha256"] == _sha(payloads[repost_url])
        assert record["first_archive"] == locator["archive"]
        assert record["pairs"] == [{
            "object_id": REPOST_OID, "first_member_name": member, "repost_member_name": member,
            "first_member_sha256": _sha(first), "repost_member_sha256": _sha(body),
        }]
    assert (run_dir / "github-output").read_text().splitlines() == [
        f"generation_dir={out / 'generation'}",
        f"evidence_dir={evidence}",
        f"artifact_digest={artifact.pin.artifact_digest}",
    ]


def test_reviewed_batches_reject_conflicting_ct1_originals(tmp_path, monkeypatch):
    first, later = _repost_xml()
    second_url = _official_asset(2020, "download990xml_2020_4.zip")
    member = f"{REPOST_OID}_public.xml"
    _, transport, manifest = _repost_sources(
        monkeypatch, first, later,
        extra_archives={second_url: {member: later.replace(b"second build", b"third build")}},
    )
    canonical_batch = irs990_reposts.canonical_repost_batch

    def conflicting_batch(event):
        record = canonical_batch(event)
        if record["repost_archive"]["request_url"] == second_url:
            # Fault in the producer's original descriptor, before it binds the batch.
            record["first_archive"]["observed_at"] = "2026-01-01T00:00:00Z"
        return record

    monkeypatch.setattr(irs990_reposts, "canonical_repost_batch", conflicting_batch)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    result = json.dumps(_candidate_result(artifact, evidence, summary))
    run = _run_irs_workflow_candidate_validation(tmp_path, out, result)
    _assert_validation_refused(run, tmp_path, f"Conflicting original descriptors in source journal for reviewed filing {REPOST_OID}")


@pytest.mark.parametrize("field", ["pair_count", "repost_url"])
def test_transform_rejects_inconsistent_reviewed_batch_dispositions(tmp_path, monkeypatch, field):
    first, later = _repost_xml()
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    archive_batches = irs990_reposts.Reviewed2020Reposts.batches

    def incorrect_batch(self):
        [batch] = archive_batches(self)
        return (irs990_reposts.ReviewedRepostBatchSummary(
            REPOST_RANGE if field == "repost_url" else batch.repost_url,
            2 if field == "pair_count" else batch.pair_count,
            batch.batch_sha256,
        ),)

    monkeypatch.setattr(irs990_reposts.Reviewed2020Reposts, "batches", incorrect_batch)
    out = tmp_path / "refused"
    with pytest.raises(ValueError, match="dispositions differ from accepted batch counts"):
        pipeline.sync_build(manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport)
    assert not (out / "generation").exists()


def test_reviewed_filing_audit_reports_physical_rows_across_batches(tmp_path, monkeypatch):
    first, later = _repost_xml()
    first_part_rows = 4
    early_index, late_index = 13, 1_035
    other_oids = [str(oid) for oid in range(int(REPOST_OID) - 1_039, int(REPOST_OID))]
    early_oid = other_oids[first_part_rows + early_index]
    early_member = f"{early_oid}_public.xml"
    _, transport, manifest = _repost_sources(
        monkeypatch, first, later,
        zip_bytes=lambda members: _zip_bytes(dict(sorted(members.items()))),
        extra_first={f"{oid}_public.xml": first for oid in other_oids},
        extra_later={early_member: later},
        index_extra=[_legacy_row(oid, RETURN_TYPE="990") for oid in other_oids],
    )
    build = generations.build_generation

    def stage(directory, **kwargs):
        # Seal a part with no matches, followed by a part spanning three read batches.
        [filings] = [path for path in kwargs["files"] if path.name == transform.FILINGS]
        [part] = filings.rglob("*.parquet")
        table = pq.ParquetFile(part).read()
        pq.write_table(table.slice(0, first_part_rows), part)
        pq.write_table(table.slice(first_part_rows), part.with_name("part-000001.parquet"))
        return build(directory, **kwargs)

    monkeypatch.setattr(generations, "build_generation", stage)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    result = _candidate_result(artifact, evidence, summary)
    run = _run_irs_workflow_candidate_validation(tmp_path, out, json.dumps(result))
    assert run.returncode == 0, run.stderr
    validation = json.loads((tmp_path / "output/candidate-validation.json").read_text())
    table_rows = {key.removesuffix(".parquet"): info["rows"] for key, info in artifact.root["spec"]["tables"].items()}
    assert validation["rows"] == result["rows"] == summary["rows"] == table_rows == {
        transform.FILINGS: 1_040, transform.OFFICERS: 2_080, transform.GRANTS: 2_080,
    }
    [part] = validation["reviewed_2020_filing_parts"]
    first_path = _partition_paths(out, 2020)[transform.FILINGS]
    assert pq.read_metadata(first_path).num_rows == first_part_rows
    path = first_path.with_name("part-000001.parquet")
    assert part["object_key"] == path.relative_to(out / "generation").as_posix()
    assert part["sha256"] == _sha(path.read_bytes())
    physical_ids = pq.ParquetFile(path).read(columns=["filing_id"])["filing_id"]
    assert [(match["object_id"], match["row_index"]) for match in part["matches"]] == [
        (early_oid, early_index), (REPOST_OID, late_index),
    ]
    for match in part["matches"]:
        assert physical_ids[match["row_index"]].as_py() == match["object_id"]


@pytest.mark.parametrize(("defect", "error"), [
    ("wrong-generation", "generation digest differs"),
    ("wrong-result-rows", "Build result row totals differ from admitted generation"),
    ("row-total", "Population summary row totals differ from admitted generation"),
    ("archive", "differs from selected CT1 source"),
    ("member_name", "differs from selected CT1 source"),
    ("member_sha256", "differs from selected CT1 source"),
    ("archive_sha256", "differs from selected CT1 source"),
    ("missing", "Missing emitted reviewed filing"),
    ("duplicate", "Duplicate emitted reviewed filing"),
])
def test_reviewed_filing_audit_reads_admitted_parquet(tmp_path, monkeypatch, defect, error):
    first, later = _repost_xml()
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    build = generations.build_generation

    def stage(directory, **kwargs):
        # Inject a writer fault before sealing, so artifact admission checks the actual altered bytes.
        if defect == "row-total":
            [officers] = [p for p in kwargs["files"] if p.name == transform.OFFICERS]
            [part] = officers.rglob("*.parquet")
            table = pq.ParquetFile(part).read()
            pq.write_table(table.slice(0, table.num_rows - 1), part)
            return build(directory, **kwargs)

        [filings] = [p for p in kwargs["files"] if p.name == transform.FILINGS]
        [part] = filings.rglob("*.parquet")
        table = pq.ParquetFile(part).read()
        [row] = table.to_pylist()
        rows = [row]
        if defect == "missing":
            rows = []
        elif defect == "duplicate":
            rows.append(row)
        else:
            locator = json.loads(row["source_locator_json"])
            if defect == "archive":
                locator["archive"]["request_url"] = REPOST_NUMBERED
            elif defect == "archive_sha256":
                locator["archive_sha256"] = _sha(b"other archive")
            elif defect == "member_name":
                locator["member_name"] = "other.xml"
            else:
                locator["member_sha256"] = _sha(later)
            row["source_locator_json"] = json.dumps(locator)
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), part)
        return build(directory, **kwargs)

    if defect not in {"wrong-generation", "wrong-result-rows"}:
        monkeypatch.setattr(generations, "build_generation", stage)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    digest = _sha(b"another generation") if defect == "wrong-generation" else artifact.pin.artifact_digest
    rows = dict(summary["rows"])
    if defect == "wrong-result-rows":
        rows[transform.GRANTS] += 1
    if defect == "row-total":
        assert artifact.root["spec"]["tables"][f"{transform.OFFICERS}.parquet"]["rows"] == rows[transform.OFFICERS] - 1
    result = json.dumps({**_candidate_result(artifact, evidence, summary), "artifactDigest": digest, "rows": rows})
    run = _run_irs_workflow_candidate_validation(tmp_path, out, result)
    _assert_validation_refused(run, tmp_path, error)


def test_reviewed_filing_audit_rejects_malformed_result_rows(tmp_path, monkeypatch):
    first, later = _repost_xml()
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    rows = summary["rows"]
    assert rows[transform.FILINGS] == 1
    for case, wrong_rows, error in [
        ("float", {**rows, transform.FILINGS: 1.0}, "Build result row totals must be nonnegative integers"),
        ("bool", {**rows, transform.FILINGS: True}, "Build result row totals must be nonnegative integers"),
        ("negative", {**rows, transform.FILINGS: -1}, "Build result row totals must be nonnegative integers"),
        ("missing-table", {k: v for k, v in rows.items() if k != transform.FILINGS},
         "Build result row totals differ from admitted generation"),
        ("missing-rows", None, "Build result row totals must be nonnegative integers"),
    ]:
        result = {**_candidate_result(artifact, evidence, summary), "rows": wrong_rows}
        run_dir = tmp_path / case
        run = _run_irs_workflow_candidate_validation(run_dir, out, json.dumps(result))
        _assert_validation_refused(run, run_dir, error)


def test_reviewed_filing_audit_rejects_unreconciled_build_result(tmp_path, monkeypatch):
    first, later = _repost_xml()
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    out = tmp_path / "build"
    artifact, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    assert summary["years"]["2020"]["duplicate_reviewed_repost_oids"] == 1
    valid = _candidate_result(artifact, evidence, summary)
    for case, field, value in [
        ("empty-digest", "artifactDigest", ""),
        ("non-string-evidence", "sourceEvidence", 42),
        ("wrong-year", "submissionYears", [2019]),
        ("bool-year", "submissionYears", [True]),
        ("float-year", "submissionYears", [2020.0]),
        ("missing-years", "submissionYears", None),
        ("wrong-telemetry", "telemetry", {**summary["telemetry"], "peak_temp_zip_bytes": -1}),
        ("missing-telemetry", "telemetry", None),
    ]:
        result = dict(valid)
        if value is None:
            del result[field]
        else:
            result[field] = value
        run_dir = tmp_path / case
        run = _run_irs_workflow_candidate_validation(run_dir, out, json.dumps(result))
        _assert_validation_refused(run, run_dir, field)


def test_reviewed_filing_audit_rejects_replaced_admitted_part(tmp_path, monkeypatch):
    first, later = _repost_xml()
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    out = tmp_path / "build"
    _, evidence, _ = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport,
    )
    [event] = _reviewed_events(evidence)
    [pair] = event["pairs"]
    selections = {pair["object_id"]: irs990_reposts.SelectedFiling(
        event["first_archive"], pair["first_member_name"], pair["first_member_sha256"],
    )}
    generation = LocalMemberSource(out / "generation")
    admitted = admit_artifact(generation)
    assert irs990_reposts.verify_selected_filings(admitted, generation, selections)

    part = _partition_paths(out, 2020)[transform.FILINGS]
    original_inode = part.stat().st_ino
    replacement = part.with_suffix(".tmp")
    shutil.copyfile(part, replacement)
    os.replace(replacement, part)
    assert part.stat().st_ino != original_inode
    with pytest.raises(ValueError, match="2020 filing member changed since admission"):
        irs990_reposts.verify_selected_filings(admitted, generation, selections)


@pytest.mark.parametrize("scenario", [
    "reversed", "missing-pin", "missing-get-etag", "changed-pin", "changed-archive-bytes", "changed-index",
    "unreviewed-source", "990O", "adjacent_year", "xml_only_unindexed",
])
def test_reviewed_repost_requires_source_order_and_scope(tmp_path, monkeypatch, scenario):
    first, later = _repost_xml()
    numbered = _official_asset(2020, "download990xml_2020_1.zip") if scenario == "unreviewed-source" else REPOST_NUMBERED
    _, transport, manifest = _repost_sources(
        monkeypatch, first, later, numbered=numbered, label="990O" if scenario == "990O" else "990",
        match=scenario if scenario in {"adjacent_year", "xml_only_unindexed"} else "same_year",
    )
    entries = manifest["years"]["2020"]["archives"]
    entry = entries[1]
    if scenario == "reversed":
        entries.reverse()
    elif scenario == "missing-pin":
        del entry["etag"]
    elif scenario == "missing-get-etag":
        original_transport = transport

        def no_get_etag(request):
            response = original_transport.handle_request(request)
            if request.method == "GET" and str(request.url) == numbered:
                del response.headers["etag"]
            return response

        transport = httpx.MockTransport(no_get_etag)
    elif scenario == "changed-pin":
        etag, size, digest = irs990_reposts._ARCHIVES[numbered]
        monkeypatch.setitem(irs990_reposts._ARCHIVES, numbered, ('"different"', size, digest))
    elif scenario == "changed-archive-bytes":
        etag, size, digest = irs990_reposts._ARCHIVES[numbered]
        assert digest is not None
        monkeypatch.setitem(irs990_reposts._ARCHIVES, numbered, (etag, size, "0" * len(digest)))
    elif scenario == "changed-index":
        monkeypatch.setattr(pipeline, "_REVIEWED_2020_INDEX_SHA256", "sha256:" + "0" * 64)
    elif scenario == "unreviewed-source":
        monkeypatch.delitem(irs990_reposts._ARCHIVES, numbered)

    out = tmp_path / "built"
    _, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport, max_quarantined_ratio=1,
    )
    year = summary["years"]["2020"]
    assert year["quarantined_by_reason"] == {"conflicting_duplicate_oid": 1}
    assert year["duplicate_identical_oids"] == 0
    assert "duplicate_reviewed_repost_oids" not in year
    assert not _reviewed_events(evidence)
    [row] = _read_partitions(out, 2020)[transform.FILINGS]
    assert json.loads(row["source_locator_json"])["member_sha256"] == _sha(later if scenario == "reversed" else first)


@pytest.mark.parametrize(("change", "reason"), [
    ("data", "conflicting_duplicate_oid"),
    ("ordered-data", "conflicting_duplicate_oid"),
    ("business-whitespace", "conflicting_duplicate_oid"),
    ("other-header", "conflicting_duplicate_oid"),
    ("nested", "conflicting_duplicate_oid"),
    ("foreign-namespace", "conflicting_duplicate_oid"),
    ("meaningful-tail", "conflicting_duplicate_oid"),
    ("preserved-tail", "conflicting_duplicate_oid"),
    ("wrong-form", "parse_error"),
    ("malformed", "parse_error"),
    ("proof-read-failure", "conflicting_duplicate_oid"),
])
def test_reviewed_repost_requires_complete_ordered_xml_proof(tmp_path, monkeypatch, change, reason):
    first, later = _repost_xml()
    if change == "data":
        later = later.replace(b">00100<", b">00200<")
    elif change == "ordered-data":
        later = later.replace(b"<PersonNm>A</PersonNm><TitleTxt>Trustee</TitleTxt>",
                              b"<TitleTxt>Trustee</TitleTxt><PersonNm>A</PersonNm>")
    elif change == "business-whitespace":
        later = later.replace(b">Program<", b"> Program<")
    elif change == "other-header":
        later = later.replace(b"</ReturnHeader>", b"<ReturnTs>2020-01-01T00:00:00</ReturnTs></ReturnHeader>")
    elif change == "nested":
        later = later.replace(b"</Filer>", b"<Extra><BuildTS>nested</BuildTS></Extra></Filer>")
    elif change == "foreign-namespace":
        later = later.replace(b"</ReturnHeader>", b'<BuildTS xmlns="urn:other">foreign</BuildTS></ReturnHeader>')
    elif change == "meaningful-tail":
        later = later.replace(b"</BuildTS>\n", b"</BuildTS>text\n")
    elif change == "preserved-tail":
        first, later = (xml.replace(b"<ReturnHeader>", b'<ReturnHeader xml:space="preserve">') for xml in (first, later))
    elif change == "wrong-form":
        later = later.replace(b"IRS990>", b"IRS990EZ>")
    elif change == "malformed":
        later = later.removesuffix(b"</Return>")
    elif change == "proof-read-failure":
        def fail_proof(*args, **kwargs):
            raise source.IRS990Error("Synthetic proof parse failure")

        monkeypatch.setattr(irs990_reposts, "parse_xml", fail_proof)
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    out = tmp_path / "built"
    _, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport, max_quarantined_ratio=1,
    )
    assert summary["years"]["2020"]["quarantined_by_reason"] == {reason: 1}
    [row] = json.loads((out / "quarantined-anomalies.json").read_text())["rows"]
    assert row["member_sha256"] == _sha(later)
    if reason == "conflicting_duplicate_oid":
        assert row["existing_member_sha256"] == _sha(first)
    assert not _reviewed_events(evidence)


@pytest.mark.parametrize("exact_pair", [True, False])
def test_reviewed_range_archive_requires_exact_member_pair(tmp_path, monkeypatch, exact_pair):
    first, later = _repost_xml()
    calls = []
    _, transport, manifest = _repost_sources(monkeypatch, first, later, numbered=REPOST_RANGE, calls=calls)
    monkeypatch.setattr(irs990_reposts, "_RANGE_PAIRS", {
        REPOST_OID if exact_pair else LEGACY_ADJACENT: (_sha(first), _sha(later)),
    })
    out = tmp_path / "built"
    _, evidence, summary = pipeline.sync_build(
        manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport, max_quarantined_ratio=1,
    )
    year = summary["years"]["2020"]
    assert year.get("duplicate_reviewed_repost_oids", 0) == int(exact_pair)
    assert year["quarantined_count"] == int(not exact_pair)
    assert len(_reviewed_events(evidence)) == int(exact_pair)
    assert calls.count(("GET", LEGACY_ZIP_2020)) == calls.count(("GET", REPOST_RANGE)) == 1
    assert not list(out.glob(".zip-*"))


@pytest.mark.parametrize(("limit", "error"), [
    ({"max_quarantined_rows": 0}, "max_quarantined_rows=0 .*conflicting_duplicate_oid"),
    ({"max_quarantined_ratio": 0}, "max_quarantined_ratio=0.*conflicting_duplicate_oid"),
])
def test_unproven_reviewed_repost_still_enforces_quarantine_limits(tmp_path, monkeypatch, limit, error):
    first, later = _repost_xml()
    later = later.replace(b">00100<", b">00200<")
    _, transport, manifest = _repost_sources(monkeypatch, first, later)
    out = tmp_path / "failed"
    with pytest.raises(ValueError, match=error):
        pipeline.sync_build(manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport, **limit)
    assert not (out / "generation").exists()
    assert not list(out.glob(".zip-*"))


def test_sync_build_legacy_matches_preserve_fields_locators_and_counts(tmp_path, legacy_payloads):
    calls = []
    transport = _teos_transport(legacy_payloads, calls)
    manifest = pipeline.discover([2019, 2020], min_interval=0, transport=transport)
    out = tmp_path / "build"
    _, _, result = pipeline.sync_build(manifest, out, min_interval=0, transport=transport)
    assert sorted(url for method, url in calls if method == "GET") == sorted([source.DOWNLOADS_PAGE_URL, *legacy_payloads])

    rows = {year: _read_partitions(out, year) for year in (2019, 2020)}
    filings = {row["filing_id"]: row for tables in rows.values() for row in tables[transform.FILINGS]}
    assert set(filings) == {LEGACY_SAME, LEGACY_ADJACENT, LEGACY_XML_ONLY_NAMED, LEGACY_XML_ONLY_UNNAMED}
    assert filings[LEGACY_SAME]["submission_year"] == 2019
    adjacent = filings[LEGACY_ADJACENT]
    assert adjacent["submission_year"] == 2019
    assert adjacent["organization_name"] == "Literal CSV name  "
    assert adjacent["return_id"] == "0007"
    assert json.loads(adjacent["index_native_json"]) == _legacy_row(
        LEGACY_ADJACENT, TAXPAYER_NAME="Literal CSV name  ", RETURN_ID="0007", SUB_DATE="7/15/2020"
    )

    for oid, name in ((LEGACY_XML_ONLY_NAMED, "FIRST SECOND"), (LEGACY_XML_ONLY_UNNAMED, None)):
        xml_only = filings[oid]
        assert xml_only["submission_year"] == 2020
        assert xml_only["ein"] == "012345678"
        assert xml_only["organization_name"] == name
        assert xml_only["tax_period"] == "201812"
        assert xml_only["return_id"] is None
        assert xml_only["index_native_json"] is None

    for oid, filing in filings.items():
        year = filing["submission_year"]
        locator = json.loads(filing["source_locator_json"])
        assert locator["archive_year"] == year
        assert locator["member_name"] == f"{oid}_public.xml"
        zip_url = LEGACY_ZIP_2019 if year == 2019 else LEGACY_ZIP_2020
        assert locator["archive"]["request_url"] == zip_url
        assert locator["archive_sha256"] == "sha256:" + hashlib.sha256(legacy_payloads[zip_url]).hexdigest()
        with ZipFile(BytesIO(legacy_payloads[zip_url])) as archive:
            assert locator["member_sha256"] == "sha256:" + hashlib.sha256(archive.read(locator["member_name"])).hexdigest()
        for table in (transform.OFFICERS, transform.GRANTS):
            children = [row for row in rows[year][table] if row["filing_id"] == oid]
            assert len(children) == 2
            assert all(child["ein"] == filing["ein"] and child["submission_year"] == year for child in children)
            assert all(child["source_locator_json"] == filing["source_locator_json"] for child in children)
        if oid == LEGACY_SAME:
            assert (locator["index_match"], locator["index_year"], locator["index_row"]) == ("same_year", 2019, 1)
            assert locator["index"]["request_url"] == LEGACY_INDEX_2019
        elif oid == LEGACY_ADJACENT:
            assert (locator["index_match"], locator["index_year"], locator["index_row"]) == ("adjacent_year", 2020, 2)
            assert locator["index"]["request_url"] == LEGACY_INDEX_2020
        else:
            assert locator["index_match"] == "xml_only_unindexed"
            assert locator["index_year"] is locator["index_row"] is locator["index"] is None

    y19 = result["years"]["2019"]
    y20 = result["years"]["2020"]
    assert y19["admitted_by_index_match"] == {"same_year": 1, "adjacent_year": 1}
    assert y19["parsed_by_index_match"] == {"same_year": 1, "adjacent_year": 2}
    assert y19["duplicate_identical_oids"] == 1
    assert y19["archives"][0]["admitted_form990"] == 2
    assert y19["archives"][1]["duplicate_identical_oids"] == 1
    assert y19["archives"][1]["admitted_form990"] == 0
    assert y20["admitted_by_index_match"] == {"xml_only_unindexed": 2}
    assert y20["excluded_by_index_match"] == {"xml_only_unindexed": 3}
    assert y20["excluded_by_return_type"] == {"990EZ": 1, "990PF": 1, "990T": 1}
    assert y20["archives"][0]["excluded_by_index_match"] == y20["excluded_by_index_match"]
    assert y20["archives"][0]["excluded_by_return_type"] == y20["excluded_by_return_type"]
    assert result["quarantined_count"] == 0
    for year, meta in ((2019, y19), (2020, y20)):
        checkpoint = json.loads((out / "checkpoints" / f"{year}.json").read_text())
        assert checkpoint["index_matching"] == meta["index_matching"] == "2019-2020-archive-membership-v1"
        assert checkpoint["source_indexes"] == meta["source_indexes"]
        assert {
            value["url"]: value["sha256"] for value in meta["source_indexes"].values()
        } == {
            url: "sha256:" + hashlib.sha256(legacy_payloads[url]).hexdigest()
            for url in (LEGACY_INDEX_2019, LEGACY_INDEX_2020)
        }


def test_sync_build_legacy_missing_adjacent_index_and_dual_match_refuse(tmp_path, legacy_payloads):
    missing = {url: body for url, body in legacy_payloads.items() if url != LEGACY_INDEX_2020}
    with pytest.raises(source.IRS990Error, match="0 index CSVs for submission_year=2020"):
        pipeline.discover([2019], min_interval=0, transport=_teos_transport(missing))
    manifest = pipeline.discover([2019], min_interval=0, transport=_teos_transport(legacy_payloads))
    del manifest["legacy_indexes"]["2020"]
    with pytest.raises(ValueError, match="requires both index_2019.csv and index_2020.csv"):
        pipeline.sync_build(manifest, tmp_path / "missing", offline=True)

    legacy_payloads[LEGACY_INDEX_2020] = _csv_bytes([_legacy_row(LEGACY_SAME), _legacy_row(LEGACY_ADJACENT)])
    transport = _teos_transport(legacy_payloads)
    manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    out = tmp_path / "dual"
    with pytest.raises(ValueError, match="Fatal IRS Form 990 archive anomaly.*ambiguous_index_match"):
        pipeline.sync_build(manifest, out, min_interval=0, transport=transport, max_quarantined_ratio=1)
    assert not (out / "generation").exists()
    assert not list(out.glob(".zip-spool-*"))


def test_xml_only_interpretation_requires_legacy_archive_stream_metadata():
    xml_only = source.scan_form990_return(_legacy_xml(), filing=None, locator={})
    for year in (2019, 2021):
        with pytest.raises(ValueError, match="Missing native index outside a validated legacy"):
            transform.interpret({**xml_only, "submission_year": year, "object_id": LEGACY_SAME})


def test_legacy_archive_counts_malformed_members_and_conflicting_reposts(tmp_path, legacy_payloads):
    xml = _legacy_xml()
    with ZipFile(BytesIO(legacy_payloads[LEGACY_ZIP_2019])) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    legacy_payloads[LEGACY_ZIP_2019] = _zip_bytes({
        **members,
        f"nested/{LEGACY_SAME}_public.xml": xml,
        "201900019349300008_public.xml": xml.replace(b"2018-12-31", b"2018-02-30"),
        "201900019349300009_public.xml": xml.replace(b">990</ReturnTypeCd>", b">990EZ</ReturnTypeCd>"),
        "201900019349300010_public.xml": xml.replace(b"<EIN>012345678</EIN>", b"<EIN>123</EIN>"),
    })
    legacy_payloads[LEGACY_REPOST_2019] = _zip_bytes({
        f"{LEGACY_ADJACENT}_public.xml": xml.replace(b">00100<", b">00200<"),
    })
    transport = _teos_transport(legacy_payloads)
    manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    out = tmp_path / "build"
    _, _, result = pipeline.sync_build(manifest, out, min_interval=0, transport=transport, max_quarantined_ratio=1)
    year = result["years"]["2019"]
    assert year["quarantined_by_reason"] == {"conflicting_duplicate_oid": 1, "duplicate_member_oid": 1, "parse_error": 3}
    assert year["archives"][0]["anomalies_by_reason"] == {"duplicate_member_oid": 1, "parse_error": 3}
    assert year["archives"][1]["transform_anomalies_by_reason"] == {"conflicting_duplicate_oid": 1}
    assert year["duplicate_identical_oids"] == 0
    assert year["excluded_by_return_type"] == {}
    filing = next(row for row in _read_partitions(out, 2019)[transform.FILINGS] if row["filing_id"] == LEGACY_ADJACENT)
    assert filing["revenue_raw"] == "00100"


@pytest.mark.parametrize("form_990_first", [True, False])
def test_legacy_xml_only_990_and_non_990_reposts_refuse_in_both_zip_orders(tmp_path, legacy_payloads, form_990_first):
    member_name = f"{LEGACY_XML_ONLY_NAMED}_public.xml"
    xml = _legacy_xml()
    ez = xml.replace(b">990</ReturnTypeCd>", b">990EZ</ReturnTypeCd>").replace(b"IRS990>", b"IRS990EZ>")
    first, second = (xml, ez) if form_990_first else (ez, xml)
    legacy_payloads[LEGACY_ZIP_2019] = _zip_bytes({member_name: first})
    legacy_payloads[LEGACY_REPOST_2019] = _zip_bytes({member_name: second})
    transport = _teos_transport(legacy_payloads)
    manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    out = tmp_path / "mixed-repost"

    # Flush each filing immediately to test the case where the first ZIP has already emitted rows.
    with pytest.raises(ValueError, match=f"conflicting_duplicate_oid.*990EZ.*{LEGACY_XML_ONLY_NAMED}"):
        pipeline.sync_build(
            manifest, out, min_interval=0, transport=transport, batch_size=1, max_quarantined_ratio=1,
        )
    assert not list((out / "candidate").rglob("*.parquet"))
    assert not (out / "generation").exists()


@pytest.mark.parametrize("identical", [True, False])
@pytest.mark.parametrize("retained_archives", [True, False])
@pytest.mark.parametrize("zip_bytes", [_zip_bytes, _deflate64_zip_bytes], ids=["stored", "deflate64"])
def test_legacy_xml_only_non_990_reposts_deduplicate_or_quarantine(
    tmp_path, legacy_payloads, identical, retained_archives, zip_bytes,
):
    member_name = f"{LEGACY_XML_ONLY_NAMED}_public.xml"
    xml = _legacy_xml()
    ez = xml.replace(b">990</ReturnTypeCd>", b">990EZ</ReturnTypeCd>").replace(b"IRS990>", b"IRS990EZ>")
    repost = ez if identical else ez.replace(b">00100<", b">00200<")
    legacy_payloads[LEGACY_ZIP_2019] = zip_bytes({f"{LEGACY_SAME}_public.xml": xml, member_name: ez})
    legacy_payloads[LEGACY_REPOST_2019] = zip_bytes({member_name: repost})
    calls = []
    transport = _teos_transport(legacy_payloads, calls)
    manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    raw = tmp_path / "raw"
    if retained_archives:
        store = CentralRawArchiveStore(raw)
        for entry in manifest["years"]["2019"]["archives"]:
            body = legacy_payloads[entry["url"]]
            entry["sha256"] = "sha256:" + hashlib.sha256(body).hexdigest()
            store.put_blob(entry["sha256"], len(body), [body])
    out = tmp_path / "excluded-repost"
    _, _, result = pipeline.sync_build(
        manifest, out, archive_root=raw, min_interval=0, transport=transport, max_quarantined_ratio=1,
    )

    year = result["years"]["2019"]
    assert year["excluded_by_return_type"] == {"990EZ": 1}
    assert year["excluded_by_index_match"] == {"xml_only_unindexed": 1}
    first, second = year["archives"]
    assert first["excluded_by_return_type"] == second["excluded_by_return_type"] == {"990EZ": 1}
    assert first["duplicate_identical_oids"] == 0
    assert year["duplicate_identical_oids"] == second["duplicate_identical_oids"] == int(identical)
    expected_anomalies = {} if identical else {"conflicting_duplicate_oid": 1}
    assert year["quarantined_by_reason"] == second["transform_anomalies_by_reason"] == expected_anomalies
    assert [row["filing_id"] for row in _read_partitions(out, 2019)[transform.FILINGS]] == [LEGACY_SAME]
    for url in (LEGACY_ZIP_2019, LEGACY_REPOST_2019):
        assert calls.count(("GET", url)) == (0 if retained_archives else 2)
    assert not list(out.glob(".zip-*"))
    if not identical:
        [quarantined] = json.loads((out / "quarantined-anomalies.json").read_text())["rows"]
        assert quarantined["object_id"] == LEGACY_XML_ONLY_NAMED
        assert quarantined["excluded_return_type"] == "990EZ"
        assert quarantined["member_sha256"] == "sha256:" + hashlib.sha256(repost).hexdigest()
        assert quarantined["existing_member_sha256"] == "sha256:" + hashlib.sha256(ez).hexdigest()


def test_modern_unindexed_member_remains_quarantined(tmp_path, monkeypatch):
    index_url, index, archives = _year_fixture(2021)
    [(archive_url, body)] = archives.items()
    with ZipFile(BytesIO(body)) as archive:
        members = {name: archive.read(name) for name in archive.namelist()}
    members[f"{LEGACY_XML_ONLY_NAMED}_public.xml"] = _legacy_xml()
    transport = _teos_transport({index_url: index, archive_url: _zip_bytes(members)})
    manifest = pipeline.discover([2021], min_interval=0, transport=transport)
    assert "legacy_indexes" not in manifest
    reader = source.iter_archive_returns

    def modern_reader(*args, **kwargs):
        assert not {"archive_url", "archive_year", "secondary_index_by_oid", "allow_xml_only", "yield_skipped"} & kwargs.keys()
        return reader(*args, **kwargs)

    monkeypatch.setattr(source, "iter_archive_returns", modern_reader)
    _, _, result = pipeline.sync_build(
        manifest, tmp_path / "modern", min_interval=0, transport=transport, max_quarantined_ratio=0.5
    )
    modern = result["years"]["2021"]
    assert modern["rows"][transform.FILINGS] == 1
    assert modern["quarantined_by_reason"] == {"unindexed_member": 1}
    assert modern["archives"][0]["anomalies_by_reason"] == {"unindexed_member": 1}
    assert "index_matching" not in modern


def test_legacy_carry_forward_checks_both_fingerprints_and_reuses_retained_csvs(tmp_path, legacy_payloads):
    modern_url, modern_index, modern_archives = _year_fixture(2026)
    legacy_payloads.update({modern_url: modern_index, **modern_archives})
    calls = []
    transport = _teos_transport(legacy_payloads, calls)
    raw = tmp_path / "raw"
    prior = tmp_path / "prior"
    manifest = pipeline.discover([2019, 2026], min_interval=0, transport=transport)
    _, _, prior_summary = pipeline.sync_build(manifest, prior, archive_root=raw, min_interval=0, transport=transport)
    prior_generation = prior / "generation"
    prior_summary_path = prior / "irs990-population-summary.json"

    # Add 2020 while 2019 and 2026 carry forward as exact bytes.
    calls.clear()
    manifest_2020 = pipeline.discover([2020], min_interval=0, transport=transport)
    carried = tmp_path / "carried"
    _, _, result = pipeline.sync_build(
        manifest_2020, carried, carry_forward_summary=prior_summary_path, transport=transport,
        carry_forward_generation=prior_generation, archive_root=raw, min_interval=0,
    )
    assert result["years"]["2019"]["mode"] == result["years"]["2026"]["mode"] == "carried_forward_unlisted"
    assert [url for method, url in calls if method == "GET"] == [
        source.DOWNLOADS_PAGE_URL, LEGACY_INDEX_2019, LEGACY_INDEX_2020, LEGACY_ZIP_2020,
    ]
    for year in (2019, 2026):
        for table, path in _partition_paths(carried, year).items():
            assert path.read_bytes() == _partition_paths(prior, year)[table].read_bytes()
            assert pq.read_schema(path).equals(transform.SCHEMAS[table], check_metadata=True)

    # The shared index is a dependency of the unlisted year, even when its own index and ZIPs are unchanged.
    changed = {
        **legacy_payloads,
        LEGACY_INDEX_2020: _csv_bytes([_legacy_row("202000019349300001"), _legacy_row(LEGACY_ADJACENT, RETURN_ID="9999")]),
    }
    changed_transport = _teos_transport(changed)
    changed_manifest = pipeline.discover([2020], min_interval=0, transport=changed_transport)
    out = tmp_path / "shared-index-changed"
    with pytest.raises(ValueError, match="unlisted closed year 2019.*include 2019 in discovery"):
        pipeline.sync_build(
            changed_manifest, out, carry_forward_summary=prior_summary_path, transport=changed_transport,
            carry_forward_generation=prior_generation, archive_root=raw, min_interval=0,
        )
    assert not (out / "generation").exists()

    # Verified retained CSVs let a pinned legacy year carry offline.
    calls.clear()
    unchanged_manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    pinned_manifest = json.loads(json.dumps(unchanged_manifest))
    for key, entry in pinned_manifest["legacy_indexes"].items():
        pin = prior_summary["years"]["2019"]["source_indexes"][key]["sha256"]
        entry["sha256"] = pin
        if key in pinned_manifest["years"]:
            pinned_manifest["years"][key]["index"]["sha256"] = pin
    _, _, unchanged = pipeline.sync_build(
        pinned_manifest, tmp_path / "unchanged", carry_forward_summary=prior_summary_path,
        carry_forward_generation=prior_generation, archive_root=raw, offline=True,
    )
    assert unchanged["years"]["2019"]["mode"] == "carried_forward"
    assert [url for method, url in calls if method == "GET"] == [source.DOWNLOADS_PAGE_URL]

    modern_manifest = pipeline.discover([2026], min_interval=0, transport=transport)
    _, _, modern_only = pipeline.sync_build(
        modern_manifest, tmp_path / "modern-only", carry_forward_summary=prior_summary_path,
        carry_forward_generation=prior_generation, archive_root=raw, offline=True,
    )
    assert modern_only["years"]["2019"]["mode"] == "carried_forward_unlisted"
    assert modern_only["years"]["2026"]["mode"] == "carried_forward"
    with pytest.raises(ValueError, match="unlisted closed year 2019.*include 2019 in discovery"):
        pipeline.sync_build(
            modern_manifest, tmp_path / "modern-only-changed-index", carry_forward_summary=prior_summary_path,
            carry_forward_generation=prior_generation, archive_root=raw, min_interval=0, transport=changed_transport,
        )
    assert not (tmp_path / "modern-only-changed-index" / "generation").exists()

    assert prior_summary["years"]["2019"]["index_matching"] == pipeline.LEGACY_INDEX_MATCHING
    for defect in ("missing_marker", "missing_secondary", "truncated"):
        stale_path = tmp_path / f"{defect}.json"
        stale = json.loads(json.dumps(prior_summary))
        if defect == "missing_marker":
            del stale["years"]["2019"]["index_matching"]
        elif defect == "missing_secondary":
            del stale["years"]["2019"]["source_indexes"]["2020"]
        else:
            stale["truncated"] = True
        stale_path.write_text(json.dumps(stale))
        with pytest.raises(ValueError, match="unlisted closed year 2019.*include 2019 in discovery"):
            pipeline.sync_build(
                manifest_2020, tmp_path / f"{defect}-unlisted",
                carry_forward_summary=stale_path, transport=transport,
                carry_forward_generation=prior_generation, archive_root=raw, min_interval=0,
            )
        _, _, rebuilt = pipeline.sync_build(
            unchanged_manifest, tmp_path / f"{defect}-requested",
            carry_forward_summary=stale_path, transport=transport,
            carry_forward_generation=prior_generation, archive_root=raw, min_interval=0,
        )
        assert rebuilt["years"]["2019"]["mode"] == "built"
        assert rebuilt["years"]["2026"]["mode"] == "carried_forward_unlisted"


@pytest.mark.parametrize("years", [(2019, 2020), (2020,)])
@pytest.mark.parametrize("with_etag", [True, False], ids=["same-etag", "no-etag"])
def test_legacy_carry_forward_refreshes_cached_csvs_when_headers_match(tmp_path, legacy_payloads, years, with_etag):
    original = legacy_payloads[LEGACY_INDEX_2020]
    changed = original.replace(b"0007", b"0008")
    assert original != changed and len(original) == len(changed)
    calls = []
    upstream = _teos_transport(legacy_payloads, calls)
    index_etag = '"unchanged"'

    def handler(request):
        response = upstream.handle_request(request)
        if str(request.url) in (LEGACY_INDEX_2019, LEGACY_INDEX_2020):
            if with_etag:
                response.headers["etag"] = index_etag
            else:
                del response.headers["etag"]
        return response

    transport = httpx.MockTransport(handler)
    prior = tmp_path / "prior"
    raw = tmp_path / "raw"
    prior_manifest = pipeline.discover([2019, 2020], min_interval=0, transport=transport)
    _, _, prior_summary = pipeline.sync_build(prior_manifest, prior, archive_root=raw, min_interval=0, transport=transport)
    old_indexes = prior_summary["years"]["2019"]["source_indexes"]
    legacy_payloads[LEGACY_INDEX_2020] = changed
    manifest = pipeline.discover(years, min_interval=0, transport=transport)
    store = CentralRawArchiveStore(raw)
    for key, entry in manifest["legacy_indexes"].items():
        old = old_indexes[key]
        assert entry.get("etag") == old["etag"] == (index_etag if with_etag else None)
        assert entry["content_length"] == old["byte_size"]
        assert store.describe_blob(old["sha256"], old["byte_size"])["encoding"] == "raw"

    calls.clear()
    out = tmp_path / "actual"

    def build_actual():
        return pipeline.sync_build(
            manifest, out, archive_root=raw,
            carry_forward_generation=prior / "generation",
            carry_forward_summary=prior / "irs990-population-summary.json",
            min_interval=0, transport=transport,
        )

    if years == (2020,):
        with pytest.raises(ValueError, match="unlisted closed year 2019.*include 2019 in discovery"):
            build_actual()
        assert calls == [("GET", LEGACY_INDEX_2019), ("GET", LEGACY_INDEX_2020)]
        assert not list((out / "candidate").rglob("*.parquet"))
        assert not (out / "generation").exists()
        return

    _, _, result = build_actual()
    assert calls[:2] == [("GET", LEGACY_INDEX_2019), ("GET", LEGACY_INDEX_2020)]
    assert result["years"]["2019"]["mode"] == result["years"]["2020"]["mode"] == "built"
    resolved = result["years"]["2019"]["source_indexes"]
    assert resolved == result["years"]["2020"]["source_indexes"]
    assert resolved["2019"] == old_indexes["2019"]
    assert resolved["2020"]["sha256"] == "sha256:" + hashlib.sha256(changed).hexdigest()
    assert resolved["2020"]["sha256"] != old_indexes["2020"]["sha256"]
    adjacent = next(row for row in _read_partitions(out, 2019)[transform.FILINGS] if row["filing_id"] == LEGACY_ADJACENT)
    assert adjacent["return_id"] == "0008"


def test_archive_sha_pin_prevents_carry_forward_even_when_headers_match(tmp_path):
    index_url, index, archives = _year_fixture(2021)
    [(archive_url, original_zip)] = archives.items()
    transport = _teos_transport({index_url: index, **archives})
    manifest = pipeline.discover([2021], min_interval=0, transport=transport)
    prior = tmp_path / "prior"
    raw = tmp_path / "raw"
    pipeline.sync_build(manifest, prior, archive_root=raw, min_interval=0, transport=transport)

    with ZipFile(BytesIO(original_zip)) as archive:
        [(name, body)] = [(name, archive.read(name)) for name in archive.namelist()]
    changed_zip = _zip_bytes({name: body.replace(b">00100<", b">00200<")})
    assert len(changed_zip) == len(original_zip) and changed_zip != original_zip
    changed_sha = "sha256:" + hashlib.sha256(changed_zip).hexdigest()
    CentralRawArchiveStore(raw).put_blob(changed_sha, len(changed_zip), [changed_zip])
    archive_entry = manifest["years"]["2021"]["archives"][0]
    assert archive_entry["url"] == archive_url
    archive_entry["sha256"] = changed_sha

    out = tmp_path / "changed-archive"
    _, _, result = pipeline.sync_build(
        manifest, out, archive_root=raw, offline=True,
        carry_forward_generation=prior / "generation",
        carry_forward_summary=prior / "irs990-population-summary.json",
    )
    assert result["years"]["2021"]["mode"] == "built"
    assert result["years"]["2021"]["source_archives"][0]["sha256"] == changed_sha
    [filing] = _read_partitions(out, 2021)[transform.FILINGS]
    assert filing["revenue_raw"] == "00200"


@pytest.mark.parametrize("kind", ["index", "archive"])
def test_download_refuses_manifest_digest_mismatch_after_cache_miss(tmp_path, legacy_payloads, kind):
    calls = []
    transport = _teos_transport(legacy_payloads, calls)
    manifest = pipeline.discover([2019], min_interval=0, transport=transport)
    pinned = manifest["legacy_indexes"]["2020"] if kind == "index" else manifest["years"]["2019"]["archives"][0]
    pinned["sha256"] = "sha256:" + "a" * 64
    out = tmp_path / "wrong-pin"

    with pytest.raises(source.IRS990Error, match=f"IRS {kind} digest differs from manifest for {pinned['url']}"):
        pipeline.sync_build(manifest, out, archive_root=tmp_path / "raw", min_interval=0, transport=transport)
    assert ("GET", pinned["url"]) in calls
    assert not list(out.glob(".zip-spool-*"))
    assert not (out / "generation").exists()


@pytest.mark.parametrize("carry_modern", [False, True])
def test_cross_year_filing_id_collision_refuses_before_seal(tmp_path, legacy_payloads, carry_modern):
    # A modern indexed member has the same bytes and ID as a legacy XML-only member.
    oid = LEGACY_XML_ONLY_UNNAMED
    modern_index = _official_asset(2021, "index_2021.csv")
    modern_zip = _official_asset(2021, "2021_TEOS_XML_01A.zip")
    legacy_payloads.update({
        modern_index: _csv_bytes([_legacy_row(oid, RETURN_TYPE="990", SUB_DATE="2021")]),
        modern_zip: _zip_bytes({f"{oid}_public.xml": _legacy_xml()}),
    })
    transport = _teos_transport(legacy_payloads)
    prior_args = {}
    if carry_modern:
        prior = tmp_path / "prior"
        prior_manifest = pipeline.discover([2021], min_interval=0, transport=transport)
        pipeline.sync_build(prior_manifest, prior, min_interval=0, transport=transport)
        prior_args = {
            "carry_forward_generation": prior / "generation",
            "carry_forward_summary": prior / "irs990-population-summary.json",
        }

    out = tmp_path / "collision"
    years = [2020] if carry_modern else [2020, 2021]
    manifest = pipeline.discover(years, min_interval=0, transport=transport)
    with pytest.raises(ValueError, match=f"Duplicate IRS filing_id {oid}.*2020–2021"):
        pipeline.sync_build(manifest, out, min_interval=0, transport=transport, **prior_args)
    assert not (out / "generation").exists()


@pytest.mark.parametrize(
    ("table", "defect", "message"),
    [
        (transform.OFFICERS, "duplicate", "Duplicate IRS child key"),
        (transform.GRANTS, "wrong_year", "Missing same-year IRS filing parent"),
        (transform.GRANTS, "wrong_ein", "Missing same-year IRS filing parent"),
    ],
)
def test_generation_gate_validates_carried_child_keys_and_same_year_parents(tmp_path, table, defect, message):
    import pyarrow as pa

    url, index, archives = _year_fixture(2021)
    transport = _teos_transport({url: index, **archives})
    manifest = pipeline.discover([2021], min_interval=0, transport=transport)
    prior = tmp_path / "prior"
    pipeline.sync_build(manifest, prior, min_interval=0, transport=transport)
    path = _partition_paths(prior, 2021)[table]
    rows = pq.ParquetFile(path).read().to_pylist()
    if defect == "duplicate":
        rows.append(rows[0])
    elif defect == "wrong_year":
        rows[0]["submission_year"] = 2020
    else:
        rows[0]["ein"] = "000000000"
    pq.write_table(pa.Table.from_pylist(rows, schema=transform.SCHEMAS[table]), path)

    out = tmp_path / "refused"
    with pytest.raises(ValueError, match=message):
        pipeline.sync_build(
            manifest, out, offline=True,
            carry_forward_generation=prior / "generation",
            carry_forward_summary=prior / "irs990-population-summary.json",
        )
    assert not (out / "generation").exists()


@pytest.mark.parametrize(
    ("table", "key", "value"),
    [
        (table, key, value)
        for table in transform.SCHEMAS
        for key, value in (("filing_id", None), ("filing_id", ""), ("ein", None), ("ein", ""), ("submission_year", None))
    ] + [(table, "entry_ordinal", None) for table in (transform.OFFICERS, transform.GRANTS)],
)
def test_generation_gate_refuses_missing_key_values(tmp_path, table, key, value):
    import pyarrow as pa

    candidate = tmp_path / "candidate"
    filing = {"filing_id": OID, "ein": INDEX["EIN"], "submission_year": 2021}
    for name, schema in transform.SCHEMAS.items():
        rows = []
        if name == transform.FILINGS or name == table:
            row = {**filing, "entry_ordinal": 1}
            if name == table:
                row[key] = value
            rows.append(row)
        dest = candidate / name / "submission_year=2021" / "part-000000.parquet"
        dest.parent.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), dest)

    with pytest.raises(ValueError, match=f"Missing IRS key in {table}"):
        pipeline._validate_generation_keys(candidate)


def test_retained_irs_legacy_xml_witnesses(tmp_path):
    # Original IRS members, repacked for offline testing with a one-row index excerpt.
    fixtures = Path(__file__).parent / "fixtures" / "irs990_legacy"
    provenance = json.loads((fixtures / "provenance.json").read_text())
    by_archive = {}
    with ZipFile(fixtures / "members.zip") as archive:
        for witness in provenance["members"]:
            name = witness["member_name"]
            body = archive.read(name)
            assert len(body) == witness["bytes"]
            assert "sha256:" + hashlib.sha256(body).hexdigest() == witness["member_sha256"]
            by_archive.setdefault(witness["archive_url"], {})[name] = body

    payloads = {
        LEGACY_INDEX_2019: _csv_bytes([_legacy_row(LEGACY_SAME)]),
        LEGACY_INDEX_2020: _csv_bytes([provenance["cross_year_index_row"]]),
        **{url: _zip_bytes(members) for url, members in by_archive.items()},
    }
    transport = _teos_transport(payloads)
    manifest = pipeline.discover([2019, 2020], min_interval=0, transport=transport)
    out = tmp_path / "witnesses"
    _, _, result = pipeline.sync_build(manifest, out, min_interval=0, transport=transport)
    [adjacent] = _read_partitions(out, 2019)[transform.FILINGS]
    assert adjacent["filing_id"] == "201900529349300110"
    assert adjacent["ein"] == "341265529"
    assert adjacent["organization_name"] == "ASHLAND COUNTY RESIDENTIAL SERVICES"
    assert adjacent["return_id"] == "17219645"
    locator = json.loads(adjacent["source_locator_json"])
    assert locator["index_year"] == 2020
    assert locator["index_match"] == "adjacent_year"
    [xml_only] = _read_partitions(out, 2020)[transform.FILINGS]
    assert xml_only["filing_id"] == "202000109349300300"
    assert xml_only["return_id"] is xml_only["index_native_json"] is None
    assert json.loads(xml_only["source_locator_json"])["index_match"] == "xml_only_unindexed"
    assert result["years"]["2020"]["excluded_by_return_type"] == {"990EZ": 1}
    assert result["quarantined_count"] == 0


def test_irs990_arrow_schema_parity_with_live_modern_partitions():
    # Snapshots of the ordered field names, Arrow types, and nullability at dc4e7de66.
    expected = {
        "irs990_filings": "6148880d53627e783a9abb36865d9367f1c0eaf551cd1a49b983fa9918cbf340",
        "irs990_officers": "ac2fcc667d89e9bf969c4cefb8919be838ab3cf035fded7a8ed20a265ef0d8b0",
        "irs990_grants": "c03d3cd586f77f694a9d1d45fb03b0795e3f658580a9eb2d21b68413a56f0477",
    }
    assert {
        table: hashlib.sha256(json.dumps([(f.name, str(f.type), f.nullable) for f in schema]).encode()).hexdigest()
        for table, schema in transform.SCHEMAS.items()
    } == expected
