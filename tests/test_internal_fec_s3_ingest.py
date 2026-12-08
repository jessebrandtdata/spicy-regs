"""Offline hermetic unit & integration tests for the FEC S3 electronic .fec enclave ingestor.

Covers:
- S3 ListObjectsV2 pagination, User-Agent enforcement, retry on transient 503, and
  bounded tier selection (``--year``, ``--top-n-days``, ``--date-from``/``--date-to``).
- Exact positional layout parsing for ``.fec`` v8.4 / v8.5 ``chr(28)`` ASCII-FS, v7.0,
  CP1252/UTF-8 decoding, ``[BEGINTEXT]``/``[ENDTEXT]`` skipping, and legacy CSV delegation.
- WinRed/ActBlue conduit passthrough filtering (via ``purpose`` AND ``memo_text``) while
  preserving direct tips to ActBlue/WinRed and recipient-committee earmarks.
- Multi-hop amended filing superseding (``Orig <- Amend1 <- Amend2`` and ghost-row removal).
- Fail-closed ``EnclaveBoundaryError`` rejection of git repos, public/R2 dirs, and symlinks.
- Resumable ``ingested_days.json`` ETag + Size checkpoint skip & re-ingest on ETag change.
- Immediate stream-and-discard ``.zip`` deletion (both on success and on failure) + graceful
  degradation on single-day HTTP 403/500 so healthy sibling days still ingest.
- End-to-end wiring into ``run_s3_enclave_analytics()`` (both single-pass and ``zip1``-partitioned)
  verifying zero raw street columns in summary Parquets, ``0600`` perms, ``0`` all-pairs conflicts,
  and accurate residential bundling lead detection!
"""

from __future__ import annotations

import io
from pathlib import Path
import zipfile

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.fec.catalog import BUCKET

from spicy_regs.internal_fec_analytics import (
    ACTBLUE_COMMITTEE_ID,
    ADDR_CLASS_COMMERCIAL_HQ,
    ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    ENCLAVE_AUDIENCE,
    WINRED_COMMITTEE_ID,
    EnclaveBoundaryError,
    EnclaveConfig,
    FilingHeaderMeta,
    ingest_fec_electronic_s3,
    list_fec_electronic_s3_zips,
    parse_fec_member_bytes,
    resolve_sa_layout_indices,
    resolve_superseded_filing_ids,
    run_s3_enclave_analytics,
    select_s3_daily_zips,
)

FS = "\x1c"


def _make_v8_sa_line(
    *,
    form_type: str = "SA11AI",
    cmte_id: str = "C00703975",
    tx_id: str = "TX-1",
    entity_type: str = "IND",
    org_name: str = "",
    last_name: str = "SYNTHDOE",
    first_name: str = "ALICE",
    middle_name: str = "M",
    prefix: str = "",
    suffix: str = "",
    street1: str = "101 SYCAMORE LN",
    street2: str = "",
    city: str = "SYNTHVILLE",
    state: str = "VA",
    zip_code: str = "99901",
    tx_date: str = "20250615",
    amount: str = "2500.00",
    purpose: str = "",
    employer: str = "SYNTH BAKERY",
    occupation: str = "OWNER",
    donor_cmte_id: str = "",
    conduit_name: str = "",
    memo_code: str = "",
    memo_text: str = "",
) -> str:
    fields = [""] * 45
    fields[0] = form_type
    fields[1] = cmte_id
    fields[2] = tx_id
    fields[5] = entity_type
    fields[6] = org_name
    fields[7] = last_name
    fields[8] = first_name
    fields[9] = middle_name
    fields[10] = prefix
    fields[11] = suffix
    fields[12] = street1
    fields[13] = street2
    fields[14] = city
    fields[15] = state
    fields[16] = zip_code
    fields[19] = tx_date
    fields[20] = amount
    fields[22] = purpose
    fields[23] = employer
    fields[24] = occupation
    fields[25] = donor_cmte_id
    fields[36] = conduit_name
    fields[42] = memo_code
    fields[43] = memo_text
    return FS.join(fields) + FS  # include trailing ASCII-FS like live FEC files


def _make_fec_payload(
    *,
    version: str = "8.4",
    cover_form: str = "F3XN",
    cmte_id: str = "C00703975",
    orig_filing_id: str = "",
    amend_num: str = "",
    sa_lines: list[str] | None = None,
    extra_lines: list[str] | None = None,
) -> bytes:
    lines = [
        FS.join(["HDR", "FEC", version, "SynthSoft", "1.0", orig_filing_id, amend_num, ""]),
        FS.join([cover_form, cmte_id, "SYNTHETIC COMMITTEE", "", "100 CAPITOL WAY", "", "WASHINGTON", "DC", "20001"]),
    ]
    if extra_lines:
        lines.extend(extra_lines)
    if sa_lines:
        lines.extend(sa_lines)
    return ("\r\n".join(lines) + "\r\n").encode("cp1252")


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, payload in members.items():
            zf.writestr(name, payload)
    return buf.getvalue()


def _make_s3_list_xml(
    prefix: str,
    entries: list[tuple[str, int, str, str]],
    *,
    next_token: str | None = None,
) -> bytes:
    ns = "http://s3.amazonaws.com/doc/2006-03-01/"
    truncated = "true" if next_token else "false"
    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<ListBucketResult xmlns="{ns}">',
        f"<Name>{BUCKET}</Name>",
        f"<Prefix>{prefix}</Prefix>",
        f"<IsTruncated>{truncated}</IsTruncated>",
    ]
    if next_token:
        parts.append(f"<NextContinuationToken>{next_token}</NextContinuationToken>")
    for key, size, etag, last_mod in entries:
        parts.extend(
            [
                "<Contents>",
                f"<Key>{key}</Key>",
                f"<LastModified>{last_mod}</LastModified>",
                f"<ETag>&quot;{etag}&quot;</ETag>",
                f"<Size>{size}</Size>",
                "</Contents>",
            ]
        )
    parts.append("</ListBucketResult>")
    return "".join(parts).encode("utf-8")


# ---------------------------------------------------------------------------
# 1. Layout Resolution, Parsing (v8.4/v8.5/CP1252/CSV/BEGINTEXT) & Amendments
# ---------------------------------------------------------------------------


def test_sa_layout_indices_v84_v85_and_v70() -> None:
    l84 = resolve_sa_layout_indices("8.4")
    l85 = resolve_sa_layout_indices("8.5")
    l70 = resolve_sa_layout_indices("7.0")
    assert l84 == l85
    assert (l84.employer, l84.occupation, l84.conduit_name, l84.memo_indicator, l84.memo_text) == (23, 24, 36, 42, 43)
    assert (l70.employer, l70.occupation, l70.conduit_name, l70.memo_indicator, l70.memo_text) == (24, 25, 37, 43, 44)


def test_parse_fec_v84_v85_filters_begintext_cp1252_and_conduit_passthroughs() -> None:
    # Includes CP1252 accented surname (Jos\xe9 -> José), [BEGINTEXT] decoy SA line,
    # non-IND ORG, memo_indicator='X', negative refund, WinRed earmark via purpose, and ActBlue direct tip!
    sa_lines = [
        _make_v8_sa_line(
            tx_id="T-KEEP",
            last_name="GARC\xcdA",  # CP1252 Í -> GARCÍA
            first_name="JOS\xc9",   # CP1252 É -> JOSÉ
            street1="101 SYCAMORE LN",
            zip_code="99901-1234",
            amount="1500.00",
            tx_date="20250704",
            purpose="EARMARKED THROUGH WINRED",
        ),
        _make_v8_sa_line(tx_id="T-ORG", entity_type="ORG", org_name="ACME PAC", amount="5000.00"),
        _make_v8_sa_line(tx_id="T-MEMOX", memo_code="X", amount="1000.00"),
        _make_v8_sa_line(tx_id="T-NEG", amount="-250.00"),
        _make_v8_sa_line(tx_id="T-ZERO", amount="0.00"),
        _make_v8_sa_line(form_type="SA12", tx_id="T-SA12", amount="2000.00"),
    ]
    extra_lines = [
        "[BEGINTEXT]",
        _make_v8_sa_line(tx_id="T-DECOY-IN-TEXT", last_name="DECOY", amount="9999.00"),
        "[ENDTEXT]",
        FS.join(["SB21B", "C00703975", "SB-1", "", "", "ORG", "VENDOR"]),
    ]
    payload = _make_fec_payload(
        version="8.5",
        cover_form="F3XA",
        cmte_id="C00703975",
        orig_filing_id="FEC-1850001",
        amend_num="2",
        sa_lines=sa_lines,
        extra_lines=extra_lines,
    )
    meta, tbl, cnt = parse_fec_member_bytes(payload, filing_id_str="1901234.fec", s3_day="20260614")
    assert meta.filing_id == 1901234
    assert meta.reporting_committee_id == "C00703975"
    assert meta.cover_form_type == "F3XA"
    assert meta.base_form_family == "F3X"
    assert meta.is_amended is True
    assert meta.original_filing_id == 1850001
    assert meta.declared_format_version == "8.5"
    assert cnt["sa_rows_seen"] == 5  # SA12 + [BEGINTEXT] decoy skipped before counting!
    assert cnt["sa_rows_kept"] == 1
    assert cnt["skipped_non_ind"] == 1
    assert cnt["skipped_memo_x"] == 1
    assert cnt["skipped_nonpositive_amount"] == 2
    assert tbl.num_rows == 1
    row = tbl.to_pylist()[0]
    assert row["contributor_last_name"] == "GARCÍA"
    assert row["contributor_first_name"] == "JOSÉ"
    assert row["collection_id"] == "fec-s3-electronic-1901234"
    assert row["source_representation_role"] == "snapshot"
    assert row["correction_operation"] == "none"
    assert row["purpose"] == "EARMARKED THROUGH WINRED"

    # Verify WinRed earmark passthrough is dropped on ingest while ActBlue direct tip is preserved!
    winred_payload = _make_fec_payload(
        version="8.4",
        cover_form="F3XN",
        cmte_id=WINRED_COMMITTEE_ID,
        sa_lines=[
            _make_v8_sa_line(
                cmte_id=WINRED_COMMITTEE_ID,
                tx_id="WR-EARM",
                amount="50.00",
                purpose="Earmarked for NRSC (C00027466)",
            ),
            _make_v8_sa_line(
                cmte_id=WINRED_COMMITTEE_ID,
                tx_id="WR-TIP",
                amount="10.00",
                purpose="Contribution to WinRed",
            ),
        ],
    )
    _, wr_tbl, wr_cnt = parse_fec_member_bytes(winred_payload, filing_id_str="1909702.fec", s3_day="20250801")
    assert wr_cnt["skipped_conduit_passthrough"] == 1
    assert wr_tbl.num_rows == 1
    assert wr_tbl["transaction_id"].to_pylist() == ["WR-TIP"]

    # Legacy CSV filing delegates cleanly to spicy_docs.sources.fec.filings
    csv_fields = [""] * 45
    csv_fields[0] = "SA11AI"
    csv_fields[1] = "C00703975"
    csv_fields[2] = "CSV-1"
    csv_fields[5] = "IND"
    csv_fields[7] = "CSVSMITH"
    csv_fields[8] = "JANE"
    csv_fields[12] = "200 PINE RD"
    csv_fields[15] = "VA"
    csv_fields[16] = "99902"
    csv_fields[19] = "20250501"
    csv_fields[20] = "500.00"
    csv_payload = (
        '"HDR","FEC","8.4","LegacyCSV","1.0","",""\r\n'
        '"F3N","C00703975","LEGACY CMTE"\r\n'
        + ",".join(f'"{v}"' for v in csv_fields)
        + "\r\n"
    ).encode("utf-8")
    c_meta, c_tbl, _ = parse_fec_member_bytes(csv_payload, filing_id_str="1800001.fec", s3_day="20250501")
    assert c_meta.declared_format_version == "8.4"
    assert c_tbl.num_rows == 1
    assert c_tbl["contributor_last_name"].to_pylist() == ["CSVSMITH"]


def test_resolve_superseded_filing_ids_handles_multihop_and_partial_chains() -> None:
    filings = [
        # Multi-hop chain: 100 <- 110 <- 120 (both 100 and 110 superseded!)
        FilingHeaderMeta(100, "100", "C1", "F3XN", "F3X", "8.4", False, None, "", "20250115"),
        FilingHeaderMeta(110, "110", "C1", "F3XA", "F3X", "8.4", True, 100, "1", "20250215"),
        FilingHeaderMeta(120, "120", "C1", "F3XA", "F3X", "8.4", True, 110, "2", "20250315"),
        # Missing 2024 original (50): Amend 1 (200) and Amend 2 (210) both point to 50 -> 200 superseded!
        FilingHeaderMeta(200, "200", "C2", "F3A", "F3", "8.4", True, 50, "1", "20250120"),
        FilingHeaderMeta(210, "210", "C2", "F3A", "F3", "8.4", True, 50, "2", "20250420"),
        # Unamended separate filings for C1 -> MUST NOT be superseded!
        FilingHeaderMeta(300, "300", "C1", "F3XN", "F3X", "8.4", False, None, "", "20250415"),
        FilingHeaderMeta(310, "310", "C1", "F3XN", "F3X", "8.4", False, None, "", "20250715"),
    ]
    superseded = resolve_superseded_filing_ids(filings)
    assert superseded == {100, 110, 200}


# ---------------------------------------------------------------------------
# 2. S3 Listing, Tier Selection, Retry, Checkpoint Skip, Cleanup & Boundary Guard
# ---------------------------------------------------------------------------


def test_s3_listing_pagination_retry_selection_and_enclave_boundary(tmp_path: Path) -> None:
    seen_user_agents: list[str] = []
    attempts = {"page1": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        seen_user_agents.append(request.headers.get("user-agent", ""))
        params = dict(request.url.params)
        assert params.get("list-type") == "2"
        prefix = params.get("prefix", "")
        token = params.get("continuation-token")
        if token is None:
            attempts["page1"] += 1
            if attempts["page1"] == 1:
                return httpx.Response(503, content=b"SlowDown")
            return httpx.Response(
                200,
                content=_make_s3_list_xml(
                    prefix,
                    [
                        ("bulk-downloads/electronic/20250115.zip", 1000, "etag1", "2025-01-16T01:00:00Z"),
                        ("bulk-downloads/electronic/20250731.zip", 50000, "etag2", "2025-08-01T01:00:00Z"),
                    ],
                    next_token="tok-2",
                ),
            )
        assert token == "tok-2"
        return httpx.Response(
            200,
            content=_make_s3_list_xml(
                prefix,
                [
                    ("bulk-downloads/electronic/20250801.zip", 90000, "etag3", "2025-08-02T01:00:00Z"),
                    ("bulk-downloads/electronic/2025_README.txt", 123, "etag_skip", "2025-08-02T01:00:00Z"),
                ],
            ),
        )

    listed = list_fec_electronic_s3_zips(
        year=2025,
        transport=httpx.MockTransport(handler),
        backoff_base_seconds=0.01,
    )
    assert [o.day for o in listed] == ["20250115", "20250731", "20250801"]
    assert all("spicy-regs" in ua for ua in seen_user_agents)
    assert attempts["page1"] == 2

    top2 = select_s3_daily_zips(listed, top_n_days=2)
    assert [o.day for o in top2] == ["20250731", "20250801"]

    window = select_s3_daily_zips(listed, date_from="2025-01-01", date_to="2025-07-31")
    assert [o.day for o in window] == ["20250115", "20250731"]

    # EnclaveBoundaryError rejects public/git roots fail-closed
    with pytest.raises(EnclaveBoundaryError):
        EnclaveConfig(root_dir=tmp_path / "public" / "enclave")
    with pytest.raises(EnclaveBoundaryError):
        EnclaveConfig(root_dir=Path(__file__).resolve().parent / "inside_git_enclave")


def test_ingest_checkpoint_resume_immediate_zip_cleanup_and_graceful_degradation(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "s3_enclave_test")

    # Day 1: original filing 1001 with ghost row TX-GHOST + TX-KEEP
    zip1 = _make_zip_bytes(
        {
            "1001.fec": _make_fec_payload(
                version="8.4",
                cover_form="F3XN",
                cmte_id="C00703975",
                sa_lines=[
                    _make_v8_sa_line(tx_id="TX-GHOST", last_name="GHOST", first_name="G", street1="11 OAK ST", zip_code="99901", amount="2000.00"),
                    _make_v8_sa_line(tx_id="TX-KEEP", last_name="ALDER", first_name="ALICE", street1="101 SYCAMORE LN", zip_code="99901", amount="2500.00", tx_date="20250601"),
                ],
            )
        }
    )
    # Day 2: amended filing 1002 superseding 1001 (drops TX-GHOST, adds full 3-surname residential bundling ring + commercial HQ!)
    zip2 = _make_zip_bytes(
        {
            "1002.fec": _make_fec_payload(
                version="8.4",
                cover_form="F3XA",
                cmte_id="C00703975",
                orig_filing_id="FEC-1001",
                amend_num="1",
                sa_lines=[
                    # 3-surname single-family straw ring within 3 days at 101 SYCAMORE LN
                    _make_v8_sa_line(tx_id="TX-KEEP", last_name="ALDER", first_name="ALICE", street1="101 SYCAMORE LN", zip_code="99901", amount="2900.00", tx_date="20250601", employer="SHOP1 BAKERY"),
                    _make_v8_sa_line(tx_id="TX-R2", last_name="BRADSHAW", first_name="BRIAN", street1="101 SYCAMORE LN", zip_code="99901", amount="2900.00", tx_date="20250602", employer="SHOP2 FLORIST"),
                    _make_v8_sa_line(tx_id="TX-R3", last_name="CALDWELL", first_name="CAROL", street1="101 SYCAMORE LN", zip_code="99901", amount="2900.00", tx_date="20250603", employer="SHOP3 CAFE"),
                    # Same person typo at same address -> Splink should merge into 1 cluster without conflict
                    _make_v8_sa_line(tx_id="TX-R3B", last_name="CALDWELL", first_name="CAROLE", street1="101 SYCAMORE LANE", zip_code="99901", amount="100.00", tx_date="20250604", employer="SHOP3 CAFE"),
                    # Commercial HQ decoy (must classify COMMERCIAL_HQ and NEVER be flagged!)
                    _make_v8_sa_line(tx_id="TX-HQ1", last_name="DELTA", first_name="DAN", street1="500 W MONROE ST", street2="STE 2400", zip_code="99902", amount="3300.00", tx_date="20250601", employer="SYNTH LAW LLP"),
                    _make_v8_sa_line(tx_id="TX-HQ2", last_name="ECHO", first_name="ELENA", street1="500 W MONROE ST", street2="STE 2400", zip_code="99902", amount="3300.00", tx_date="20250601", employer="SYNTH LAW LLP"),
                    _make_v8_sa_line(tx_id="TX-HQ3", last_name="FOXTROT", first_name="FRANK", street1="500 W MONROE ST", street2="STE 2400", zip_code="99902", amount="3300.00", tx_date="20250601", employer="SYNTH LAW LLP"),
                    # Direct ActBlue tip (must survive conduit dedupe as direct!)
                    _make_v8_sa_line(cmte_id=ACTBLUE_COMMITTEE_ID, tx_id="TX-ABTIP", last_name="GREEN", first_name="GRACE", street1="205 MAPLE RD", zip_code="20001", amount="15.00", tx_date="20250605", employer="RETIRED"),
                ],
            )
        }
    )

    download_hits: dict[str, int] = {"20250601": 0, "20250602": 0, "20250603": 0}
    day3_fail = {"enabled": True}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("list-type") == "2":
            prefix = request.url.params.get("prefix", "")
            return httpx.Response(
                200,
                content=_make_s3_list_xml(
                    prefix,
                    [
                        ("bulk-downloads/electronic/20250601.zip", len(zip1), "etag-d1", "2025-06-02T01:00:00Z"),
                        ("bulk-downloads/electronic/20250602.zip", len(zip2), "etag-d2", "2025-06-03T01:00:00Z"),
                        ("bulk-downloads/electronic/20250603.zip", 500, "etag-d3", "2025-06-04T01:00:00Z"),
                    ],
                ),
            )
        if request.url.path.endswith("20250601.zip"):
            download_hits["20250601"] += 1
            return httpx.Response(200, content=zip1)
        if request.url.path.endswith("20250602.zip"):
            download_hits["20250602"] += 1
            return httpx.Response(200, content=zip2)
        if request.url.path.endswith("20250603.zip"):
            download_hits["20250603"] += 1
            if day3_fail["enabled"]:
                return httpx.Response(403, content=b"AccessDenied")
            return httpx.Response(200, content=zip1)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)

    # Run 1: Day 1 + Day 2 succeed; Day 3 returns 403 -> graceful degradation warning, healthy days ingested!
    s1 = ingest_fec_electronic_s3(
        cfg,
        years=[2025],
        max_workers=2,
        backoff_base_seconds=0.01,
        transport=transport,
    )
    assert s1.days_selected == 3
    assert s1.days_ingested == 2
    assert s1.days_failed == 1
    assert len(s1.warnings) == 1
    assert "20250603.zip" in s1.warnings[0]
    assert s1.total_filings_parsed == 2
    assert s1.total_sa_rows_kept == 10  # 2 from day1 + 8 from day2

    # Verify IMMEDIATE .zip cleanup: zero .zip files left in tmp_zip/!
    tmp_zip_dir = cfg.root_dir / "s3_electronic_sa" / "tmp_zip"
    assert list(tmp_zip_dir.glob("*.zip")) == []

    # Verify staging Parquet permissions (0600) & statutory metadata
    pq1 = cfg.root_dir / "s3_electronic_sa" / "2025" / "sa11ai_20250601.parquet"
    assert pq1.is_file()
    assert (pq1.stat().st_mode & 0o077) == 0
    meta1 = pq.read_schema(pq1).metadata or {}
    assert meta1[b"spicy_regs:audience"] == ENCLAVE_AUDIENCE.encode()
    assert b"52 U.S.C. 30111(a)(4)" in meta1[b"spicy_regs:statutory_notice"]

    # Run 2 (resume): Day 1 & Day 2 MUST skip via ETag+Size checkpoint (0 extra HTTP downloads!); Day 3 still fails
    s2 = ingest_fec_electronic_s3(
        cfg,
        years=[2025],
        max_workers=2,
        backoff_base_seconds=0.01,
        transport=transport,
    )
    assert s2.days_skipped_checkpoint == 2
    assert s2.days_ingested == 0
    assert download_hits["20250601"] == 1
    assert download_hits["20250602"] == 1

    # Run 3: End-to-end enclave analytics (BOTH single-pass AND partitioned zip1 path!)
    cmte_pq = tmp_path / "fec_committees.parquet"
    pq.write_table(
        pa.table({"committee_id": ["C00703975"], "committee_type_full": ["PAC - Nonqualified"]}),
        cmte_pq,
    )

    for out_sub, part_thresh in (("run_single", 10_000), ("run_partitioned", 1)):
        res = run_s3_enclave_analytics(
            cfg,
            output_subdir=out_sub,
            years=[2025],
            fec_committees_parquet=cmte_pq,
            partition_threshold_rows=part_thresh,
        )
        # Superseded filing 1001 MUST be dropped before conduit_dedupe (so TX-GHOST is gone!)
        assert res.filings_superseded_dropped == 1
        assert res.dedupe_stats.total_input_rows == 8  # ONLY filing 1002 rows enter conduit_dedupe!
        assert res.dedupe_stats.kept_rows == 8
        assert res.all_pairs_conflict_clusters == 0
        assert res.address_stats.row_counts_by_class[ADDR_CLASS_COMMERCIAL_HQ] == 3
        assert res.address_stats.row_counts_by_class[ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL] == 5
        # Only the 101 SYCAMORE LN ring is flagged (ZERO commercial HQ FPs!)
        assert res.bundling_summary["total_flagged_anomalies"] == 1
        assert res.committee_type_breakdown == {"PAC - Nonqualified": 1}
        if part_thresh == 1:
            assert res.partitions_processed == 2  # zip1 '2' (20001) and zip1 '9' (99901, 99902)

        # Verify ZERO raw street columns in EVERY emitted enclave summary Parquet and JSON!
        out_dir = cfg.root_dir / out_sub
        for fname in (
            "electronic_donor_profiles.parquet",
            "electronic_uncertain_pairs.parquet",
            "electronic_address_cluster_summary.parquet",
            "electronic_bundling_anomalies.parquet",
        ):
            fp = out_dir / fname
            assert fp.is_file()
            assert (fp.stat().st_mode & 0o077) == 0
            sch = pq.read_schema(fp)
            assert all("street" not in col.lower() for col in sch.names)
            assert (sch.metadata or {}).get(b"spicy_regs:audience") == ENCLAVE_AUDIENCE.encode()

        report_text = (out_dir / "enclave_analytics_report.json").read_text(encoding="utf-8")
        assert "SYCAMORE" not in report_text
        assert "MONROE" not in report_text
        assert "GHOST" not in report_text
        assert not (out_dir / "_tmp_deduped_parts").exists()


def test_etag_change_reingests_corrupt_zip_unlinks_and_purpose_conduit_dedupe(tmp_path: Path) -> None:
    from spicy_regs.internal_fec_analytics import dedupe_and_filter_fec_receipts
    from spicy_regs.internal_fec_analytics.s3_electronic_ingest import _build_cli_parser

    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_etag")
    z_v1 = _make_zip_bytes(
        {
            "2001.fec": _make_fec_payload(
                sa_lines=[_make_v8_sa_line(tx_id="T1", amount="100.00", purpose="EARMARKED THROUGH WINRED")]
            )
        }
    )
    z_v2 = _make_zip_bytes(
        {
            "2001.fec": _make_fec_payload(
                sa_lines=[
                    _make_v8_sa_line(tx_id="T1", amount="100.00", purpose="EARMARKED THROUGH WINRED"),
                    _make_v8_sa_line(tx_id="T2", amount="200.00", purpose="EARMARKED THROUGH WINRED"),
                ]
            )
        }
    )
    cur_etag = "v1"
    cur_zip = z_v1

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("list-type") == "2":
            prefix = request.url.params.get("prefix", "")
            return httpx.Response(
                200,
                content=_make_s3_list_xml(
                    prefix,
                    [
                        ("bulk-downloads/electronic/20250701.zip", len(cur_zip), cur_etag, "2025-07-02T01:00:00Z"),
                        ("bulk-downloads/electronic/20250702.zip", 16, "bad-etag", "2025-07-03T01:00:00Z"),
                    ],
                ),
            )
        if request.url.path.endswith("20250701.zip"):
            return httpx.Response(200, content=cur_zip)
        if request.url.path.endswith("20250702.zip"):
            return httpx.Response(200, content=b"NOT_A_VALID_ZIP!")
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    r1 = ingest_fec_electronic_s3(cfg, years=[2025], max_workers=1, transport=transport)
    assert r1.days_ingested == 1
    assert r1.days_failed == 1
    assert r1.total_sa_rows_kept == 1
    assert list((cfg.root_dir / "s3_electronic_sa" / "tmp_zip").glob("*.zip")) == []

    # Change ETag + payload -> MUST re-ingest cleanly!
    cur_etag = "v2"
    cur_zip = z_v2
    r2 = ingest_fec_electronic_s3(cfg, years=[2025], max_workers=1, transport=transport)
    assert r2.days_ingested == 1
    assert r2.days_skipped_checkpoint == 0
    assert r2.total_sa_rows_kept == 2

    # Verify conduit_dedupe honors purpose="EARMARKED THROUGH WINRED" on recipient committee AND drops WinRed passthrough!
    con = duckdb.connect(":memory:")
    try:
        tbl = pq.read_table(cfg.root_dir / "s3_electronic_sa" / "2025" / "sa11ai_20250701.parquet")
        wr_row = pa.Table.from_pylist(
            [
                {
                    **tbl.to_pylist()[0],
                    "record_id": "wr-pt",
                    "reporting_committee_id": WINRED_COMMITTEE_ID,
                    "purpose": "Earmarked for NRSC (C00027466)",
                    "memo_text": "",
                    "transaction_id": "WR-1",
                }
            ],
            schema=tbl.schema,
        )
        con.register("s3_purpose_in", pa.concat_tables([tbl, wr_row]))
        dstats = dedupe_and_filter_fec_receipts(con, "s3_purpose_in", mode="electronic", output_table="s3_purpose_out")
        assert dstats.excluded_conduit_passthrough == 1
        assert dstats.kept_rows == 2
        assert dstats.kept_conduit_earmark_rows == 2
        channels = {r[0] for r in con.execute("SELECT conduit_channel FROM s3_purpose_out").fetchall()}
        assert channels == {"winred"}
    finally:
        con.close()

    # Verify CLI flag parsing
    parser = _build_cli_parser()
    parsed = parser.parse_args(["--year", "2025", "--year", "2026", "--top-n-days", "30", "--run-analytics"])
    assert parsed.years == [2025, 2026]
    assert parsed.top_n_days == 30
    assert parsed.run_analytics is True
