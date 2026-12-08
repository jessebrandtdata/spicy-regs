"""Comprehensive unit & regression tests for the strictly internal FEC donor analytics enclave.

Covers all core guarantees plus Round-1 blind-review P0/P1/P2 regressions:
- Fail-closed ``EnclaveBoundaryError`` (git repos/worktrees, public/R2/catalog paths,
  ANY URI scheme, symlinks & broken symlinks BEFORE ``resolve()``, ``O_NOFOLLOW``,
  ``0700`` parent dirs, ``0600`` key & artifact perms, raw PII Parquet column ban).
- Conduit/earmark deduplication (ActBlue/WinRed direct tips vs passthrough, 15E/24T,
  bulk positive ``22Y``/``20Y``/``20R``/``22Z``/``24I`` refunds, policy /3 snapshot
  enforcement & ``memo_indicator='X'``, ``SA11AI``/``SA11A1`` schedule filter excluding
  ``F65``/``SA12``, amended-filing ``transaction_id`` dedupe, caret-delimited ``^`` names,
  redesignation preservation, quoted legacy field cleaning, ``source_cycle <= 2100``).
- Dark-default recurring cadence filter (7d/14d/30d, canonical street collapse, series count alignment).
- ``usaddress`` parser & 6-way classifier (no false positives on ``710 COLLEGE AVE``,
  ``45 BOX ELDER RD``, ``ONE OAK LN``; full non-truncated employer roots; federal/state
  generic employers; tightened commercial-HQ & retiree thresholds).
- Electronic Splink 5.0 linkage: pre-collapse suffix preservation (``JR``/``SR``),
  ``max_block_size`` cap, ``p_match`` abstention band, iterative anti-chaining (no
  ``RecursionError``), all-pairs compatibility blocking transitive bridges
  (``JOHN—J—JANE``, ``JR—""—SR``) and gendered spouse pairs, deterministic ``seed``,
  and zero raw street columns in emitted summaries.
- Bulk pure-SQL DuckDB cohort rollups (``used_splink=False``).
- 2-hop temporal-window bundling detector (ZERO Benford) + deterministic read-only
  ``SpicyEntitiesCatalog`` join.
- Planted synthetic benchmark ``KILL-1B`` gate + Stage-3 decoy-routing integrity.
- Zero-GPL/AGPL dependency license audit.
"""

from __future__ import annotations

from datetime import date, timedelta
import json
import os
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.internal_fec_analytics import (
    ACTBLUE_COMMITTEE_ID,
    ADDR_CLASS_COMMERCIAL_HQ,
    ADDR_CLASS_MULTI_UNIT_RESIDENTIAL,
    ADDR_CLASS_PO_BOX,
    ADDR_CLASS_SAME_SURNAME_HOUSEHOLD,
    ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    ADDR_CLASS_UNPARSED_OR_MISSING,
    ENCLAVE_AUDIENCE,
    STATUTORY_COMPLIANCE_HEADER,
    WINRED_COMMITTEE_ID,
    EnclaveBoundaryError,
    EnclaveConfig,
    audit_internal_fec_extra_licenses,
    benchmark_result_to_dict,
    build_bulk_sql_cohorts,
    classify_electronic_addresses,
    clean_fec_text,
    compute_address_cluster_key,
    dedupe_and_filter_fec_receipts,
    derive_effective_cycle,
    detect_residential_bundling_anomalies,
    flag_dark_default_recurring_series,
    link_electronic_donors,
    load_or_create_enclave_key,
    normalize_employer_root,
    parse_and_canonicalize_address,
    refine_clusters_modularity,
    resolve_committees_readonly,
    run_planted_synthetic_benchmark,
    validate_enclave_path,
    write_enclave_json,
    write_enclave_parquet,
)


# ---------------------------------------------------------------------------
# 1. Enclave Boundary, Symlink/O_NOFOLLOW, URI Scheme, PII Column & License Guards
# ---------------------------------------------------------------------------


def test_enclave_boundary_refuses_git_public_r2_uris_and_catalog_paths(tmp_path: Path) -> None:
    # 1. Refuses current git worktree path
    repo_path = Path(__file__).resolve().parent / "should_never_write"
    with pytest.raises(EnclaveBoundaryError, match="git repository/worktree"):
        validate_enclave_path(repo_path)

    # 2. Refuses synthetic git worktree (.git as a regular file)
    fake_wt = tmp_path / "fake_wt"
    fake_wt.mkdir()
    (fake_wt / ".git").write_text("gitdir: /some/git/dir\n", encoding="utf-8")
    with pytest.raises(EnclaveBoundaryError, match="git repository/worktree"):
        validate_enclave_path(fake_wt / "out")

    # 3. Refuses forbidden public / R2 / spicyentities / publication segments
    for bad in (
        tmp_path / "public" / "out",
        tmp_path / "r2-publish" / "out",
        tmp_path / "spicyentities-cat" / "out",
        tmp_path / "fec-query" / "out",
        tmp_path / "fec-research-profiles" / "out",
        tmp_path / "lookup-pack" / "out",
        tmp_path / ".cat.generations" / "current",
    ):
        with pytest.raises(EnclaveBoundaryError):
            validate_enclave_path(bad)

    # 4. Refuses ANY URI scheme (even unlisted schemes like file://, ftp://, custom+proto://)
    for uri in (
        "s3://bucket/key",
        "r2://bucket/key",
        "https://data.spicygov.ai/x.parquet",
        "file:///private/tmp/out",
        "ftp://example.org/out",
        "custom+proto://host/path",
    ):
        with pytest.raises(EnclaveBoundaryError, match="URI"):
            validate_enclave_path(uri)

    # 5. Refuses directory containing catalog.lock.json or publication.v2.json
    cat_dir = tmp_path / "custom_dir_name"
    cat_dir.mkdir()
    (cat_dir / "catalog.lock.json").write_text("{}", encoding="utf-8")
    with pytest.raises(EnclaveBoundaryError, match="catalog.lock.json"):
        validate_enclave_path(cat_dir / "subdir")

    # 6. Refuses non-internal audience or max_block_size > 500
    valid_root = tmp_path / "internal_enclave"
    with pytest.raises(EnclaveBoundaryError, match="audience"):
        EnclaveConfig(root_dir=valid_root, audience="publishable")
    with pytest.raises(EnclaveBoundaryError, match="max_block_size"):
        EnclaveConfig(root_dir=valid_root, max_block_size=501)

    # 7. Refuses path traversal outside enclave root
    cfg = EnclaveConfig(root_dir=valid_root)
    with pytest.raises(EnclaveBoundaryError, match="escapes"):
        cfg.output_path("../outside_escape.parquet")


def test_enclave_refuses_symlinks_broken_symlinks_and_raw_pii_columns(tmp_path: Path) -> None:
    enclave = tmp_path / "safe_enclave"
    enclave.mkdir()
    outside = tmp_path / "outside_dir"
    outside.mkdir()

    # 1. Valid symlink key file pointing to an existing outside file -> MUST FAIL CLOSED BEFORE resolve()!
    outside_key = outside / "stolen.key"
    outside_key.write_text("aa" * 32 + "\n", encoding="ascii")
    os.chmod(outside_key, 0o600)
    symlink_key = enclave / "link.key"
    symlink_key.symlink_to(outside_key)
    with pytest.raises(EnclaveBoundaryError, match="symlink"):
        load_or_create_enclave_key(symlink_key)
    with pytest.raises(EnclaveBoundaryError, match="symlink"):
        EnclaveConfig(root_dir=enclave, key_file=symlink_key)

    # 2. Broken/dangling symlink key file pointing outside -> MUST FAIL CLOSED & NOT create outside file!
    dangling_target = outside / "must_not_be_created.key"
    dangling_link = enclave / "dangling.key"
    dangling_link.symlink_to(dangling_target)
    with pytest.raises(EnclaveBoundaryError, match="symlink"):
        load_or_create_enclave_key(dangling_link)
    assert not dangling_target.exists()

    # 3. Symlink intermediate directory inside enclave -> MUST FAIL CLOSED!
    link_subdir = enclave / "link_sub"
    link_subdir.symlink_to(outside)
    with pytest.raises(EnclaveBoundaryError, match="symlink"):
        validate_enclave_path(link_subdir / "nested.parquet")

    # 4. write_enclave_parquet refuses raw street / phone / email columns fail-closed!
    cfg = EnclaveConfig(root_dir=tmp_path / "clean_enclave")
    for bad_col in ("contributor_street1", "canonical_street", "donor_phone", "contact_email", "raw_address"):
        bad_tbl = pa.table({"address_cluster_key": ["addr_hmac:abc"], bad_col: ["value"]})
        with pytest.raises(EnclaveBoundaryError, match="forbidden raw PII columns"):
            write_enclave_parquet(bad_tbl, "bad.parquet", cfg)


def test_enclave_key_permissions_hmac_determinism_and_artifact_headers(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "local_enclave")
    key1 = cfg.load_key()
    assert len(key1) >= 32
    assert cfg.key_file is not None and cfg.key_file.is_file()
    assert (cfg.key_file.stat().st_mode & 0o077) == 0
    assert (cfg.root_dir.stat().st_mode & 0o077) == 0

    key2 = load_or_create_enclave_key(cfg.key_file)
    assert key1 == key2
    h1 = compute_address_cluster_key("123 MAPLE ST", "20001", key1)
    h2 = compute_address_cluster_key("123 maple st ", "20001", key2)
    assert h1 == h2
    assert h1.startswith("addr_hmac:")
    assert "MAPLE" not in h1

    cfg_other = EnclaveConfig(root_dir=tmp_path / "other_enclave")
    key_other = cfg_other.load_key()
    assert compute_address_cluster_key("123 MAPLE ST", "20001", key_other) != h1

    os.chmod(cfg.key_file, 0o644)
    with pytest.raises(EnclaveBoundaryError, match="insecure permissions"):
        load_or_create_enclave_key(cfg.key_file)
    os.chmod(cfg.key_file, 0o600)

    tbl = pa.table({"address_cluster_key": [h1], "count": [3]})
    pq_path = write_enclave_parquet(tbl, "summary.parquet", cfg)
    schema_meta = pq.read_schema(pq_path).metadata or {}
    assert schema_meta[b"spicy_regs:audience"] == ENCLAVE_AUDIENCE.encode()
    assert schema_meta[b"spicy_regs:public_export_prohibited"] == b"true"
    assert b"52 U.S.C. 30111(a)(4)" in schema_meta[b"spicy_regs:statutory_notice"]
    assert (pq_path.stat().st_mode & 0o077) == 0

    json_path = write_enclave_json({"metric": 42, "audience": "publishable"}, "report.json", cfg)
    loaded = json.loads(json_path.read_text(encoding="utf-8"))
    assert loaded["audience"] == ENCLAVE_AUDIENCE
    assert loaded["public_export_prohibited"] is True
    assert loaded["statutory_notice"] == STATUTORY_COMPLIANCE_HEADER
    assert (json_path.stat().st_mode & 0o077) == 0


def test_zero_gpl_agpl_dependencies_in_internal_fec_extra() -> None:
    closure = audit_internal_fec_extra_licenses()
    assert {"splink", "usaddress", "duckdb", "pyarrow"} <= set(closure)
    for bad in ("leidenalg", "igraph", "python-igraph", "pymupdf", "fitz", "libpostal"):
        assert bad not in closure


# ---------------------------------------------------------------------------
# 2. Conduit/Earmark Dedupe, Policy /3 Rules, Amended Filings & Caret Names
# ---------------------------------------------------------------------------


def test_derive_effective_cycle_and_clean_fec_text() -> None:
    assert derive_effective_cycle(None, date(2025, 3, 15)) == 2026
    assert derive_effective_cycle(None, date(2026, 10, 1)) == 2026
    assert derive_effective_cycle(None, date(1997, 8, 5)) == 1998
    assert derive_effective_cycle(2024, date(2023, 2, 1)) == 2024
    # Out-of-bounds source_cycle (> 2100) falls back to transaction_date or None
    assert derive_effective_cycle(2200, date(2026, 1, 1)) == 2026
    assert derive_effective_cycle(2200, None) is None
    assert derive_effective_cycle(None, None) is None
    assert clean_fec_text('"  "') == ""
    assert clean_fec_text('""') == ""
    assert clean_fec_text('"EARMARKED FROM WINRED"') == "EARMARKED FROM WINRED"


def test_conduit_dedupe_electronic_amended_f65_caret_and_redesignations() -> None:
    con = duckdb.connect(":memory:")
    try:
        elec_tbl = pa.Table.from_pylist(
            [
                # 1. Older amended version of TX-1 (must be deduplicated in favor of filing-1196!)
                {
                    "record_id": "e1_old", "collection_id": "senate-unofficial-filing-1027",
                    "filing_header_record_id": "hdr-1", "source_representation_role": "snapshot",
                    "correction_operation": "none", "reporting_committee_id": "C00703975",
                    "entity_type": '"IND"', "amount": 2700.0, "transaction_date": date(2025, 4, 10),
                    "source_cycle": None, "transaction_code": '"15"', "memo_indicator": "",
                    "memo_text": '"REDESIGNATION TO GENERAL"', "conduit_name": '"  "',
                    "form_type": "SA11AI", "transaction_id": "TX-1",
                    "contributor_name": None, "contributor_last_name": "SMYTH", "contributor_first_name": "ALICE",
                    "contributor_street1": "100 OAK ST", "contributor_street2": "", "contributor_zip": "20001-1234",
                    "employer": "SELF", "occupation": "ENGINEER",
                },
                # 2. Newer amended version of TX-1 (KEPT — redesignation note preserved, NOT erased!)
                {
                    "record_id": "e1_new", "collection_id": "senate-unofficial-filing-1196",
                    "filing_header_record_id": "hdr-2", "source_representation_role": "snapshot",
                    "correction_operation": "none", "reporting_committee_id": "C00703975",
                    "entity_type": '"IND"', "amount": 2700.0, "transaction_date": date(2025, 4, 10),
                    "source_cycle": None, "transaction_code": '"15"', "memo_indicator": "",
                    "memo_text": '"REDESIGNATION TO GENERAL"', "conduit_name": '"  "',
                    "form_type": "SA11AI", "transaction_id": "TX-1",
                    "contributor_name": None, "contributor_last_name": "SMITH", "contributor_first_name": "ALICE",
                    "contributor_street1": "100 OAK ST", "contributor_street2": "", "contributor_zip": "20001-1234",
                    "employer": "SELF", "occupation": "ENGINEER",
                },
                # 3. F65 48-hour notice (EXCLUDED as non-receipt schedule!)
                {
                    "record_id": "e_f65", "collection_id": "senate-unofficial-filing-1196",
                    "filing_header_record_id": "hdr-2", "source_representation_role": "snapshot",
                    "correction_operation": "none", "reporting_committee_id": "C00703975",
                    "entity_type": "IND", "amount": 2700.0, "transaction_date": date(2025, 4, 10),
                    "source_cycle": None, "transaction_code": "15", "memo_indicator": "",
                    "memo_text": "", "conduit_name": "", "form_type": "F65", "transaction_id": "F65-1",
                    "contributor_name": "SMITH^ALICE^M", "contributor_last_name": "", "contributor_first_name": "",
                    "contributor_street1": "100 OAK ST", "contributor_street2": "", "contributor_zip": "20001",
                    "employer": "SELF", "occupation": "ENGINEER",
                },
                # 4. SA11A1 with caret-delimited name LAST^FIRST^MIDDLE^PREFIX^SUFFIX (KEPT & parsed!)
                {
                    "record_id": "e_caret", "collection_id": "senate-unofficial-filing-1196",
                    "filing_header_record_id": "hdr-2", "source_representation_role": "snapshot",
                    "correction_operation": "none", "reporting_committee_id": "C00703975",
                    "entity_type": "IND", "amount": 500.0, "transaction_date": date(2026, 2, 1),
                    "source_cycle": None, "transaction_code": "15E", "memo_indicator": "",
                    "memo_text": "* Earmarked Contribution: ActBlue", "conduit_name": "ActBlue",
                    "form_type": "SA11A1", "transaction_id": "TX-2",
                    "contributor_name": "JONES^ROBERT^A^MR^JR", "contributor_last_name": "", "contributor_first_name": "",
                    "contributor_street1": "200 PINE RD", "contributor_street2": "", "contributor_zip": "20002",
                    "employer": "RETIRED", "occupation": "RETIRED",
                },
                # 5. Quoted memo_indicator = '"X"' (EXCLUDED per policy /3!)
                {
                    "record_id": "e_memo_q", "collection_id": "senate-unofficial-filing-1196",
                    "filing_header_record_id": "hdr-2", "source_representation_role": "snapshot",
                    "correction_operation": "none", "reporting_committee_id": "C00703975",
                    "entity_type": "IND", "amount": 1000.0, "transaction_date": date(2026, 2, 3),
                    "source_cycle": None, "transaction_code": "15", "memo_indicator": '"X"',
                    "memo_text": "", "conduit_name": "", "form_type": "SA11AI", "transaction_id": "TX-3",
                    "contributor_name": None, "contributor_last_name": "MEMO", "contributor_first_name": "MAX",
                    "contributor_street1": "400 CEDAR LN", "contributor_street2": "", "contributor_zip": "20004",
                    "employer": "", "occupation": "",
                },
                # 6. Explicit CHARGEBACK text (EXCLUDED)
                {
                    "record_id": "e_cb", "collection_id": "senate-unofficial-filing-1196",
                    "filing_header_record_id": "hdr-2", "source_representation_role": "snapshot",
                    "correction_operation": "none", "reporting_committee_id": "C00703975",
                    "entity_type": "IND", "amount": 50.0, "transaction_date": date(2026, 2, 4),
                    "source_cycle": None, "transaction_code": "15", "memo_indicator": "",
                    "memo_text": "CHARGEBACK", "conduit_name": "", "form_type": "SA11AI", "transaction_id": "TX-4",
                    "contributor_name": None, "contributor_last_name": "CHARGED", "contributor_first_name": "CARL",
                    "contributor_street1": "500 ELM ST", "contributor_street2": "", "contributor_zip": "20005",
                    "employer": "", "occupation": "",
                },
            ]
        )
        con.register("src_elec", elec_tbl)
        estats = dedupe_and_filter_fec_receipts(con, "src_elec", mode="electronic", output_table="out_elec")
        assert estats.excluded_non_receipt_schedule == 1
        assert estats.excluded_memo_x == 1
        assert estats.excluded_refund_or_chargeback_text == 1
        assert estats.excluded_amended_duplicate == 1
        assert estats.kept_rows == 2

        kept = {
            r[0]: (r[1], r[2], r[3], r[4], r[5])
            for r in con.execute(
                "SELECT record_id, norm_last, norm_first, norm_suffix, is_conduit_earmark, conduit_channel FROM out_elec"
            ).fetchall()
        }
        assert kept["e1_new"] == ("SMITH", "ALICE", "", False, "direct")
        assert kept["e_caret"] == ("JONES", "ROBERT", "JR", True, "actblue")
    finally:
        con.close()


def test_conduit_dedupe_bulk_policy_v3_snapshot_refunds_and_actblue_direct_tips() -> None:
    con = duckdb.connect(":memory:")
    try:
        bulk_tbl = pa.Table.from_pylist(
            [
                # Non-snapshot insertion row (EXCLUDED per fec-financial-meaning/3!)
                {
                    "record_id": "b_ins", "source_representation_role": "insertion", "correction_operation": "insertion",
                    "reporting_committee_id": "C00580100", "contributor_type": "IND", "amount": 500.0,
                    "transaction_date": date(2026, 1, 5), "source_cycle": 2026, "transaction_type": "15",
                    "memo_indicator": "", "memo_text": "", "other_native_id": "",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                # Positive bulk refund / intermediary transaction types 22Y & 20Y (EXCLUDED!)
                {
                    "record_id": "b_22y", "source_representation_role": "snapshot", "correction_operation": "none",
                    "reporting_committee_id": "C00580100", "contributor_type": "IND", "amount": 250.0,
                    "transaction_date": date(2026, 1, 5), "source_cycle": 2026, "transaction_type": "22Y",
                    "memo_indicator": "", "memo_text": "", "other_native_id": "",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                {
                    "record_id": "b_20y", "source_representation_role": "snapshot", "correction_operation": "none",
                    "reporting_committee_id": "C00580100", "contributor_type": "IND", "amount": 100.0,
                    "transaction_date": date(2026, 1, 5), "source_cycle": 2026, "transaction_type": "20Y",
                    "memo_indicator": "", "memo_text": "", "other_native_id": "",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                # Conduit passthroughs (WinRed 15E & 24T -> EXCLUDED!)
                {
                    "record_id": "b_wr15e", "source_representation_role": "snapshot", "correction_operation": "none",
                    "reporting_committee_id": WINRED_COMMITTEE_ID, "contributor_type": "IND", "amount": 100.0,
                    "transaction_date": date(2026, 1, 5), "source_cycle": 2026, "transaction_type": "15E",
                    "memo_indicator": "", "memo_text": "EARMARKED FOR C00580100", "other_native_id": "C00580100",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                {
                    "record_id": "b_wr24t", "source_representation_role": "snapshot", "correction_operation": "none",
                    "reporting_committee_id": WINRED_COMMITTEE_ID, "contributor_type": "IND", "amount": 100.0,
                    "transaction_date": date(2026, 1, 5), "source_cycle": 2026, "transaction_type": "24T",
                    "memo_indicator": "", "memo_text": "", "other_native_id": "C00580100",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                # Recipient committee 15E (KEPT ONCE as conduit_earmark, winred)
                {
                    "record_id": "b_rcpt", "source_representation_role": "snapshot", "correction_operation": "none",
                    "reporting_committee_id": "C00580100", "contributor_type": "IND", "amount": 100.0,
                    "transaction_date": date(2026, 1, 5), "source_cycle": 2026, "transaction_type": "15E",
                    "memo_indicator": "", "memo_text": "EARMARKED FROM WINRED", "other_native_id": WINRED_COMMITTEE_ID,
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                # Direct tip TO ActBlue (transaction_type='15', memo='CONTRIBUTION TO ACTBLUE') -> KEPT as DIRECT!
                {
                    "record_id": "b_ab_tip", "source_representation_role": "snapshot", "correction_operation": "none",
                    "reporting_committee_id": ACTBLUE_COMMITTEE_ID, "contributor_type": "IND", "amount": 5.0,
                    "transaction_date": date(2026, 1, 6), "source_cycle": 2026, "transaction_type": "15",
                    "memo_indicator": "", "memo_text": "CONTRIBUTION TO ACTBLUE", "other_native_id": "",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
            ]
        )
        con.register("src_bulk", bulk_tbl)
        bstats = dedupe_and_filter_fec_receipts(con, "src_bulk", mode="bulk", output_table="out_bulk")
        assert bstats.excluded_non_snapshot == 1
        assert bstats.excluded_refund_or_intermediary_tx_type == 2
        assert bstats.excluded_conduit_passthrough == 2
        assert bstats.kept_rows == 2
        assert bstats.kept_conduit_earmark_rows == 1
        assert bstats.kept_direct_rows == 1

        rows = {
            r[0]: (r[1], r[2])
            for r in con.execute("SELECT record_id, is_conduit_earmark, conduit_channel FROM out_bulk").fetchall()
        }
        assert rows["b_rcpt"] == (True, "winred")
        assert rows["b_ab_tip"] == (False, "direct")
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 3. Dark-Default Recurring Cadence Filter (7d / 14d / 30d + Canonical Street)
# ---------------------------------------------------------------------------


def test_dark_default_filter_flags_weekly_biweekly_monthly_and_aligns_series_count() -> None:
    con = duckdb.connect(":memory:")
    try:
        rows = []
        for idx, d in enumerate([date(2026, 1, 1), date(2026, 1, 8), date(2026, 1, 14), date(2026, 1, 22)]):
            rows.append(("w" + str(idx), "C1", "actblue", "ADAMS", "AMY", "20001", "100 OAK ST", 25.0, d))
        for idx, d in enumerate([date(2026, 1, 2), date(2026, 1, 16), date(2026, 1, 31)]):
            rows.append(("b" + str(idx), "C1", "winred", "BAKER", "BEN", "20002", "200 PINE RD", 50.0, d))
        for idx, d in enumerate([date(2026, 1, 31), date(2026, 2, 28), date(2026, 3, 31)]):
            rows.append(("m" + str(idx), "C1", "actblue", "CLARK", "CARL", "20003", "300 ELM LN", 100.0, d))
        # Non-recurring pair (only 2 occurrences -> NOT flagged)
        for idx, d in enumerate([date(2026, 2, 1), date(2026, 2, 8)]):
            rows.append(("p" + str(idx), "C1", "direct", "DAVIS", "DAN", "20004", "400 ASH CT", 50.0, d))
        # Large statutory-cap weekly ($3,300 > $500 -> NOT excused as micro dark default!)
        for idx, d in enumerate([date(2026, 3, 1), date(2026, 3, 8), date(2026, 3, 15)]):
            rows.append(("big" + str(idx), "C1", "direct", "EVANS", "EVA", "20005", "500 BIRCH DR", 3300.0, d))

        tbl = pa.table(
            {
                "record_id": [r[0] for r in rows],
                "reporting_committee_id": [r[1] for r in rows],
                "conduit_channel": [r[2] for r in rows],
                "norm_last": [r[3] for r in rows],
                "norm_first": [r[4] for r in rows],
                "zip5": [r[5] for r in rows],
                "canonical_street": [r[6] for r in rows],
                "amount_usd": [r[7] for r in rows],
                "transaction_date": [r[8] for r in rows],
            }
        )
        con.register("dd_in", tbl)
        stats = flag_dark_default_recurring_series(
            con, "dd_in", output_table="dd_out", include_street_in_donor_key=True
        )
        assert stats.weekly_rows == 4
        assert stats.biweekly_rows == 3
        assert stats.monthly_rows == 3
        assert stats.flagged_recurring_rows == 10
        assert stats.distinct_recurring_series == 3

        flags = {
            r[0]: (r[1], r[2])
            for r in con.execute("SELECT record_id, is_dark_default_recurring, recurring_cadence FROM dd_out").fetchall()
        }
        assert all(flags[f"w{i}"] == (True, "weekly") for i in range(4))
        assert all(flags[f"b{i}"] == (True, "biweekly") for i in range(3))
        assert all(flags[f"m{i}"] == (True, "monthly") for i in range(3))
        assert flags["p0"][0] is False and flags["p1"][0] is False
        assert all(flags[f"big{i}"][0] is False for i in range(3))
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 4. usaddress Parser & 6-Way Address Classifier (Including P1-6 Regressions)
# ---------------------------------------------------------------------------


def test_address_parser_no_residential_street_name_false_positives() -> None:
    # PO Box positives vs residential streets containing "BOX"
    assert parse_and_canonicalize_address("P.O. Box 4521").has_pobox_cue is True
    assert parse_and_canonicalize_address("PMB 204 1500 Market St").has_pobox_cue is True
    assert parse_and_canonicalize_address("BOX 412").has_pobox_cue is True
    assert parse_and_canonicalize_address("45 BOX ELDER RD").has_pobox_cue is False
    assert parse_and_canonicalize_address("100 BOX CANYON DR").has_pobox_cue is False

    # Commercial cues vs residential street names containing COLLEGE / UNIVERSITY / PLAZA / ONE / TWO
    assert parse_and_canonicalize_address("555 W Adams Street", "Suite 500").has_commercial_cue is True
    assert parse_and_canonicalize_address("ONE MERIDIAN PLAZA").has_commercial_cue is True
    assert parse_and_canonicalize_address("710 COLLEGE AVE").has_commercial_cue is False
    assert parse_and_canonicalize_address("123 UNIVERSITY BLVD").has_commercial_cue is False
    assert parse_and_canonicalize_address("500 PLAZA DR").has_commercial_cue is False
    assert parse_and_canonicalize_address("ONE OAK LN").has_commercial_cue is False
    assert parse_and_canonicalize_address("TWO RIVERS RD").has_commercial_cue is False

    # Multi-unit & unparsed
    assert parse_and_canonicalize_address("100 Oak Ave", "Apt 4B").has_multi_unit_cue is True
    assert parse_and_canonicalize_address("INFORMATION REQUESTED").is_unparsed is True

    # Non-truncated employer roots & expanded generic/public-sector exclusions
    assert normalize_employer_root("Wiley Rein LLP") == "WILEY REIN"
    assert normalize_employer_root("INDIVIDUAL SHOP 0_1") != normalize_employer_root("INDIVIDUAL SHOP 0_2")
    assert normalize_employer_root("RETIRED") == ""
    assert normalize_employer_root("US GOVERNMENT") == ""
    assert normalize_employer_root("US ARMY") == ""
    assert normalize_employer_root("USPS") == ""
    assert normalize_employer_root("STATE OF VIRGINIA") == ""


def test_classify_all_six_address_classes_and_straw_ring_protection(tmp_path: Path) -> None:
    cmte_pq = tmp_path / "fec_cmte_addrs.parquet"
    pq.write_table(
        pa.table(
            {
                "committee_id": ["C00999999"],
                "committee_street_1": ["777 CAPITOL WAY"],
                "committee_street_2": [""],
                "committee_zip": ["20001"],
            }
        ),
        cmte_pq,
    )

    rows = [
        # PO_BOX
        ("r_po", "ALPHA", "A", "PO BOX 999", "", "20001", "SELF", "OWNER"),
        # COMMERCIAL_HQ via suite cue
        ("r_ste", "BRAVO", "B", "500 K ST NW", "STE 800", "20005", "SELF", "ATTORNEY"),
        # COMMERCIAL_HQ via corporate-suffixed employer concentration (3 surnames sharing CORP/LLC/INC)
        ("r_emp1", "CHARLIE", "C", "222 MAIN ST", "", "60601", "ACME GLOBAL CORP", "ANALYST"),
        ("r_emp2", "DELTA", "D", "222 MAIN ST", "", "60601", "ACME GLOBAL LLC", "MANAGER"),
        ("r_emp3", "ECHO", "E", "222 MAIN ST", "", "60601", "ACME GLOBAL INC", "DIRECTOR"),
        # COMMERCIAL_HQ via FEC committee address cross-check
        ("r_cmte", "FOXTROT", "F", "777 CAPITOL WAY", "", "20001", "SELF", "CONSULTANT"),
        # COMMERCIAL_HQ via SpicyEntities / external org match (3 surnames >= 50%)
        ("r_org1", "GOLF", "G", "333 BROAD ST", "", "10004", "MEGABANK FINANCIAL", "VP"),
        ("r_org2", "HOTEL", "H", "333 BROAD ST", "", "10004", "MEGABANK FINANCIAL", "VP"),
        ("r_org3", "IGLOO", "I", "333 BROAD ST", "", "10004", "MEGABANK FINANCIAL", "VP"),
        # MULTI_UNIT_RESIDENTIAL via street2 unit numbers at same building
        ("r_mu1", "INDIA", "I", "400 HARBOR DR", "APT 1A", "02110", "UNIQ1 BAKERY", "NURSE"),
        ("r_mu2", "JULIET", "J", "400 HARBOR DR", "APT 2B", "02110", "UNIQ2 FLORIST", "TEACHER"),
        # SAME_SURNAME_HOUSEHOLD (2 donors sharing same surname)
        ("r_hh1", "PAPA", "JOHN", "600 BIRCH LN", "", "22030", "UNIQ_A CAFE", "ENGINEER"),
        ("r_hh2", "PAPA", "JANE", "600 BIRCH LN", "", "22030", "UNIQ_B DELI", "DOCTOR"),
        # SINGLE_FAMILY_RESIDENTIAL: small 3-surname residential house with non-corporate shared employer ("LOCAL DINER")
        # MUST NOT be auto-erased as COMMERCIAL_HQ!
        ("r_straw1", "QUEBEC", "Q", "700 SYCAMORE CT", "", "22031", "LOCAL DINER", "COOK"),
        ("r_straw2", "ROMEO", "R", "700 SYCAMORE CT", "", "22031", "LOCAL DINER", "SERVER"),
        ("r_straw3", "SIERRA", "S", "700 SYCAMORE CT", "", "22031", "LOCAL DINER", "HOST"),
        # SINGLE_FAMILY_RESIDENTIAL: 3 surnames sharing "US GOVERNMENT" on "710 COLLEGE AVE"
        ("r_gov1", "UNIFORM", "U", "710 COLLEGE AVE", "", "22033", "US GOVERNMENT", "ANALYST"),
        ("r_gov2", "VICTOR", "V", "710 COLLEGE AVE", "", "22033", "US GOVERNMENT", "ANALYST"),
        ("r_gov3", "WHISKEY", "W", "710 COLLEGE AVE", "", "22033", "US GOVERNMENT", "ANALYST"),
        # SINGLE_FAMILY_RESIDENTIAL: "45 BOX ELDER RD" and "ONE OAK LN"
        ("r_boxrd", "XRAY", "X", "45 BOX ELDER RD", "", "22034", "SELF", "OWNER"),
        ("r_oneoak", "YANKEE", "Y", "ONE OAK LN", "", "22035", "SELF", "OWNER"),
        # UNPARSED_OR_MISSING
        ("r_unp", "TANGO", "T", "INFORMATION REQUESTED", "", "22032", "SELF", "OWNER"),
    ]
    # Add unlabeled 10-surname retirement building -> MULTI_UNIT_RESIDENTIAL
    for idx in range(10):
        rows.append((f"r_ret{idx}", f"RETIREE{idx}", "R", "500 SUNSET RD", "", "33101", "RETIRED", "RETIRED"))

    con = duckdb.connect(":memory:")
    try:
        tbl = pa.table(
            {
                "record_id": [r[0] for r in rows],
                "norm_last": [r[1] for r in rows],
                "norm_first": [r[2] for r in rows],
                "street1_raw": [r[3] for r in rows],
                "street2_raw": [r[4] for r in rows],
                "zip5": [r[5] for r in rows],
                "employer_raw": [r[6] for r in rows],
                "occupation_raw": [r[7] for r in rows],
            }
        )
        con.register("cls_in", tbl)
        stats = classify_electronic_addresses(
            con,
            "cls_in",
            output_table="cls_out",
            fec_committee_addresses_parquet=cmte_pq,
            extra_commercial_org_names=["MEGABANK FINANCIAL"],
        )
        by_id = dict(con.execute("SELECT record_id, address_class FROM cls_out").fetchall())
        assert by_id["r_po"] == ADDR_CLASS_PO_BOX
        assert by_id["r_ste"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_emp1"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_cmte"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_org1"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_mu1"] == ADDR_CLASS_MULTI_UNIT_RESIDENTIAL
        assert by_id["r_ret0"] == ADDR_CLASS_MULTI_UNIT_RESIDENTIAL
        assert by_id["r_hh1"] == ADDR_CLASS_SAME_SURNAME_HOUSEHOLD
        assert by_id["r_straw1"] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
        assert by_id["r_gov1"] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
        assert by_id["r_boxrd"] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
        assert by_id["r_oneoak"] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
        assert by_id["r_unp"] == ADDR_CLASS_UNPARSED_OR_MISSING
        assert stats.fec_committee_address_matches == 1
        assert stats.spicyentities_org_matches >= 1
    finally:
        con.close()


def test_classify_law_firm_spelling_variants_without_harming_residential_straw_rings() -> None:
    rows = [
        # Law-firm punctuation/spelling variants (3 distinct employer_root strings sharing brand 'MORGAN',
        # no corporate suffix cue, all professional office occupations) -> COMMERCIAL_HQ
        ("lf1", "ALPHA", "ALICE", "415 LIBERTY ST", "", "15222", "MORGAN & MORGAN P.A.", "ATTORNEY"),
        ("lf2", "BRAVO", "BRIAN", "415 LIBERTY ST", "", "15222", "MORGAN AND MORGAN", "TRIAL LAWYER"),
        ("lf3", "CHARLIE", "CAROL", "415 LIBERTY ST", "", "15222", "MORGAN, MORGAN & SMITH", "PARTNER"),
        # Second law-firm punctuation variant set (L.L.P. / P.C. / comma variant + 1 retired -> 75% share, 75% office)
        ("lf4", "DELTA", "DAN", "820 MARKET ST", "", "19107", "SUSMAN GODFREY L.L.P.", "ATTORNEY"),
        ("lf5", "ECHO", "EVA", "820 MARKET ST", "", "19107", "SUSMAN GODFREY P.C.", "TRIAL LAWYER"),
        ("lf6", "FOXTROT", "FRANK", "820 MARKET ST", "", "19107", "SUSMAN, GODFREY & COUSINS", "PARTNER"),
        ("lf7", "GOLF", "GRACE", "820 MARKET ST", "", "19107", "RETIRED", "RETIRED"),
        # Non-office residential straw donors sharing a brand prefix with spelling variants -> SINGLE_FAMILY_RESIDENTIAL
        ("st1", "HOTEL", "HENRY", "712 SYCAMORE LN", "", "22031", "VALLEY DINER", "COOK"),
        ("st2", "INDIA", "IRENE", "712 SYCAMORE LN", "", "22031", "VALLEY DINER & GRILL", "SERVER"),
        ("st3", "JULIET", "JACOB", "712 SYCAMORE LN", "", "22031", "VALLEY DINER CAFE", "HOST"),
        # Residential straw donors with minority (<50%) office occupation -> SINGLE_FAMILY_RESIDENTIAL
        ("st4", "KILO", "KAREN", "814 MAPLE CT", "", "22032", "RIVERSIDE BAKERY", "OWNER"),
        ("st5", "LIMA", "LIAM", "814 MAPLE CT", "", "22032", "RIVERSIDE BAKERY & CAFE", "BAKER"),
        ("st6", "MIKE", "MARIA", "814 MAPLE CT", "", "22032", "RIVERSIDE BAKERY SHOP", "PRESIDENT"),
    ]

    con = duckdb.connect(":memory:")
    try:
        tbl = pa.table(
            {
                "record_id": [r[0] for r in rows],
                "norm_last": [r[1] for r in rows],
                "norm_first": [r[2] for r in rows],
                "street1_raw": [r[3] for r in rows],
                "street2_raw": [r[4] for r in rows],
                "zip5": [r[5] for r in rows],
                "employer_raw": [r[6] for r in rows],
                "occupation_raw": [r[7] for r in rows],
            }
        )
        con.register("law_in", tbl)
        classify_electronic_addresses(con, "law_in", output_table="law_out")
        out = {
            r[0]: (r[1], r[2])
            for r in con.execute(
                "SELECT record_id, address_class, building_top_employer_surnames FROM law_out"
            ).fetchall()
        }
        # Confirm exact top_employer_surnames == 1 so the brand-prefix + office-occ clause did the work
        for rid in ("lf1", "lf2", "lf3", "lf4", "lf5", "lf6", "lf7"):
            assert out[rid][0] == ADDR_CLASS_COMMERCIAL_HQ, (rid, out[rid])
            assert out[rid][1] == 1, (rid, out[rid])
        for rid in ("st1", "st2", "st3", "st4", "st5", "st6"):
            assert out[rid][0] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, (rid, out[rid])
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 5. Pure-Python Modularity, All-Pairs Transitive & Gendered Guards, Pre-Collapse Suffixes
# ---------------------------------------------------------------------------


def test_pure_python_modularity_all_pairs_bridges_gendered_pairs_and_iterative_chain() -> None:
    # 1. Iterative anti-chaining on 1,500-node chain (must NOT raise RecursionError!)
    big_n = 1500
    big_ids = list(range(1, big_n + 1))
    big_edges = [(i, i + 1, 0.99) for i in range(1, big_n)]
    big_meta = {i: ("JOHN", "SMITH", "") for i in big_ids}
    big_clusters, big_splits, _ = refine_clusters_modularity(big_ids, big_edges, big_meta)
    assert big_splits >= 1
    assert len(set(big_clusters.values())) >= 60

    # 2. Two dense cliques {1,2,3} and {4,5,6} joined by one weak bridge -> Louvain splits cleanly!
    clique_ids = [1, 2, 3, 4, 5, 6]
    clique_edges = [
        (1, 2, 0.99), (1, 3, 0.99), (2, 3, 0.99),
        (4, 5, 0.99), (4, 6, 0.99), (5, 6, 0.99),
        (3, 4, 0.981),
    ]
    clique_meta = {i: ("JOHN", "SMITH", "") for i in clique_ids}
    c_clusters, c_splits, _ = refine_clusters_modularity(clique_ids, clique_edges, clique_meta)
    assert c_splits >= 1
    assert c_clusters[1] == c_clusters[2] == c_clusters[3]
    assert c_clusters[4] == c_clusters[5] == c_clusters[6]
    assert c_clusters[1] != c_clusters[4]

    # 3. Transitive bridge JOHN(1) — J(2) — JANE(3) MUST split (no JOHN & JANE in same cluster!)
    br_ids = [1, 2, 3]
    br_edges = [(1, 2, 0.995), (2, 3, 0.995)]
    br_meta = {1: ("JOHN", "DOE", ""), 2: ("J", "DOE", ""), 3: ("JANE", "DOE", "")}
    br_clusters, br_splits, _ = refine_clusters_modularity(br_ids, br_edges, br_meta)
    assert br_splits >= 1
    assert br_clusters[1] != br_clusters[3]
    assert br_clusters[2] != br_clusters[1] and br_clusters[2] != br_clusters[3]

    # 4. Transitive suffix bridge JR(10) — ""(11) — SR(12) MUST split (no JR & SR in same cluster!)
    sf_ids = [10, 11, 12]
    sf_edges = [(10, 11, 0.995), (11, 12, 0.995)]
    sf_meta = {10: ("ROBERT", "MALLINO", "JR"), 11: ("ROBERT", "MALLINO", ""), 12: ("ROBERT", "MALLINO", "SR")}
    sf_clusters, sf_splits, _ = refine_clusters_modularity(sf_ids, sf_edges, sf_meta)
    assert sf_splits >= 1
    assert sf_clusters[10] != sf_clusters[12]
    assert sf_clusters[11] != sf_clusters[10] and sf_clusters[11] != sf_clusters[12]

    # 5. Gendered spouse pairs MUST ALL be rejected!
    gendered = [
        ("ROBERT", "ROBERTA"), ("MICHAEL", "MICHAELA"), ("ALEXANDER", "ALEXANDRA"),
        ("DAN", "DANA"), ("DON", "DONNA"), ("PAUL", "PAULA"), ("CARL", "CARLA"),
        ("ERIC", "ERICA"), ("PATRICK", "PATRICIA"), ("STEPHEN", "STEPHANIE"),
        ("JOSEPH", "JOSEPHINE"), ("LOUIS", "LOUISE"), ("GEORGE", "GEORGIA"),
        ("RAY", "RAYA"), ("MARTIN", "MARTINA"), ("VICTOR", "VICTORIA"),
        ("CHRISTIAN", "CHRISTINA"),
    ]
    g_ids: list[int] = []
    g_edges: list[tuple[int, int, float]] = []
    g_meta: dict[int, tuple[str, str, str]] = {}
    for idx, (m_name, f_name) in enumerate(gendered):
        u, v = idx * 2 + 1, idx * 2 + 2
        g_ids.extend([u, v])
        g_edges.append((u, v, 0.995))
        g_meta[u] = (m_name, f"FAM{idx}", "")
        g_meta[v] = (f_name, f"FAM{idx}", "")
    g_clusters, _, g_rejected = refine_clusters_modularity(g_ids, g_edges, g_meta)
    assert g_rejected == len(gendered)
    for idx in range(len(gendered)):
        assert g_clusters[idx * 2 + 1] != g_clusters[idx * 2 + 2]


def test_electronic_donor_linker_preserves_jr_sr_precollapse_and_block_cap(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_link", max_block_size=3)
    con = cfg.open_duckdb()
    try:
        rows = [
            # Excluded pre-Splink
            ("p1", "C1", 100.0, date(2026, 1, 1), 2026, False, "direct", False, None, "BOXER", "BOB", "", "PO BOX 1", "PO BOX 1", "20001", "", ADDR_CLASS_PO_BOX, False, False),
            ("c1", "C1", 500.0, date(2026, 1, 1), 2026, False, "direct", False, None, "CORP", "CARL", "", "500 K ST STE 100", "500 K ST", "20005", "ACME", ADDR_CLASS_COMMERCIAL_HQ, False, False),
            # Exact duplicate (pre-collapsed into 1 profile)
            ("d1a", "C1", 200.0, date(2026, 1, 2), 2026, False, "direct", False, None, "MERCER", "JON", "", "10 OAK LN", "10 OAK LN", "22001", "WIDGET", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("d1b", "C1", 300.0, date(2026, 1, 3), 2026, False, "direct", False, None, "MERCER", "JON", "", "10 OAK LN", "10 OAK LN", "22001", "WIDGET", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            # Father/son JR vs SR at identical (last, first, street, zip5) -> MUST STAY 2 PROFILES & 2 CLUSTERS!
            ("fs1", "C1", 250.0, date(2026, 1, 4), 2026, False, "direct", False, None, "MALLINO", "ROBERT", "JR", "25 OAK LN", "25 OAK LN", "22001", "LAW", ADDR_CLASS_SAME_SURNAME_HOUSEHOLD, False, False),
            ("fs2", "C1", 250.0, date(2026, 1, 4), 2026, False, "direct", False, None, "MALLINO", "ROBERT", "SR", "25 OAK LN", "25 OAK LN", "22001", "LAW", ADDR_CLASS_SAME_SURNAME_HOUSEHOLD, False, False),
            # 5 distinct profiles in same (zip5='22002', norm_last='COMMON') -> exceeds max_block_size=3!
            ("ov1", "C1", 50.0, date(2026, 1, 5), 2026, False, "direct", False, None, "COMMON", "ALICE", "", "11 PINE ST", "11 PINE ST", "22002", "", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("ov2", "C1", 50.0, date(2026, 1, 5), 2026, False, "direct", False, None, "COMMON", "BRIAN", "", "12 PINE ST", "12 PINE ST", "22002", "", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("ov3", "C1", 50.0, date(2026, 1, 5), 2026, False, "direct", False, None, "COMMON", "CAROL", "", "13 PINE ST", "13 PINE ST", "22002", "", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("ov4", "C1", 50.0, date(2026, 1, 5), 2026, False, "direct", False, None, "COMMON", "DAVID", "", "14 PINE ST", "14 PINE ST", "22002", "", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("ov5", "C1", 50.0, date(2026, 1, 5), 2026, False, "direct", False, None, "COMMON", "ELENA", "", "15 PINE ST", "15 PINE ST", "22002", "", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
        ]
        cols = [
            "record_id", "reporting_committee_id", "amount_usd", "transaction_date", "effective_cycle",
            "is_conduit_earmark", "conduit_channel", "is_dark_default_recurring", "recurring_cadence",
            "norm_last", "norm_first", "norm_suffix", "canonical_street", "canonical_building_street",
            "zip5", "employer_root", "address_class", "is_fec_committee_address", "is_spicyentities_org_match",
        ]
        tbl = pa.table({c: [r[i] for r in rows] for i, c in enumerate(cols)})
        con.register("classified_in", tbl)

        stats = link_electronic_donors(con, "classified_in", cfg, write_artifacts=True)
        assert stats.excluded_pre_splink_rows == 2
        assert stats.eligible_residential_rows == 9
        # d1a+d1b -> 1; fs1 (JR) + fs2 (SR) -> 2 (NOT collapsed!); ov1..ov5 -> 5 => 8 total profiles
        assert stats.precollapsed_profiles == 8
        assert stats.max_observed_zip_last_block == 5
        assert stats.overflow_zip_last_blocks_capped == 1

        # Verify JR and SR remain 2 distinct donor clusters!
        jr_sr = con.execute(
            "SELECT norm_suffix, donor_cluster_id FROM enclave_donor_profiles WHERE norm_last = 'MALLINO' ORDER BY norm_suffix"
        ).fetchall()
        assert len(jr_sr) == 2
        assert jr_sr[0][1] != jr_sr[1][1]

        # Verify ZERO raw street address columns in any emitted enclave Parquet
        for name in (
            "electronic_donor_profiles.parquet",
            "electronic_uncertain_pairs.parquet",
            "electronic_address_cluster_summary.parquet",
        ):
            schema = pq.read_schema(cfg.root_dir / name)
            assert all("street" not in col.lower() for col in schema.names)
            assert (schema.metadata or {}).get(b"spicy_regs:audience") == b"internal_evidence_only"
    finally:
        con.close()


def test_electronic_donor_linker_abstention_band_holds_without_merging(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_abstain")
    con = cfg.open_duckdb()
    try:
        rows = [
            ("a1", "C1", 200.0, date(2026, 2, 1), 2026, False, "direct", False, None, "CLARK", "ROBERT", "", "100 PINE ST", "100 PINE ST", "22011", "ACME", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("a2", "C1", 200.0, date(2026, 2, 2), 2026, False, "direct", False, None, "CLARK", "ROBERT", "", "900 BIRCH AVE", "900 BIRCH AVE", "22011", "BETA", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("m1", "C1", 200.0, date(2026, 2, 1), 2026, False, "direct", False, None, "HALE", "JONATHAN", "", "250 CEDAR LN", "250 CEDAR LN", "22012", "GAMMA", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("m2", "C1", 200.0, date(2026, 2, 2), 2026, False, "direct", False, None, "HALE", "JONATHON", "", "250 CEDAR LN", "250 CEDAR LN", "22012", "GAMMA", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
        ]
        for i in range(150):
            rows.append(
                (f"bg{i}", "C1", 100.0, date(2026, 2, 3), 2026, False, "direct", False, None, f"SURNAME{i}", f"FIRST{i}", "", f"{10 + i} ELM ST", f"{10 + i} ELM ST", f"221{i % 90:02d}", f"ORG{i}", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False)
            )
        cols = [
            "record_id", "reporting_committee_id", "amount_usd", "transaction_date", "effective_cycle",
            "is_conduit_earmark", "conduit_channel", "is_dark_default_recurring", "recurring_cadence",
            "norm_last", "norm_first", "norm_suffix", "canonical_street", "canonical_building_street",
            "zip5", "employer_root", "address_class", "is_fec_committee_address", "is_spicyentities_org_match",
        ]
        con.register("abstain_in", pa.table({c: [r[i] for r in rows] for i, c in enumerate(cols)}))
        stats = link_electronic_donors(con, "abstain_in", cfg, abstention_low=0.85, merge_threshold=0.98)
        assert stats.held_uncertain_pairs == 1
        assert stats.splink_hard_match_pairs == 1
        assert stats.accepted_compatible_match_pairs == 1
        assert stats.distinct_donor_clusters == 153
        held = con.execute("SELECT p_match, status FROM enclave_uncertain_pairs").fetchall()
        assert len(held) == 1
        assert 0.85 <= float(held[0][0]) < 0.98
        assert held[0][1] == "held_uncertain"
    finally:
        con.close()


def test_bulk_sql_cohorts_pure_duckdb_no_splink(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_bulk")
    bulk_pq = tmp_path / "sample_bulk.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"record_id": "b1", "source_representation_role": "snapshot", "correction_operation": "none", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 1), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "ACTBLUE", "other_native_id": ACTBLUE_COMMITTEE_ID, "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                {"record_id": "b2", "source_representation_role": "snapshot", "correction_operation": "none", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 8), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "ACTBLUE", "other_native_id": ACTBLUE_COMMITTEE_ID, "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                {"record_id": "b3", "source_representation_role": "snapshot", "correction_operation": "none", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 15), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "ACTBLUE", "other_native_id": ACTBLUE_COMMITTEE_ID, "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                {"record_id": "b4", "source_representation_role": "snapshot", "correction_operation": "none", "reporting_committee_id": ACTBLUE_COMMITTEE_ID, "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 1), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "EARMARKED", "other_native_id": "C00703975", "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                {"record_id": "b5", "source_representation_role": "snapshot", "correction_operation": "none", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 500.0, "transaction_date": date(2026, 2, 1), "source_cycle": 2026, "transaction_type": "15", "memo_indicator": "", "memo_text": "", "other_native_id": "", "contributor_name": "SMITH, LEE", "contributor_zip": "20002", "employer": "ACME"},
            ]
        ),
        bulk_pq,
    )

    stats = build_bulk_sql_cohorts(bulk_pq, cfg, write_artifact=True)
    assert stats.used_splink is False
    assert stats.dedupe_stats.excluded_conduit_passthrough == 1
    assert stats.dark_default_stats.flagged_recurring_rows == 3
    assert stats.total_cohorts == 2
    assert stats.total_non_recurring_usd == 500.0
    out_pq = cfg.root_dir / "bulk_donor_cohorts.parquet"
    assert out_pq.is_file()
    assert (pq.read_schema(out_pq).metadata or {}).get(b"spicy_regs:used_splink") == b"false"


# ---------------------------------------------------------------------------
# 6. 2-Hop Temporal Bundling Detector & Planted Synthetic Benchmark (KILL-1B + Stage Integrity)
# ---------------------------------------------------------------------------


def test_two_hop_bundling_detector_scoring_and_exclusions() -> None:
    con = duckdb.connect(":memory:")
    try:
        rows = []
        for i, sn in enumerate(("A1", "B2", "C3", "D4")):
            rows.append(("addr_hmac:ring", "22001", "C00703975", date(2026, 3, 1) + timedelta(days=i), sn, f"donor:{i}", 2900.0, False, ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False))
        for i, sn in enumerate(("E1", "F2", "G3", "H4")):
            rows.append(("addr_hmac:hq", "22001", "C00703975", date(2026, 3, 1), sn, f"donor:hq{i}", 3300.0, False, ADDR_CLASS_COMMERCIAL_HQ, False))
        for i, sn in enumerate(("I1", "J2", "K3", "L4")):
            rows.append(("addr_hmac:dd", "22001", "C00703975", date(2026, 3, 1), sn, f"donor:dd{i}", 50.0, True, ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, True))
        for i, sn in enumerate(("M1", "N2", "O3")):
            rows.append(("addr_hmac:micro", "22001", "C00703975", date(2026, 3, 1), sn, f"donor:m{i}", 25.0, True, ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False))

        cols = [
            "address_cluster_key", "zip5", "reporting_committee_id", "transaction_date",
            "norm_last", "donor_cluster_id", "amount_usd", "is_conduit_earmark",
            "address_class", "is_dark_default_recurring",
        ]
        con.register("linked_in", pa.table({c: [r[i] for r in rows] for i, c in enumerate(cols)}))
        anomalies = detect_residential_bundling_anomalies(con, "linked_in")
        flagged_keys = {a.address_cluster_key for a in anomalies if a.is_flagged}
        assert flagged_keys == {"addr_hmac:ring"}
        assert all(a.address_cluster_key not in {"addr_hmac:hq", "addr_hmac:dd"} for a in anomalies)
    finally:
        con.close()


def test_planted_synthetic_benchmark_passes_kill_1b_and_stage_integrity(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_bench")
    res, _anomalies = run_planted_synthetic_benchmark(
        cfg,
        live_electronic_parquet_glob=None,
        num_positive_rings=20,
        write_artifacts=True,
    )
    assert res.planted_rings_total == 20
    assert res.planted_rings_detected == 20
    # Per-building decoy accounting: 10 comm + 5 pobox + 5 hh + 5 dark_default + 5 multi_unit + 3 small_conduit + 2 wide_gap = 35
    assert res.planted_decoys_total == 35
    assert res.planted_decoys_flagged == 0
    assert res.commercial_hq_decoys_total == 10
    assert res.commercial_hq_decoys_classified_as_commercial == 10
    assert res.commercial_hq_decoys_flagged == 0
    # P0-2 Stage-3 decoy routing integrity: EVERY decoy group MUST land in its intended class!
    assert res.stage_integrity_passed is True
    assert res.decoy_stage_integrity["dark_default_recurring"]["scenarios_in_expected_class"] == 5
    assert res.decoy_stage_integrity["small_dollar_conduit"]["scenarios_in_expected_class"] == 3
    assert res.decoy_stage_integrity["wide_temporal_gap"]["scenarios_in_expected_class"] == 2
    assert res.decoy_stage_integrity["multi_unit_residential"]["scenarios_in_expected_class"] == 5
    assert res.decoy_stage_integrity["commercial_hq"]["scenarios_in_expected_class"] == 10
    assert res.decoy_stage_integrity["po_box"]["scenarios_in_expected_class"] == 5
    assert res.decoy_stage_integrity["same_surname_household"]["scenarios_in_expected_class"] == 5

    assert res.planted_precision >= 0.90
    assert res.planted_recall >= 0.90
    assert res.commercial_hq_fp_rate <= 0.05
    assert res.kill_1b_passed is True

    report = benchmark_result_to_dict(res)
    report_text = json.dumps(report)
    assert "SYCAMORE" not in report_text
    assert "MONROE" not in report_text
    saved = json.loads((cfg.root_dir / "planted_benchmark_report.json").read_text(encoding="utf-8"))
    assert saved["audience"] == ENCLAVE_AUDIENCE
    assert saved["public_export_prohibited"] is True


LOCAL_V33_CATALOG = Path.home() / "Work" / "artifacts" / "spicyentities-cat-v33" / "spicyentities-cat"


@pytest.mark.skipif(
    not (LOCAL_V33_CATALOG / "catalog.lock.json").is_file(),
    reason="Local compiled spicyentities-cat-v33 catalog not present",
)
def test_readonly_spicyentities_committee_resolution_writes_zero_files() -> None:
    lock_before = (LOCAL_V33_CATALOG / "catalog.lock.json").stat().st_mtime_ns
    resolved = resolve_committees_readonly(
        {"C00703975", "C00431445"},
        spicyentities_catalog_dir=LOCAL_V33_CATALOG,
    )
    lock_after = (LOCAL_V33_CATALOG / "catalog.lock.json").stat().st_mtime_ns
    assert lock_before == lock_after
    assert "C00431445" in resolved
    assert resolved["C00431445"].org_id is not None
    assert resolved["C00431445"].org_id.startswith("org:")
    assert resolved["C00431445"].spicyentities_lock_sha256 is not None
