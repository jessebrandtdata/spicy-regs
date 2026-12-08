"""Comprehensive unit tests for the strictly internal FEC donor analytics enclave.

Covers:
- Fail-closed ``EnclaveBoundaryError`` (git repos/worktrees, public/R2/catalog paths,
  remote URIs, insecure key perms, audience enforcement, path traversal).
- Conduit/earmark deduplication (ActBlue/WinRed, 15E/24T, policy /3 memo_indicator='X'),
  IND filtering, ``amount <= 0`` removal, and ``effective_cycle`` derivation.
- Dark-default recurring micro-donation filter (7d/14d/30d cadences, >=3 occurrences).
- ``usaddress`` parser & 6-way classifier (PO_BOX, COMMERCIAL_HQ via cues/employer
  concentration/FEC committee address/SpicyEntities orgs, MULTI_UNIT_RESIDENTIAL,
  SAME_SURNAME_HOUSEHOLD, SINGLE_FAMILY_RESIDENTIAL, UNPARSED_OR_MISSING).
- Electronic Splink 5.0 linkage: pre-Splink filtering, exact pre-collapse,
  ``max_block_size`` cap, ``p_match`` abstention band, pure-Python Louvain modularity
  & anti-chaining refinement, internal-only HMAC-SHA256 determinism/isolation, and
  zero raw street columns in emitted summaries.
- Bulk pure-SQL DuckDB cohort rollups (``used_splink=False``).
- 2-hop temporal-window bundling detector (ZERO Benford) + read-only SpicyEntities join.
- Planted synthetic benchmark ``KILL-1B`` gate (>=90% precision, <=5% commercial-HQ FP).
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
# 1. Enclave Boundary, Key Manager, Metadata & License Guards
# ---------------------------------------------------------------------------


def test_enclave_boundary_refuses_git_public_r2_and_catalog_paths(tmp_path: Path) -> None:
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

    # 4. Refuses remote URIs
    for uri in ("s3://bucket/key", "r2://bucket/key", "https://data.spicygov.ai/x.parquet"):
        with pytest.raises(EnclaveBoundaryError, match="remote URI"):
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


def test_enclave_key_permissions_hmac_determinism_and_artifact_headers(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "local_enclave")
    key1 = cfg.load_key()
    assert len(key1) >= 32
    assert cfg.key_file is not None and cfg.key_file.is_file()
    assert (cfg.key_file.stat().st_mode & 0o077) == 0

    # Deterministic reload & deterministic HMAC-SHA256
    key2 = load_or_create_enclave_key(cfg.key_file)
    assert key1 == key2
    h1 = compute_address_cluster_key("123 MAPLE ST", "20001", key1)
    h2 = compute_address_cluster_key("123 maple st ", "20001", key2)
    assert h1 == h2
    assert h1.startswith("addr_hmac:")
    assert "MAPLE" not in h1

    # Different enclave key yields completely different HMAC digest
    cfg_other = EnclaveConfig(root_dir=tmp_path / "other_enclave")
    key_other = cfg_other.load_key()
    h_other = compute_address_cluster_key("123 MAPLE ST", "20001", key_other)
    assert h_other != h1

    # Insecure key file permissions (0644) fail closed
    os.chmod(cfg.key_file, 0o644)
    with pytest.raises(EnclaveBoundaryError, match="insecure permissions"):
        load_or_create_enclave_key(cfg.key_file)
    os.chmod(cfg.key_file, 0o600)

    # Artifact writers enforce internal_evidence_only metadata, 52 U.S.C. header, and 0600 perms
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
    assert "splink" in closure
    assert "usaddress" in closure
    assert "duckdb" in closure
    assert "pyarrow" in closure
    for bad in ("leidenalg", "igraph", "python-igraph", "pymupdf", "fitz", "libpostal"):
        assert bad not in closure


# ---------------------------------------------------------------------------
# 2. Conduit/Earmark Dedupe, $0/Refund Filter & Effective Cycle Derivation
# ---------------------------------------------------------------------------


def test_derive_effective_cycle_and_clean_fec_text() -> None:
    assert derive_effective_cycle(None, date(2025, 3, 15)) == 2026
    assert derive_effective_cycle(None, date(2026, 10, 1)) == 2026
    assert derive_effective_cycle(None, date(1997, 8, 5)) == 1998
    assert derive_effective_cycle(2024, date(2023, 2, 1)) == 2024
    assert derive_effective_cycle(None, None) is None
    assert clean_fec_text('"  "') == ""
    assert clean_fec_text('""') == ""
    assert clean_fec_text('"EARMARKED FROM WINRED"') == "EARMARKED FROM WINRED"


def test_conduit_dedupe_electronic_and_bulk() -> None:
    con = duckdb.connect(":memory:")
    try:
        # Electronic rows: mix of IND, PAC, $0, negative refund, memo='X', ActBlue passthrough, recipient earmark, legacy quoted blank conduit_name
        elec_tbl = pa.Table.from_pylist(
            [
                # 1. Direct IND gift (kept, cycle derived 2025 -> 2026, quoted blank conduit_name stripped!)
                {
                    "record_id": "e1", "reporting_committee_id": "C00703975", "entity_type": "IND",
                    "amount": 500.0, "transaction_date": date(2025, 4, 10), "source_cycle": None,
                    "transaction_code": "15", "memo_indicator": "", "memo_text": "", "conduit_name": '"  "',
                    "contributor_last_name": "SMITH", "contributor_first_name": "ALICE",
                    "contributor_street1": "100 OAK ST", "contributor_street2": "", "contributor_zip": "20001-1234",
                    "employer": "SELF", "occupation": "ENGINEER",
                },
                # 2. Recipient committee earmarked via ActBlue (kept ONCE, tagged actblue)
                {
                    "record_id": "e2", "reporting_committee_id": "C00703975", "entity_type": "IND",
                    "amount": 250.0, "transaction_date": date(2026, 2, 1), "source_cycle": None,
                    "transaction_code": "15E", "memo_indicator": "", "memo_text": "* Earmarked Contribution: ActBlue",
                    "conduit_name": "ActBlue", "contributor_last_name": "JONES", "contributor_first_name": "BOB",
                    "contributor_street1": "200 PINE RD", "contributor_street2": "", "contributor_zip": "20002",
                    "employer": "RETIRED", "occupation": "RETIRED",
                },
                # 3. ActBlue conduit-side passthrough 15E (EXCLUDED so dollar isn't double-counted!)
                {
                    "record_id": "e3", "reporting_committee_id": ACTBLUE_COMMITTEE_ID, "entity_type": "IND",
                    "amount": 250.0, "transaction_date": date(2026, 2, 1), "source_cycle": None,
                    "transaction_code": "15E", "memo_indicator": "", "memo_text": "EARMARKED FOR C00703975",
                    "conduit_name": "", "contributor_last_name": "JONES", "contributor_first_name": "BOB",
                    "contributor_street1": "200 PINE RD", "contributor_street2": "", "contributor_zip": "20002",
                    "employer": "RETIRED", "occupation": "RETIRED",
                },
                # 4. Non-IND PAC row (EXCLUDED)
                {
                    "record_id": "e4", "reporting_committee_id": "C00703975", "entity_type": "PAC",
                    "amount": 5000.0, "transaction_date": date(2026, 2, 1), "source_cycle": None,
                    "transaction_code": "15", "memo_indicator": "", "memo_text": "", "conduit_name": "",
                    "contributor_last_name": "", "contributor_first_name": "",
                    "contributor_street1": "1 K ST NW", "contributor_street2": "", "contributor_zip": "20005",
                    "employer": "", "occupation": "",
                },
                # 5. $0 micro-donation & negative refund (EXCLUDED)
                {
                    "record_id": "e5", "reporting_committee_id": "C00703975", "entity_type": "IND",
                    "amount": 0.0, "transaction_date": date(2026, 2, 1), "source_cycle": None,
                    "transaction_code": "15", "memo_indicator": "", "memo_text": "", "conduit_name": "",
                    "contributor_last_name": "ZERO", "contributor_first_name": "ZOE",
                    "contributor_street1": "300 ELM ST", "contributor_street2": "", "contributor_zip": "20003",
                    "employer": "", "occupation": "",
                },
                {
                    "record_id": "e6", "reporting_committee_id": "C00703975", "entity_type": "IND",
                    "amount": -100.0, "transaction_date": date(2026, 2, 2), "source_cycle": None,
                    "transaction_code": "15", "memo_indicator": "", "memo_text": "", "conduit_name": "",
                    "contributor_last_name": "REFUND", "contributor_first_name": "RAY",
                    "contributor_street1": "300 ELM ST", "contributor_street2": "", "contributor_zip": "20003",
                    "employer": "", "occupation": "",
                },
                # 6. Policy /3 memo_indicator = 'X' (EXCLUDED)
                {
                    "record_id": "e7", "reporting_committee_id": "C00703975", "entity_type": "IND",
                    "amount": 1000.0, "transaction_date": date(2026, 2, 3), "source_cycle": None,
                    "transaction_code": "15", "memo_indicator": "X", "memo_text": "* Joint Fundraiser", "conduit_name": "",
                    "contributor_last_name": "MEMO", "contributor_first_name": "MAX",
                    "contributor_street1": "400 CEDAR LN", "contributor_street2": "", "contributor_zip": "20004",
                    "employer": "", "occupation": "",
                },
            ]
        )
        con.register("src_elec", elec_tbl)
        estats = dedupe_and_filter_fec_receipts(con, "src_elec", mode="electronic", output_table="out_elec")
        assert estats.total_input_rows == 7
        assert estats.excluded_non_individual == 1
        assert estats.excluded_nonpositive_amount == 2
        assert estats.excluded_memo_x == 1
        assert estats.excluded_conduit_passthrough == 1
        assert estats.kept_rows == 2
        assert estats.kept_direct_rows == 1
        assert estats.kept_conduit_earmark_rows == 1
        assert estats.derived_cycle_rows == 2

        kept = {
            r[0]: (r[1], r[2], r[3], r[4])
            for r in con.execute(
                "SELECT record_id, effective_cycle, is_conduit_earmark, conduit_channel, zip5 FROM out_elec"
            ).fetchall()
        }
        assert kept["e1"] == (2026, False, "direct", "20001")
        assert kept["e2"] == (2026, True, "actblue", "20002")

        # Bulk mode: excludes WinRed 15E passthrough & 24T transfer out while keeping recipient 15E & direct tip 15
        bulk_tbl = pa.Table.from_pylist(
            [
                {
                    "record_id": "b1", "reporting_committee_id": WINRED_COMMITTEE_ID, "contributor_type": "IND",
                    "amount": 100.0, "transaction_date": date(2026, 1, 5), "source_cycle": 2026,
                    "transaction_type": "15E", "memo_indicator": "", "memo_text": "EARMARKED FOR C00580100",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                {
                    "record_id": "b2", "reporting_committee_id": WINRED_COMMITTEE_ID, "contributor_type": "IND",
                    "amount": 100.0, "transaction_date": date(2026, 1, 5), "source_cycle": 2026,
                    "transaction_type": "24T", "memo_indicator": "", "memo_text": "",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                {
                    "record_id": "b3", "reporting_committee_id": "C00580100", "contributor_type": "IND",
                    "amount": 100.0, "transaction_date": date(2026, 1, 5), "source_cycle": 2026,
                    "transaction_type": "15E", "memo_indicator": "", "memo_text": "EARMARKED FROM WINRED",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
                {
                    "record_id": "b4", "reporting_committee_id": ACTBLUE_COMMITTEE_ID, "contributor_type": "IND",
                    "amount": 5.0, "transaction_date": date(2026, 1, 6), "source_cycle": 2026,
                    "transaction_type": "15", "memo_indicator": "", "memo_text": "CONTRIBUTION TO ACTBLUE",
                    "contributor_name": "DOE, JANE", "contributor_zip": "22101", "employer": "RETIRED",
                },
            ]
        )
        con.register("src_bulk", bulk_tbl)
        bstats = dedupe_and_filter_fec_receipts(con, "src_bulk", mode="bulk", output_table="out_bulk")
        assert bstats.excluded_conduit_passthrough == 2
        assert bstats.kept_rows == 2
        b_ids = {r[0] for r in con.execute("SELECT record_id FROM out_bulk").fetchall()}
        assert b_ids == {"b3", "b4"}
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 3. Dark-Default Recurring Cadence Filter (7d / 14d / 30d)
# ---------------------------------------------------------------------------


def test_dark_default_filter_flags_weekly_biweekly_monthly_only() -> None:
    con = duckdb.connect(":memory:")
    try:
        rows = []
        # Weekly chain (4 occurrences, gaps 7, 6, 8 -> all within 7d +/- 1d)
        for idx, d in enumerate([date(2026, 1, 1), date(2026, 1, 8), date(2026, 1, 14), date(2026, 1, 22)]):
            rows.append(("w" + str(idx), "C1", "actblue", "ADAMS", "AMY", "20001", 25.0, d))
        # Biweekly chain (3 occurrences, gaps 14, 15 -> 14d +/- 1d)
        for idx, d in enumerate([date(2026, 1, 2), date(2026, 1, 16), date(2026, 1, 31)]):
            rows.append(("b" + str(idx), "C1", "winred", "BAKER", "BEN", "20002", 50.0, d))
        # Monthly chain (3 occurrences across Feb 28 / Mar 31 -> 28d, 31d)
        for idx, d in enumerate([date(2026, 1, 31), date(2026, 2, 28), date(2026, 3, 31)]):
            rows.append(("m" + str(idx), "C1", "actblue", "CLARK", "CARL", "20003", 100.0, d))
        # Non-recurring: only 2 occurrences 7d apart (must NOT flag)
        for idx, d in enumerate([date(2026, 2, 1), date(2026, 2, 8)]):
            rows.append(("p" + str(idx), "C1", "direct", "DAVIS", "DAN", "20004", 50.0, d))
        # Large statutory-cap weekly ($3,300 > $500 default cap -> must NOT be excused as micro dark default!)
        for idx, d in enumerate([date(2026, 3, 1), date(2026, 3, 8), date(2026, 3, 15)]):
            rows.append(("big" + str(idx), "C1", "direct", "EVANS", "EVA", "20005", 3300.0, d))

        tbl = pa.table(
            {
                "record_id": [r[0] for r in rows],
                "reporting_committee_id": [r[1] for r in rows],
                "conduit_channel": [r[2] for r in rows],
                "norm_last": [r[3] for r in rows],
                "norm_first": [r[4] for r in rows],
                "zip5": [r[5] for r in rows],
                "amount_usd": [r[6] for r in rows],
                "transaction_date": [r[7] for r in rows],
            }
        )
        con.register("dd_in", tbl)
        stats = flag_dark_default_recurring_series(con, "dd_in", output_table="dd_out")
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
# 4. usaddress Parser & 6-Way Address Classifier
# ---------------------------------------------------------------------------


def test_parse_and_classify_all_six_address_classes(tmp_path: Path) -> None:
    # Direct unit tests for parser & employer root normalization
    assert parse_and_canonicalize_address("P.O. Box 4521").has_pobox_cue is True
    assert parse_and_canonicalize_address("PMB 204 1500 Market St").has_pobox_cue is True
    assert parse_and_canonicalize_address("555 W Adams Street", "Suite 500").has_commercial_cue is True
    assert parse_and_canonicalize_address("100 Oak Ave", "Apt 4B").has_multi_unit_cue is True
    assert parse_and_canonicalize_address("INFORMATION REQUESTED").is_unparsed is True
    assert normalize_employer_root("Wiley Rein LLP") == "WILEY REIN"
    assert normalize_employer_root("RETIRED") == ""
    assert normalize_employer_root("SELF-EMPLOYED") == ""

    # Create a tiny FEC committee address Parquet to test cross-check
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
        # COMMERCIAL_HQ via employer concentration (3 surnames sharing employer on plain street!)
        ("r_emp1", "CHARLIE", "C", "222 MAIN ST", "", "60601", "ACME GLOBAL CORP", "ANALYST"),
        ("r_emp2", "DELTA", "D", "222 MAIN ST", "", "60601", "ACME GLOBAL LLC", "MANAGER"),
        ("r_emp3", "ECHO", "E", "222 MAIN ST", "", "60601", "ACME GLOBAL INC", "DIRECTOR"),
        # COMMERCIAL_HQ via FEC committee address cross-check
        ("r_cmte", "FOXTROT", "F", "777 CAPITOL WAY", "", "20001", "SELF", "CONSULTANT"),
        # COMMERCIAL_HQ via SpicyEntities / external org name match (2/3 surnames = 67% >= 40%)
        ("r_org1", "GOLF", "G", "333 BROAD ST", "", "10004", "MEGABANK FINANCIAL SERVICES", "VP"),
        ("r_org2", "HOTEL", "H", "333 BROAD ST", "", "10004", "MEGABANK FINANCIAL CORP", "VP"),
        # MULTI_UNIT_RESIDENTIAL via street2 unit numbers at same building
        ("r_mu1", "INDIA", "I", "400 HARBOR DR", "APT 1A", "02110", "UNIQ1 CO", "NURSE"),
        ("r_mu2", "JULIET", "J", "400 HARBOR DR", "APT 2B", "02110", "UNIQ2 CO", "TEACHER"),
        # MULTI_UNIT_RESIDENTIAL via >=5 retired surnames at unlabeled senior home
        ("r_ret1", "KILO", "K", "500 SUNSET RD", "", "33101", "RETIRED", "RETIRED"),
        ("r_ret2", "LIMA", "L", "500 SUNSET RD", "", "33101", "RETIRED", "RETIRED"),
        ("r_ret3", "MIKE", "M", "500 SUNSET RD", "", "33101", "RETIRED", "RETIRED"),
        ("r_ret4", "NOVEMBER", "N", "500 SUNSET RD", "", "33101", "NOT EMPLOYED", "RETIRED"),
        ("r_ret5", "OSCAR", "O", "500 SUNSET RD", "", "33101", "RETIRED", "RETIRED"),
        # SAME_SURNAME_HOUSEHOLD (2 donors sharing same surname at residential house)
        ("r_hh1", "PAPA", "JOHN", "600 BIRCH LN", "", "22030", "UNIQ_A", "ENGINEER"),
        ("r_hh2", "PAPA", "JANE", "600 BIRCH LN", "", "22030", "UNIQ_B", "DOCTOR"),
        # SINGLE_FAMILY_RESIDENTIAL (candidate multi-surname house with diverse employers)
        ("r_sf1", "QUEBEC", "Q", "700 SYCAMORE CT", "", "22031", "BAKER SHOP", "BAKER"),
        ("r_sf2", "ROMEO", "R", "700 SYCAMORE CT", "", "22031", "BOOK STORE", "CLERK"),
        ("r_sf3", "SIERRA", "S", "700 SYCAMORE CT", "", "22031", "SELF", "WRITER"),
        # UNPARSED_OR_MISSING
        ("r_unp", "TANGO", "T", "INFORMATION REQUESTED", "", "22032", "SELF", "OWNER"),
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
        assert by_id["r_emp2"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_cmte"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_org1"] == ADDR_CLASS_COMMERCIAL_HQ
        assert by_id["r_mu1"] == ADDR_CLASS_MULTI_UNIT_RESIDENTIAL
        assert by_id["r_ret1"] == ADDR_CLASS_MULTI_UNIT_RESIDENTIAL
        assert by_id["r_hh1"] == ADDR_CLASS_SAME_SURNAME_HOUSEHOLD
        assert by_id["r_hh2"] == ADDR_CLASS_SAME_SURNAME_HOUSEHOLD
        assert by_id["r_sf1"] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
        assert by_id["r_sf2"] == ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
        assert by_id["r_unp"] == ADDR_CLASS_UNPARSED_OR_MISSING
        assert stats.fec_committee_address_matches == 1
        assert stats.spicyentities_org_matches >= 1
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 5. Pure-Python Modularity / Anti-Chaining, Splink Linkage & Bulk SQL Cohorts
# ---------------------------------------------------------------------------


def test_pure_python_modularity_anti_chaining_and_spouse_suffix_guards() -> None:
    # 1. Sparse chain 1-2-3-4-5-6 (density = 5/15 = 0.33 < 0.50) MUST be split!
    chain_ids = [1, 2, 3, 4, 5, 6]
    chain_edges = [(1, 2, 0.99), (2, 3, 0.99), (3, 4, 0.99), (4, 5, 0.99), (5, 6, 0.99)]
    chain_meta = {i: ("JOHN", "SMITH", "") for i in chain_ids}
    clusters, splits, rejected = refine_clusters_modularity(chain_ids, chain_edges, chain_meta)
    assert splits >= 1
    assert rejected == 0
    assert len(set(clusters.values())) >= 2

    # 2. Two dense cliques {1,2,3} and {4,5,6} joined by one weak bridge (3,4) -> Louvain splits cleanly!
    clique_edges = [
        (1, 2, 0.99), (1, 3, 0.99), (2, 3, 0.99),
        (4, 5, 0.99), (4, 6, 0.99), (5, 6, 0.99),
        (3, 4, 0.981),
    ]
    c_clusters, c_splits, _ = refine_clusters_modularity(chain_ids, clique_edges, chain_meta)
    assert c_splits >= 1
    assert c_clusters[1] == c_clusters[2] == c_clusters[3]
    assert c_clusters[4] == c_clusters[5] == c_clusters[6]
    assert c_clusters[1] != c_clusters[4]

    # 3. Spouse (JOHN vs JANE) and generational suffix (JR vs SR) edges MUST be rejected!
    guard_ids = [10, 11, 12, 13]
    guard_edges = [(10, 11, 0.995), (12, 13, 0.995)]
    guard_meta = {
        10: ("JOHN", "MALLINO", ""),
        11: ("JANE", "MALLINO", ""),
        12: ("ROBERT", "MALLINO", "JR"),
        13: ("ROBERT", "MALLINO", "SR"),
    }
    g_clusters, _, g_rejected = refine_clusters_modularity(guard_ids, guard_edges, guard_meta)
    assert g_rejected == 2
    assert g_clusters[10] != g_clusters[11]
    assert g_clusters[12] != g_clusters[13]


def test_electronic_donor_linker_safeguards_and_block_cap(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_link", max_block_size=3)
    con = cfg.open_duckdb()
    try:
        # Include PO_BOX + COMMERCIAL_HQ (must be excluded pre-Splink!), an exact duplicate pair (pre-collapsed),
        # a nickname pair (JON / JONATHAN same address -> Splink candidate), and a 5-profile overflowing ZIP+last block!
        rows = [
            # Excluded pre-Splink
            ("p1", "C1", 100.0, date(2026, 1, 1), 2026, False, "direct", False, None, "BOXER", "BOB", "", "PO BOX 1", "PO BOX 1", "20001", "", ADDR_CLASS_PO_BOX, False, False),
            ("c1", "C1", 500.0, date(2026, 1, 1), 2026, False, "direct", False, None, "CORP", "CARL", "", "500 K ST STE 100", "500 K ST", "20005", "ACME", ADDR_CLASS_COMMERCIAL_HQ, False, False),
            # Exact duplicate (pre-collapsed into 1 profile)
            ("d1a", "C1", 200.0, date(2026, 1, 2), 2026, False, "direct", False, None, "MERCER", "JON", "", "10 OAK LN", "10 OAK LN", "22001", "WIDGET", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            ("d1b", "C1", 300.0, date(2026, 1, 3), 2026, False, "direct", False, None, "MERCER", "JON", "", "10 OAK LN", "10 OAK LN", "22001", "WIDGET", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
            # Near-duplicate nickname at same home
            ("d2", "C1", 250.0, date(2026, 1, 4), 2026, False, "direct", False, None, "MERCER", "JONATHAN", "", "10 OAK LN", "10 OAK LN", "22001", "WIDGET", ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False, False),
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
        assert stats.eligible_residential_rows == 8
        assert stats.precollapsed_profiles == 7  # d1a + d1b pre-collapsed into 1!
        assert stats.max_observed_zip_last_block == 5
        assert stats.overflow_zip_last_blocks_capped == 1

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
        # Pair 1 (CLARK, ROBERT): same name + same ZIP at DIFFERENT streets & employers ->
        # posterior p_match lands squarely in [0.85, 0.98) abstention band (held, NOT merged!).
        # Pair 2 (HALE, JONATHAN / JONATHON): same street + same ZIP + close first name ->
        # posterior p_match >= 0.98 -> hard-merged into 1 donor cluster!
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
        assert stats.accepted_hard_match_pairs == 1
        # 154 profiles - 1 hard merge (HALE) = 153 clusters (CLARK pair stays unmerged!)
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
                # Kept recipient earmark (weekly x3 -> dark default flagged!)
                {"record_id": "b1", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 1), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "ACTBLUE", "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                {"record_id": "b2", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 8), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "ACTBLUE", "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                {"record_id": "b3", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 15), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "ACTBLUE", "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                # Conduit double-count passthrough (excluded!)
                {"record_id": "b4", "reporting_committee_id": ACTBLUE_COMMITTEE_ID, "contributor_type": "IND", "amount": 25.0, "transaction_date": date(2026, 1, 1), "source_cycle": 2026, "transaction_type": "15E", "memo_indicator": "", "memo_text": "EARMARKED", "contributor_name": "JONES, SAM", "contributor_zip": "20001", "employer": "RETIRED"},
                # Direct non-recurring gift (kept)
                {"record_id": "b5", "reporting_committee_id": "C00703975", "contributor_type": "IND", "amount": 500.0, "transaction_date": date(2026, 2, 1), "source_cycle": 2026, "transaction_type": "15", "memo_indicator": "", "memo_text": "", "contributor_name": "SMITH, LEE", "contributor_zip": "20002", "employer": "ACME"},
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
# 6. 2-Hop Temporal Bundling Detector & Planted Synthetic Benchmark (KILL-1B)
# ---------------------------------------------------------------------------


def test_two_hop_bundling_detector_scoring_and_exclusions() -> None:
    con = duckdb.connect(":memory:")
    try:
        rows = []
        # True residential straw ring: 4 unlinked surnames, $2,900 each within 3 days
        for i, sn in enumerate(("A1", "B2", "C3", "D4")):
            rows.append(("addr_hmac:ring", "22001", "C00703975", date(2026, 3, 1) + timedelta(days=i), sn, f"donor:{i}", 2900.0, False, ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, False))
        # Excluded COMMERCIAL_HQ (must NEVER be scored!)
        for i, sn in enumerate(("E1", "F2", "G3", "H4")):
            rows.append(("addr_hmac:hq", "22001", "C00703975", date(2026, 3, 1), sn, f"donor:hq{i}", 3300.0, False, ADDR_CLASS_COMMERCIAL_HQ, False))
        # Excluded dark-default recurring (must NEVER be scored!)
        for i, sn in enumerate(("I1", "J2", "K3", "L4")):
            rows.append(("addr_hmac:dd", "22001", "C00703975", date(2026, 3, 1), sn, f"donor:dd{i}", 50.0, True, ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL, True))
        # Benign $25 conduit roommate spike (scored below threshold, NOT flagged!)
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


def test_planted_synthetic_benchmark_passes_kill_1b_gate(tmp_path: Path) -> None:
    cfg = EnclaveConfig(root_dir=tmp_path / "enclave_bench")
    res, _anomalies = run_planted_synthetic_benchmark(
        cfg,
        live_electronic_parquet_glob=None,
        num_positive_rings=20,
        write_artifacts=True,
    )
    assert res.planted_rings_total == 20
    assert res.planted_rings_detected == 20
    assert res.planted_decoys_flagged == 0
    assert res.commercial_hq_decoys_total == 10
    assert res.commercial_hq_decoys_classified_as_commercial == 10
    assert res.commercial_hq_decoys_flagged == 0
    assert res.planted_precision >= 0.90
    assert res.planted_recall >= 0.95
    assert res.commercial_hq_fp_rate <= 0.05
    assert res.kill_1b_passed is True

    # Confirm serialized JSON report has zero raw synthetic street strings & internal-only header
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
