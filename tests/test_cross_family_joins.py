"""Unit tests for ss-1z3l cross-family joins, key normalization, bounded CI checker, and MCP views."""

from __future__ import annotations

import json
import math
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from scripts import check_table_joins as checker
from spicy_regs import data_dictionary as dd
from spicy_regs import table_joins
from spicy_regs.relationship_views import SQL_RELATIONSHIP_VIEWS
from spicy_regs.relationship_views.cross_family import CROSS_FAMILY_VIEWS


def _write_parquet(con: duckdb.DuckDBPyConnection, path: Path, query: str) -> str:
    con.execute(f"COPY ({query}) TO '{path}' (FORMAT PARQUET)")
    return str(path)


def _table_urls(mapping: dict[str, str], stats: dict[str, tuple[int, int]]) -> checker.TableURLs:
    return checker.TableURLs(
        base="https://example.invalid",
        selected={name: [path] for name, path in mapping.items()},
        stats=stats,
    )


def test_all_eight_live_clusters_declared_and_exported_without_dead_stubs():
    """All 8 ss-1z3l clusters are wired in table_joins.JOINS and table_joins.json; dead stubs are excluded."""
    declared = {j.name: j for j in table_joins.JOINS}
    exported = json.loads(Path(table_joins.__file__).with_name("table_joins.json").read_text())
    exported_names = {
        f"{r['child']}.{'+'.join(r['child_columns'])} -> {r['parent']}.{'+'.join(r['parent_columns'])}"
        for r in exported["joins"]
    }
    assert set(declared) == exported_names

    required_cluster_bridges = {
        # Cluster 1: SAM exclusions <-> SAM entities, USAspending, CMS
        "sam_exclusion_observations.uei -> sam_entities.uei",
        "sam_exclusion_observations.uei -> usaspending_recipients.uei",
        "sam_exclusion_observations.cage_code -> sam_entities.cage_code",
        "sam_exclusion_observations.npi -> cms_medicare_provider.npi",
        "sam_exclusion_observations.npi -> cms_open_payments_summaries.npi",
        # Cluster 2: Healthcare (CMS drug programs, Open Payments, Medicare provider, HCRIS)
        "cms_part_b_manufacturer_associations.hcpcs_code+benefit_year -> cms_part_b_drug_spending.hcpcs_code+benefit_year",
        "cms_part_b_manufacturer_associations.brand_name+generic_name+manufacturer_name+benefit_year -> cms_part_d_drug_spending.brand_name+generic_name+manufacturer_name+benefit_year",
        "cms_part_d_drug_spending.brand_name+generic_name+manufacturer_name+benefit_year -> cms_medicaid_drug_spending.brand_name+generic_name+manufacturer_name+benefit_year",
        "cms_open_payments_summaries.npi -> cms_medicare_provider.npi",
        "cms_open_payments_summaries.native_id -> hospital_cost_reports.ccn",
        # Cluster 3: Nonprofit & political tax flow (IRS 990 <-> IRS 527 <-> FEC)
        "irs527_form8871.ein -> irs990_filings.ein",
        "irs527_form8871.ein -> irs990_grants.recipient_ein",
        "irs990_grants.recipient_ein -> irs990_filings.ein",
        "irs527_eains.election_authority_id_number -> fec_committees.committee_id",
        # Cluster 4: Rulemaking, executive orders, Federal Register & CFR
        "oira_reviews.rin -> unified_agenda.rin",
        "oira_reviews.rin -> federal_register.rin",
        "oira_meetings.rin -> oira_reviews.rin",
        "executive_order_observations.document_number+publication_date -> federal_register_documents.document_number+publication_date",
        "executive_order_observations.document_number+publication_date -> federal_register.document_number+publication_date",
        "federal_register_cfr_references.title+part -> cfr_sections.title+part",
        # Cluster 5: Federal footprint & congressional district geography
        "gsa_iolp_leases.congressional_district -> census_acs_congressional_district_observations.district_geoid",
        "gsa_iolp_leases.state+congressional_district -> sam_entities.state+congressional_district",
        "gsa_iolp_leases.zip_code -> sam_entities.zip_code",
        "gsa_iolp_leases.state+congressional_district -> members.current_term_state+current_term_district",
        "gsa_iolp_leases.state+congressional_district -> fec_election_results.state+district",
        # Cluster 6: Lobbying & foreign influence
        "lobbying_quarterly_profiles.selected_filing_uuid -> lobbying_filings.filing_uuid",
        "sector_classification_evidence.native_entity_id -> fec_committees.committee_id",
        "fara_foreign_principals.country -> lobbying_foreign_entities.country_display",
        # Cluster 7: Campaign finance & election outcomes
        "fec_election_results.candidate_id+source_cycle -> fec_candidate_history.candidate_id+cycle",
        "fec_election_results.state+district -> members.current_term_state+current_term_district",
        "fec_committee_relationship_profiles.committee_id -> fec_committees.committee_id",
        "fec_outside_spending_profiles.candidate_id+source_cycle -> fec_candidate_history.candidate_id+cycle",
        # Cluster 8: Legislative, oversight, identity & spending/grants bridges
        "laws.law_number -> table3_historical_records.act_key",
        "congress_bills.congress -> congress_sessions.congress",
        "administration_policy_bill_links.bill_id -> congress_bills.bill_id",
        "house_disclosure_filings.state_district -> census_acs_congressional_district_observations.district_geoid",
        "person_identity_decisions.external_native_id -> lobbying_activity_lobbyists.lobbyist_id",
        "usaspending_transactions.recipient_uei -> sam_entities.uei",
        "usaspending_awards.awarding_agency_code -> cbo_spending_detail.tin",
        "grants_opportunity_observations.agency_code -> agency_stats.agency_code",
    }
    assert required_cluster_bridges <= set(declared)

    # Guardrail #4 (and post-ss-e95i): none of the 4 retired dead pilot families appear in JOINS.
    dead_stub_tables = {
        "grants_status_observations",
        "grants_status_queries",
        "census_geocoder_lookups",
        "census_geocoder_geographies",
        "nppes_provider_observations",
        "court_opinion_pdf_extractions",
    }
    for j in table_joins.JOINS:
        assert j.child not in dead_stub_tables
        assert j.parent not in dead_stub_tables

    # Navigation bridge for FEC election results (and no broken elementPath-only ticker spec).
    nav_by_id = {n["id"]: n for n in exported["navigation"]}
    assert ("fec_election_results", ("candidate_id",)) in {
        (t["table"], tuple(t["columns"])) for t in nav_by_id["member_fec_ids"]["targets"]
    }
    assert "sec_issuer_senate_tickers" not in nav_by_id


def test_key_transforms_execute_deterministically_and_preserve_raw_columns(monkeypatch):
    """Every declared KEY_TRANSFORM handles whitespace/edge cases cleanly and rejects invalid inputs."""
    con = duckdb.connect()
    cases = [
        ("identity", "'abc'", "abc"),
        ("cast_varchar", "2024", "2024"),
        ("nonempty", "'  '", None),
        ("nonempty", "E'\\t\\r\\n '", None),
        ("nonempty", "E'\\t 123\\n'", "123"),
        ("upper", "E'\\t c00123456\\r\\n'", "C00123456"),
        ("hyphenless_ein", "'12-3456789'", "123456789"),
        ("hyphenless_ein", "'- -'", None),
        ("hyphenless_ein", "''", None),
        ("zip5", "E'\\t20515-0001'", "20515"),
        ("geoid_district2", "'3901'", "01"),
        ("district_unpadded", "'01'", "1"),
        ("district_unpadded", "'00'", "0"),
        ("district_unpadded", "'000'", "0"),
        ("district_unpadded", "E' \\t '", None),
        ("geoid_district_unpadded", "'3901'", "1"),
        ("geoid_district_unpadded", "'4600'", "0"),
        ("geoid_district_unpadded", "'1'", None),
        ("postal_district_to_geoid", "'OH01'", "3901"),
        ("postal_district_to_geoid", "'DC00'", "1100"),
        ("postal_district_to_geoid", "'ZZ99'", None),
        ("strip_prefix_colon", "'lda_lobbyist:10002345'", "10002345"),
        ("strip_prefix_colon", "'prefix: '", None),
        ("strip_prefix_colon", "'a:b:c'", "b:c"),
        ("lda_lobbyist_id", "'lda_lobbyist:10002345'", "10002345"),
        ("lda_lobbyist_id", "'lda_lobbyist: '", None),
        ("lda_lobbyist_id", "'fec_candidate:H0OH01001'", None),
        ("tin_agency3", "'513-2026-01'", "513"),
    ]
    for name, expr, expected in cases:
        sql = f"SELECT {table_joins.key_expression(expr, name)}"
        row = con.execute(sql).fetchone()
        assert row is not None
        assert row[0] == expected, f"{name}({expr})"

    with pytest.raises(ValueError, match="Unknown key normalization transform"):
        table_joins.key_expression("col", "not_a_real_transform")

    with pytest.raises(ValueError, match="Invalid SQL column expression"):
        table_joins.key_expression("col; DROP TABLE t", "nonempty")

    bad_join = table_joins.Join(
        child="a",
        child_columns=("x",),
        parent="b",
        parent_columns=("y",),
        kind="complete",
        baseline_keys=1,
        baseline_missing=0,
        reason="test",
        child_transforms=("bogus",),
    )
    monkeypatch.setattr(table_joins, "JOINS", (bad_join,))
    errs = table_joins.declaration_errors({"a": [("x", "VARCHAR")], "b": [("y", "VARCHAR")]})
    assert any("unknown child transform" in err for err in errs)


def test_normalized_join_measurement_and_record_serialization(tmp_path):
    """Normalized joins match hyphenated EINs and exclude blank/whitespace sentinels without mutating raw Parquet columns."""
    con = duckdb.connect()
    child_path = _write_parquet(
        con,
        tmp_path / "child.parquet",
        "SELECT * FROM (VALUES ('12-3456789'), ('98-7654321'), ('- -'), (''), (NULL)) t(ein)",
    )
    parent_path = _write_parquet(
        con,
        tmp_path / "parent.parquet",
        "SELECT * FROM (VALUES ('123456789'), ('987654321'), ('')) t(recipient_ein)",
    )
    join = table_joins.Join(
        child="child",
        child_columns=("ein",),
        parent="parent",
        parent_columns=("recipient_ein",),
        kind="complete",
        baseline_keys=2,
        baseline_missing=0,
        reason="Normalized hyphenless EIN test.",
        expected_cardinality="one",
        child_transforms=("hyphenless_ein",),
        parent_transforms=("hyphenless_ein",),
    )
    rec = table_joins.record(join)
    assert rec["normalization"] == {
        "child_transforms": ["hyphenless_ein"],
        "parent_transforms": ["hyphenless_ein"],
    }

    urls = _table_urls({"child": child_path, "parent": parent_path}, {"child": (5, 100), "parent": (3, 100)})
    res = checker.measure(con, join, urls)
    assert res["status"] == "OK"
    assert res["keys"] == 2
    assert res["missing"] == 0
    assert res["max_parent_multiplicity"] == 1
    assert res["normalization"] == rec["normalization"]


def test_bounded_checker_scopes_wide_small_tables_range_pruning_and_record_refusal(tmp_path):
    """Bounded mode bounds giant children, preserves wide small tables as full, range-prunes massive parents, and refuses --record."""
    con = duckdb.connect()
    big_child = _write_parquet(
        con,
        tmp_path / "big_child.parquet",
        "SELECT i AS k FROM range(1, 51) t(i)",
    )
    small_wide_child = _write_parquet(
        con,
        tmp_path / "small_wide_child.parquet",
        "SELECT i AS k FROM range(1, 6) t(i)",
    )
    massive_parent = _write_parquet(
        con,
        tmp_path / "massive_parent.parquet",
        "SELECT i AS k FROM range(1, 101) t(i)",
    )
    small_parent = _write_parquet(
        con,
        tmp_path / "small_parent.parquet",
        "SELECT i AS k FROM range(1, 101) t(i)",
    )

    j_child_bounded = table_joins.Join(
        child="big_child", child_columns=("k",), parent="small_parent", parent_columns=("k",),
        kind="complete", baseline_keys=50, baseline_missing=0, reason="bounded child",
    )
    j_both_range = table_joins.Join(
        child="big_child", child_columns=("k",), parent="massive_parent", parent_columns=("k",),
        kind="complete", baseline_keys=50, baseline_missing=0, reason="bounded child + massive parent",
    )
    j_parent_range = table_joins.Join(
        child="small_wide_child", child_columns=("k",), parent="massive_parent", parent_columns=("k",),
        kind="complete", baseline_keys=5, baseline_missing=0, reason="small wide child + massive parent",
    )
    j_wide_small_full = table_joins.Join(
        child="small_wide_child", child_columns=("k",), parent="small_parent", parent_columns=("k",),
        kind="complete", baseline_keys=5, baseline_missing=0, reason="wide small child stays full",
    )

    urls = _table_urls(
        {
            "big_child": big_child,
            "small_wide_child": small_wide_child,
            "massive_parent": massive_parent,
            "small_parent": small_parent,
        },
        {
            "big_child": (50, 200_000_000),
            # High byteSize (>100MB) but rows (5) <= bounded_rows (10): MUST stay full scan!
            "small_wide_child": (5, 200_000_000),
            "massive_parent": (100, 2_000_000_000),
            "small_parent": (100, 1_000),
        },
    )

    results = checker.check(
        con,
        [j_child_bounded, j_both_range, j_parent_range, j_wide_small_full],
        urls,
        bounded_rows=10,
        bounded_threshold_rows=20,
        bounded_threshold_bytes=100_000_000,
        include_timing=True,
    )
    by_name = {r["join"]: r for r in results}

    assert by_name[j_child_bounded.name]["status"] == "OK"
    assert by_name[j_child_bounded.name]["scope"] == "bounded_child_sample"
    assert by_name[j_child_bounded.name]["keys"] == 10
    assert by_name[j_child_bounded.name]["bounded"] is True

    assert by_name[j_both_range.name]["status"] == "OK"
    assert by_name[j_both_range.name]["scope"] == "bounded_child_range_pruned"
    assert by_name[j_both_range.name]["keys"] == 10

    assert by_name[j_parent_range.name]["status"] == "OK"
    assert by_name[j_parent_range.name]["scope"] == "bounded_parent_range_pruned"
    assert by_name[j_parent_range.name]["keys"] == 5

    assert by_name[j_wide_small_full.name]["status"] == "OK"
    assert by_name[j_wide_small_full.name]["scope"] == "full_selected_inputs"
    assert by_name[j_wide_small_full.name]["keys"] == 5
    assert "bounded" not in by_name[j_wide_small_full.name]

    # record_baselines must refuse any bounded scope.
    fake_measurements = tmp_path / "join_measurements.json"
    fake_measurements.write_text(json.dumps({"results": []}))
    with pytest.raises(ValueError, match="cannot record baseline from bounded scope"):
        checker.record_baselines([j_child_bounded], [by_name[j_child_bounded.name]],
                                 checker.REPO_ROOT / "docs/evidence/test.json", "2026-12-03", fake_measurements)

    # CLI refuses --record + --bounded-rows.
    with pytest.raises(SystemExit) as exc:
        checker.main(["--record", j_child_bounded.name, "--bounded-rows", "100", "--receipt", str(tmp_path / "r.json")])
    assert exc.value.code == 2


def test_bounded_negative_cases_type_mismatch_empty_child_child_filter_and_catastrophic_drop(tmp_path):
    """Negative tests for B3 (BETWEEN type mismatch/NaN), B4 (child_filter before LIMIT), W1 (empty child), and W5 (bounded drop)."""
    con = duckdb.connect()

    # B3: _sql_scalar rejects non-finite floats.
    for bad in (math.nan, math.inf, -math.inf):
        with pytest.raises(ValueError, match="Non-finite float"):
            checker._sql_scalar(bad)

    # B3: VARCHAR child ('2', '5', '10') vs BIGINT parent (1..100) must NOT apply lexicographical BETWEEN '10' AND '2'!
    str_child = _write_parquet(con, tmp_path / "str_child.parquet",
                               "SELECT CAST(i AS VARCHAR) AS k FROM (VALUES (2), (5), (10)) t(i)")
    int_parent = _write_parquet(con, tmp_path / "int_parent.parquet",
                                "SELECT CAST(i AS BIGINT) AS k FROM range(1, 101) t(i)")
    j_mismatch = table_joins.Join(
        child="str_child", child_columns=("k",), parent="int_parent", parent_columns=("k",),
        kind="complete", baseline_keys=3, baseline_missing=0, reason="type mismatch test",
    )

    # W1: Empty child against massive parent must emit bounded_empty_child_parent_probe, bounded=True, and LIMIT 1 in replay SQL.
    empty_child = _write_parquet(con, tmp_path / "empty_child.parquet",
                                 "SELECT CAST(NULL AS BIGINT) AS k WHERE FALSE")
    j_empty = table_joins.Join(
        child="empty_child", child_columns=("k",), parent="int_parent", parent_columns=("k",),
        kind="empty", baseline_keys=0, baseline_missing=0, reason="empty child probe test",
    )

    # B4: Filtered rows sit past bounded_rows=10 (rows 1..20 are 'other', rows 21..25 are 'target').
    # WHERE must run BEFORE LIMIT so all 5 target keys are found instead of false EMPTIED!
    filtered_child = _write_parquet(
        con,
        tmp_path / "filtered_child.parquet",
        """SELECT i AS k, CASE WHEN i > 20 THEN 'target' ELSE 'other' END AS kind FROM range(1, 26) t(i)""",
    )
    j_filtered = table_joins.Join(
        child="filtered_child", child_columns=("k",), parent="int_parent", parent_columns=("k",),
        kind="complete", baseline_keys=5, baseline_missing=0, reason="filtered child after limit",
        child_filter=(("kind", "target"),),
    )

    # W5: Catastrophic bounded scope drop (baseline 90%, bounded sample matches only 1/10 = 10% < 45% conservative floor).
    drop_child = _write_parquet(con, tmp_path / "drop_child.parquet",
                                "SELECT CASE WHEN i = 1 THEN 1 ELSE 1000 + i END AS k FROM range(1, 26) t(i)")
    j_drop = table_joins.Join(
        child="drop_child", child_columns=("k",), parent="int_parent", parent_columns=("k",),
        kind="scope", baseline_keys=100, baseline_missing=10, reason="catastrophic drop test",
    )

    urls = _table_urls(
        {
            "str_child": str_child,
            "empty_child": empty_child,
            "filtered_child": filtered_child,
            "drop_child": drop_child,
            "int_parent": int_parent,
        },
        {
            "str_child": (3, 100),
            "empty_child": (0, 100),
            "filtered_child": (25, 200_000_000),
            "drop_child": (25, 200_000_000),
            "int_parent": (100, 2_000_000_000),
        },
    )

    results = checker.check(
        con,
        [j_mismatch, j_empty, j_filtered, j_drop],
        urls,
        bounded_rows=10,
        bounded_threshold_rows=20,
        bounded_threshold_bytes=100_000_000,
    )
    by_name = {r["join"]: r for r in results}

    # B3: All 3 keys match (including '5' which lexicographical BETWEEN '10' AND '2' would have dropped!).
    assert by_name[j_mismatch.name]["status"] == "OK"
    assert by_name[j_mismatch.name]["keys"] == 3
    assert by_name[j_mismatch.name]["missing"] == 0
    assert by_name[j_mismatch.name]["scope"] == "full_selected_inputs"

    # W1: Empty child probe is explicitly marked bounded and rejected by record_baselines.
    assert by_name[j_empty.name]["status"] == "EMPTY"
    assert by_name[j_empty.name]["scope"] == "bounded_empty_child_parent_probe"
    assert by_name[j_empty.name]["bounded"] is True
    assert "LIMIT 1" in by_name[j_empty.name]["sql"]

    # B4: Filtered rows past row 20 are still matched when bounded_rows=10.
    assert by_name[j_filtered.name]["status"] == "OK"
    assert by_name[j_filtered.name]["keys"] == 5
    assert by_name[j_filtered.name]["missing"] == 0
    assert by_name[j_filtered.name]["scope"] == "bounded_child_range_pruned"

    # W5: 10% match against a 90% baseline fails closed as BELOW even in bounded mode.
    assert by_name[j_drop.name]["status"] == "BELOW"
    assert by_name[j_drop.name]["keys"] == 10
    assert by_name[j_drop.name]["missing"] == 9


def test_concurrent_workers_prefetch_and_timeout_handling(tmp_path, monkeypatch):
    """Concurrent prefetch scans projections into spill Parquet, cleans up files, and reports TIMEOUT in FAILING."""
    con = duckdb.connect()
    c_path = _write_parquet(con, tmp_path / "c.parquet", "SELECT i AS id FROM range(1, 21) t(i)")
    p_path = _write_parquet(con, tmp_path / "p.parquet", "SELECT i AS id FROM range(1, 21) t(i)")
    j = table_joins.Join(
        child="c", child_columns=("id",), parent="p", parent_columns=("id",),
        kind="complete", baseline_keys=20, baseline_missing=0, reason="concurrent worker test",
    )
    urls = _table_urls({"c": c_path, "p": p_path}, {"c": (20, 100), "p": (20, 100)})
    spill = tmp_path / "spill"
    spill.mkdir()

    monkeypatch.setattr(checker, "connect", lambda **_: duckdb.connect())
    results = checker.check(con, [j], urls, workers=2, spill_dir=spill, include_timing=True)
    assert len(results) == 1
    assert results[0]["status"] == "OK"
    assert results[0]["keys"] == 20
    assert "elapsed_seconds" in results[0]
    assert list(spill.glob("_join_proj_*.parquet")) == []

    # Verify TIMEOUT is a failing status and surfaces cleanly when a scan exceeds join_timeout_seconds.
    assert "TIMEOUT" in checker.FAILING
    with patch.object(checker, "_execute_with_timeout", side_effect=TimeoutError("Query exceeded 1.0s timeout")):
        timed_out = checker.check(con, [j], urls, join_timeout_seconds=1.0, include_timing=True)
    assert timed_out[0]["status"] == "TIMEOUT"
    assert timed_out[0]["scope"] == "input_timeout"
    assert "exceeded 1.0s timeout" in timed_out[0]["reason"]

    # W2: Verify _execute_with_timeout lock prevents stray late interrupts on subsequent queries.
    row = checker._execute_with_timeout(con, "SELECT 42", 5.0).fetchone()
    assert row == (42,)
    row2 = con.execute("SELECT 99").fetchone()
    assert row2 == (99,)


def test_cross_family_mcp_relationship_views_execute_end_to_end():
    """All 6 ss-1z3l cross-family SQL relationship views bind cleanly, tolerate malformed JSON, and deduplicate arrays."""
    view_map = {v.name: v for v in CROSS_FAMILY_VIEWS}
    assert set(view_map) == {
        "sam_exclusion_entity_vetting",
        "cms_drug_program_crosswalk",
        "irs_nonprofit_political_ein_links",
        "house_disclosure_district_links",
        "senate_disclosure_sec_issuers",
        "grants_usaspending_assistance_links",
    }
    assert set(view_map) <= {v.name for v in SQL_RELATIONSHIP_VIEWS}

    schemas = dd.expected_schemas()
    for view in CROSS_FAMILY_VIEWS:
        for table, cols in view.required.items():
            assert table in schemas, f"{view.name} references unknown table {table}"
            declared_cols = {col_name for col_name, _ in schemas[table]}
            assert set(cols) <= declared_cols, f"{view.name} missing cols on {table}"

    con = duckdb.connect()
    # Populate synthetic base tables including whitespace, malformed/empty JSON (B2), and duplicate array elements (W4).
    con.execute("""
        CREATE TABLE sam_exclusion_observations AS SELECT * FROM (VALUES
            ('snap1', 'ex1', 'Acme Health', 'Reciprocal', 'HHS', '2025-01-01', '', 'UEI123456789', 'CAGE1', '1234567890'),
            ('snap1', 'ex2', 'Cage Only', 'Reciprocal', 'DoD', '2025-01-01', '', '', 'CAGE2', ''),
            ('snap1', 'ex3', 'Blank Row', 'Reciprocal', 'HHS', '2025-01-01', '', '', '', '')
        ) t(snapshot_id, native_id, name_raw, exclusion_program_raw, excluding_agency_raw,
            active_date_raw, termination_date_raw, uei, cage_code, npi);
        CREATE TABLE sam_entities AS SELECT * FROM (VALUES
            ('UEI123456789', 'CAGE1'),
            ('', 'CAGE2'),
            ('', '')
        ) t(uei, cage_code);
        CREATE TABLE usaspending_recipients AS SELECT * FROM (VALUES ('UEI123456789')) t(uei);
        CREATE TABLE cms_medicare_provider AS SELECT * FROM (VALUES ('1234567890')) t(npi);
        CREATE TABLE cms_open_payments_summaries AS SELECT * FROM (VALUES ('1234567890'), ('')) t(npi);

        CREATE TABLE cms_part_b_manufacturer_associations AS SELECT * FROM (VALUES
            ('J1234', 2024, 'DrugX', 'GenX', 'MakerA')
        ) t(hcpcs_code, benefit_year, brand_name, generic_name, manufacturer_name);
        CREATE TABLE cms_part_b_drug_spending AS SELECT * FROM (VALUES ('J1234', 2024, 1000.0)) t(hcpcs_code, benefit_year, total_spending_usd);
        CREATE TABLE cms_part_d_drug_spending AS SELECT * FROM (VALUES ('d1', 2024, 'DrugX', 'GenX', 'MakerA', 2000.0)) t(observation_id, benefit_year, brand_name, generic_name, manufacturer_name, total_spending_usd);
        CREATE TABLE cms_medicaid_drug_spending AS SELECT * FROM (VALUES ('m1', 2024, 'DrugX', 'GenX', 'MakerA', 500.0)) t(observation_id, benefit_year, brand_name, generic_name, manufacturer_name, total_spending_usd);

        CREATE TABLE irs527_form8871 AS SELECT * FROM (VALUES ('12-3456789', 'Civic PAC'), ('- -', 'Blank')) t(ein, organization_name);
        CREATE TABLE irs990_filings AS SELECT * FROM (VALUES ('123456789', 'Civic Nonprofit')) t(ein, organization_name);
        CREATE TABLE irs990_grants AS SELECT * FROM (VALUES ('123456789')) t(recipient_ein);

        CREATE TABLE house_disclosure_filings AS SELECT * FROM (VALUES
            ('f1', 'd1', 2025, 'P', 'Jane', 'Doe', 'OH01')
        ) t(filing_id, doc_id, index_year, filing_type, first, last, state_district);
        CREATE TABLE census_acs_congressional_district_observations AS SELECT * FROM (VALUES
            ('3901', 'Congressional District 1 (119th Congress), Ohio')
        ) t(district_geoid, name);
        CREATE TABLE members AS SELECT * FROM (VALUES ('OH', '1')) t(current_term_state, current_term_district);

        CREATE TABLE senate_disclosure_transactions AS SELECT * FROM (VALUES
            (2025, 'rep1', 1, '2025-03-01', 'Self', E'\\t aapl \\n', 'Apple Inc', 'Stock', 'Purchase', '$1,001 - $15,000')
        ) t(filing_year, report_id, row_number, transaction_date, owner, ticker, asset_name, asset_type, transaction_type, amount_raw);
        CREATE TABLE sec_issuer_sources AS SELECT * FROM (VALUES
            ('0000320193', 'submissions', '{"name":"Apple Inc.","ein":"942404110","tickers":["AAPL","aapl"," AAPL "]}'),
            ('0000000001', 'submissions', ''),
            ('0000000002', 'submissions', '{malformed json'),
            ('0000000003', 'submissions', NULL)
        ) t(cik, kind, metadata_json);

        CREATE TABLE grants_opportunity_observations AS SELECT * FROM (VALUES
            ('opp1', 'NOFO-1', 'Health Grant', 'HHS', '2025-01-01', '2025-06-01', '["93.123", " 93.123 ", "93.999"]'),
            ('opp2', 'NOFO-2', 'Empty JSON', 'HHS', '2025-01-01', '2025-06-01', ''),
            ('opp3', 'NOFO-3', 'Malformed JSON', 'HHS', '2025-01-01', '2025-06-01', '[bad'),
            ('opp4', 'NOFO-4', 'Null JSON', 'HHS', '2025-01-01', '2025-06-01', NULL)
        ) t(opportunity_id, opportunity_number, title, agency_code, post_date, close_date, assistance_listing_numbers_json);
        CREATE TABLE usaspending_transactions AS SELECT * FROM (VALUES
            ('aw1', 50000.0, '{"cfda_number":"93.123"}'),
            ('aw2', 1000.0, ''),
            ('aw3', 2000.0, '{broken'),
            ('aw4', 3000.0, NULL)
        ) t(award_key, federal_action_obligation, raw_cells_json);
    """)

    pins = {t: {"family": "test", "generation": "g1"} for view in CROSS_FAMILY_VIEWS for t in view.required}
    for view in CROSS_FAMILY_VIEWS:
        sql = view.query(pins)
        con.execute(f"CREATE VIEW {view.name} AS {sql}")

    # Verify each view returns exact expected normalized rows (including CAGE overlap, malformed JSON resilience, and deduplication).
    vetting = con.execute("""
        SELECT native_id, sam_registration_count, sam_cage_registration_count,
               usaspending_recipient_count, medicare_provider_rows, open_payments_rows
        FROM sam_exclusion_entity_vetting ORDER BY native_id
    """).fetchall()
    assert vetting == [("ex1", 1, 1, 1, 1, 1), ("ex2", 0, 1, 0, 0, 0)]

    drugs = con.execute("SELECT hcpcs_code, part_b_spending_usd, part_d_spending_usd, medicaid_spending_usd, in_part_d, in_medicaid FROM cms_drug_program_crosswalk").fetchall()
    assert drugs == [("J1234", 1000.0, 2000.0, 500.0, True, True)]

    irs = con.execute("SELECT normalized_ein, form8871_rows, form990_filing_rows, form990_grant_rows FROM irs_nonprofit_political_ein_links").fetchall()
    assert irs == [("123456789", 1, 1, 1)]

    house = con.execute("SELECT filing_id, normalized_state, normalized_district_geoid, acs_observation_count, member_count FROM house_disclosure_district_links").fetchall()
    assert house == [("f1", "OH", "3901", 1, 1)]

    # Duplicate tickers ["AAPL", "aapl", " AAPL "] collapse to ONE row; malformed/empty/NULL metadata_json never crash.
    senate = con.execute("SELECT report_id, cik, issuer_name, normalized_ticker FROM senate_disclosure_sec_issuers").fetchall()
    assert senate == [("rep1", "0000320193", "Apple Inc.", "AAPL")]

    # Duplicate ALNs ["93.123", " 93.123 "] collapse to ONE row; malformed/empty/NULL JSON never crash.
    grants = con.execute("SELECT opportunity_id, assistance_listing_number, usaspending_transaction_count, total_selected_obligations FROM grants_usaspending_assistance_links").fetchall()
    assert grants == [("opp1", "93.123", 1, 50000.0)]
