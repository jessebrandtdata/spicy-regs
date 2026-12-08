"""Unit and live read-only validation tests for House disclosure filer index join.

Enforces ``5 U.S.C. 13107`` statutory isolation (zero financial asset/transaction reads or
emissions, zero FEC residential PII reads, zero writes to ``spicyentities``), verifies
state/district & hyphenated surname normalization, father-son disambiguation and mandatory
``AMBIGUOUS`` abstention (Duncan Hunter CA52, Donald M. Payne NJ10, overlapping windows),
dynamic ``spicyentities`` snapshot compatibility (``seed-v32``..``seed-v34``), and live
read-only validation against published ``house_disclosure_filings.parquet``.
"""

from __future__ import annotations

import ast
from datetime import date
from hashlib import sha256
import inspect
import json
from pathlib import Path

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms import house_disclosure_filer_index as mod
from spicy_regs.transforms.house_disclosure_filer_index import (
    FEC_SAFE_COLUMNS,
    FORBIDDEN_DISCLOSURE_COLUMNS,
    FORBIDDEN_FEC_PII_COLUMNS,
    HOUSE_FILINGS_SAFE_COLUMNS,
    OUTPUT_SCHEMA,
    VALID_MATCH_STATUSES,
    HouseDisclosureFilerResolver,
    SpicyEntitiesSnapshot,
    StatutoryGuardError,
    build_house_disclosure_filer_index,
    load_spicyentities_snapshot,
    load_spicyentities_snapshot_from_tables,
    normalize_state_district,
    read_safe_fec_candidates,
    read_safe_house_filings,
    register_filer_index_view,
)


def _filings_table(rows: list[dict]) -> pa.Table:
    schema = pa.schema(
        [
            ("filing_id", pa.string()),
            ("doc_id", pa.string()),
            ("filing_type", pa.string()),
            ("prefix", pa.string()),
            ("first", pa.string()),
            ("last", pa.string()),
            ("suffix", pa.string()),
            ("state_district", pa.string()),
            ("index_year", pa.int64()),
            ("filing_date", pa.date32()),
        ]
    )
    return pa.Table.from_pylist(rows, schema=schema)


def _snapshot(
    *,
    bioguide_map: dict[str, str] | None = None,
    fec_map: dict[str, str] | None = None,
    release_id: str = "urn:spicyentities:release:test-v32:abc123",
    lock_sha256: str = "0" * 64,
) -> SpicyEntitiesSnapshot:
    return SpicyEntitiesSnapshot(
        release_id=release_id,
        lock_sha256=lock_sha256,
        bioguide_to_person_id=bioguide_map or {},
        fec_candidate_to_person_id=fec_map or {},
    )


# ---------------------------------------------------------------------------
# 1. Static & Runtime 5 U.S.C. 13107 + FEC PII Guardrails
# ---------------------------------------------------------------------------


def test_zero_financial_disclosure_asset_columns_static_check() -> None:
    """Static AST check: module never projects or queries financial asset/transaction columns."""
    source = inspect.getsource(mod)
    tree = ast.parse(source)

    # Check every string literal outside the module docstring and explicit FORBIDDEN_* guard constants.
    guard_assign_nodes: set[int] = set()
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.target.id.startswith("FORBIDDEN_"):
                guard_assign_nodes.add(id(node))
        elif isinstance(node, ast.Assign):
            if any(isinstance(t, ast.Name) and t.id.startswith("FORBIDDEN_") for t in node.targets):
                guard_assign_nodes.add(id(node))

    forbidden_tokens = {
        "house_disclosure_transactions",
        "asset_raw",
        "amount_min",
        "amount_max",
        "amount_lower_usd",
        "amount_upper_usd",
        "tx_type",
    }

    def walk_without_guards(node: ast.AST, *, is_doc_owner: bool = False) -> list[str]:
        if id(node) in guard_assign_nodes:
            return []
        hits: list[str] = []
        body = getattr(node, "body", None)
        doc_expr = (
            body[0]
            if is_doc_owner
            and isinstance(body, list)
            and body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
            and isinstance(body[0].value.value, str)
            else None
        )
        for child in ast.iter_child_nodes(node):
            if child is doc_expr:
                continue
            if isinstance(child, ast.Constant) and isinstance(child.value, str):
                low = child.value.lower()
                for tok in forbidden_tokens:
                    if tok in low:
                        hits.append(f"{tok} in {child.value!r}")
            else:
                hits.extend(
                    walk_without_guards(
                        child,
                        is_doc_owner=isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)),
                    )
                )
        return hits

    leaks = walk_without_guards(tree, is_doc_owner=True)
    assert leaks == [], f"Unexpected financial-disclosure references outside guard constants: {leaks}"
    assert set(OUTPUT_SCHEMA.names).isdisjoint(FORBIDDEN_DISCLOSURE_COLUMNS)
    assert set(OUTPUT_SCHEMA.names).isdisjoint(FORBIDDEN_FEC_PII_COLUMNS)
    assert set(HOUSE_FILINGS_SAFE_COLUMNS).isdisjoint(FORBIDDEN_DISCLOSURE_COLUMNS)
    assert set(FEC_SAFE_COLUMNS).isdisjoint(FORBIDDEN_FEC_PII_COLUMNS)


def test_runtime_guard_rejects_financial_disclosure_columns_and_tables(tmp_path: Path) -> None:
    bad_tbl = pa.table(
        {
            "filing_id": ["f1"],
            "doc_id": ["d1"],
            "filing_type": ["P"],
            "prefix": ["Hon."],
            "first": ["Nancy"],
            "last": ["Pelosi"],
            "suffix": [""],
            "state_district": ["CA11"],
            "index_year": [2024],
            "filing_date": [date(2024, 3, 21)],
            "asset_raw": ["SECRET ASSET"],
            "amount_min": [15001],
            "tx_type": ["purchase"],
        }
    )
    with pytest.raises(StatutoryGuardError):
        read_safe_house_filings(bad_tbl)

    resolver = HouseDisclosureFilerResolver(
        members_rows=[],
        member_terms_rows=[],
        fec_candidate_rows=[],
        spicyentities=_snapshot(),
    )
    with pytest.raises(StatutoryGuardError):
        resolver.resolve_table(bad_tbl)

    tx_file = tmp_path / "house_disclosure_transactions.parquet"
    pq.write_table(bad_tbl, tx_file)
    with pytest.raises(StatutoryGuardError):
        read_safe_house_filings(tx_file)


def test_runtime_guard_projects_only_fec_safe_columns(tmp_path: Path) -> None:
    fec_with_pii = pa.table(
        {
            "candidate_id": ["H0KS01172"],
            "cycle": [2020],
            "name": ["BARNETT, KALI"],
            "party": ["DEM"],
            "election_year": [2020],
            "office_state": ["KS"],
            "office": ["H"],
            "office_district": ["01"],
            "incumbent_challenger_status": ["C"],
            "status": ["C"],
            "principal_committee_id": ["C00712345"],
            "street_1": ["123 PRIVATE ST"],
            "street_2": ["APT 4"],
            "city": ["TOPEKA"],
            "state": ["KS"],
            "zip": ["66601"],
        }
    )
    fec_path = tmp_path / "fec_candidate_history.parquet"
    pq.write_table(fec_with_pii, fec_path)

    safe_tbl = read_safe_fec_candidates(fec_path)
    assert tuple(safe_tbl.column_names) == FEC_SAFE_COLUMNS
    assert set(safe_tbl.column_names).isdisjoint(FORBIDDEN_FEC_PII_COLUMNS)

    with pytest.raises(StatutoryGuardError):
        HouseDisclosureFilerResolver(
            members_rows=[],
            member_terms_rows=[],
            fec_candidate_rows=fec_with_pii.to_pylist(),
            spicyentities=_snapshot(),
        )


# ---------------------------------------------------------------------------
# 2. State/District & Name Normalization (KS/01, ME/IA, AQ00, JACKSON-LEE, ROYBAL-ALLARD)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("CA52", ("CA52", "CA", "52")),
        ("KS/01", ("KS01", "KS", "01")),
        ("ME", ("ME", "ME", None)),
        ("IA", ("IA", "IA", None)),
        ("MS", ("MS", "MS", None)),
        ("OK", ("OK", "OK", None)),
        ("ND", ("ND00", "ND", "00")),
        ("AQ00", ("AS00", "AS", "00")),
        ("CE00", ("CE00", None, None)),
        ("", (None, None, None)),
        (None, (None, None, None)),
        ("  tx-18 ", ("TX18", "TX", "18")),
    ],
)
def test_normalize_state_district(raw: str | None, expected: tuple[str | None, str | None, str | None]) -> None:
    assert normalize_state_district(raw) == expected


def test_hyphenated_surnames_malformed_sd_and_trailing_honorifics() -> None:
    members = [
        {
            "bioguide_id": "J000032",
            "name_first": "Sheila",
            "name_middle": None,
            "name_last": "Jackson Lee",
            "name_suffix": None,
            "name_nickname": None,
            "name_official_full": "Sheila Jackson Lee",
            "other_names_json": None,
        },
        {
            "bioguide_id": "R000486",
            "name_first": "Lucille",
            "name_middle": None,
            "name_last": "Roybal-Allard",
            "name_suffix": None,
            "name_nickname": None,
            "name_official_full": "Lucille Roybal-Allard",
            "other_names_json": None,
        },
        {
            "bioguide_id": "G000590",
            "name_first": "Mark",
            "name_middle": "E.",
            "name_last": "Green",
            "name_suffix": None,
            "name_nickname": None,
            "name_official_full": "Mark E. Green",
            "other_names_json": None,
        },
        {
            "bioguide_id": "M001232",
            "name_first": "April",
            "name_middle": "Lynn",
            "name_last": "McClain Delaney",
            "name_suffix": None,
            "name_nickname": None,
            "name_official_full": "April McClain Delaney",
            "other_names_json": None,
        },
        {
            "bioguide_id": "K000396",
            "name_first": "Kaiali\u02bbi",
            "name_middle": None,
            "name_last": "Kahele",
            "name_suffix": None,
            "name_nickname": None,
            "name_official_full": "Kaiali’i Kahele",
            "other_names_json": None,
        },
        {
            "bioguide_id": "B001318",
            "name_first": "Becca",
            "name_middle": "A.",
            "name_last": "Balint",
            "name_suffix": None,
            "name_nickname": None,
            "name_official_full": "Becca Balint",
            "other_names_json": None,
        },
    ]
    terms = [
        {"bioguide_id": "J000032", "term_type": "rep", "term_start": "1995-01-04", "term_end": "2024-07-19", "term_state": "TX", "term_district": "18"},
        {"bioguide_id": "R000486", "term_type": "rep", "term_start": "1993-01-05", "term_end": "2023-01-03", "term_state": "CA", "term_district": "40"},
        {"bioguide_id": "G000590", "term_type": "rep", "term_start": "2019-01-03", "term_end": "2025-07-20", "term_state": "TN", "term_district": "7"},
        {"bioguide_id": "M001232", "term_type": "rep", "term_start": "2025-01-03", "term_end": "2027-01-03", "term_state": "MD", "term_district": "6"},
        {"bioguide_id": "K000396", "term_type": "rep", "term_start": "2021-01-03", "term_end": "2023-01-03", "term_state": "HI", "term_district": "2"},
        {"bioguide_id": "B001318", "term_type": "rep", "term_start": "2023-01-03", "term_end": "2027-01-03", "term_state": "VT", "term_district": "0"},
    ]
    fec = [
        {
            "candidate_id": "H0KS01172",
            "cycle": 2020,
            "name": "BARNETT, KALI",
            "party": "DEM",
            "election_year": 2020,
            "office_state": "KS",
            "office": "H",
            "office_district": "01",
            "incumbent_challenger_status": "C",
            "status": "C",
            "principal_committee_id": "C00700001",
        },
        {
            "candidate_id": "H4IA03099",
            "cycle": 2014,
            "name": "CRAMER, ROBERT JAMES",
            "party": "REP",
            "election_year": 2014,
            "office_state": "IA",
            "office": "H",
            "office_district": "03",
            "incumbent_challenger_status": "C",
            "status": "C",
            "principal_committee_id": "C00500001",
        },
        {
            "candidate_id": "H2TX01999",
            "cycle": 2022,
            "name": "MARTIN, JR., ROBERT M.",
            "party": "REP",
            "election_year": 2022,
            "office_state": "TX",
            "office": "H",
            "office_district": "01",
            "incumbent_challenger_status": "C",
            "status": "C",
            "principal_committee_id": "C00800001",
        },
    ]
    snap = _snapshot(
        bioguide_map={
            "J000032": "person:jacksonlee000001",
            "R000486": "person:roybalallard0001",
            "G000590": "person:markgreen0000001",
            "M001232": "person:aprildelaney0001",
            "K000396": "person:kaikahele0000001",
            "B001318": "person:beccabalint00001",
        },
    )
    filings = _filings_table(
        [
            {"filing_id": "f1", "doc_id": "1", "filing_type": "P", "prefix": "Hon.", "first": "SHEILA", "last": "JACKSON-LEE", "suffix": "", "state_district": "TX18", "index_year": 2020, "filing_date": date(2020, 5, 15)},
            {"filing_id": "f2", "doc_id": "2", "filing_type": "O", "prefix": "Hon.", "first": "LUCILLE", "last": "ROYBAL-ALLARD", "suffix": "", "state_district": "CA40", "index_year": 2018, "filing_date": date(2019, 5, 15)},
            {"filing_id": "f3", "doc_id": "3", "filing_type": "P", "prefix": "Hon.", "first": "Mark Dr", "last": "Green", "suffix": "", "state_district": "TN07", "index_year": 2023, "filing_date": date(2023, 6, 1)},
            {"filing_id": "f4", "doc_id": "4", "filing_type": "P", "prefix": "Hon.", "first": "April McClain", "last": "Delaney", "suffix": "", "state_district": "MD06", "index_year": 2025, "filing_date": date(2025, 4, 10)},
            {"filing_id": "f5", "doc_id": "5", "filing_type": "T", "prefix": "Hon.", "first": "Kaiali'I", "last": "Kahele", "suffix": "", "state_district": "HI02", "index_year": 2023, "filing_date": date(2023, 1, 28)},
            {"filing_id": "f6", "doc_id": "6", "filing_type": "H", "prefix": "Hon.", "first": "Rebecca 'Becca'", "last": "Balint", "suffix": "", "state_district": "VT00", "index_year": 2022, "filing_date": date(2023, 5, 15)},
            {"filing_id": "f7", "doc_id": "7", "filing_type": "C", "prefix": "", "first": "Kali", "last": "Barnett", "suffix": "", "state_district": "KS/01", "index_year": 2020, "filing_date": date(2020, 5, 14)},
            {"filing_id": "f8", "doc_id": "8", "filing_type": "C", "prefix": "", "first": "Robert James", "last": "Cramer", "suffix": "", "state_district": "IA", "index_year": 2014, "filing_date": date(2014, 2, 12)},
            {"filing_id": "f9", "doc_id": "9", "filing_type": "C", "prefix": "", "first": "Robert M.", "last": "Martin", "suffix": "Jr.", "state_district": "TX01", "index_year": 2022, "filing_date": date(2022, 4, 1)},
            {"filing_id": "f10", "doc_id": "10", "filing_type": "W", "prefix": "", "first": "Jane", "last": "Doe", "suffix": "", "state_district": "", "index_year": 2016, "filing_date": None},
        ]
    )
    res = HouseDisclosureFilerResolver(
        members_rows=members,
        member_terms_rows=terms,
        fec_candidate_rows=fec,
        spicyentities=snap,
    ).resolve_table(filings)
    assert res.schema.equals(OUTPUT_SCHEMA)
    by_id = {row["filing_id"]: row for row in res.to_pylist()}

    assert by_id["f1"]["matched_bioguide_id"] == "J000032"
    assert by_id["f1"]["matched_person_id"] == "person:jacksonlee000001"
    assert by_id["f2"]["matched_bioguide_id"] == "R000486"
    assert by_id["f3"]["matched_bioguide_id"] == "G000590"
    assert by_id["f4"]["matched_bioguide_id"] == "M001232"
    assert by_id["f5"]["matched_bioguide_id"] == "K000396"
    assert by_id["f6"]["matched_bioguide_id"] == "B001318"
    assert by_id["f7"]["state_district_norm"] == "KS01"
    assert by_id["f7"]["matched_fec_candidate_id"] == "H0KS01172"
    assert by_id["f7"]["match_status"] == "resolved_fec_candidate"
    assert by_id["f8"]["state_district_norm"] == "IA"
    assert by_id["f8"]["matched_fec_candidate_id"] == "H4IA03099"
    assert by_id["f9"]["matched_fec_candidate_id"] == "H2TX01999"
    assert by_id["f10"]["match_status"] == "nil"
    assert by_id["f10"]["state_district_norm"] is None


# ---------------------------------------------------------------------------
# 3. Father-Son Disambiguation & Mandatory AMBIGUOUS Abstention
# ---------------------------------------------------------------------------


def test_father_son_hunter_payne_and_mandatory_ambiguous_abstention() -> None:
    members = [
        {"bioguide_id": "H000981", "name_first": "Duncan", "name_middle": "L.", "name_last": "Hunter", "name_suffix": None, "name_nickname": None, "name_official_full": "Duncan Hunter", "other_names_json": None},
        {"bioguide_id": "H001048", "name_first": "Duncan", "name_middle": "D.", "name_last": "Hunter", "name_suffix": None, "name_nickname": None, "name_official_full": "Duncan Hunter", "other_names_json": None},
        {"bioguide_id": "P000149", "name_first": "Donald", "name_middle": "M.", "name_last": "Payne", "name_suffix": None, "name_nickname": None, "name_official_full": "Donald M. Payne", "other_names_json": None},
        {"bioguide_id": "P000604", "name_first": "Donald", "name_middle": "M.", "name_last": "Payne", "name_suffix": "Jr.", "name_nickname": None, "name_official_full": "Donald M. Payne, Jr.", "other_names_json": None},
        # Synthetic overlapping-window same-name pair in same district -> must strictly abstain!
        {"bioguide_id": "S000001", "name_first": "John", "name_middle": None, "name_last": "Smith", "name_suffix": None, "name_nickname": None, "name_official_full": "John Smith", "other_names_json": None},
        {"bioguide_id": "S000002", "name_first": "John", "name_middle": None, "name_last": "Smith", "name_suffix": None, "name_nickname": None, "name_official_full": "John Smith", "other_names_json": None},
        # Post-departure father vs son candidate trap (William J. Hughes Sr. vs Jr.)
        {"bioguide_id": "H000930", "name_first": "William", "name_middle": "John", "name_last": "Hughes", "name_suffix": None, "name_nickname": None, "name_official_full": "William J. Hughes", "other_names_json": None},
    ]
    terms = [
        {"bioguide_id": "H000981", "term_type": "rep", "term_start": "2007-01-04", "term_end": "2009-01-03", "term_state": "CA", "term_district": "52"},
        {"bioguide_id": "H001048", "term_type": "rep", "term_start": "2009-01-06", "term_end": "2013-01-03", "term_state": "CA", "term_district": "52"},
        {"bioguide_id": "H001048", "term_type": "rep", "term_start": "2013-01-03", "term_end": "2020-01-13", "term_state": "CA", "term_district": "50"},
        {"bioguide_id": "P000149", "term_type": "rep", "term_start": "2007-01-04", "term_end": "2012-03-06", "term_state": "NJ", "term_district": "10"},
        {"bioguide_id": "P000604", "term_type": "rep", "term_start": "2012-11-15", "term_end": "2024-04-24", "term_state": "NJ", "term_district": "10"},
        {"bioguide_id": "S000001", "term_type": "rep", "term_start": "2011-01-05", "term_end": "2017-01-03", "term_state": "OH", "term_district": "01"},
        {"bioguide_id": "S000002", "term_type": "rep", "term_start": "2013-01-03", "term_end": "2019-01-03", "term_state": "OH", "term_district": "01"},
        {"bioguide_id": "H000930", "term_type": "rep", "term_start": "1975-01-14", "term_end": "1995-01-03", "term_state": "NJ", "term_district": "02"},
    ]
    fec = [
        {
            "candidate_id": "H4NJ02140",
            "cycle": 2014,
            "name": "HUGHES, WILLIAM J JR",
            "party": "DEM",
            "election_year": 2014,
            "office_state": "NJ",
            "office": "H",
            "office_district": "02",
            "incumbent_challenger_status": "C",
            "status": "C",
            "principal_committee_id": "C00555555",
        }
    ]
    snap = _snapshot(
        bioguide_map={
            "H000981": "person:hunter_sr",
            "H001048": "person:hunter_jr",
            "P000149": "person:payne_sr",
            "P000604": "person:payne_jr",
            "S000001": "person:smith_1",
            "S000002": "person:smith_2",
            "H000930": "person:hughes_sr",
        }
    )
    filings = _filings_table(
        [
            # Hunter Sr. 2008 annual -> H000981
            {"filing_id": "h_sr_o", "doc_id": "8135867", "filing_type": "O", "prefix": "HONORABLE", "first": "DUNCAN", "last": "HUNTER", "suffix": "", "state_district": "CA52", "index_year": 2008, "filing_date": date(2008, 5, 15)},
            # Hunter Sr. 2009-02-04 termination ('T') while son is already seated -> MUST resolve to outgoing H000981!
            {"filing_id": "h_sr_t", "doc_id": "8139708", "filing_type": "T", "prefix": "HONORABLE", "first": "DUNCAN", "last": "HUNTER", "suffix": "", "state_district": "CA52", "index_year": 2009, "filing_date": date(2009, 2, 4)},
            # Hunter Jr. 2009-05-14 annual -> H001048
            {"filing_id": "h_jr_o", "doc_id": "8140222", "filing_type": "O", "prefix": "HONORABLE", "first": "DUNCAN", "last": "HUNTER", "suffix": "", "state_district": "CA52", "index_year": 2009, "filing_date": date(2009, 5, 14)},
            # Hunter gap date 2009-01-04 (neither seated) -> MUST abstain as ambiguous!
            {"filing_id": "h_gap", "doc_id": "9999001", "filing_type": "O", "prefix": "HONORABLE", "first": "DUNCAN", "last": "HUNTER", "suffix": "", "state_district": "CA52", "index_year": 2009, "filing_date": date(2009, 1, 4)},
            # Hunter missing date in transition year -> MUST abstain as ambiguous!
            {"filing_id": "h_nodate", "doc_id": "9999002", "filing_type": "T", "prefix": "HONORABLE", "first": "DUNCAN", "last": "HUNTER", "suffix": "", "state_district": "CA52", "index_year": 2009, "filing_date": None},
            # Hunter cross-window amendment (index_year=2008 filed during son's term) -> MUST abstain as ambiguous!
            {"filing_id": "h_amend_conflict", "doc_id": "9999003", "filing_type": "A", "prefix": "HONORABLE", "first": "DUNCAN", "last": "HUNTER", "suffix": "", "state_district": "CA52", "index_year": 2008, "filing_date": date(2009, 4, 1)},
            # Payne Sr. 2011 annual -> P000149
            {"filing_id": "p_sr_o", "doc_id": "8202689", "filing_type": "O", "prefix": "HONORABLE", "first": "DONALD M.", "last": "PAYNE", "suffix": "", "state_district": "NJ10", "index_year": 2011, "filing_date": date(2011, 5, 13)},
            # Payne Jr. 2012/2013 with JR. suffix -> P000604
            {"filing_id": "p_jr_o", "doc_id": "8209891", "filing_type": "O", "prefix": "", "first": "DONALD M.", "last": "PAYNE", "suffix": "JR.", "state_district": "NJ10", "index_year": 2012, "filing_date": date(2013, 2, 26)},
            # Payne gap date (2012-06-01, no suffix) -> MUST abstain as ambiguous!
            {"filing_id": "p_gap", "doc_id": "9999004", "filing_type": "O", "prefix": "HONORABLE", "first": "DONALD M.", "last": "PAYNE", "suffix": "", "state_district": "NJ10", "index_year": 2012, "filing_date": date(2012, 6, 1)},
            # Overlapping service windows (Smith OH01) -> MUST abstain as ambiguous!
            {"filing_id": "s_overlap", "doc_id": "9999005", "filing_type": "P", "prefix": "Hon.", "first": "John", "last": "Smith", "suffix": "", "state_district": "OH01", "index_year": 2015, "filing_date": date(2015, 5, 15)},
            # Post-departure son trap -> MUST resolve to FEC H4NJ02140, NOT father H000930!
            {"filing_id": "hughes_jr", "doc_id": "8214251", "filing_type": "C", "prefix": "", "first": "William J.", "last": "Hughes", "suffix": "Jr", "state_district": "NJ02", "index_year": 2014, "filing_date": date(2014, 5, 15)},
        ]
    )

    res = HouseDisclosureFilerResolver(
        members_rows=members,
        member_terms_rows=terms,
        fec_candidate_rows=fec,
        spicyentities=snap,
    ).resolve_table(filings)
    by_id = {row["filing_id"]: row for row in res.to_pylist()}

    assert by_id["h_sr_o"]["matched_bioguide_id"] == "H000981"
    assert by_id["h_sr_o"]["matched_person_id"] == "person:hunter_sr"
    assert by_id["h_sr_t"]["matched_bioguide_id"] == "H000981"
    assert by_id["h_sr_t"]["match_method"] == "bioguide_disambig_termination_date"
    assert by_id["h_jr_o"]["matched_bioguide_id"] == "H001048"
    assert by_id["h_jr_o"]["matched_person_id"] == "person:hunter_jr"

    for ambig_key in ("h_gap", "h_nodate", "h_amend_conflict", "p_gap", "s_overlap"):
        assert by_id[ambig_key]["match_status"] == "ambiguous", ambig_key
        assert by_id[ambig_key]["matched_person_id"] is None
        assert by_id[ambig_key]["matched_bioguide_id"] is None
        assert by_id[ambig_key]["matched_fec_candidate_id"] is None

    assert by_id["p_sr_o"]["matched_bioguide_id"] == "P000149"
    assert by_id["p_jr_o"]["matched_bioguide_id"] == "P000604"
    assert by_id["p_jr_o"]["match_method"] == "bioguide_disambig_suffix"

    assert by_id["hughes_jr"]["match_status"] == "resolved_fec_candidate"
    assert by_id["hughes_jr"]["matched_bioguide_id"] is None
    assert by_id["hughes_jr"]["matched_fec_candidate_id"] == "H4NJ02140"


# ---------------------------------------------------------------------------
# 4. Dynamic SpicyEntities Catalog Support (seed-v32 vs seed-v34 + DuckDB View)
# ---------------------------------------------------------------------------


def test_local_catalog_audience_fail_closed_and_seed_v34_upgrade(tmp_path: Path) -> None:
    # Build a synthetic local catalog directory with publishable + internal_evidence_only rows.
    cat_dir = tmp_path / "spicyentities-cat"
    cat_dir.mkdir()
    pc_path = cat_dir / "person_crosswalk.parquet"
    ei_path = cat_dir / "entity_identifiers.parquet"
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:pub_cand", "person:internal_only"],
                "bioguide_id": [None, "X999999"],
                "fec_candidate_id": ["H4OK02162", None],
                "audience": ["publishable", "internal_evidence_only"],
            }
        ),
        pc_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": ["person", "person", "person"],
                "source_system": ["fec_candidate", "fec_candidate", "bioguide"],
                "source_identifier": ["H4OK02162", "H4OK02188", "X999999"],
                "person_id": ["person:pub_cand", "person:pub_cand", "person:internal_only"],
            }
        ),
        ei_path,
    )
    lock_bytes = json.dumps({"version": 1}).encode("utf-8")
    (cat_dir / "catalog.lock.json").write_bytes(lock_bytes)
    (cat_dir / "catalog.ddk.json").write_text(
        json.dumps({"id": "urn:spicyentities:catalog", "releaseId": "urn:spicyentities:release:seed-v34:sim"}),
        encoding="utf-8",
    )

    snap_v34 = load_spicyentities_snapshot(catalog_dir=cat_dir)
    assert snap_v34.release_id == "urn:spicyentities:release:seed-v34:sim"
    assert snap_v34.lock_sha256 == sha256(lock_bytes).hexdigest()
    # internal_evidence_only must be dropped fail-closed!
    assert "X999999" not in snap_v34.bioguide_to_person_id
    assert snap_v34.fec_candidate_to_person_id["H4OK02162"] == "person:pub_cand"
    assert snap_v34.fec_candidate_to_person_id["H4OK02188"] == "person:pub_cand"

    fec_rows = [
        {"candidate_id": "H4OK02162", "cycle": 2014, "name": "DOUTHITT, JON", "party": "REP", "election_year": 2014, "office_state": "OK", "office": "H", "office_district": "02", "incumbent_challenger_status": "C", "status": "C", "principal_committee_id": None},
        {"candidate_id": "H4OK02188", "cycle": 2014, "name": "DOUTHITT, JON DAVID", "party": "REP", "election_year": 2014, "office_state": "OK", "office": "H", "office_district": "02", "incumbent_challenger_status": "C", "status": "C", "principal_committee_id": "C00567461"},
    ]
    filing = _filings_table(
        [{"filing_id": "d1", "doc_id": "9105636", "filing_type": "C", "prefix": "", "first": "Jon David", "last": "Douthitt", "suffix": "", "state_district": "OK02", "index_year": 2014, "filing_date": date(2014, 11, 7)}]
    )

    # Under seed-v32 (unlinked FEC candidates) -> honest ambiguous abstention.
    snap_v32 = load_spicyentities_snapshot_from_tables(release_id="seed-v32", lock_sha256="a" * 64)
    res_v32 = HouseDisclosureFilerResolver(
        members_rows=[], member_terms_rows=[], fec_candidate_rows=fec_rows, spicyentities=snap_v32
    ).resolve_table(filing)
    assert res_v32.to_pylist()[0]["match_status"] == "ambiguous"

    # Under seed-v34 (both FEC candidate IDs merged to person:pub_cand) -> automatically resolves!
    res_v34 = HouseDisclosureFilerResolver(
        members_rows=[], member_terms_rows=[], fec_candidate_rows=fec_rows, spicyentities=snap_v34
    ).resolve_table(filing)
    row_v34 = res_v34.to_pylist()[0]
    assert row_v34["match_status"] == "resolved_fec_candidate"
    assert row_v34["match_method"] == "fec_same_person_multi_id"
    assert row_v34["matched_person_id"] == "person:pub_cand"
    assert row_v34["matched_fec_candidate_id"] == "H4OK02162"

    # Verify DuckDB queryability via register_filer_index_view.
    con = duckdb.connect(":memory:")
    view = register_filer_index_view(con, res_v34)
    q = con.execute(f"SELECT match_status, matched_person_id FROM {view}").fetchall()
    assert q == [("resolved_fec_candidate", "person:pub_cand")]
    con.close()


# ---------------------------------------------------------------------------
# 5. Live Read-Only Validation against Published House Filings + Public SpicyEntities
# ---------------------------------------------------------------------------


def test_live_readonly_house_disclosure_filer_index(tmp_path: Path) -> None:
    """Validate read-only join against live house_disclosure_filings.parquet + public spicyentities."""
    try:
        table = build_house_disclosure_filer_index(cache_dir=tmp_path)
    except (httpx.HTTPError, OSError) as exc:
        pytest.skip(f"Live data.spicygov.ai unreachable in this environment: {exc}")

    assert table.schema.equals(OUTPUT_SCHEMA)
    assert table.num_rows >= 42_254
    assert set(table.column_names).isdisjoint(FORBIDDEN_DISCLOSURE_COLUMNS)
    assert set(table.column_names).isdisjoint(FORBIDDEN_FEC_PII_COLUMNS)

    con = duckdb.connect(":memory:")
    register_filer_index_view(con, table)

    # Every row has a valid match_status and release provenance.
    statuses = {r[0] for r in con.execute("SELECT DISTINCT match_status FROM house_disclosure_filer_index").fetchall()}
    assert statuses <= VALID_MATCH_STATUSES
    rels = con.execute(
        "SELECT DISTINCT spicyentities_release_id, spicyentities_lock_sha256 FROM house_disclosure_filer_index"
    ).fetchall()
    assert len(rels) == 1
    assert rels[0][0] and rels[0][1] and len(rels[0][1]) == 64

    # Strict abstention invariant: ambiguous/nil rows never carry any matched ID.
    leaked_row = con.execute(
        """
        SELECT count(*) FROM house_disclosure_filer_index
        WHERE match_status IN ('ambiguous', 'nil')
          AND (matched_person_id IS NOT NULL OR matched_bioguide_id IS NOT NULL OR matched_fec_candidate_id IS NOT NULL)
        """
    ).fetchone()
    assert leaked_row is not None
    assert leaked_row[0] == 0

    # PTR (filing_type = 'P') coverage & zero ambiguity.
    ptr_row = con.execute(
        """
        SELECT count(*),
               count(*) FILTER (WHERE match_status IN ('resolved_bioguide', 'resolved_fec_candidate')),
               count(*) FILTER (WHERE match_status = 'ambiguous')
        FROM house_disclosure_filer_index
        WHERE filing_type = 'P'
        """
    ).fetchone()
    assert ptr_row is not None
    ptr_total, ptr_matched, ptr_ambig = ptr_row
    assert ptr_total >= 8_469
    assert ptr_matched / ptr_total >= 0.995
    assert ptr_ambig == 0

    # Verify live Hunter (H000981 vs H001048) & Payne (P000149 vs P000604) father-son disambiguation!
    hp_checks = dict(
        con.execute(
            """
            SELECT doc_id, matched_bioguide_id
            FROM house_disclosure_filer_index
            WHERE doc_id IN ('8135867', '8139708', '8140222', '10034665', '8135972', '8209891')
            """
        ).fetchall()
    )
    assert hp_checks["8135867"] == "H000981"  # Duncan L. Hunter Sr. 2008 O
    assert hp_checks["8139708"] == "H000981"  # Duncan L. Hunter Sr. 2009-02-04 T (outgoing!)
    assert hp_checks["8140222"] == "H001048"  # Duncan D. Hunter Jr. 2009-05-14 O
    assert hp_checks["10034665"] == "H001048"  # Duncan D. Hunter Jr. 2020-02-21 T
    assert hp_checks["8135972"] == "P000149"  # Donald M. Payne Sr. 2008 O
    assert hp_checks["8209891"] == "P000604"  # Donald M. Payne Jr. 2012/2013 O (JR.)

    # Verify malformed KS/01 normalized cleanly to KS01 and resolved to Kali Barnett's FEC ID.
    ks01 = con.execute(
        "SELECT state_district_norm, match_status, matched_fec_candidate_id FROM house_disclosure_filer_index WHERE doc_id = '10035611'"
    ).fetchone()
    assert ks01 == ("KS01", "resolved_fec_candidate", "H0KS01172")

    # Verify hyphenated surnames JACKSON-LEE and ROYBAL-ALLARD resolved to exact bioguide + person_id.
    hyphen_checks = dict(
        con.execute(
            """
            SELECT doc_id, matched_bioguide_id
            FROM house_disclosure_filer_index
            WHERE doc_id IN ('8138499', '8140565')
            """
        ).fetchall()
    )
    assert hyphen_checks["8138499"] == "J000032"  # Sheila Jackson-Lee
    assert hyphen_checks["8140565"] == "R000486"  # Lucille Roybal-Allard

    con.close()
