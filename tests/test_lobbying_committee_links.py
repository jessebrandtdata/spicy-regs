"""Hermetic tests for the lobbying organization ↔ FEC committee link table (no network).

Like the commenter-organization bridge, the matcher is SQL, so these tests write small ``lobbying_filings`` /
``fec_committees`` / ``fec_committee_history`` / ``fec_lobbyist_registrations`` fixtures and run the real published
build over them, asserting on the rows it writes.
"""

from __future__ import annotations

import datetime
import json
from collections.abc import Sequence
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_lobbying_committee_links import (
    COLUMNS,
    MATCH_METHOD_SPONSOR,
    OUTPUT,
    SOURCES_RECORD,
    build_lobbying_committee_links,
    main,
)

_FILING_SCHEMA = pa.schema(
    [("client_name", pa.string()), ("registrant_name", pa.string()), ("filing_year", pa.int64())]
)
_HISTORY_SCHEMA = pa.schema(
    [("committee_id", pa.string()), ("cycle", pa.int32()), ("connected_organization_name", pa.string())]
)
_LOBBYIST_SCHEMA = pa.schema(
    [
        ("committee_id", pa.string()),
        ("filed_date", pa.date32()),
        ("is_lobbyist", pa.bool_()),
        ("image_url", pa.string()),
    ]
)


def _filing(client: str, registrant: str, year: int = 2025) -> dict:
    """One LDA filing as ``lobbying_filings`` states its client and registrant."""
    return {"client_name": client, "registrant_name": registrant, "filing_year": year}


def _committee(committee_id: str, name: str, **overrides: str | None) -> dict:
    """One ``fec_committees`` row: a qualified PAC unless overridden."""
    row: dict[str, str | None] = {
        "committee_id": committee_id,
        "name": name,
        "committee_type": "Q",
        "committee_type_full": "PAC - Qualified",
        "designation": "B",
        "designation_full": "Lobbyist/Registrant PAC",
        "organization_type_full": "Corporation",
        "state": "DC",
    }
    row.update(overrides)
    return row


def _history(committee_id: str, cycle: int, sponsor: str | None) -> dict:
    """One committee-cycle of ``fec_committee_history`` with the connected organization as FEC states it."""
    return {"committee_id": committee_id, "cycle": cycle, "connected_organization_name": sponsor}


def _lobbyist(committee_id: str, filed: str, is_lobbyist: bool | None, image: str = "1") -> dict:
    """One Form 1 row of FEC's lobbyist/registrant committees file."""
    return {
        "committee_id": committee_id,
        "filed_date": datetime.date.fromisoformat(filed),
        "is_lobbyist": is_lobbyist,
        "image_url": f"http://docquery.fec.gov/cgi-bin/fecimg/?_{image}+0",
    }


def _run(
    tmp_path: Path,
    filings: list[dict],
    committees: list[dict],
    history: Sequence[dict],
    lobbyists: Sequence[dict] = (),
) -> list[dict]:
    """Materialize the fixtures and run the real published build over them."""
    _write_inputs(tmp_path, filings, committees, history, lobbyists)
    out = build_lobbying_committee_links(tmp_path)
    con = duckdb.connect()
    rows = con.execute(f"SELECT * FROM read_parquet('{out}') ORDER BY organization, committee_id").fetchall()
    names = [d[0] for d in con.description]
    con.close()
    return [dict(zip(names, row)) for row in rows]


def _write_inputs(
    tmp_path: Path,
    filings: list[dict],
    committees: list[dict],
    history: Sequence[dict],
    lobbyists: Sequence[dict] = (),
) -> None:
    """Write the four input tables the build reads into ``tmp_path``."""
    pq.write_table(pa.Table.from_pylist(filings, schema=_FILING_SCHEMA), tmp_path / "lobbying_filings.parquet")
    pq.write_table(pa.Table.from_pylist(committees), tmp_path / "fec_committees.parquet")
    pq.write_table(
        pa.Table.from_pylist(list(history), schema=_HISTORY_SCHEMA), tmp_path / "fec_committee_history.parquet"
    )
    pq.write_table(
        pa.Table.from_pylist(list(lobbyists), schema=_LOBBYIST_SCHEMA), tmp_path / "fec_lobbyist_registrations.parquet"
    )


_BOEING = _committee("C00142711", "THE BOEING COMPANY POLITICAL ACTION COMMITTEE")
_BOEING_SPONSOR = _history("C00142711", 2026, "THE BOEING COMPANY")


# --- schema ---------------------------------------------------------------


def test_published_schema_matches_the_declared_columns(tmp_path: Path) -> None:
    """The parquet the build writes has exactly COLUMNS, in order, with the declared types."""
    _run(tmp_path, [_filing("The Boeing Company", "Akin Gump")], [_BOEING], [_BOEING_SPONSOR])
    con = duckdb.connect()
    described = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{tmp_path / 'lobbying_committee_links.parquet'}')"
    ).fetchall()
    con.close()
    assert tuple((name, dtype) for name, dtype, *_ in described) == COLUMNS


# --- the match rule -------------------------------------------------------


def test_client_matches_the_sponsor_the_committee_states(tmp_path: Path) -> None:
    """A client named as a PAC's connected organization links to that PAC, through case, punctuation and Inc/Co."""
    rows = _run(tmp_path, [_filing("BOEING COMPANY, THE", "Akin Gump")], [_BOEING], [_BOEING_SPONSOR])
    assert rows == []  # "BOEING COMPANY THE" keeps a trailing THE: only a leading THE is dropped
    rows = _run(tmp_path, [_filing("The Boeing Co.", "Akin Gump")], [_BOEING], [_BOEING_SPONSOR])
    assert rows == []  # CO is not stripped: it is also a real name token
    rows = _run(tmp_path, [_filing("Boeing Company", "Akin Gump")], [_BOEING], [_BOEING_SPONSOR])
    assert len(rows) == 1
    row = rows[0]
    assert row["committee_id"] == "C00142711"
    assert row["organization_core"] == "BOEING"
    assert row["match_method"] == MATCH_METHOD_SPONSOR
    assert row["connected_organization_name"] == "THE BOEING COMPANY"
    assert (row["as_client"], row["as_registrant"]) == (True, False)


def test_a_committee_name_alone_is_not_a_match(tmp_path: Path) -> None:
    """Only the sponsor FEC states counts: a PAC whose name resembles the client but states no sponsor is left out."""
    rows = _run(
        tmp_path,
        [_filing("National Association of Realtors", "National Association of Realtors")],
        [_committee("C00030718", "NATIONAL ASSOCIATION OF REALTORS POLITICAL ACTION COMMITTEE")],
        [_history("C00030718", 2026, None)],
    )
    assert rows == []


def test_a_near_miss_name_is_not_a_match(tmp_path: Path) -> None:
    """Exact names only: a subsidiary or service-company name does not reach its parent's PAC."""
    rows = _run(
        tmp_path,
        [_filing("Amazon.com Services LLC", "Amazon.com Services LLC")],
        [_committee("C00360354", "AMAZON.COM, INC. POLITICAL ACTION COMMITTEE")],
        [_history("C00360354", 2026, "AMAZON.COM, INC.")],
    )
    assert rows == []


def test_fec_placeholder_sponsor_is_not_a_statement(tmp_path: Path) -> None:
    """A client literally named like FEC's placeholder (NONE) never links to a PAC that states none."""
    rows = _run(
        tmp_path,
        [_filing("None", "Some Firm")],
        [_committee("C00000001", "SOME PAC")],
        [_history("C00000001", 2026, "NONE")],
    )
    assert rows == []


def test_candidate_committees_and_leadership_pacs_are_left_out(tmp_path: Path) -> None:
    """A candidate's committee or a leadership PAC is never an organization's own, as in org_committee_links."""
    rows = _run(
        tmp_path,
        [_filing("Smith for Congress", "Smith for Congress")],
        [
            _committee("C00000002", "SMITH FOR CONGRESS", committee_type="H"),
            _committee("C00000003", "SMITH LEADERSHIP FUND", designation="D"),
        ],
        [_history("C00000002", 2026, "SMITH FOR CONGRESS"), _history("C00000003", 2026, "SMITH FOR CONGRESS")],
    )
    assert rows == []


# --- the lobbying side ----------------------------------------------------


def test_self_filer_is_one_row_both_client_and_registrant(tmp_path: Path) -> None:
    """An organization that files for itself is one row, flagged both ways, with each role's filing count."""
    rows = _run(
        tmp_path,
        [
            _filing("The Boeing Company", "The Boeing Company", 2019),
            _filing("The Boeing Company", "The Boeing Company", 2024),
            _filing("The Boeing Company", "Akin Gump", 2022),
        ],
        [_BOEING],
        [_BOEING_SPONSOR],
    )
    assert len(rows) == 1
    row = rows[0]
    assert (row["as_client"], row["as_registrant"]) == (True, True)
    assert (row["client_filing_count"], row["registrant_filing_count"]) == (3, 2)
    assert (row["first_filing_year"], row["last_filing_year"]) == (2019, 2024)


def test_registrant_alone_links_its_own_pac(tmp_path: Path) -> None:
    """A lobbying firm that runs a PAC links through the registrant name, with no client filings."""
    rows = _run(
        tmp_path,
        [_filing("The Boeing Company", "Akin Gump Strauss Hauer & Feld LLP")],
        [_committee("C00000004", "AKIN GUMP STRAUSS HAUER & FELD LLP CIVIC ACTION COMMITTEE")],
        [_history("C00000004", 2026, "AKIN GUMP STRAUSS HAUER & FELD LLP")],
    )
    assert len(rows) == 1
    row = rows[0]
    assert row["organization"] == "Akin Gump Strauss Hauer & Feld LLP"
    assert (row["as_client"], row["as_registrant"]) == (False, True)
    assert (row["client_filing_count"], row["registrant_filing_count"]) == (0, 1)


def test_organization_strings_are_kept_as_filed(tmp_path: Path) -> None:
    """Two spellings of one organization are two rows, so each joins straight back to the filings that use it."""
    rows = _run(
        tmp_path,
        [_filing("The Boeing Company", "Akin Gump"), _filing("BOEING COMPANY", "Akin Gump")],
        [_BOEING],
        [_BOEING_SPONSOR],
    )
    assert [r["organization"] for r in rows] == ["BOEING COMPANY", "The Boeing Company"]


# --- the FEC side ---------------------------------------------------------


def test_sponsor_cycles_and_whether_the_latest_statement_still_matches(tmp_path: Path) -> None:
    """Cycles bound the statements that match; a later, different sponsor marks the link as no longer current."""
    rows = _run(
        tmp_path,
        [_filing("Acme Widgets Inc", "Acme Widgets Inc")],
        [_committee("C00000005", "ACME PAC")],
        [
            _history("C00000005", 2010, "ACME WIDGETS, INC."),
            _history("C00000005", 2014, "Acme Widgets Incorporated"),
            _history("C00000005", 2020, "ACME HOLDINGS CORP"),
        ],
    )
    assert len(rows) == 1
    row = rows[0]
    assert (row["first_sponsor_cycle"], row["last_sponsor_cycle"]) == (2010, 2014)
    assert row["latest_sponsor_matches"] is False
    assert row["connected_organization_name"] == "Acme Widgets Incorporated"


def test_fan_out_is_counted_on_every_row(tmp_path: Path) -> None:
    """One organization that several PACs name as sponsor keeps every link, each carrying the count."""
    rows = _run(
        tmp_path,
        [_filing("AFL-CIO", "AFL-CIO")],
        [_committee("C00000006", "AFL-CIO COPE"), _committee("C00000007", "AFL-CIO WORKERS VOICES PAC")],
        [_history("C00000006", 2026, "AFL-CIO"), _history("C00000007", 2026, "AFL CIO")],
    )
    assert [r["committee_match_count"] for r in rows] == [2, 2]


def test_lobbyist_registrant_pac_status_is_the_latest_form_1(tmp_path: Path) -> None:
    """The FEC lobbyist file's newest Form 1 decides yes or no (blank reads as no); an unlisted PAC has no status."""
    rows = _run(
        tmp_path,
        [_filing("Acme Widgets", "Acme Widgets"), _filing("Beta Tools", "Beta Tools"), _filing("Gamma", "Gamma")],
        [
            _committee("C00000008", "ACME PAC"),
            _committee("C00000009", "BETA PAC"),
            _committee("C00000010", "GAMMA PAC"),
        ],
        [
            _history("C00000008", 2026, "Acme Widgets"),
            _history("C00000009", 2026, "Beta Tools"),
            _history("C00000010", 2026, "Gamma"),
        ],
        [
            _lobbyist("C00000008", "2012-01-05", True, "12"),
            _lobbyist("C00000008", "2020-06-01", None, "20"),
            _lobbyist("C00000008", "2024-03-02", True, "24"),
            _lobbyist("C00000009", "2015-02-01", True, "15"),
            _lobbyist("C00000009", "2023-07-07", None, "23"),
        ],
    )
    status = {r["committee_id"]: (r["lobbyist_registrant_pac"], r["lobbyist_registrant_pac_filed_date"]) for r in rows}
    assert status == {
        "C00000008": ("yes", datetime.date(2024, 3, 2)),
        "C00000009": ("no", datetime.date(2023, 7, 7)),
        "C00000010": (None, None),
    }


def test_same_day_form_1s_are_ordered_by_image_number(tmp_path: Path) -> None:
    """Two Form 1s filed the same day: the higher FEC image number is the later filing."""
    rows = _run(
        tmp_path,
        [_filing("Acme Widgets", "Acme Widgets")],
        [_committee("C00000008", "ACME PAC")],
        [_history("C00000008", 2026, "Acme Widgets")],
        [_lobbyist("C00000008", "2024-03-02", None, "9"), _lobbyist("C00000008", "2024-03-02", True, "202403029")],
    )
    assert rows[0]["lobbyist_registrant_pac"] == "yes"


# --- the --out entry point --------------------------------------------------


def test_main_writes_the_table_and_what_it_read_into_out(tmp_path: Path) -> None:
    """`--out` receives the table and sources.json; the scratch build directory is gone afterwards."""
    described = {"fec_committees.parquet": {"url": "https://data.example/fec_committees.parquet", "sha256": "sha256:1"}}

    def fetch(work: Path, base_url: str | None) -> dict:
        assert base_url == "https://data.example"
        _write_inputs(work, [_filing("Boeing Company", "Akin Gump")], [_BOEING], [_BOEING_SPONSOR])
        return described

    out = tmp_path / "out"
    assert main(["--out", str(out), "--base-url", "https://data.example"], fetch=fetch) == 0
    assert sorted(p.name for p in out.iterdir()) == sorted([OUTPUT, SOURCES_RECORD])
    record = json.loads((out / SOURCES_RECORD).read_text(encoding="utf-8"))
    assert record["inputs"] == described
    assert record["rows"] == 1
    assert pq.ParquetFile(out / OUTPUT).metadata.num_rows == 1


def test_main_leaves_out_untouched_when_the_build_fails(tmp_path: Path) -> None:
    """A failed fetch writes nothing into `--out`, so an earlier complete table stays as it was."""
    out = tmp_path / "out"
    out.mkdir()
    (out / OUTPUT).write_bytes(b"earlier")

    def fetch(work: Path, base_url: str | None) -> dict:
        raise RuntimeError("index unavailable")

    try:
        main(["--out", str(out)], fetch=fetch)
    except RuntimeError:
        pass
    assert [p.name for p in out.iterdir()] == [OUTPUT]
    assert (out / OUTPUT).read_bytes() == b"earlier"
