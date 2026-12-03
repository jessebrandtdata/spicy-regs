"""Hermetic tests for the five Congress.gov index rollups' shared walk.

No network. Every page served here is a retained response from the bounded
live runs of 2026-09-19 (``tests/fixtures/congress_index/README.md``), the
list pages trimmed to a handful of records. What is owned here is the walk's
resume rule -- which listed records cost a detail request, in what order,
under what cap, and what a refusal leaves behind -- not any shaper's reading
of a field, which spicy-docs establishes beside the shaper.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.reading.paged_json import (
    DEFAULT_POOL_PASSES,
    DeclaredCountChanged,
    DeclaredCountMismatch,
    IncompleteWalkError,
    PagedJsonSourceError,
)
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.transport.credentials import CredentialRefusedError

from spicy_regs.congress_revisions import DATED_CONGRESS_TABLES
from spicy_regs.congress_subjects import INPUT_COLUMNS
from spicy_regs.transforms.build_congress_index import INDEX_SPECS, build_index_table
from spicy_regs.transforms.table_merge import prior_scratch_path
from tests.test_incremental_rollups import PageStubReader, no_download, seed

FIXTURES = Path(__file__).parent / "fixtures" / "congress_index"

#: Per table, the identities whose details the live run read (and so are here).
DETAILED = {
    "house_communications": {("119", "ec", "4752"), ("119", "ec", "4751"), ("119", "ml", "136")},
    "committee_meetings": {("119", "senate", "338774"), ("119", "senate", "338765"), ("119", "house", "119569")},
    "record_issues": {("172", "148"), ("172", "147"), ("172", "145")},
    "treaties": {("119", "2", ""), ("119", "1", "")},
}


def _path_of(url: str) -> str:
    return url.split("/v3/", 1)[1].split("?", 1)[0]


class FixtureReader(PageStubReader):
    """Serves the fixture whose name the URL's path spells, keyed as the route spells its rows.

    ``refuse`` names paths answered with a 404-shaped refusal; ``serve_as``
    maps a path to another fixture, for the record-that-is-not-the-one-asked-for case.
    """

    def __init__(self, *, refuse: frozenset[str] = frozenset(), serve_as: dict[str, str] | None = None):
        super().__init__()
        self.refuse = refuse
        self.serve_as = serve_as or {}

    def records(self, route, url: str, *, max_pages: int = 1):
        self.urls.append(url)
        path = _path_of(url)
        name = self.serve_as.get(path, path).replace("/", "-") + ".json"
        if path in self.refuse or not (FIXTURES / name).exists():
            raise PagedJsonSourceError(f"stub: list source answered HTTP 404 for {path}")
        document = json.loads((FIXTURES / name).read_text())
        rows = document[route.records_key]
        yield SimpleNamespace(
            records=(rows,) if isinstance(rows, dict) else tuple(rows),
            # These list fixtures are trimmed; their test population is the
            # retained subset, not the original publisher's whole Congress.
            declared_count=len(rows) if isinstance(rows, list) else None,
        )

    @property
    def details(self) -> list[str]:
        return [_path_of(url) for url in self.urls if "limit=1" in url]


def _run(tmp_path, table: str, reader=None, **kwargs) -> tuple[list[dict], FixtureReader]:
    reader = reader or FixtureReader()
    kwargs.setdefault("max_details", 3)
    out = build_index_table(
        tmp_path, INDEX_SPECS[table], reader=reader, congresses=[119], download_prior=no_download, **kwargs
    )
    return pq.read_table(out).to_pylist(), reader


def _key(table: str, row: dict) -> tuple:
    return tuple(row[column] for column in TABLE_CONTRACTS[table].identity)


# --------------------------------------------------------------------------- #
# The published shape, and what a list-only row looks like next to a read one.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("table", sorted(DETAILED))
def test_a_run_publishes_every_listed_record_and_details_only_the_sampled_ones(tmp_path, table):
    rows, reader = _run(tmp_path, table)
    expected_columns = list(INPUT_COLUMNS[table]) if table in DATED_CONGRESS_TABLES else list(TABLE_CONTRACTS[table].columns)
    spec = INDEX_SPECS[table]
    assert [column for column in rows[0]] == expected_columns
    read = {_key(table, row) for row in rows if row[spec.detail_marker] is not None}
    assert read == DETAILED[table], "the marker is set on exactly the rows whose detail was read"
    for row in rows:
        assert row["url"], "the list row states the URL on every row"
        assert row["update_date"], "the resume stamp is on every row"
    assert len(reader.details) == len(DETAILED[table])


def test_nominations_preserve_list_rows_when_relationship_details_are_unavailable(tmp_path):
    rows, reader = _run(tmp_path, "nominations")
    listed = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"]
    assert len(reader.details) == len(listed)
    assert all(row["detail_read"] == "false" for row in rows)
    assert [row["citation"] for row in rows] == sorted(record["citation"] for record in listed)
    assert all(row["latest_action_text"] for row in rows)


def test_a_list_only_nochamber_meeting_fills_at_its_unchanged_stamp(tmp_path):
    from spicy_docs.schemas.congress_index_tables import shape_committee_meeting

    listed = json.loads((FIXTURES / "committee-meeting-119-nochamber.json").read_text())["committeeMeetings"][0]
    seed(tmp_path, "committee_meetings", [shape_committee_meeting(listed, None)])
    reader = FixtureReader(serve_as={"committee-meeting/119": "committee-meeting/119/nochamber"})
    rows, reader = _run(tmp_path, "committee_meetings", reader=reader)
    (row,) = rows
    assert row["chamber"] == "nochamber"
    assert row["event_id"] == "338692"
    assert row["update_date"] == listed["updateDate"]
    assert row["committee_system_code"] == "jcse00"
    assert row["title"] == "To receive a briefing on Russia's exploitation and engagement in Africa."
    assert reader.details == ["committee-meeting/119/nochamber/338692"]
    seed(tmp_path, "committee_meetings", rows)
    held_reader = FixtureReader(serve_as={"committee-meeting/119": "committee-meeting/119/nochamber"})
    held, held_reader = _run(tmp_path, "committee_meetings", reader=held_reader)
    assert held == rows
    assert held_reader.details == []


def test_the_rin_is_read_at_shape_time_from_the_detail_only(tmp_path):
    rows, _ = _run(tmp_path, "house_communications")
    by_id = {row["communication_id"]: row for row in rows}
    rulemaking = by_id["119-ec-4752"]
    assert (rulemaking["is_rulemaking"], rulemaking["rin"], rulemaking["rin_rule"]) == (
        "true",
        "3133-AF97",
        "report_nature_rin_label/2",
    )
    assert rulemaking["rin_matched_text"] == "RIN: 3133-AF97"
    assert rulemaking["matching_requirement_number"] == "8070"
    # Read and found nothing is not the same as not run.
    assert (by_id["119-ec-4751"]["rin"], by_id["119-ec-4751"]["rin_rule"]) == (None, "unmatched")
    unread = [row for row in rows if row["committees_json"] is None]
    assert unread and all(row["rin_rule"] is None for row in unread)


def test_the_captured_edges_land_on_the_rows(tmp_path):
    """The map's edges, on the live-captured details: meeting->bill, record->legislative-day, treaty->cdoc."""
    meetings, _ = _run(tmp_path, "committee_meetings")
    by_event = {row["event_id"]: row for row in meetings}
    assert by_event["338765"]["chamber"] == "senate" and by_event["338765"]["bill_count"] == "5"
    assert by_event["119569"]["witness_document_count"] == "3"

    issues, _ = _run(tmp_path, "record_issues")
    by_issue = {(row["volume"], row["issue"]): row for row in issues}
    assert by_issue[("172", "148")]["chambers"] == "senate"
    assert by_issue[("172", "147")]["chambers"] == "house\x1fsenate"
    assert by_issue[("172", "148")]["package_id"] == "CREC-2026-09-18"
    assert all(row["chambers"] is None for row in issues if row["volume"] == "171"), "volume 171 is list-only"

    treaties, _ = _run(tmp_path, "treaties")
    assert {row["package_id"] for row in treaties} == {"CDOC-119tdoc1", "CDOC-119tdoc2"}


# --------------------------------------------------------------------------- #
# The resume rule: what costs a request, in what order, and what a refusal leaves.
# --------------------------------------------------------------------------- #
def _seed_communications(tmp_path, **states) -> None:
    """A prior with 4752, 4751 and ML 136 in the states named: ``held``, ``unread`` or ``stale``."""
    stamps = {"4752": "2026-09-18", "4751": "2026-09-17", "136": "2026-09-17"}
    rows = []
    for number, state in states.items():
        kind = "ml" if number == "136" else "ec"
        rows.append(
            {
                "communication_id": f"119-{kind}-{number}",
                "congress": "119",
                "communication_type": kind,
                "number": number,
                "update_date": "2026-01-01" if state == "stale" else stamps[number],
                "committees_json": None if state == "unread" else "[]",
                "abstract": f"prior {state}",
            }
        )
    seed(tmp_path, "house_communications", rows)


def test_a_held_row_costs_nothing_and_an_unread_or_stale_one_is_retried(tmp_path):
    _seed_communications(tmp_path, **{"4752": "held", "4751": "unread", "136": "stale"})
    rows, reader = _run(tmp_path, "house_communications", max_details=10)
    assert "house-communication/119/ec/4752" not in reader.details, "held at its stamp with a detail: no request"
    assert {"house-communication/119/ec/4751", "house-communication/119/ml/136"} <= set(reader.details)
    by_id = {row["communication_id"]: row for row in rows}
    assert by_id["119-ec-4752"]["abstract"] == "prior held", "the held row is the prior's, untouched"
    assert by_id["119-ml-136"]["update_date"] == "2026-09-17", "the stale row was re-read at the new stamp"
    assert by_id["119-ec-4751"]["committees_json"] is not None


def test_details_are_read_newest_first_under_the_cap(tmp_path):
    rows, reader = _run(tmp_path, "house_communications", max_details=2)
    # 4752 is 2026-09-18; the two 2026-09-17 rows tie and the identity breaks the tie.
    assert reader.details == ["house-communication/119/ec/4752", "house-communication/119/ml/136"]
    unread = {row["communication_id"] for row in rows if row["committees_json"] is None}
    assert "119-ec-4751" in unread, "beyond the cap, a new record is still indexed list-only"


def test_a_stale_row_beyond_the_cap_keeps_its_prior_detail(tmp_path):
    """A list-only replacement would erase a detail already held; the stale stamp queues it next run."""
    _seed_communications(tmp_path, **{"4751": "stale"})
    rows, reader = _run(tmp_path, "house_communications", max_details=1)
    assert reader.details == ["house-communication/119/ec/4752"]
    stale = next(row for row in rows if row["communication_id"] == "119-ec-4751")
    assert (stale["update_date"], stale["committees_json"], stale["abstract"]) == ("2026-01-01", "[]", "prior stale")


def test_a_refused_detail_indexes_a_new_record_list_only_and_leaves_a_held_one_alone(tmp_path):
    _seed_communications(tmp_path, **{"4751": "stale"})
    reader = FixtureReader(refuse=frozenset({"house-communication/119/ec/4752", "house-communication/119/ec/4751"}))
    rows, _ = _run(tmp_path, "house_communications", reader=reader, max_details=10)
    by_id = {row["communication_id"]: row for row in rows}
    assert by_id["119-ec-4752"]["committees_json"] is None, "new and refused: indexed, marker NULL, retried next run"
    assert by_id["119-ec-4751"]["abstract"] == "prior stale", "held and refused: the prior row stands"
    assert by_id["119-ml-136"]["committees_json"] is not None, "the run went on past the refusals"


def test_a_detail_naming_another_record_is_refused_not_shaped(tmp_path):
    reader = FixtureReader(serve_as={"house-communication/119/ec/4752": "house-communication/119/ec/4751"})
    rows, _ = _run(tmp_path, "house_communications", reader=reader)
    by_id = {row["communication_id"]: row for row in rows}
    assert by_id["119-ec-4752"]["committees_json"] is None
    assert by_id["119-ec-4752"]["abstract"] is None, "nothing of 4751's detail reached 4752's row"


def test_a_transport_failure_on_the_detail_is_that_rows_refusal_not_the_runs(tmp_path):
    """``ConnectionError`` is what the reader raises once its retries are spent; the run goes on."""

    class Down(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            if "limit=1" in url and "4752" in url:
                self.urls.append(url)
                raise ConnectionError("down")
            yield from super().records(route, url, max_pages=max_pages)

    rows, reader = _run(tmp_path, "house_communications", reader=Down())
    by_id = {row["communication_id"]: row for row in rows}
    assert by_id["119-ec-4752"]["committees_json"] is None, "indexed list-only, retried next run"
    assert by_id["119-ec-4751"]["committees_json"] is not None, "the run went on"
    assert len(reader.details) == 3


def test_a_list_record_the_detail_route_cannot_address_is_that_rows_refusal(tmp_path):
    """A publisher value the query builder cannot spell (a non-numeric number) must not abort the table."""

    class Misspelt(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            for page in super().records(route, url, max_pages=max_pages):
                if "limit=1" not in url:
                    records = tuple(dict(r, number="4752A") if r["number"] == 4752 else r for r in page.records)
                    page = SimpleNamespace(records=records, declared_count=page.declared_count)
                yield page

    rows, reader = _run(tmp_path, "house_communications", reader=Misspelt())
    by_id = {row["communication_id"]: row for row in rows}
    assert by_id["119-ec-4752A"]["committees_json"] is None, "indexed list-only; no request was made for it"
    assert "house-communication/119/ec/4752A" not in " ".join(reader.details)
    assert by_id["119-ec-4751"]["committees_json"] is not None, "the run went on to the next newest"


class Journal:
    """The evidence surface the walk uses: its prior's stated selection in, this run's events out."""

    def __init__(self, inherited: dict | None = None):
        self.inherited = inherited
        self.events: list[dict] = []

    def inherited_event(self, event, **match):
        return self.inherited

    def event(self, event, **fields):
        self.events.append({"event": event, **fields})

    def refusal(self, error, *, stage):
        self.events.append({"event": "refusal", "stage": stage})

    @property
    def selection(self) -> dict:
        (event,) = [e for e in self.events if e["event"] == "congress-index-selection"]
        return event


class Listing(FixtureReader):
    """Lists only the records ``keep`` admits, declared as the whole population."""

    def __init__(self, keep, **kwargs):
        super().__init__(**kwargs)
        self.keep = keep

    def records(self, route, url, *, max_pages=1):
        for page in super().records(route, url, max_pages=max_pages):
            if "limit=1" not in url:
                kept = tuple(record for record in page.records if self.keep(record))
                page = SimpleNamespace(records=kept, declared_count=len(kept))
            yield page


class Detailed(Listing):
    """Lists only the three communications whose details are retained here, so every one can be read."""

    def __init__(self, **kwargs):
        super().__init__(lambda record: str(record["number"]) in {"4752", "4751", "136"}, **kwargs)


def test_held_details_no_retained_response_backs_are_read_once_after_the_runs_own_queue(tmp_path):
    """A prior that states no remainder (a legacy one, say) backs none of its held details; the remainder drains."""
    _seed_communications(tmp_path, **{"4752": "held", "4751": "held", "136": "unread"})
    first = Journal()
    rows, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=2, evidence=first)
    assert reader.details == ["house-communication/119/ml/136", "house-communication/119/ec/4752"], (
        "the unread row first, then re-reads newest first, under the same cap"
    )
    by_id = {row["communication_id"]: row for row in rows}
    assert by_id["119-ec-4752"]["abstract"] != "prior held", "the re-read replaces the held row"
    assert by_id["119-ec-4751"]["abstract"] == "prior held", "beyond the cap the held row stands"
    assert first.selection["outcomes"] == {"read": 1, "reread": 1, "unevidenced": 1}
    assert first.selection["unevidenced"] == [["119", "ec", "4751"]]

    seed(tmp_path, "house_communications", rows)
    second = Journal(first.selection)
    rows, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=10, evidence=second)
    assert reader.details == ["house-communication/119/ec/4751"], "only the inherited remainder costs a request"
    assert second.selection["unevidenced"] == []

    seed(tmp_path, "house_communications", rows)
    third = Journal(second.selection)
    _, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=10, evidence=third)
    assert reader.details == [], "an empty remainder is inherited as empty: the re-read happened once"
    assert third.selection["outcomes"] == {"held": 3}


def test_an_unevidenced_row_whose_re_read_is_refused_stays_in_the_remainder(tmp_path):
    _seed_communications(tmp_path, **{"4752": "held"})
    journal = Journal()
    reader = Detailed(refuse=frozenset({"house-communication/119/ec/4752"}))
    rows, _ = _run(tmp_path, "house_communications", reader=reader, max_details=10, evidence=journal)
    assert next(row for row in rows if row["communication_id"] == "119-ec-4752")["abstract"] == "prior held"
    assert journal.selection["unevidenced"] == [["119", "ec", "4752"]]


def test_a_prior_without_the_marker_column_reads_as_unread(tmp_path):
    """A renamed contract column is a re-read of every row, not a refusal to run."""
    narrow = pa.Table.from_pylist(
        [{"congress": "119", "communication_type": "ec", "number": "4752", "update_date": "2026-09-18"}],
        schema=pa.schema([(c, pa.string()) for c in ("congress", "communication_type", "number", "update_date")]),
    )
    pq.write_table(narrow, prior_scratch_path(tmp_path, "house_communications"))
    rows, reader = _run(tmp_path, "house_communications", max_details=10)
    assert "house-communication/119/ec/4752" in reader.details
    assert next(row for row in rows if row["communication_id"] == "119-ec-4752")["committees_json"] is not None


def test_a_credential_refusal_aborts_the_run(tmp_path):
    class Refusing(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            if "limit=1" in url:
                raise CredentialRefusedError("stub: 403")
            yield from super().records(route, url, max_pages=max_pages)

    with pytest.raises(CredentialRefusedError):
        _run(tmp_path, "house_communications", reader=Refusing())


def test_a_partitioned_treaty_is_published_list_only_and_never_asked_for(tmp_path):
    """Its detail has no route in LIST_ROUTES, so it is not a refusal to retry: it is the whole fact."""

    class WithAPart(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            for page in super().records(route, url, max_pages=max_pages):
                if "limit=1" not in url:
                    part = dict(page.records[0], number=3, suffix="A", url="https://api.congress.gov/v3/treaty/119/3/A")
                    page = SimpleNamespace(records=(*page.records, part), declared_count=page.declared_count + 1)
                yield page

    rows, reader = _run(tmp_path, "treaties", reader=WithAPart())
    assert "treaty/119/3" not in " ".join(reader.details)
    part = next(row for row in rows if row["treaty_id"] == "119-3-A")
    assert (part["titles_json"], part["package_id"]) == (None, None)


def test_a_repeated_list_record_is_published_once(tmp_path):
    """The publisher repeats a record across a page boundary (15 of 4,975 on the 119th, live)."""

    class Repeating(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            for page in super().records(route, url, max_pages=max_pages):
                if "limit=1" not in url:
                    page = SimpleNamespace(records=(*page.records, page.records[0]), declared_count=page.declared_count)
                yield page

    rows, _ = _run(tmp_path, "nominations", reader=Repeating())
    assert len(rows) == 2


def test_nominations_pool_page_boundary_ties_without_changing_the_query(tmp_path):
    template = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"][0]
    citations = ["PN1022-25", "PN1022-22", "PN730-28", "PN680", "PN1022-7", "PN1022-31", "PN730-31", "PN753"]
    records = [dict(template, citation=citation) for citation in citations]

    class BoundaryReader(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            self.urls.append(url)
            # Each walk serves eight rows, repeats four and misses four.
            chosen = records[:4] if len(self.urls) == 1 else records[4:]
            yield SimpleNamespace(records=chosen, declared_count=8)
            yield SimpleNamespace(records=chosen, declared_count=8)

    rows, reader = _run(tmp_path, "nominations", reader=BoundaryReader(), max_details=0)
    assert {row["citation"] for row in rows} == set(citations)
    assert len(reader.urls) == 2
    assert "limit=250" in reader.urls[0] and "limit=237" in reader.urls[1]
    assert all("sort=" not in url for url in reader.urls), "this route ignores sort"


@pytest.mark.parametrize("failure", ["count_mismatch", "count_changed", "unsettled"])
def test_an_unsettled_list_never_replaces_output(tmp_path, failure):
    output = tmp_path / "nominations.parquet"
    output.write_bytes(b"previous published output")

    class Refusing(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            if failure == "count_mismatch":
                raise DeclaredCountMismatch("terminal count mismatch", declared=2, observed=1)
            if failure == "count_changed":
                raise DeclaredCountChanged("population changed", declared=2, changed_to=3)
            for page in super().records(route, url, max_pages=max_pages):
                yield SimpleNamespace(records=(page.records[0], page.records[0]), declared_count=2)

    error = DeclaredCountMismatch if failure == "count_mismatch" else IncompleteWalkError
    reader = Refusing()
    with pytest.raises(error):
        _run(tmp_path, "nominations", reader=reader)
    assert output.read_bytes() == b"previous published output"
    if failure == "unsettled":
        assert len(reader.urls) == DEFAULT_POOL_PASSES


def test_every_spec_marks_a_detail_only_column_and_matches_its_rollup(tmp_path):
    """The marker must be NULL on a list-only row, or the resume would never ask; and each spec has one writer."""
    from spicy_regs.pipelines.rollups import congress_index as rollups

    outputs = {
        cls.output.removesuffix(".parquet")
        for cls in vars(rollups).values()
        if isinstance(cls, type)
        and issubclass(cls, rollups.SubjectTableRollup)
        and cls is not rollups.SubjectTableRollup
    }
    assert outputs == set(INDEX_SPECS)
    for table, spec in INDEX_SPECS.items():
        assert (spec.detail_route is None) == (spec.detail_marker is None) == (spec.detail_query is None)
        assert (spec.detail_route is None) == (spec.shape_version is None), "a detail-backed table names its shape"
        if spec.detail_marker is not None:
            assert spec.detail_marker in TABLE_CONTRACTS[table].columns
            assert spec.detail_marker not in TABLE_CONTRACTS[table].identity


# --------------------------------------------------------------------------- #
# An earlier Congress kept in scope costs its changes, not a re-walk.
# --------------------------------------------------------------------------- #
def test_meetings_keep_the_previous_congress_in_their_default_scope():
    """Transcripts attach to 118th meetings through 2026; a current-only scope never saw those updates."""
    from datetime import date

    from spicy_regs.transforms.congress_scope import congresses_from_env

    trailing = INDEX_SPECS["committee_meetings"].trailing_congresses
    assert congresses_from_env(today=date(2026, 9, 26), trailing=trailing) == (119, 118)
    assert all(spec.trailing_congresses == 0 for name, spec in INDEX_SPECS.items() if name != "committee_meetings")


def test_an_earlier_congress_is_listed_from_the_day_before_its_newest_or_oldest_unread_stamp():
    from datetime import date

    from spicy_regs.transforms.build_congress_index import _Held, _windows

    today = date(2026, 9, 26)
    held = {
        ("118", "house", "1"): _Held("2026-09-05T01:11:23Z", True),
        ("118", "house", "2"): _Held("2025-12-01T00:00:00Z", True),
        ("119", "house", "3"): _Held("2026-09-24T20:56:39Z", True),
    }
    # The current Congress is walked whole; a cold earlier one too.
    assert _windows(held, (119, 118, 117), today) == {118: "2026-09-03T23:59:59Z"}
    # A row whose detail no retained response backs keeps it open back to that row too.
    assert _windows(held, (119, 118), today, unevidenced={("118", "house", "2")}) == {118: "2025-11-29T23:59:59Z"}
    # A row deferred by the detail cap keeps the window open back to it until it is read.
    held[("118", "senate", "4")] = _Held("2024-02-10T10:00:00Z", False)
    assert _windows(held, (119, 118), today) == {118: "2024-02-08T23:59:59Z"}


def test_the_previous_congress_list_is_windowed_and_the_current_one_is_not(tmp_path):
    from spicy_docs.schemas.congress_index_tables import shape_committee_meeting

    listed = json.loads((FIXTURES / "committee-meeting-119.json").read_text())["committeeMeetings"][0]
    held = {
        **shape_committee_meeting(listed, None),
        "congress": "118",
        "update_date": "2026-09-05T01:11:23Z",
        "committees_json": "[]",
    }
    seed(tmp_path, "committee_meetings", [held])
    reader = FixtureReader(serve_as={"committee-meeting/118": "committee-meeting/119"})
    out = build_index_table(
        tmp_path,
        INDEX_SPECS["committee_meetings"],
        reader=reader,
        congresses=[119, 118],
        download_prior=no_download,
        max_details=0,
    )
    lists = {_path_of(url): url for url in reader.urls if "limit=1&" not in url and not url.endswith("limit=1")}
    assert "fromDateTime" not in lists["committee-meeting/119"]
    assert "fromDateTime=2026-09-03T23%3A59%3A59Z" in lists["committee-meeting/118"]
    assert ("118", held["chamber"], held["event_id"]) in {
        _key("committee_meetings", row) for row in pq.read_table(out).to_pylist()
    }


# --------------------------------------------------------------------------- #
# spicy-docs 0.54.0: a list the detail does not state is NULL, so detail_read says whether a detail was read.
# --------------------------------------------------------------------------- #
def _seed_one(tmp_path, *, committees_json, detail_read) -> None:
    seed(tmp_path, "house_communications", [{
        "communication_id": "119-ec-4752", "congress": "119", "communication_type": "ec", "number": "4752",
        "update_date": "2026-09-18", "committees_json": committees_json, "detail_read": detail_read,
        "abstract": "prior held",
    }])


def test_a_read_detail_that_states_no_committees_is_held_by_detail_read(tmp_path):
    """Under the NULL-list convention a detail that omits committees leaves committees_json NULL, as an unread one
    does; keyed on that column, such a row (3 meetings and 3 communications in the live data) was fetched every run."""
    _seed_one(tmp_path, committees_json=None, detail_read="true")
    rows, reader = _run(tmp_path, "house_communications", max_details=10)
    assert "house-communication/119/ec/4752" not in reader.details
    assert next(row for row in rows if row["communication_id"] == "119-ec-4752")["abstract"] == "prior held"


def test_detail_read_false_is_unread_whatever_a_list_column_holds(tmp_path):
    _seed_one(tmp_path, committees_json="[]", detail_read="false")
    _rows, reader = _run(tmp_path, "house_communications", max_details=10)
    assert "house-communication/119/ec/4752" in reader.details


def test_a_row_published_before_detail_read_is_read_by_its_list_column_meanwhile(tmp_path):
    """NULL detail_read is a row from before the column: the old marker stands until its next detail read."""
    _seed_one(tmp_path, committees_json="[]", detail_read=None)
    _rows, reader = _run(tmp_path, "house_communications", max_details=10)
    assert "house-communication/119/ec/4752" not in reader.details


# --------------------------------------------------------------------------- #
# Held rows as the 0.54.0 adoption left them: detail_read NULL, an unstated list [], is_civilian NULL.
# --------------------------------------------------------------------------- #
PUBLISHED = json.loads((FIXTURES / "published-2026-10-03.json").read_text())["tables"]

#: The 16:06Z committee-meetings selection's shape: nothing left to evidence, and no detail shape named.
BEFORE_SHAPES = {"unevidenced": []}


def _seed_published(tmp_path, table: str, *, detail_read_column: bool = True, **replace) -> None:
    """The rows published at 16:20Z on 2026-10-03 as the prior; without ``detail_read_column``, as written before 0.54.0."""
    columns = [c for c in TABLE_CONTRACTS[table].columns if detail_read_column or c != "detail_read"]
    rows = [{c: replace.get(c, row.get(c)) for c in columns} for row in PUBLISHED[table]]
    schema = pa.schema([(c, pa.string()) for c in columns])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), prior_scratch_path(tmp_path, table))


@pytest.mark.parametrize("detail_read_column", [False, True], ids=["column-absent", "column-null"])
@pytest.mark.parametrize("table", sorted(DETAILED.keys() - {"treaties"}))
def test_every_row_states_detail_read_and_a_held_row_states_it_from_its_old_marker(tmp_path, table, detail_read_column):
    """The adoption run left detail_read NULL on all 6,097 meetings, 5,044 communications, 372 issues and 2 treaties
    it held, contradicting the column's own sentence; a held row's old list marker says its detail was read."""
    _seed_published(tmp_path, table, detail_read_column=detail_read_column)
    rows, reader = _run(tmp_path, table, max_details=0)
    marker = INDEX_SPECS[table].detail_marker
    assert reader.details == []
    by_key = {_key(table, row): row for row in rows}
    assert {by_key[_key(table, row)]["detail_read"] for row in PUBLISHED[table]} == {"true"}
    assert [row["detail_read"] for row in rows] == ["true" if row[marker] is not None else "false" for row in rows]


def test_a_held_meeting_read_under_the_old_list_convention_is_read_once_more_and_replaced(tmp_path):
    """Senate 338774 as published: its detail states no witnesses, bills, documents, jackets or videos, which the build
    before 0.54.0 spelled ``[]``. The prior's journal names no detail shape, so the row is read again once, and the
    re-read row replaces the held one whole."""
    _seed_published(tmp_path, "committee_meetings")
    first = Journal(BEFORE_SHAPES)
    reader = Listing(lambda record: record["eventId"] == "338774")
    rows, reader = _run(tmp_path, "committee_meetings", reader=reader, max_details=10, evidence=first)
    assert reader.details == ["committee-meeting/119/senate/338774"]
    by_event = {row["event_id"]: row for row in rows}
    read = by_event["338774"]
    assert (read["detail_read"], read["committee_system_code"]) == ("true", "ssas00")
    unstated = ("witnesses_json", "witness_count", "witness_documents_json", "witness_document_count",
                "meeting_documents_json", "meeting_document_count", "document_urls_json", "videos_json",
                "bill_ids_json", "bill_count", "hearing_jackets_json", "hearing_jacket_count")
    assert {column: read[column] for column in unstated} == dict.fromkeys(unstated)
    assert first.selection["shape_version"] == INDEX_SPECS["committee_meetings"].shape_version
    assert first.selection["unevidenced"] == [["119", "nochamber", "338692"]], (
        "the held NoChamber meeting the list no longer names stays in the remainder by name"
    )
    assert (by_event["338692"]["witnesses_json"], by_event["338692"]["detail_read"]) == ("[]", "true")

    seed(tmp_path, "committee_meetings", rows)
    second = Journal(first.selection)
    _, reader = _run(tmp_path, "committee_meetings", reader=Listing(lambda record: record["eventId"] == "338774"),
                     max_details=10, evidence=second)
    assert reader.details == [], "the shape is journaled with the remainder, so the re-read happened once"


def test_only_a_held_row_holding_an_empty_list_is_read_again(tmp_path):
    """4752 states its matching requirement, so 0.54.0 reads it the same. 4751 and ML 136 hold
    matching_requirements_json ``[]``, stated empty or unstated, which only their details can say (817 of the 5,044
    published communications)."""
    _seed_published(tmp_path, "house_communications")
    journal = Journal(BEFORE_SHAPES)
    rows, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=10, evidence=journal)
    assert sorted(reader.details) == ["house-communication/119/ec/4751", "house-communication/119/ml/136"]
    by_id = {row["communication_id"]: row for row in rows}
    for unstated in ("119-ec-4751", "119-ml-136"):
        assert (by_id[unstated]["matching_requirements_json"], by_id[unstated]["matching_requirement_count"]) == (
            None, None)
    assert by_id["119-ec-4752"]["matching_requirements_json"] == "[8070]"
    assert {row["detail_read"] for row in rows} == {"true"}
    assert journal.selection["outcomes"] == {"held": 1, "reread": 2}


def test_a_held_row_beyond_the_cap_states_detail_read_and_stays_in_the_remainder_until_read(tmp_path):
    _seed_published(tmp_path, "house_communications")
    first = Journal(BEFORE_SHAPES)
    rows, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=1, evidence=first)
    (read,) = reader.details
    left = "119-ec-4751" if read.endswith("ml/136") else "119-ml-136"
    by_id = {row["communication_id"]: row for row in rows}
    assert (by_id[left]["matching_requirements_json"], by_id[left]["detail_read"]) == ("[]", "true")
    assert first.selection["unevidenced"] == [left.split("-")]
    assert first.selection["outcomes"] == {"held": 1, "reread": 1, "unevidenced": 1}

    seed(tmp_path, "house_communications", rows)
    second = Journal(first.selection)
    rows, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=10, evidence=second)
    assert reader.details == [f"house-communication/{left.replace('-', '/')}"], "the next run reads the rest"
    assert next(row for row in rows if row["communication_id"] == left)["matching_requirements_json"] is None
    assert second.selection["unevidenced"] == []


def test_a_row_the_running_shape_read_keeps_its_empty_list_as_stated(tmp_path):
    """A row that states detail_read was shaped by 0.54.0: its ``[]`` is a stated empty list, never a re-read."""
    _seed_published(tmp_path, "house_communications", detail_read="true")
    _, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=10,
                     evidence=Journal(BEFORE_SHAPES))
    assert reader.details == []


def test_once_a_run_journals_the_running_shape_its_remainder_alone_names_the_re_reads(tmp_path):
    shape = INDEX_SPECS["house_communications"].shape_version
    _seed_published(tmp_path, "house_communications")
    _, reader = _run(tmp_path, "house_communications", reader=Detailed(), max_details=10,
                     evidence=Journal({"unevidenced": [["119", "ec", "4751"]], "shape_version": shape}))
    assert reader.details == ["house-communication/119/ec/4751"]


def test_pre_revision_treaties_and_nominations_priors_refuse_explicitly(tmp_path):
    """Pre-revision 2026-10-03 published priors must fail explicitly instead of silently migrating."""
    for table in ("treaties", "nominations"):
        _seed_published(tmp_path, table)
        with pytest.raises(ValueError, match="rebuild from selected originals"):
            _run(tmp_path, table, max_details=10)


def test_a_re_read_detail_that_states_an_empty_list_keeps_it(tmp_path):
    """A revision-backed held treaty re-read for unevidenced evidence keeps [] when stated empty."""
    from spicy_regs.congress_revisions import revision_sha256

    listed = {str(r["number"]): r for r in json.loads((FIXTURES / "treaty-119.json").read_text())["treaties"]}
    seeded = []
    for pub_row in PUBLISHED["treaties"]:
        list_rec = listed[str(pub_row["number"])]
        raw_detail = json.loads((FIXTURES / f"treaty-119-{pub_row['number']}.json").read_text())["treaty"]
        detail = raw_detail[0] if isinstance(raw_detail, list) else raw_detail
        seeded.append(
            {
                **pub_row,
                "list_update_date": list_rec["updateDate"],
                "detail_update_date": detail.get("updateDate"),
                "detail_read": "true",
                "source_revision_sha256": revision_sha256(
                    "treaties", list_record=list_rec, detail_record=detail
                ),
            }
        )
    seed(tmp_path, "treaties", seeded)
    journal = Journal()
    rows, reader = _run(tmp_path, "treaties", max_details=10, evidence=journal)
    assert sorted(reader.details) == ["treaty/119/1", "treaty/119/2"]
    assert [(row["related_docs_json"], row["detail_read"]) for row in rows] == [("[]", "true")] * 2
    assert journal.selection["outcomes"] == {"reread": 2}


@pytest.mark.parametrize("table", sorted(DETAILED))
def test_the_lists_an_older_shape_spelled_empty_are_the_shapers_own_unstated_lists(table):
    """The held-row test reads the shaper, not a copied column list; the old marker is always one of them."""
    from spicy_regs.transforms.build_congress_index import _stale_sql

    spec = INDEX_SPECS[table]
    sql = _stale_sql(set(TABLE_CONTRACTS[table].columns), spec)
    assert f"{spec.detail_marker} = '[]'" in sql
    assert "rin_occurrences_json" not in sql, "a column the shaper fills on every read detail is no list it omits"


def test_a_held_military_nomination_the_list_no_longer_names_reads_is_civilian_false(tmp_path):
    """PN1189 and PN1266 state isMilitary true; the list the run walks no longer names them, so only their stored
    nominationType can give them 0.54.0's answer."""
    seed(tmp_path, "nominations", [{**r, "detail_read": "false"} for r in PUBLISHED["nominations"]])
    rows, _ = _run(tmp_path, "nominations")
    by_citation = {row["citation"]: row["is_civilian"] for row in rows}
    assert by_citation == {"PN1189": "false", "PN1266": "false", "PN1273-8": "true", "PN937-10": "true"}
    ids_by_citation = {row["citation"]: row["nomination_id"] for row in rows}
    assert ids_by_citation == {
        "PN1189": "119-pn-1189",
        "PN1266": "119-pn-1266",
        "PN1273-8": "119-pn-1273-8",
        "PN937-10": "119-pn-937-10",
    }


@pytest.mark.parametrize('refuse_hearings',[False,True])
def test_nomination_relationship_reads_are_complete_or_remain_retryable(tmp_path,refuse_hearings):
    """Synthetic route responses test the consumer's whole-read requirement, not publisher availability."""
    class NominationReader(FixtureReader):
        def records(self,route,url,*,max_pages=1):
            if route.name=='nomination':
                yield from super().records(route,url,max_pages=max_pages)
                return
            self.urls.append(url)
            listed=json.loads((FIXTURES/'nomination-119.json').read_text())['nominations']
            citation='PN'+_path_of(url).split('/')[2]
            if route.name=='nomination-detail':
                yield SimpleNamespace(records=[next(r for r in listed if r['citation']==citation)],declared_count=None)
            elif route.name=='nomination-committees':
                yield SimpleNamespace(records=[{'systemCode':'ssju00','name':'Judiciary'}],declared_count=1)
            elif refuse_hearings:
                raise PagedJsonSourceError('synthetic incomplete hearing route')
            else:
                yield SimpleNamespace(records=[],declared_count=0)
    journal=Journal()
    rows,reader=_run(tmp_path,'nominations',reader=NominationReader(),evidence=journal)
    attempts=[event for event in journal.events if event['event']=='congress-detail-result' and event.get('read_field') == 'detail']
    assert {(event['congress'],event['citation']) for event in attempts}=={(row['congress'],row['citation']) for row in rows}
    assert {event['read_outcome'] for event in attempts}==({'failed'} if refuse_hearings else {'read'})
    assert {event['error_type'] for event in attempts}==({'PagedJsonSourceError'} if refuse_hearings else {None})
    related=[event for event in journal.events if event['event']=='congress-detail-result' and event.get('read_field') != 'detail']
    assert {event['read_outcome'] for event in related if event['read_field']=='committees_json'} == {'read'}
    assert {event['read_outcome'] for event in related if event['read_field']=='hearings_json'} == ({'failed'} if refuse_hearings else {'read'})
    if refuse_hearings:
        assert all(r['detail_read']=='false' and r['committees_json'] is None and r['hearings_json'] is None for r in rows)
    else:
        assert all(r['detail_read']=='true' and json.loads(r['committees_json'])[0]['systemCode']=='ssju00' and r['hearings_json']=='[]' for r in rows)
        seed(tmp_path, "nominations", rows)
        held=NominationReader()
        again,_=_run(tmp_path,'nominations',reader=held)
        assert again==rows and held.details==[]


def test_deferred_nomination_details_have_no_fabricated_attempt(tmp_path):
    journal=Journal()
    rows,reader=_run(tmp_path,'nominations',max_details=0,evidence=journal)
    assert rows and not reader.details
    assert all(row['detail_read']=='false' for row in rows)
    assert not any(event['event']=='congress-detail-result' for event in journal.events)


def test_nominations_earlier_congress_list_is_windowed_and_drains_unread_details(tmp_path):
    listed_119 = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"]
    listed_118 = [
        {**listed_119[0], "congress": 118, "citation": "PN10", "number": 10, "partNumber": None, "updateDate": "2024-05-10T00:00:00Z"},
        {**listed_119[1], "congress": 118, "citation": "PN20", "number": 20, "partNumber": None, "updateDate": "2024-06-20T00:00:00Z"},
    ]
    by_congress = {"119": listed_119, "118": listed_118}

    class MultiCongressNominationReader(FixtureReader):
        def records(self, route, url, *, max_pages=1):
            self.urls.append(url)
            parts = _path_of(url).split("/")
            congress = parts[1]
            records = by_congress[congress]
            if route.name == "nomination":
                from urllib.parse import parse_qs, urlparse

                from_dt = parse_qs(urlparse(url).query).get("fromDateTime", [None])[0]
                filtered = [r for r in records if not from_dt or str(r["updateDate"]) >= from_dt]
                yield SimpleNamespace(records=tuple(filtered), declared_count=len(filtered))
            elif route.name == "nomination-detail":
                citation = "PN" + parts[2]
                yield SimpleNamespace(
                    records=[next(r for r in records if r["citation"] == citation)],
                    declared_count=None,
                )
            elif route.name == "nomination-committees":
                yield SimpleNamespace(records=[{"systemCode": "ssju00", "name": "Judiciary"}], declared_count=1)
            else:
                yield SimpleNamespace(records=[], declared_count=0)

    first_reader = MultiCongressNominationReader()
    out1 = build_index_table(
        tmp_path,
        INDEX_SPECS["nominations"],
        reader=first_reader,
        congresses=[119, 118],
        max_details=3,
        download_prior=no_download,
    )
    rows1 = pq.read_table(out1).to_pylist()
    assert len(rows1) == 4
    by_id1 = {row["nomination_id"]: row for row in rows1}
    assert by_id1["118-pn-20"]["detail_read"] == "true"
    assert by_id1["118-pn-10"]["detail_read"] == "false"

    seed(tmp_path, "nominations", rows1)
    second_reader = MultiCongressNominationReader()
    out2 = build_index_table(
        tmp_path,
        INDEX_SPECS["nominations"],
        reader=second_reader,
        congresses=[119, 118],
        max_details=3,
        download_prior=no_download,
    )
    rows2 = pq.read_table(out2).to_pylist()
    list_urls_2 = {_path_of(url): url for url in second_reader.urls if "limit=1" not in url and _path_of(url).count("/") == 1}
    assert "fromDateTime=2024-06-18T23%3A59%3A59Z" in list_urls_2["nomination/118"]
    assert "nomination/118/10" in second_reader.details
    assert all(row["detail_read"] == "true" for row in rows2)

    seed(tmp_path, "nominations", rows2)
    third_reader = MultiCongressNominationReader()
    build_index_table(
        tmp_path,
        INDEX_SPECS["nominations"],
        reader=third_reader,
        congresses=[119, 118],
        max_details=3,
        download_prior=no_download,
    )
    list_urls_3 = {_path_of(url): url for url in third_reader.urls if "limit=1" not in url and _path_of(url).count("/") == 1}
    assert "fromDateTime=2024-06-18T23%3A59%3A59Z" in list_urls_3["nomination/118"]
    assert third_reader.details == []
