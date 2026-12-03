"""Congress.gov index tables — house communications, committee meetings, record issues, treaties and nominations —
built with bounded detail reads and own-output resume keyed on each table's marker column.

House communications retain the publisher route on historical rows. A bounded
Record enrichment fills missing locators from uniquely qualified printed entries. A table
that keeps an earlier Congress in scope lists it only from the day before its
held rows' newest stamp, so that Congress costs its changes, not a re-walk. A
held detail that no retained response backs, or that an older detail shape read
differently, is read once more, after each run's own queue and under the same
cap, until the journal's remainder is empty. What a stored column can give a
held row without a re-read (``detail_read``, the RIN, ``is_civilian``) is
derived again on every row each run.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from collections.abc import Callable, Mapping, Sequence, Set
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from operator import itemgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
from loguru import logger
from spicy_docs.interpretation.communication_rin import (
    RinFinding,
    rin_from_report_nature,
    rin_occurrences_from_report_nature,
)
from spicy_docs.reading.paged_json import PagedJsonSourceError
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.schemas.congress_index_tables import (
    nomination_id,
    shape_committee_meeting,
    shape_house_communication,
    shape_nomination,
    shape_record_issue,
    shape_record_communication,
    shape_treaty,
)
from spicy_docs.schemas.tables import Row, TableContractError, flag, json_column, text
from spicy_docs.sources.congress.listing import (
    LIST_ROUTES,
    MAX_LIMIT,
    CongressListRoute,
    list_route_url,
    utc_day_window,
)
from spicy_docs.transport.credentials import CredentialRefusedError, scrub_credential

from spicy_regs.congress_revisions import (
    DATED_CONGRESS_TABLES,
    LOGICAL_IDENTITIES,
    compatible_list_observation,
    effective_update_date,
    list_record_sha256,
    logical_key_for_row,
    require_revision_schema,
    revision_sha256,
    select_current_rows,
    validate_revision_instant,
)
from spicy_regs.congress_subjects import IDENTITIES, INPUT_COLUMNS
from spicy_regs.sources import r2
from spicy_regs.sources.congress_bills import API_KEY_ENV_VARS, _resolve_api_key, listing_reader
from spicy_regs.transforms.congress_scope import congresses_from_env, current_congress, record_volumes
from spicy_regs.transforms.congress_walk import ListingSource, PooledListingSource
from spicy_regs.transforms.table_merge import (
    merge_contract_table,
    merge_table,
    prior_scratch_path,
    published_table,
    set_column,
    write_in_place,
)

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence


#: Pages per complete pass of a list unit; pooled passes vary the page size.
#: The largest unit measured is
#: ``house-communication/119`` at 4,975 (20 pages); an older Congress with
#: twice that still fits, and reaching the bound is the reader's refusal, not
#: a quiet stop.
MAX_PAGES = 100

#: Detail requests per run, per table. At the reader's 0.2 s pacing this is
#: under four minutes; a cold start on the 119th's communications converges in
#: five runs, and every run after that pays for the day's changes only.
MAX_DETAILS_PER_RUN = 1_000

#: What one detail request can refuse with, short of a credential refusal,
#: which propagates: the reader's own refusals (``404``/``410`` included), a
#: transport failure after its retries, a shaper refusing the record, and the
#: URL builder refusing a value the route's vocabulary does not know.
_REFUSALS = (PagedJsonSourceError, httpx.HTTPError, ConnectionError, TableContractError, ValueError, TypeError)

#: spicy-docs 0.54.0's statement on each detail-backed row that its detail was read: under the NULL-list convention a
#: read detail that omits a list leaves that column NULL as an unread one does, so only this column can say it.
DETAIL_READ = "detail_read"

#: The detail shape a held row must have been read under, journaled beside each run's re-read remainder
#: (:func:`_unevidenced`) as the CHRG read rule carries its ``mods=hearing-mods-…`` token. Bump it when a spicy-docs shaper
#: reads the same detail differently, and make :func:`_stale_sql` name the held rows that change can move.
#: ``lists=stated-001``: 0.54.0 reads a list the detail does not state as NULL, where earlier builds spelled it ``[]``
#: as they spelled a stated empty one.
DETAIL_SHAPE = "lists=stated-001"


@dataclass(frozen=True, slots=True)
class IndexSpec:
    """One index table: its routes, its shaper, and how a list row addresses its detail."""

    table: str
    list_route: CongressListRoute
    #: ``(label, url)`` per list unit for the scoped Congresses, each listed
    #: from its ``fromDateTime`` in the mapping when it has one.
    units: Callable[[Sequence[int], Mapping[int, str]], Sequence[tuple[str, str]]]
    shape: Callable[[Mapping[str, Any], Mapping[str, Any] | None], Row]
    detail_route: CongressListRoute | None = None
    #: The detail-only list column that said a detail was read before ``detail_read`` (:func:`_read_sql`).
    detail_marker: str | None = None
    #: ``list_route_url`` keywords for the detail from the shaped list row, or
    #: ``None`` when the row has no addressable detail.
    detail_query: Callable[[Row], Mapping[str, Any] | None] | None = None
    #: Earlier Congresses the default scope keeps, listed through an update
    #: window (:func:`_windows`). A route whose records keep changing after
    #: their Congress ends needs them; its ``units`` must honor the window.
    trailing_congresses: int = 0
    #: The detail shape held rows must have been read under (:data:`DETAIL_SHAPE`); none without a detail route.
    shape_version: str | None = None
    #: The merged table with its own columns derived again from the stored fields its shaper reads them from, given
    #: each row's "detail was read" (:func:`_rederive_held`), so a held row gains a changed rule without a re-read.
    rederive: Callable[[Any, Sequence[bool]], Any] | None = None
    related_routes: tuple[tuple[str, str], ...] = ()
    #: Newly read fields may have been dropped on any held detail, including rows that already state detail_read.
    reread_on_shape_change: bool = False


def _per_congress(route: CongressListRoute) -> Callable[[Sequence[int], Mapping[int, str]], Sequence[tuple[str, str]]]:
    return lambda congresses, windows: [
        (
            f"{route.name}/{congress}",
            list_route_url(route, congress=congress, limit=MAX_LIMIT, from_datetime=windows.get(congress)),
        )
        for congress in congresses
    ]


def _record_units(congresses: Sequence[int], _windows: Mapping[int, str]) -> Sequence[tuple[str, str]]:
    route = LIST_ROUTES["daily-congressional-record"]
    return [
        (f"{route.name}/{volume}", list_route_url(route, volume=volume, limit=MAX_LIMIT))
        for congress in congresses
        for volume in record_volumes(congress)
    ]


def _rin_reads(report_nature: str | None) -> tuple[RinFinding, list[dict[str, Any]]]:
    """A report nature's scalar RIN finding and its occurrences, the shared reader run once for both."""
    occurrences = rin_occurrences_from_report_nature(report_nature)
    return rin_from_report_nature(report_nature, occurrences=occurrences), [asdict(item) for item in occurrences]


def _shape_communication(listed: Mapping[str, Any], detail: Mapping[str, Any] | None) -> Row:
    rin, occurrences = (None, None) if detail is None else _rin_reads(detail.get("reportNature"))
    return shape_house_communication(listed, detail, rin=rin, rin_occurrences=occurrences)


def _shape_record_communication(entry: Any, *, congress: int, record_date: str) -> Row:
    """Interpret a retained Record field before passing facts to its shaper."""
    rin, occurrences = _rin_reads(entry.report_nature)
    return shape_record_communication(
        entry, congress=congress, record_date=record_date, rin=rin, rin_occurrences=occurrences
    )


#: The columns both communication shapers derive from ``report_nature``.
RIN_COLUMNS = ("rin", "rin_occurrences_json", "rin_rule", "rin_matched_text")


def _repair_rin(table: Any, read: Sequence[bool]) -> Any:
    """Re-derive every read row's RIN columns from its retained ``report_nature``, without origin reads.

    A row the run does not re-read keeps what an earlier SpicyDocs derived, so all four are derived again here, as
    the shapers spell them, from the one field: 0.50.1 renamed the rule and corrected five RINs (three NOAA RINs
    read cut short, 119-EC-1226, 1544 and 1649), and ``unmatched`` names no version, so no row can be left as read.
    A row with no read detail (``read`` false) keeps its NULLs.
    """
    columns = {
        name: table[name].to_pylist() if name in table.column_names else [None] * len(table) for name in RIN_COLUMNS
    }
    for position, (field, was_read) in enumerate(zip(table["report_nature"].to_pylist(), read, strict=True)):
        if not was_read:
            continue
        rin, occurrences = _rin_reads(field)
        derived = (text(rin.rin), json_column(occurrences), text(rin.rule), text(rin.matched_text))
        for name, value in zip(RIN_COLUMNS, derived, strict=True):
            columns[name][position] = value
    for name, values in columns.items():
        table = set_column(table, name, values)
    return table


def _rederive_communications(table: Any, read: Sequence[bool]) -> Any:
    """The RIN columns again (:func:`_repair_rin`), and the publisher's route on a row published before ``source_route``."""
    from spicy_docs.schemas.congress_index_tables import COMMUNICATION_SOURCE_ROUTES

    table = _repair_rin(table, read)
    routes = table["source_route"].to_pylist()
    return set_column(table, "source_route", [COMMUNICATION_SOURCE_ROUTES[0] if r is None else r for r in routes])


def _rederive_civilian(table: Any, _read: Sequence[bool]) -> Any:
    """``is_civilian`` and ``nomination_id`` again from each row's stored columns, through spicy-docs' own rules.

    The list route is the table's only source and it drops records: PN1189 and PN1266, military, had left it before
    0.54.0 read ``isMilitary``, so a held row would keep an earlier build's answer for good. The object the shaper
    reads is stored whole, so its rule reaches every held row each run, as ``gao_decisions``' outcome does. O(rows).
    """
    kinds = table["nomination_type_json"].to_pylist()
    table = set_column(table, "is_civilian", [
        shape_nomination({"nominationType": None if kind is None else json.loads(kind)})["is_civilian"] for kind in kinds
    ])
    congresses = table["congress"].to_pylist()
    numbers = table["number"].to_pylist()
    parts = table["part_number"].to_pylist()
    return set_column(
        table,
        "nomination_id",
        [
            nomination_id(congress, number, part_number)
            for congress, number, part_number in zip(congresses, numbers, parts, strict=True)
        ],
    )


def _communication_query(row: Row) -> Mapping[str, Any]:
    return {
        "congress": int(str(row["congress"])),
        "communication_type": row["communication_type"],
        "number": int(str(row["number"])),
    }


def _meeting_query(row: Row) -> Mapping[str, Any]:
    return {"congress": int(str(row["congress"])), "chamber": row["chamber"], "event_id": int(str(row["event_id"]))}


def _issue_query(row: Row) -> Mapping[str, Any]:
    return {"volume": int(str(row["volume"])), "issue": int(str(row["issue"]))}


def _treaty_query(row: Row) -> Mapping[str, Any] | None:
    # ``treaty/{congress}/{number}`` addresses an unpartitioned treaty only;
    # the publisher's suffixed form has no route in LIST_ROUTES.
    if row["suffix"]:
        return None
    return {"congress": int(str(row["congress_received"])), "number": int(str(row["number"]))}


def _nomination_query(row: Row) -> Mapping[str, Any]:
    citation = str(row["citation"])
    if not citation.startswith("PN"):
        raise ValueError("Nomination citation does not state a PN identifier")
    return {"congress": int(str(row["congress"])), "nomination_number": citation[2:]}


INDEX_SPECS: Mapping[str, IndexSpec] = {
    "house_communications": IndexSpec(
        "house_communications",
        LIST_ROUTES["house-communication"],
        _per_congress(LIST_ROUTES["house-communication"]),
        _shape_communication,
        detail_route=LIST_ROUTES["house-communication-detail"],
        detail_marker="committees_json",
        detail_query=_communication_query,
        shape_version=DETAIL_SHAPE,
        rederive=_rederive_communications,
    ),
    "committee_meetings": IndexSpec(
        "committee_meetings",
        LIST_ROUTES["committee-meeting"],
        _per_congress(LIST_ROUTES["committee-meeting"]),
        shape_committee_meeting,
        detail_route=LIST_ROUTES["committee-meeting-detail"],
        detail_marker="committees_json",
        detail_query=_meeting_query,
        # A meeting's record is updated when GovInfo prints its transcript, up
        # to two years on: in 2026 through 2026-09-26, 204 of the 118th's
        # 3,326 meetings changed and 5 of the 117th's (receipt
        # join-gaps-2026-09-26/f/). hearing_transcripts joins on event_id, and
        # every transcript it could not join was a 118th meeting.
        trailing_congresses=1,
        # 002 was journaled while holding previously read rows without the new
        # references. 003 repairs their exact retained responses before API retries.
        shape_version="lists=related-nominations-treaties-003",
        reread_on_shape_change=True,
    ),
    "record_issues": IndexSpec(
        "record_issues",
        LIST_ROUTES["daily-congressional-record"],
        _record_units,
        shape_record_issue,
        detail_route=LIST_ROUTES["daily-congressional-record-detail"],
        detail_marker="sections_json",
        detail_query=_issue_query,
        shape_version=DETAIL_SHAPE,
    ),
    "treaties": IndexSpec(
        "treaties",
        LIST_ROUTES["treaty"],
        _per_congress(LIST_ROUTES["treaty"]),
        shape_treaty,
        detail_route=LIST_ROUTES["treaty-detail"],
        detail_marker="titles_json",
        detail_query=_treaty_query,
        shape_version=DETAIL_SHAPE,
    ),
    "nominations": IndexSpec(
        "nominations",
        LIST_ROUTES["nomination"],
        _per_congress(LIST_ROUTES["nomination"]),
        shape_nomination,
        detail_route=LIST_ROUTES["nomination-detail"],
        detail_marker="committees_json",
        detail_query=_nomination_query,
        shape_version="lists=nomination-relationships-001",
        related_routes=(("nomination-committees", "committee_records"), ("nomination-hearings", "hearing_records")),
        rederive=_rederive_civilian,
    ),
}


def _read_sql(columns: Set[str], marker: str) -> str:
    """The SQL that says a published row's detail was read: ``detail_read``, or the old list-column marker on a row
    published before the column (NULL there until a run states it); ``FALSE`` where the prior states neither."""
    if DETAIL_READ in columns:
        fallback = f" OR ({DETAIL_READ} IS NULL AND {marker} IS NOT NULL)" if marker in columns else ""
        return f"({DETAIL_READ} = 'true'{fallback})"
    return f"{marker} IS NOT NULL" if marker in columns else "FALSE"


def _stale_sql(columns: Set[str], spec: IndexSpec) -> str:
    """The SQL that says :data:`DETAIL_SHAPE` can read a published row differently from how it was read.

    A row published before ``detail_read`` was read by a build that spelled an unstated list ``[]``, as it spelled a
    stated empty one, so where such a row holds ``[]`` only its detail can say which; where it holds none, every list
    was stated and the row reads the same. The list columns are the shaper's own answer to a read detail that states
    no list: the JSON columns it leaves NULL.
    """
    unstated = spec.shape({}, {})
    lists = [c for c, value in unstated.items() if value is None and c.endswith("_json") and c in columns]
    empty = " OR ".join(f"{column} = '[]'" for column in lists) or "FALSE"
    return f"({DETAIL_READ} IS NULL AND ({empty}))" if DETAIL_READ in columns else f"({empty})"


@dataclass(frozen=True, slots=True)
class _Held:
    """What the published table says about one identity: its stamp, whether a detail was read, and whether the
    running detail shape can read it differently (:func:`_stale_sql`)."""

    stamp: str | None
    read: bool
    stale: bool = False
    list_stamp: str | None = None
    digest: str | None = None
    row: Mapping[str, Any] | None = None


def _shape_index_revision_row(
    spec: IndexSpec,
    list_record: Mapping[str, Any],
    *,
    list_digest: str,
    detail_record: Mapping[str, Any] | None = None,
) -> Row:
    """Shape a revision-tracked index row with effective timestamp and canonical Merkle digest."""
    list_ts = list_record["updateDate"]
    validate_revision_instant(list_ts, field="list_update_date", table=spec.table)
    detail_ts: str | None = None
    if detail_record is not None and "updateDate" in detail_record:
        raw_detail_ts = detail_record["updateDate"]
        validate_revision_instant(raw_detail_ts, field="detail_update_date", table=spec.table)
        detail_ts = str(raw_detail_ts)
    row = spec.shape(list_record, detail_record)
    row["update_date"] = effective_update_date(list_ts, detail_ts, table=spec.table)
    row["list_update_date"] = str(list_ts)
    row["detail_update_date"] = detail_ts
    row["source_revision_sha256"] = revision_sha256(
        spec.table,
        list_sha256=list_digest,
        detail_record=detail_record,
    )
    return row


def _held_revision_rows(
    prior: Path | None, spec: IndexSpec
) -> tuple[dict[tuple, _Held], dict[tuple[tuple[str, ...], datetime], dict[str, Any]]]:
    """Validate revision-tracked prior and derive explicit current state and held list timestamps."""
    if prior is None:
        return {}, {}
    import pyarrow.parquet as pq

    table = pq.read_table(prior)
    require_revision_schema(spec.table, table.schema.names)
    prior_rows = table.to_pylist()
    current_by_key = select_current_rows(prior_rows, spec.table, require_full_schema=True)
    held: dict[tuple, _Held] = {
        key: _Held(
            stamp=row["update_date"],
            read=(row["detail_read"] == "true"),
            stale=False,
            list_stamp=row.get("list_update_date"),
            digest=row.get("source_revision_sha256"),
            row=row,
        )
        for key, row in current_by_key.items()
    }
    by_list_dt: dict[tuple[tuple[str, ...], datetime], dict[str, Any]] = {}
    for row in prior_rows:
        key = logical_key_for_row(spec.table, row)
        list_ts = row.get("list_update_date") or row["update_date"]
        list_dt = validate_revision_instant(list_ts, field="list_update_date", table=spec.table)
        prev = by_list_dt.get((key, list_dt))
        if prev is None or (prev.get("detail_read") != "true" and row.get("detail_read") == "true"):
            by_list_dt[(key, list_dt)] = row
    logger.info(
        "{}: {:,} revisions published ({:,} current identities, {:,} current with detail read)",
        spec.table,
        len(prior_rows),
        len(held),
        sum(1 for state in held.values() if state.read),
    )
    return held, by_list_dt


def _held_rows(prior: Path | None, spec: IndexSpec, identity: tuple[str, ...], version: str) -> dict[tuple, _Held]:
    if prior is None or spec.detail_marker is None:
        return {}
    if spec.table in DATED_CONGRESS_TABLES:
        held, _ = _held_revision_rows(prior, spec)
        return held
    import duckdb

    published = {str(row[0]) for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{prior}')").fetchall()}
    read = _read_sql(published, spec.detail_marker)
    if read == "FALSE":
        # A prior stating neither (a renamed contract column, or a table published
        # before both) cannot say a detail was read, so none was: every row is
        # re-read rather than the run refusing on the column.
        logger.warning("{}: prior table lacks {!r} and {!r}; every row reads as unread", spec.table, DETAIL_READ,
                       spec.detail_marker)
    columns = ", ".join((*identity, version, read, _stale_sql(published, spec)))
    rows = duckdb.sql(f"SELECT {columns} FROM read_parquet('{prior}')").fetchall()
    n = len(identity)
    held = {tuple(row[:n]): _Held(row[n], bool(row[n + 1]), bool(row[n + 1] and row[n + 2])) for row in rows}
    logger.info(
        "{}: {:,} rows published, {:,} with a detail read, {:,} of them read under an older detail shape",
        spec.table,
        len(held),
        sum(1 for state in held.values() if state.read),
        sum(1 for state in held.values() if state.stale),
    )
    return held


def _unevidenced(held: Mapping[tuple, _Held], spec: IndexSpec, evidence: CaptureEvidence | None) -> set[tuple]:
    """Held rows whose detail no retained response backs as the running detail shape reads it, to be read once more.

    A prior whose evidence journal states the table's remainder hands it on;
    any other prior backs none of its held details: one that names no source
    evidence, or one retained before the remainder was journaled. So
    the set starts as every held detail and only shrinks as runs read it. A
    prior journaled under a detail shape other than ``spec.shape_version``
    (or none) no longer backs the rows that shape reads differently
    (``_Held.stale``), so they join its remainder. An index adding detail fields
    opts into invalidating every read row on a shape change; retained response
    replay may repair it before the bounded request queue. Each run journals its
    shape beside the remainder, so they join once. A run without evidence has
    nothing to back and re-reads nothing.
    """
    if evidence is None:
        return set()
    read = {key for key, state in held.items() if state.read}
    selection = evidence.inherited_event("congress-index-selection", table=spec.table)
    if selection is None or selection.get("unevidenced") is None:
        return read
    remainder = read & {tuple(key) for key in selection["unevidenced"]}
    if selection.get("shape_version") != spec.shape_version:
        remainder |= read if spec.reread_on_shape_change else {key for key in read if held[key].stale}
    return remainder


def _read_flags(table: Any, marker: str) -> list[bool]:
    """Whether each row of an in-memory table had its detail read, by :func:`_read_sql`, in row order."""
    import duckdb

    merged = table  # noqa: F841 — read by name below (``table`` is a reserved word in DuckDB)
    return [bool(read) for (read,) in duckdb.sql(f"SELECT {_read_sql(set(table.column_names), marker)} FROM merged")
            .fetchall()]


def _rederive_held(output: Path, spec: IndexSpec) -> None:
    """Rewrite the merged ``output`` with what each row's stored columns give it without a re-read. O(rows).

    Every row of a detail-backed table states ``detail_read`` as :func:`_read_sql` reads it, so a held row published
    before the column states it from its old list marker; ``spec.rederive`` then derives the table's own columns again.
    """
    if spec.detail_marker is None and spec.rederive is None:
        return
    import pyarrow.parquet as pq

    table = pq.read_table(output)
    if spec.table in DATED_CONGRESS_TABLES:
        read = [value == "true" for value in table[DETAIL_READ].to_pylist()]
        if spec.rederive is None:
            return
        table = spec.rederive(table, read)
        write_in_place(table, output)
        return
    read = [False] * table.num_rows
    if spec.detail_marker is not None:
        read = _read_flags(table, spec.detail_marker)
        table = set_column(table, DETAIL_READ, [flag(was_read) for was_read in read])
    if spec.rederive is not None:
        table = spec.rederive(table, read)
    write_in_place(table, output)


def _windows(
    held: Mapping[tuple, _Held],
    congresses: Sequence[int],
    today: date | None = None,
    unevidenced: Set[tuple] = frozenset(),
    *,
    table: str | None = None,
) -> dict[int, str]:
    """``fromDateTime`` per earlier Congress with held rows: the day before its newest stamp.

    The current Congress is walked whole. An earlier one is listed
    from the day before its newest held stamp, or before its oldest row whose
    detail is unread or unevidenced, so a row deferred by the detail cap is
    listed again until it is read (except ``nominations``, whose unread held
    rows already carry their detail query columns and list digest in the prior
    table and are queued directly from ``prior`` without re-walking the
    Congress list; unevidenced read nominations still widen the window so
    ``_walk`` provides their genuine list record and digest). A Congress with
    nothing held is walked whole once. The key's first part is its Congress.
    """
    current = current_congress(today)
    if table in DATED_CONGRESS_TABLES:
        earliest_dt: dict[int, datetime] = {}
        newest_dt: dict[int, datetime] = {}
        for key, state in held.items():
            if not state.stamp or not str(key[0]).isdecimal() or int(key[0]) >= current:
                continue
            congress = int(key[0])
            list_instant = validate_revision_instant(
                state.list_stamp or state.stamp, field="list_update_date", table=table
            )
            prev_newest = newest_dt.get(congress)
            if prev_newest is None or list_instant > prev_newest:
                newest_dt[congress] = list_instant
            if (not state.read and table != "nominations") or key in unevidenced:
                instant = validate_revision_instant(state.stamp, table=table)
                window_instant = min(instant, list_instant)
                prev_earliest = earliest_dt.get(congress)
                if prev_earliest is None or window_instant < prev_earliest:
                    earliest_dt[congress] = window_instant
        windows: dict[int, str] = {}
        for congress in congresses:
            if congress in newest_dt:
                chosen = earliest_dt.get(congress, newest_dt[congress])
                opens, _ = utc_day_window(chosen.astimezone(timezone.utc).date() - timedelta(days=1), None)
                if opens:
                    windows[congress] = opens
        return windows

    earliest: dict[int, str] = {}
    newest: dict[int, str] = {}
    for key, state in held.items():
        if not state.stamp or not str(key[0]).isdecimal() or int(key[0]) >= current:
            continue
        congress = int(key[0])
        newest[congress] = max(newest.get(congress, state.stamp), state.stamp)
        if (not state.read and table != "nominations") or key in unevidenced:
            earliest[congress] = min(earliest.get(congress, state.stamp), state.stamp)
    windows = {}
    for congress in congresses:
        if congress in newest:
            stamp = earliest.get(congress, newest[congress])
            opens, _ = utc_day_window(date.fromisoformat(stamp[:10]) - timedelta(days=1), None)
            if opens:
                windows[congress] = opens
    return windows


def _unread_prior_nominations(
    prior: Path | None,
    held: Mapping[tuple, _Held],
    unevidenced: Set[tuple],
    congresses: Sequence[int],
    seen_keys: Set[tuple[str, ...]],
) -> list[_Listed]:
    """Synthesize ``_Listed`` entries for unread (``detail_read == "false"``) current ``nominations`` rows not in ``seen_keys``."""
    del unevidenced  # Read rows lacking evidence must come from _walk so list_digest is list-only, not combined.
    if prior is None or not held:
        return []
    scoped = {str(int(c)) for c in congresses}
    entries: list[_Listed] = []
    for key, state in held.items():
        if key in seen_keys or state.read:
            continue
        row = state.row
        if row is None:
            continue
        congress = str(row.get("congress") or "")
        citation = str(row.get("citation") or "")
        if congress not in scoped or not citation:
            continue
        kind_raw = row.get("nomination_type_json")
        kind = None if kind_raw is None else json.loads(kind_raw)
        latest_date = row.get("latest_action_date")
        latest_text = row.get("latest_action_text")
        list_ts = row.get("list_update_date") or row.get("update_date")
        list_dt = validate_revision_instant(list_ts, field="list_update_date", table="nominations")
        record = {
            "citation": citation,
            "congress": int(congress) if congress.isdecimal() else congress,
            "number": int(str(row["number"])) if str(row.get("number") or "").isdecimal() else row.get("number"),
            "partNumber": row.get("part_number"),
            "description": row.get("description"),
            "organization": row.get("organization"),
            "receivedDate": row.get("received_date"),
            "nominationType": kind,
            "latestAction": (
                {"actionDate": latest_date, "text": latest_text}
                if latest_date is not None or latest_text is not None
                else None
            ),
            "updateDate": list_ts,
            "url": row.get("url"),
        }
        list_digest = str(row["source_revision_sha256"])
        shaped = _shape_index_revision_row(
            INDEX_SPECS["nominations"],
            record,
            list_digest=list_digest,
            detail_record=None,
        )
        entries.append(
            _Listed(
                key,
                record,
                shaped,
                list_digest=list_digest,
                list_ts=None if list_ts is None else str(list_ts),
                list_dt=list_dt,
                from_list=False,
            )
        )
    return entries


@dataclass(slots=True)
class _Listed:
    """One listed record, shaped list-only, and its key."""

    key: tuple[str, ...]
    record: Mapping[str, Any]
    row: Row
    list_digest: str | None = None
    list_ts: str | None = None
    list_dt: datetime | None = None
    from_list: bool = True


def _walk(
    reader: PooledListingSource,
    spec: IndexSpec,
    congresses: Sequence[int],
    identity: tuple[str, ...],
    windows: Mapping[int, str],
) -> list[_Listed]:
    """Settle each scoped list by identity before reading details or writing output.

    Equal row counts can conceal repeated and missing identities at page
    boundaries. The source reader varies page sizes over bounded whole walks
    and refuses a pool that cannot reach the declared total.
    """

    def entry(record: Mapping[str, Any]) -> _Listed:
        row = spec.shape(record, None)
        parts = [row[column] for column in identity]
        if any(part is None for part in parts):
            raise PagedJsonSourceError(f"{spec.table}: list record names no keyable row")
        return _Listed(tuple(str(part) for part in parts), record, row)

    if spec.table in DATED_CONGRESS_TABLES:
        captured: dict[tuple[str, ...], dict[datetime, dict[str, dict[str, Any]]]] = {}

        def _capture_version(record: Mapping[str, Any]) -> datetime:
            raw_stamp = record["updateDate"]
            instant = validate_revision_instant(raw_stamp, field="list_update_date", table=spec.table)
            item = entry(record)
            digest = list_record_sha256(spec.table, record)
            by_digest = captured.setdefault(item.key, {}).setdefault(instant, {})
            by_digest.setdefault(digest, dict(record))
            return instant

        for label, url in spec.units(congresses, windows):
            pooled = reader.pooled(
                spec.list_route,
                url,
                key=lambda record: json.dumps(entry(record).key),
                version=_capture_version,
                max_pages=MAX_PAGES,
            )
            logger.info(
                "{}: {} — {:,} distinct records, {:,} declared, in {} walk(s)",
                spec.table,
                label,
                len(pooled.records),
                pooled.declared,
                pooled.passes,
            )

        listed_revisions: list[_Listed] = []
        for key in sorted(captured):
            for list_dt, by_digest in sorted(captured[key].items()):
                if len(by_digest) > 1:
                    first = next(iter(by_digest.values()))
                    raise ValueError(
                        f"{spec.table}: conflicting same-date list revisions for {key} at {first['updateDate']}"
                    )
                list_digest, record = next(iter(by_digest.items()))
                row = _shape_index_revision_row(spec, record, list_digest=list_digest, detail_record=None)
                listed_revisions.append(
                    _Listed(
                        key,
                        record,
                        row,
                        list_digest=list_digest,
                        list_ts=str(record["updateDate"]),
                        list_dt=list_dt,
                        from_list=True,
                    )
                )
        return listed_revisions

    listed: dict[tuple[str, ...], _Listed] = {}
    for label, url in spec.units(congresses, windows):
        pooled = reader.pooled(
            spec.list_route,
            url,
            # JSON preserves the complete tuple, including a treaty's valid
            # empty suffix; it is not a missing identity component.
            key=lambda record: json.dumps(entry(record).key),
            version=itemgetter("updateDate"),
            max_pages=MAX_PAGES,
        )
        for record in pooled.records:
            current = entry(record)
            listed[current.key] = current
        logger.info(
            "{}: {} — {:,} distinct records, {:,} declared, in {} walk(s)",
            spec.table,
            label,
            len(pooled.records),
            pooled.declared,
            pooled.passes,
        )
    return list(listed.values())


def _detail(
    reader: ListingSource, spec: IndexSpec, entry: _Listed, query: Mapping[str, Any], identity: tuple[str, ...],
    *, record_read=None,
) -> Mapping[str, Any]:
    """The one detail record for ``entry``, proven to name the same identity the list row did.

    Raises one of :data:`_REFUSALS` for anything short of that, and lets a
    credential refusal through untouched.
    """
    assert spec.detail_route is not None
    url = list_route_url(spec.detail_route, limit=1, **query)
    page = next(iter(reader.records(spec.detail_route, url, max_pages=1)))
    if len(page.records) != 1:
        raise PagedJsonSourceError(f"{spec.detail_route.name} answered {len(page.records)} records, not one")
    detail = page.records[0]
    # Shaped here on its own, and again by the caller with the list row: this
    # pass reads the identity the *detail* states, through the same shaper
    # that keyed the list row, so the comparison is key-spelling to
    # key-spelling; the caller's pass is the row that is published. The cost
    # is one dict build per detail request, nothing against the request.
    stated = spec.shape(detail, detail)
    if tuple(str(stated[column]) for column in identity) != entry.key:
        raise PagedJsonSourceError(f"{spec.detail_route.name} identity differs from the requested record")
    if spec.related_routes:
        detail = dict(detail)
        for route_name, field in spec.related_routes:
            route = LIST_ROUTES[route_name]
            related_url = list_route_url(route, **query)
            read_field = {"committee_records": "committees_json", "hearing_records": "hearings_json"}.get(field, field)
            try:
                detail[field] = [record for related_page in reader.records(route, related_url)
                                 for record in related_page.records]
            except _REFUSALS as error:
                if record_read is not None:
                    record_read(entry, "failed", error, source_url=related_url, read_field=read_field)
                raise
            if record_read is not None:
                record_read(entry, "read", source_url=related_url, read_field=read_field,
                            field_states={read_field: "stated" if detail[field] else "stated-empty"})
    return detail


def build_index_table(
    output_dir: Path,
    spec: IndexSpec,
    *,
    reader: PooledListingSource | None = None,
    congresses: Sequence[int] | None = None,
    max_details: int = MAX_DETAILS_PER_RUN,
    download_prior: Callable[[str, Path], bool] = r2.download,
    evidence: CaptureEvidence | None = None,
    selected_input=None,
    record_reader=None,
    record_acquirer=None,
    max_record_packages: int = 8,
    max_record_granules: int = 24,
    max_record_bytes: int = 16 * 2 ** 20,
) -> Path:
    """Walk ``spec``'s list units, read the details the published table lacks, and merge."""
    is_revision = spec.table in DATED_CONGRESS_TABLES
    contract = TABLE_CONTRACTS[spec.table]
    identity = LOGICAL_IDENTITIES[spec.table] if is_revision else contract.identity
    version = "update_date" if is_revision else contract.version_column
    assert version is not None, f"{spec.table} has no version column to resume on"

    if is_revision:
        local_prior = prior_scratch_path(output_dir, spec.table)
        if local_prior.exists():
            import pyarrow.parquet as pq

            require_revision_schema(spec.table, pq.read_schema(local_prior).names)

    if reader is None:
        api_key = _resolve_api_key()
        if not api_key:
            raise RuntimeError(f"{spec.table} needs an api.data.gov key (set one of {', '.join(API_KEY_ENV_VARS)})")
        reader = listing_reader(api_key, evidence=evidence)
    if congresses is None:
        congresses = congresses_from_env(trailing=spec.trailing_congresses)
    congresses = tuple(congresses)

    prior = published_table(output_dir, spec.table, download_prior)
    if is_revision:
        held, held_by_list_dt = _held_revision_rows(prior, spec)
    else:
        held, held_by_list_dt = _held_rows(prior, spec, identity, version), {}
    unevidenced = _unevidenced(held, spec, evidence)
    replay_ambiguous: set[tuple] = set()
    if spec.table == "committee_meetings" and prior is not None and evidence is not None:
        from spicy_regs.transforms.meeting_reference_replay import replay_meeting_references

        resolved, replay_ambiguous = replay_meeting_references(
            prior, unevidenced, evidence, base_url=os.getenv("R2_PUBLIC_URL", ""))
        unevidenced -= resolved
    windows = _windows(held, congresses, unevidenced=unevidenced, table=spec.table)
    listed = _walk(reader, spec, congresses, identity, windows)
    if spec.table == "nominations" and prior is not None:
        listed.extend(_unread_prior_nominations(prior, held, unevidenced, congresses, {entry.key for entry in listed}))

    max_listed_dt_by_key: dict[tuple[str, ...], datetime] = {}
    if is_revision:
        for entry in listed:
            if entry.from_list and entry.list_dt is not None:
                prev_dt = max_listed_dt_by_key.get(entry.key)
                if prev_dt is None or entry.list_dt > prev_dt:
                    max_listed_dt_by_key[entry.key] = entry.list_dt

    rows: list[Row] = []
    # Each wanted detail, and whether it is only a re-read for evidence of a row already held.
    queue: list[tuple[_Listed, Mapping[str, Any], bool]] = []
    outcomes: Counter[str] = Counter()

    def detail_result(entry: _Listed, outcome: str, error: Exception | None = None,
                      *, source_url=None, read_field="detail", field_states=None) -> None:
        """Keep each attempt's complete identity in the existing acquisition receipts."""
        if evidence is not None:
            evidence.event("congress-detail-result", table=spec.table,
                           **{column: entry.row[column] for column in identity}, read_outcome=outcome,
                           source_identity={column: entry.row.get(column) for column in
                                            (*identity, "number", "part_number") if column in entry.row},
                           source_url=source_url, read_field=read_field,
                           field_states=field_states, shape_version=spec.shape_version,
                           error_type=type(error).__name__ if error else None)

    def _entry_held_rev(entry: _Listed) -> dict[str, Any] | None:
        if not is_revision or entry.list_dt is None or not entry.from_list:
            return None
        return held_by_list_dt.get((entry.key, entry.list_dt))

    def refuse(entry: _Listed, state: _Held | None, error: Exception, *, source_url=None) -> None:
        """One row's refusal: counted, logged scrubbed, and a new record still indexed list-only."""
        outcomes["refused"] += 1
        if evidence is not None:
            evidence.refusal(error, stage=f"{spec.table}-detail")
        detail_result(entry, "failed", error, source_url=source_url)
        logger.warning("{}: {} refused: {}", spec.table, "-".join(entry.key), scrub_credential(str(error), ""))
        if is_revision:
            if entry.from_list and _entry_held_rev(entry) is None:
                rows.append(entry.row)
        elif state is None:
            rows.append(entry.row)

    for entry in listed:
        if spec.detail_route is None:
            rows.append(entry.row)
            continue
        state = held.get(entry.key)
        held_rev = _entry_held_rev(entry)
        if held_rev is not None and not compatible_list_observation(spec.table, held_rev, entry.row):
            raise ValueError(
                f"{spec.table}: conflicting same-date list revision for {entry.key} at {entry.list_ts}"
            )
        if is_revision and entry.from_list and entry.list_dt is not None:
            prior_current_dt = (
                validate_revision_instant(state.stamp, table=spec.table)
                if state is not None and state.stamp is not None
                else None
            )
            max_listed_dt = max_listed_dt_by_key.get(entry.key)
            if (max_listed_dt is not None and entry.list_dt < max_listed_dt) or (
                prior_current_dt is not None and entry.list_dt < prior_current_dt
            ):
                # Older list revisions stay list-only and never apply current /detail or /committees|/hearings.
                if held_rev is None:
                    rows.append(entry.row)
                continue

        stamp = entry.row[version]
        if is_revision:
            reread = (held_rev.get("detail_read") == "true") if held_rev is not None else (
                bool(state is not None and state.read and not entry.from_list)
            )
        else:
            reread = state is not None and state.read and state.stamp == stamp
        if reread and entry.key in replay_ambiguous:
            outcomes["ambiguous_replay"] += 1
            continue
        if reread and entry.key not in unevidenced:
            outcomes["held"] += 1
            continue
        assert spec.detail_query is not None
        try:
            # Built once here, under the same refusal rule as the request it
            # addresses: a publisher value the builder cannot spell (a
            # non-numeric number, say) is this row's refusal, not the run's.
            query = spec.detail_query(entry.row)
        except (ValueError, TypeError) as error:
            refuse(entry, state, error)
            continue
        if query is None:
            # No route addresses this detail; the list row is the whole fact.
            outcomes["list_only"] += 1
            unevidenced.discard(entry.key)
            if is_revision:
                if held_rev is None:
                    rows.append(entry.row)
            elif state is None or state.stamp != stamp:
                rows.append(entry.row)
            continue
        queue.append((entry, query, reread))

    # New, changed and unread records before re-reads for evidence, each tier
    # newest first, so a bounded run advances from the present; the identity
    # breaks ties so a re-run over the same listing asks in the same order.
    if is_revision:
        queue.sort(
            key=lambda item: (not item[2], item[0].list_dt or datetime.min.replace(tzinfo=timezone.utc), item[0].key),
            reverse=True,
        )
    else:
        queue.sort(key=lambda item: (not item[2], item[0].row[version] or "", item[0].key), reverse=True)
    if len(queue) > max_details:
        logger.warning("{}: {:,} details wanted, taking the newest {:,}", spec.table, len(queue), max_details)
    for position, (entry, query, reread) in enumerate(queue):
        state = held.get(entry.key)
        if position >= max_details:
            # Not reached this run: a new record is indexed list-only so the
            # next run finds it by its NULL marker; a held one keeps its row,
            # and an unevidenced one stays in the journaled remainder.
            if is_revision:
                if entry.from_list and _entry_held_rev(entry) is None:
                    rows.append(entry.row)
                    outcomes["deferred"] += 1
                else:
                    outcomes["unevidenced" if reread else "stale"] += 1
            elif state is None:
                rows.append(entry.row)
                outcomes["deferred"] += 1
            else:
                outcomes["unevidenced" if reread else "stale"] += 1
            continue
        detail_route = spec.detail_route
        if detail_route is None:
            raise ValueError(f"{spec.table}: queued detail has no source route")
        try:
            detail = _detail(reader, spec, entry, query, identity, record_read=detail_result)
        except CredentialRefusedError:
            raise
        except _REFUSALS as error:
            refuse(entry, state, error, source_url=list_route_url(detail_route, limit=1, **query))
            continue
        if is_revision:
            rows.append(
                _shape_index_revision_row(
                    spec,
                    entry.record,
                    list_digest=entry.list_digest or list_record_sha256(spec.table, entry.record),
                    detail_record=detail,
                )
            )
        else:
            rows.append(spec.shape(entry.record, detail))
        shaped = rows[-1]
        active_columns = INPUT_COLUMNS[spec.table] if is_revision else contract.columns
        states = {name: "source-not-stated" if shaped.get(name) is None else
                  "stated-empty" if shaped[name] == "[]" else "stated"
                  for name in active_columns if name.endswith("_json")}
        detail_result(entry, "read", source_url=list_route_url(detail_route, limit=1, **query),
                      field_states=states)
        outcomes["reread" if reread else "read"] += 1
        unevidenced.discard(entry.key)

    logger.info("{}: {:,} listed; {}", spec.table, len(listed), dict(outcomes) or "every row complete from the list")
    if evidence is not None:
        # ``unevidenced`` is the remainder the next run inherits (``_unevidenced``),
        # including a held row the publisher no longer lists, which no run can re-read.
        evidence.event("congress-index-selection", table=spec.table, congresses=list(congresses),
                       windows={str(congress): start for congress, start in windows.items()},
                       max_details=max_details, listed=len(listed), outcomes=dict(outcomes),
                       unevidenced=sorted(list(key) for key in unevidenced), shape_version=spec.shape_version)
    if is_revision:
        output = merge_table(
            output_dir,
            name=spec.table,
            columns=INPUT_COLUMNS[spec.table],
            identity=IDENTITIES[spec.table],
            version_column="update_date",
            rows=rows,
            remote_key=f"{spec.table}.parquet",
            download_prior=download_prior,
            prior_present=prior is not None,
        )
    else:
        output = merge_contract_table(
            output_dir, spec.table, rows, download_prior=download_prior, prior_present=prior is not None
        )
    _rederive_held(output, spec)
    if spec.table == "house_communications":
        from spicy_regs.transforms.house_record_enrichment import enrich_house_record

        enrich_house_record(output, download_prior=download_prior, selected_input=selected_input,
                            evidence=evidence, reader=record_reader, acquirer=record_acquirer,
                            max_packages=max_record_packages, max_granules=max_record_granules,
                            max_bytes=max_record_bytes)
    return output


def build_house_communications(output_dir: Path, *, selected_input=None, **kwargs: Any) -> Path:
    return build_index_table(output_dir, INDEX_SPECS["house_communications"], selected_input=selected_input, **kwargs)


def build_committee_meetings(output_dir: Path, **kwargs: Any) -> Path:
    return build_index_table(output_dir, INDEX_SPECS["committee_meetings"], **kwargs)


def build_record_issues(output_dir: Path, **kwargs: Any) -> Path:
    return build_index_table(output_dir, INDEX_SPECS["record_issues"], **kwargs)


def build_treaties(output_dir: Path, **kwargs: Any) -> Path:
    return build_index_table(output_dir, INDEX_SPECS["treaties"], **kwargs)


def build_nominations(output_dir: Path, **kwargs: Any) -> Path:
    return build_index_table(output_dir, INDEX_SPECS["nominations"], **kwargs)
