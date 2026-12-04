"""Hermetic tests for the laws transform: the enumeration, the PLAW leg, the two OLRC legs, and what a run re-asks.

No network. The list reader, the USLM acquirer and the OLRC acquirer are
stubbed over the wheel's own fixtures (``tests/fixtures/congress_laws/``),
parsed through the wheel's own readers, so what is proved here is this
repository's seam — which laws are asked about, in what order, and what is
published when a leg is not established — and never a shaper rule.
"""

from __future__ import annotations

import hashlib
import io
import json
import shutil
import zipfile
from collections import Counter
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pyarrow.parquet as pq
import pytest
from loguru import logger
from spicy_docs.sources.govinfo.uslm import (
    PublicLawSelection,
    UslmSourceError,
    public_law_xml_locator,
    validate_public_law_xml,
)
from spicy_docs.sources.govinfo.uslm_acquisition import UslmSourceUnavailableError
from spicy_docs.sources.uscode import UsCodeSourceError, parse_table3_lookup, parse_table3_page, read_table3_bulk_archive
from spicy_docs.sources.uscode.acquisition import UsCodeSourceUnavailableError
from spicy_docs.sources.uscode.classification import (
    CLASSIFICATION_INDEX_URL,
    parse_classification_index,
    parse_classification_table,
)
from spicy_docs.transport.captured import CapturedBodyResponse, attach_capture
from spicy_docs.transport.credentials import CredentialRefusedError

from spicy_docs.schemas.law_tables import USLM_READER_VERSION, shape_table3_record
from spicy_regs.transforms.read_checkpoints import read_checkpoints

from spicy_regs.transforms.build_laws import (
    ACCESS_REFUSED,
    OLRC_BUDGET,
    TABLE3_MAX_RETIRED_PER_RELEASE,
    _bulk_rows,
    _table3_rows,
    build_laws,
    olrc_acquirer,
    table3_rule,
)
from spicy_regs.transforms.congress_walk import PerRunCap
from tests.test_incremental_rollups import no_download, seed

FIXTURES = Path(__file__).parent / "fixtures" / "congress_laws"
LIST_PAGE = json.loads((FIXTURES / "congress-law-list.json").read_text())
LAW_119_1 = json.loads((FIXTURES / "congress-law-119-1.json").read_text())
USLM_BYTES = (FIXTURES / "plaw-119publ1.xml").read_bytes()
INDEX_BYTES = (FIXTURES / "classification-tables-index.shtml").read_bytes()
TABLE_BYTES = (FIXTURES / "classification-tbl119pl_2nd-head.htm").read_bytes()
#: Whole ``<act>`` fragments of ``fulldump@119-73.xml``, verbatim and in the file's order: 118-2, 119-30 and 119-53
#: (the two acts the page walk never reached), 119-37 in twelve fragments, 87-845 across volumes 76 and 76A, and the
#: chapter act 1789-08-07:9.
BULK_EXCERPT = (FIXTURES / "table3-bulk-119-73-excerpt.xml").read_bytes()
OBSERVED_AT = "2026-09-19T00:00:00Z"
#: The three listed rows plus the one law the USLM fixture states, as one page.
LISTED_119 = [*LIST_PAGE["bills"], LAW_119_1]
#: The public-law-order session tables the index fixture links, in its order: 119-2, then 119-1.
PUBLIC_LAW_TABLES = [link.url for link in parse_classification_index(INDEX_BYTES).tables if link.order == "public-law"]
#: What OLRC's keyless routes raise on a 401/403 (the transport's own wording).
ACCESS_REFUSAL = "Body source answered HTTP 403; stopping acquisition"


def _Capture(body: bytes, observed_at: str = OBSERVED_AT) -> CapturedBodyResponse:
    """An owner capture of ``body``, as the acquirers return one (evidence refuses anything else)."""
    return CapturedBodyResponse("https://stub.invalid/", "https://stub.invalid/", 200, None, observed_at, body)


class _Page:
    def __init__(self, records, declared):
        self.records = tuple(records)
        self.declared_count = declared


class StubListingReader:
    """Serves one page per Congress it holds; nothing for the rest."""

    def __init__(self, by_congress):
        self.by_congress = by_congress
        self.urls: list[str] = []

    def records(self, route, url, *, max_pages=100):
        self.urls.append(url)
        congress = int(url.split("/law/")[1].split("?")[0])
        listed = self.by_congress.get(congress)
        return iter((_Page(listed, LIST_PAGE["pagination"]["count"]),)) if listed else iter(())


def _not_found(url: str, observed_at: str = OBSERVED_AT) -> CapturedBodyResponse:
    return CapturedBodyResponse(url, url, 404, "text/html", observed_at, b"")


class StubUslm:
    """Holds PLAW-119publ1 only; other numbers are unavailable, refused or absent as configured."""

    def __init__(self, *, unavailable=(), refused=(), error=None, observed_at=OBSERVED_AT):
        self.unavailable = set(unavailable)
        self.refused = set(refused)
        self.error = error
        self.observed_at = observed_at
        self.selections: list[PublicLawSelection] = []

    def acquire_public_law(self, selection, *, max_bytes=None):
        self.selections.append(selection)
        if self.error is not None:
            raise self.error
        if selection.number in self.unavailable:
            raise UslmSourceUnavailableError(_not_found(public_law_xml_locator(selection), self.observed_at))
        if selection.number in self.refused:
            raise UslmSourceError("stub: the body was not the expected shape")
        if selection == PublicLawSelection(119, "public", 1):
            meta = validate_public_law_xml(USLM_BYTES, selection=selection, final_url=public_law_xml_locator(selection))
            url = public_law_xml_locator(selection)
            return SimpleNamespace(metadata=meta, capture=replace(_Capture(USLM_BYTES), requested_url=url, resolved_url=url))
        raise AssertionError(f"the stub holds no PLAW for {selection}")


def _bulk_zip(member: bytes = BULK_EXCERPT, release_point: str = "119-73", name: str | None = None) -> bytes:
    """The bulk zip OLRC serves: one ``fulldump@<release point>.xml`` member (or ``name``), with a fixed timestamp."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(zipfile.ZipInfo(name or f"fulldump@{release_point}.xml", date_time=(2026, 1, 23, 0, 0, 0)),
                         member)
    return buffer.getvalue()


class StubOlrc:
    """Serves the classification fixtures and one Table III bulk zip, read through the wheel's own bulk reader.

    ``bulk`` is the zip's member, or an exception every bulk read raises; ``member_name`` renames the member.
    ``table_errors`` maps a ``(congress, session)`` to what its table read raises; only 119-2 has a fixture, so
    any other session table is a transport failure, which journals nothing, unless mapped.
    """

    def __init__(self, *, bulk: bytes | Exception = BULK_EXCERPT, release_point="119-73", observed_at=OBSERVED_AT,
                 index_error=None, table_errors=None, member_name=None):
        self.bulk = bulk
        self.release_point = release_point
        self.member_name = member_name
        self.observed_at = observed_at
        self.index_error = index_error
        self.table_errors = table_errors or {}
        self.tables: list[tuple[int, int, str]] = []
        self.bulk_reads = 0

    def acquire_classification_index(self, *, max_bytes=None):
        if self.index_error is not None:
            raise self.index_error
        return SimpleNamespace(result=parse_classification_index(INDEX_BYTES), capture=_Capture(INDEX_BYTES))

    def acquire_classification_table(self, congress, session, *, order="public-law", max_bytes=None, max_rows=65536):
        self.tables.append((congress, session, order))
        if (congress, session) in self.table_errors:
            raise self.table_errors[congress, session]
        if (congress, session) != (119, 2):
            raise ConnectionError("stub: not captured")
        table = parse_classification_table(TABLE_BYTES, congress=congress, session=session, order=order)
        return SimpleNamespace(result=table, capture=_Capture(TABLE_BYTES))

    def acquire_table3_bulk(self, *, release_point=None, max_bytes=None):
        self.bulk_reads += 1
        if isinstance(self.bulk, Exception):
            raise self.bulk
        body = _bulk_zip(self.bulk, self.release_point, self.member_name)
        return SimpleNamespace(result=read_table3_bulk_archive(body), capture=_Capture(body, self.observed_at))


def _rows(path: Path) -> list[dict]:
    return pq.read_table(path).to_pylist()


def _by_law(path: Path) -> dict[str, dict]:
    return {row["law_id"]: row for row in _rows(path)}


@pytest.fixture
def scoped(monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")


def _build(tmp_path, *, reader=None, uslm=None, olrc=None, **kw):
    return build_laws(
        tmp_path,
        reader=reader or StubListingReader({119: LISTED_119}),
        uslm=uslm or StubUslm(unavailable={110, 109, 104}),
        olrc=olrc or StubOlrc(),
        download_prior=no_download,
        **kw,
    )


def test_a_cold_start_publishes_every_listed_law_with_its_uslm_outcome(tmp_path, scoped):
    uslm = StubUslm(unavailable={110, 109, 104})
    laws, _, _, _ = _build(tmp_path, uslm=uslm)

    # Newest first, every listed law asked about, none twice.
    assert [s.number for s in uslm.selections] == [110, 109, 104, 1]
    rows = _by_law(laws)
    assert set(rows) == {"119-public-110", "119-public-109", "119-public-104", "119-public-1"}
    captured = rows["119-public-1"]
    assert captured["uslm_outcome"] == "captured"
    assert captured["statutes_at_large_cite"] == "139 Stat. 3"
    assert captured["uslm_sha256"] == "sha256:" + hashlib.sha256(USLM_BYTES).hexdigest()
    assert captured["uslm_observed_at"] == OBSERVED_AT and captured["bill_id"] == "119-s-5"
    lagging = rows["119-public-110"]
    assert lagging["uslm_outcome"] == "unavailable"
    assert lagging["statutes_at_large_cite"] is None and lagging["uslm_sha256"] is None
    assert lagging["bill_id"] == "119-s-307" and lagging["package_id"] == "PLAW-119publ110"


def test_the_classification_leg_reads_the_public_law_order_the_index_links(tmp_path, scoped):
    olrc = StubOlrc()
    _, sections, _, _ = _build(tmp_path, olrc=olrc)

    # The index links both sessions of the 119th in both orders; only the
    # public-law order is asked for, and the 1st session's failure is that
    # table's gap, not the run's.
    assert olrc.tables == [(119, 2, "public-law"), (119, 1, "public-law")]
    rows = _rows(sections)
    assert len(rows) == 9
    assert {(r["congress"], r["session"], r["table_order"]) for r in rows} == {("119", "2", "public-law")}
    assert [r["seq"] for r in rows] == [str(i) for i in range(9)]
    assert rows[0]["law_id"] == "119-public-70" and rows[0]["observed_at"] == OBSERVED_AT


def test_a_session_page_replaces_its_prior_rows_and_leaves_other_sessions(tmp_path, scoped):
    seed(
        tmp_path,
        "law_code_sections",
        [{"congress": "119", "session": "2", "seq": str(i), "observed_at": "2026-09-01"} for i in range(20)]
        + [{"congress": "119", "session": "1", "seq": "0", "observed_at": "2026-09-01"}],
    )
    _, sections, _, _ = _build(tmp_path)
    rows = _rows(sections)
    assert sum(1 for r in rows if r["session"] == "2") == 9, "the twenty stale positions are gone"
    assert sum(1 for r in rows if r["session"] == "1") == 1, "the session not read this run keeps its rows"


def test_an_index_failure_reads_no_session_table_and_is_not_a_record(tmp_path, scoped):
    olrc = StubOlrc(index_error=ConnectionError("stub: timed out"))
    _, sections, _, _ = _build(tmp_path, olrc=olrc)
    assert olrc.tables == [] and _rows(sections) == []


def _log_of(build):
    """Run ``build`` and return its log lines."""
    log: list[str] = []
    sink = logger.add(log.append, format="{message}")
    try:
        build()
    finally:
        logger.remove(sink)
    return log


def _again(tmp_path):
    """Make this run's outputs the next run's published priors."""
    for name in ("laws", "table3_records"):
        shutil.copyfile(tmp_path / f"{name}.parquet", tmp_path / f"_{name}_prior.parquet")


def _laws(tmp_path, *keys):
    seed(tmp_path, "laws", [{"law_id": f"{c}-public-{n}", "congress": str(c), "law_type": "public", "number": str(n)}
                            for c, n in (key.split("-") for key in keys)])


def test_build_corrects_placeholder_approval_date_in_retained_law(tmp_path, scoped):
    from spicy_regs.source_evidence import CaptureEvidence

    source_sha = "sha256:" + "a" * 64
    seed(tmp_path, "laws", [
        {"law_id": "118-public-53", "congress": "118", "law_type": "public", "number": "53",
         "approved_date": "0001-01-01", "uslm_sha256": source_sha},
        {"law_id": "118-public-54", "congress": "118", "law_type": "public", "number": "54",
         "approved_date": "2024-05-08"},
    ])
    evidence = CaptureEvidence(tmp_path, "laws")

    laws, _, _, _ = _build(tmp_path, evidence=evidence)

    rows = _by_law(laws)
    assert rows["118-public-53"]["approved_date"] == "2024-05-07"
    assert rows["118-public-53"]["uslm_sha256"] == source_sha
    assert rows["118-public-54"]["approved_date"] == "2024-05-08"
    events = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    correction, = (event for event in events if event["event"] == "law-approval-date-corrected")
    assert correction["law_id"] == "118-public-53"
    assert correction["original_approved_date"] == "0001-01-01"
    assert correction["source_sha256"] == source_sha
    assert correction["evidence_url"].endswith("/html/PLAW-118publ53.htm")


def test_table_iii_is_one_bulk_read_for_every_congress_the_laws_table_holds(tmp_path, scoped):
    _laws(tmp_path, "118-2")
    olrc = StubOlrc()
    _, _, table3, _ = _build(tmp_path, olrc=olrc)

    assert olrc.bulk_reads == 1
    rows = _rows(table3)
    # The 119th is scoped and the 118th is held; the 87th is neither, and a chapter act is no public law.
    assert Counter(r["act_key"] for r in rows) == {"118-2": 1, "119-30": 1, "119-37": 110, "119-53": 1}
    act = sorted((r for r in rows if r["act_key"] == "119-37"), key=lambda r: int(r["seq"]))
    assert [r["seq"] for r in act] == [str(i) for i in range(110)], "positions, though the file's sequence skips"
    assert [r["seq"] for r in act if r["act_section"] is None] == ["3", "4", "5", "17"]
    assert (act[17]["usc_title"], act[17]["usc_section"], act[17]["status"]) == ("2", "60a nt", "Elim.")
    (lost,) = (r for r in rows if r["act_key"] == "119-30")
    assert {k: lost[k] for k in ("stated_key", "congress", "act_date", "statutes_at_large_volume", "release_point",
                                 "act_section", "record_volume", "record_page", "usc_title", "usc_section")} == {
        "stated_key": "119-30", "congress": "119", "act_date": "2025-07-24", "statutes_at_large_volume": "139",
        "release_point": "119-73", "act_section": None, "record_volume": "139", "record_page": "473",
        "usc_title": "16", "usc_section": "668dd nt"}
    assert lost["observed_at"] == OBSERVED_AT
    (checkpoint,) = [c for c in read_checkpoints(table3, "laws-table3") if c["congress"] == "119"]
    assert checkpoint["rule"] == table3_rule() and checkpoint["release_point"] == "119-73"
    assert set(checkpoint["acts"]) == {"119-30", "119-37", "119-53"}


def test_the_bulk_states_what_the_act_s_own_page_states():
    """Act 119-37 two ways: its page (with the four blank act sections) and its twelve bulk fragments."""
    page = parse_table3_page((FIXTURES / "table3-119_37.htm").read_bytes(), key="119-37")
    from_page = [shape_table3_record(record, page=page, seq=seq, observed_at=OBSERVED_AT)
                 for seq, record in enumerate(page.records)]
    from_bulk = _bulk_rows(_bulk_zip(), {119}, release_point="119-73", observed_at=OBSERVED_AT)[119]["119-37"]
    rendition = ("stated_key", "congress", "act_date", "statutes_at_large_volume")
    assert [{k: v for k, v in row.items() if k not in rendition} for row in from_bulk] == [
        {k: v for k, v in row.items() if k not in rendition} for row in from_page]
    # The act-level context is the same statement in each source's own spelling.
    assert {tuple(row[k] for k in rendition) for row in from_page} == {("119\u201337", "119th Cong.", "Nov. 12, 2025",
                                                                        "139 Stat.")}
    assert {tuple(row[k] for k in rendition) for row in from_bulk} == {("119-37", "119", "2025-11-12", "139")}


def test_a_fragment_s_own_volume_goes_with_its_records_and_seq_runs_through_the_act():
    rows = _bulk_rows(_bulk_zip(), {87}, release_point="119-73", observed_at=OBSERVED_AT)[87]["87-845"]
    assert [r["seq"] for r in rows] == [str(i) for i in range(15)], "the 76A fragment's sequence restarts at 0"
    assert [r["statutes_at_large_volume"] for r in rows] == ["76"] + ["76A"] * 14
    # A record carries its fragment's volume only where it states a page, as a page's Statutes link would.
    assert (rows[0]["record_page"], rows[0]["record_volume"]) == (None, None)
    assert {r["record_volume"] for r in rows[1:]} == {"76A"}


def test_an_unchanged_bulk_derives_nothing(tmp_path, scoped):
    _, _, first, _ = _build(tmp_path)
    published, checkpoints = _rows(first), read_checkpoints(first, "laws-table3")
    _again(tmp_path)
    olrc = StubOlrc(observed_at="2026-09-20T00:00:00Z")
    log = _log_of(lambda: _build(tmp_path, olrc=olrc))
    assert olrc.bulk_reads == 1, "the zip states no validator, so it is fetched; nothing else is"
    assert any("Laws: Table III bulk unchanged at release point 119-73" in line for line in log)
    table3 = tmp_path / "table3_records.parquet"
    assert _rows(table3) == published, "no row is published again, not even with a new observed_at"
    assert read_checkpoints(table3, "laws-table3") == checkpoints


def _fragment(member: bytes, act_id: bytes) -> tuple[int, int]:
    """Where one ``<act>`` fragment of the excerpt starts and ends, its trailing newline included."""
    start = member.index(b"<act id='" + act_id)
    return start, member.index(b"</act>", start) + len(b"</act>\n")


#: 119-53's one record moves from Elim. to Rep.
MOVED = (lambda start, end: BULK_EXCERPT[:start] + BULK_EXCERPT[start:end].replace(b">Elim.<", b">Rep.<")
         + BULK_EXCERPT[end:])(*_fragment(BULK_EXCERPT, b"4d1d41a4"))


def _without(member: bytes, *act_ids: bytes) -> bytes:
    for act_id in act_ids:
        start, end = _fragment(member, act_id)
        member = member[:start] + member[end:]
    return member


def _journal(evidence) -> list[dict]:
    return [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]


def _rerun(tmp_path, olrc):
    """Publish the first run, then run ``olrc`` over it with evidence; the second run's journal and rows."""
    from spicy_regs.source_evidence import CaptureEvidence

    _, _, first, _ = _build(tmp_path)
    before = (_rows(first), read_checkpoints(first, "laws-table3"))
    _again(tmp_path)
    evidence = CaptureEvidence(tmp_path, "laws")
    _, _, table3, _ = _build(tmp_path, olrc=olrc, evidence=evidence)
    return before, (_rows(table3), read_checkpoints(table3, "laws-table3")), _journal(evidence)


def test_a_corrected_bulk_publishes_only_the_acts_it_changed(tmp_path, scoped):
    later = "2026-09-20T00:00:00Z"
    _, (rows, _), journal = _rerun(tmp_path, StubOlrc(bulk=MOVED, observed_at=later))
    (moved,) = (r for r in rows if r["act_key"] == "119-53")
    assert (moved["status"], moved["observed_at"]) == ("Rep.", later)
    assert {r["observed_at"] for r in rows if r["act_key"] != "119-53"} == {OBSERVED_AT}, "unchanged rows stand"
    assert not any(e["event"] in ("rows-retired", "table3-bulk-refused") for e in journal)


@pytest.mark.parametrize(
    ("member", "release_point", "reason"),
    [
        (_without(MOVED, b"41c326fe"), "119-73", "acts-dropped-without-release-point-advance"),
        (_without(MOVED, b"41c326fe", b"4d1d41a4"), "119-80", "acts-dropped-past-bound"),
        (MOVED, "119-60", "release-point-regressed"),
    ],
    ids=["drop-at-the-same-release-point", "drop-more-than-the-bound", "release-point-regressed"],
)
def test_a_read_that_would_lose_acts_or_go_back_is_refused_whole(tmp_path, scoped, member, release_point, reason):
    """Table III only grows (0 drops in 182,775 act-transitions since 2020), so these read as a bad file, not news.

    The refused read publishes nothing at all, not even 119-53's corrected status, and keeps every checkpoint.
    """
    olrc = StubOlrc(bulk=member, release_point=release_point, observed_at="2026-09-20T00:00:00Z")
    before, after, journal = _rerun(tmp_path, olrc)
    assert after == before
    (refused,) = (e for e in journal if e["event"] == "table3-bulk-refused")
    assert (refused["reason"], refused["release_point"], refused["published_release_point"]) == (
        reason, release_point, "119-73")
    assert not any(e["event"] == "rows-retired" for e in journal)
    if "dropped" in refused:
        assert len(refused["dropped"]) > (TABLE3_MAX_RETIRED_PER_RELEASE if reason.endswith("bound") else 0)


def test_a_release_point_advance_retires_an_act_the_file_dropped_and_journals_it(tmp_path, scoped):
    olrc = StubOlrc(bulk=_without(MOVED, b"41c326fe"), release_point="119-80", observed_at="2026-09-20T00:00:00Z")
    (prior, _), (rows, checkpoints), journal = _rerun(tmp_path, olrc)
    assert "119-30" not in {r["act_key"] for r in rows}
    assert {r["release_point"] for r in rows} == {"119-80"}, "an advance restates every act"
    (checkpoint,) = checkpoints
    assert checkpoint["release_point"] == "119-80" and "119-30" not in checkpoint["acts"]
    (retired,) = (e for e in journal if e["event"] == "rows-retired")
    assert (retired["table"], retired["key"], retired["scope"]) == ("table3_records", ["act_key"],
                                                                    {"release_point": "119-80"})
    # What the audit reconciles: the act keys the prior held and the output does not, derived here without SQL.
    assert retired["rows"] == [[key] for key in sorted({r["act_key"] for r in prior} - {r["act_key"] for r in rows})]
    assert retired["rows"] == [["119-30"]]


@pytest.mark.parametrize(("release_point", "retired"), [("119-73", None), ("119-80", [["119-2"]])])
def test_a_page_era_act_with_no_bulk_checkpoint_is_held_all_the_same(tmp_path, scoped, release_point, retired):
    """The first bulk run finds only the page walk's per-act checkpoints, which it does not read; the rows say what
    is held. 119-2 is published and the file does not list it: refused at the same release point, retired past it."""
    from spicy_regs.source_evidence import CaptureEvidence

    seed(tmp_path, "table3_records", [{"act_key": "119-2", "seq": "0", "release_point": "119-73",
                                       "observed_at": "2026-09-01"}])
    evidence = CaptureEvidence(tmp_path, "laws")
    _, _, table3, _ = _build(tmp_path, olrc=StubOlrc(release_point=release_point), evidence=evidence)
    journal = _journal(evidence)
    held = "119-2" in {r["act_key"] for r in _rows(table3)}
    if retired is None:
        assert held and next(e for e in journal if e["event"] == "table3-bulk-refused")["dropped"] == ["119-2"]
    else:
        assert not held and next(e for e in journal if e["event"] == "rows-retired")["rows"] == retired


@pytest.mark.parametrize("change", ["release", "code"])
def test_a_spicy_docs_release_string_derives_nothing_and_its_code_derives_again(tmp_path, scoped, monkeypatch,
                                                                                change):
    """Keyed on SpicyDocs' code as print citations and committee reports are: a version-only pin changes nothing."""
    import importlib.metadata

    from spicy_regs.transforms import build_laws as module

    _, _, first, _ = _build(tmp_path)
    published = _rows(first)
    _again(tmp_path)
    if change == "release":
        real = importlib.metadata.version
        monkeypatch.setattr(importlib.metadata, "version", lambda name: "9.9.9" if name == "spicy-docs" else real(name))
    else:
        monkeypatch.setattr(module, "spicy_docs_code", lambda: "0" * 64)
    log = _log_of(lambda: _build(tmp_path, olrc=StubOlrc(observed_at="2026-09-20T00:00:00Z")))
    table3 = tmp_path / "table3_records.parquet"
    assert any(("unchanged at release point" if change == "release" else "0 published []") in line for line in log)
    assert _rows(table3) == published, "the same file derives the same rows, so nothing is published either way"
    assert {c["rule"] for c in read_checkpoints(table3, "laws-table3")} == {module.table3_rule()}


def test_a_congress_that_left_the_laws_scope_keeps_its_table_iii_rows_current(tmp_path, monkeypatch):
    """Table III lags enactment by months, so the 119th keeps its rows current after the 120th replaces it in scope.

    There is no chain to seed and no start to guess: the 120th's acts appear in the file when Table III holds them.
    """
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "120")
    _laws(tmp_path, "119-30", "119-111")
    olrc = StubOlrc()
    log = _log_of(lambda: _build(tmp_path, reader=StubListingReader({}), olrc=olrc))
    assert olrc.bulk_reads == 1
    assert {r["act_key"] for r in _rows(tmp_path / "table3_records.parquet")} == {"119-30", "119-37", "119-53"}
    assert any("derived for Congresses [119, 120]" in line for line in log)


def test_a_failed_bulk_read_leaves_every_row_and_checkpoint_standing(tmp_path, scoped):
    _, _, first, _ = _build(tmp_path)
    published, checkpoints = _rows(first), read_checkpoints(first, "laws-table3")
    _again(tmp_path)
    _build(tmp_path, olrc=StubOlrc(bulk=ConnectionError("stub: incomplete chunked read")))
    table3 = tmp_path / "table3_records.parquet"
    assert _rows(table3) == published
    assert read_checkpoints(table3, "laws-table3") == checkpoints


def test_the_bulk_is_fetched_through_the_rollup_s_own_acquirer_retried_and_retained(tmp_path, monkeypatch):
    """A zip dropped mid-way is retried like any transport failure; the one served is kept as evidence."""
    from spicy_regs.source_evidence import CaptureEvidence

    monkeypatch.setattr("time.sleep", lambda seconds: None)  # the retry backoff
    served = _bulk_zip()
    asked: list[str] = []

    class Dropped(httpx.SyncByteStream):
        def __iter__(self):
            yield served[:4096]
            raise httpx.RemoteProtocolError("peer closed connection without sending complete message body")

    def answer(request: httpx.Request) -> httpx.Response:
        asked.append(request.url.path)
        # The publisher states no Content-Type or Content-Length for the zip.
        return httpx.Response(200, stream=Dropped() if len(asked) == 1 else httpx.ByteStream(served))

    evidence = CaptureEvidence(tmp_path, "laws")
    unpaced = replace(OLRC_BUDGET, min_request_interval_seconds=0.0)
    evaluated: set[str] = set()
    with olrc_acquirer(httpx.MockTransport(answer), budget=unpaced) as olrc:
        read = _table3_rows(olrc, {119}, set(), None, {}, evaluated, evidence)
    assert asked == ["/table3/table3-xml-bulk.zip"] * 2
    assert evaluated == {"119-30", "119-37", "119-53"} and len(read.rows) == 112 and read.retiring == []
    events = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    (capture,) = (e for e in events if e["event"] == "capture")
    assert (capture["stage"], capture["sha256"]) == ("table3:bulk", "sha256:" + hashlib.sha256(served).hexdigest())
    assert any(e["event"] == "table3-bulk" and e["published"] == ["119-30", "119-37", "119-53"] for e in events)


def test_the_citation_reaches_congress_bills_from_a_law_the_run_captured(tmp_path, scoped):
    """End to end: the laws rollup captures 119-1's PLAW, and the next congress_bills merge carries its citation."""
    from spicy_docs.schemas import TABLE_CONTRACTS

    from spicy_regs.transforms.table_merge import merge_contract_table, prior_scratch_path

    laws, _, _, _ = _build(tmp_path)
    assert _by_law(laws)["119-public-1"]["statutes_at_large_cite"] == "139 Stat. 3"
    # The published laws table is what the next congress_bills writer downloads.
    laws.rename(prior_scratch_path(tmp_path, "laws"))
    bill = {c: None for c in TABLE_CONTRACTS["congress_bills"].columns}
    bill.update(
        {"bill_id": "119-s-5", "congress": "119", "bill_type": "s", "bill_number": "5", "update_date": "2026-09-01"}
    )
    lagging = dict(bill, bill_id="119-s-307", bill_number="307")
    out = merge_contract_table(tmp_path, "congress_bills", [bill, lagging], download_prior=no_download)
    rows = {r["bill_id"]: r for r in pq.read_table(out).to_pylist()}
    assert rows["119-s-5"]["statutes_at_large_cite"] == "139 Stat. 3"
    assert rows["119-s-307"]["statutes_at_large_cite"] is None, "119-110's PLAW lagged; nothing is guessed"


def test_captured_metadata_without_text_is_read_and_failed_reads_keep_prior_metadata(tmp_path, scoped):
    seed(
        tmp_path,
        "laws",
        [
            # Same date, but sections have not been read: acquire once to populate them.
            {
                "law_id": "119-public-1",
                "congress": "119",
                "law_type": "public",
                "number": "1",
                "update_date": LAW_119_1["updateDate"],
                "uslm_outcome": "captured",
                "uslm_reader_version": USLM_READER_VERSION,
                "statutes_at_large_cite": "139 Stat. 3",
                "title": "the prior row",
            },
            # Captured, but the list row has moved since: asked about again.
            {
                "law_id": "119-public-109",
                "congress": "119",
                "law_type": "public",
                "number": "109",
                "update_date": "2026-01-01",
                "uslm_outcome": "captured",
                "uslm_reader_version": USLM_READER_VERSION,
                "statutes_at_large_cite": "140 Stat. 1",
            },
            # The bulk lag last run: asked about again whatever the list row did.
            {
                "law_id": "119-public-110",
                "congress": "119",
                "law_type": "public",
                "number": "110",
                "update_date": LIST_PAGE["bills"][0]["updateDate"],
                "uslm_outcome": "unavailable",
            },
        ],
    )
    uslm = StubUslm(unavailable={110, 109, 104})
    laws, _, _, _ = _build(tmp_path, uslm=uslm)
    assert [s.number for s in uslm.selections] == [110, 109, 104, 1]
    rows = _by_law(laws)
    assert rows["119-public-1"]["law_text_outcome"] == "parsed"
    assert rows["119-public-1"]["statutes_at_large_cite"] == "139 Stat. 3"
    # The failed reread does not erase its previously validated native body.
    assert rows["119-public-109"]["uslm_outcome"] == "captured"
    assert rows["119-public-109"]["statutes_at_large_cite"] == "140 Stat. 1"
    assert rows["119-public-110"]["uslm_outcome"] == "unavailable"


def test_the_cap_leaves_held_rows_standing_and_lists_the_rest_as_not_requested(tmp_path, scoped):
    seed(
        tmp_path,
        "laws",
        [
            {
                "law_id": "119-public-110",
                "congress": "119",
                "law_type": "public",
                "number": "110",
                "update_date": "2026-01-01",
                "uslm_outcome": "unavailable",
                "title": "the prior row",
            }
        ],
    )
    uslm = StubUslm()
    laws, _, _, _ = _build(tmp_path, uslm=uslm, max_uslm=0)
    assert uslm.selections == []
    rows = _by_law(laws)
    assert (
        rows["119-public-110"]["title"] == "the prior row" and rows["119-public-110"]["uslm_outcome"] == "unavailable"
    )
    for law_id in ("119-public-109", "119-public-104", "119-public-1"):
        assert rows[law_id]["uslm_outcome"] == "not_requested" and rows[law_id]["statutes_at_large_cite"] is None


def test_a_transport_failure_or_refused_body_is_never_published_as_absence(tmp_path, scoped):
    uslm = StubUslm(unavailable={110, 109}, refused={104, 1})
    laws, _, _, _ = _build(tmp_path, uslm=uslm)
    rows = _by_law(laws)
    assert rows["119-public-110"]["uslm_outcome"] == "unavailable"
    assert rows["119-public-104"]["uslm_outcome"] == "request_failed"
    assert (
        rows["119-public-1"]["uslm_outcome"] == "request_failed"
        and rows["119-public-1"]["statutes_at_large_cite"] is None
    )


def test_a_credential_refusal_aborts_the_run(tmp_path, scoped):
    with pytest.raises(CredentialRefusedError):
        _build(tmp_path, uslm=StubUslm(error=CredentialRefusedError("stub: 403")))


def test_an_unavailable_read_carries_the_time_its_locator_answered_404(tmp_path, scoped):
    """The 404 is an observation with a time; a reader judges the row's staleness by it, not by guessing."""
    laws, _, _, _ = _build(tmp_path, uslm=StubUslm(unavailable={110, 109, 104}, observed_at="2026-10-01T01:42:35Z"))
    rows = _by_law(laws)
    for law_id in ("119-public-110", "119-public-109", "119-public-104"):
        row = rows[law_id]
        assert (row["uslm_outcome"], row["uslm_reason"]) == ("unavailable", "source_unavailable")
        assert row["uslm_observed_at"] == "2026-10-01T01:42:35Z"
        assert row["uslm_sha256"] is None and row["law_text_url"] is None, "a 404 validated no bytes and no text read"


def test_a_held_unavailable_row_re_read_later_carries_the_newer_stamp(tmp_path, scoped):
    seed(tmp_path, "laws", [{
        "law_id": "119-public-110", "congress": "119", "law_type": "public", "number": "110",
        "update_date": LIST_PAGE["bills"][0]["updateDate"], "uslm_outcome": "unavailable",
        "uslm_reason": "source_unavailable", "uslm_observed_at": "2026-09-01T00:00:00Z",
    }])
    laws, _, _, _ = _build(tmp_path, uslm=StubUslm(unavailable={110, 109, 104}, observed_at="2026-09-20T00:00:00Z"))
    row = _by_law(laws)["119-public-110"]
    assert (row["uslm_outcome"], row["uslm_observed_at"]) == ("unavailable", "2026-09-20T00:00:00Z")


def test_a_failed_read_with_a_captured_response_keeps_its_time_and_no_digest(tmp_path, scoped):
    """A 503 established nothing about the file, so no digest; it is still an attempt at a stated time."""
    error = UslmSourceError("stub: upstream answered 503")
    attach_capture(error, CapturedBodyResponse("https://stub.invalid/", "https://stub.invalid/", 503, "text/html",
                                               "2026-10-01T02:00:00Z", b"busy"))
    laws, _, _, _ = _build(tmp_path, uslm=StubUslm(error=error))
    for row in _by_law(laws).values():
        assert (row["uslm_outcome"], row["uslm_reason"]) == ("request_failed", "request_failed")
        assert row["uslm_observed_at"] == "2026-10-01T02:00:00Z" and row["uslm_sha256"] is None


def test_an_access_refusal_on_table_iii_publishes_the_rest_and_journals_it(tmp_path, scoped):
    """OLRC's routes are keyless, so its 401/403 is a blocked read, not a revoked credential: the laws family still
    publishes, Table III stands, and the refusal is what ``check_source_refusals.py`` fails on the next night."""
    before, after, journal = _rerun(tmp_path, StubOlrc(bulk=CredentialRefusedError("stub: Body source answered HTTP 403")))
    assert after == before, "every Table III row and checkpoint stands"
    assert _by_law(tmp_path / "laws.parquet")["119-public-1"]["uslm_outcome"] == "captured"
    (refused,) = (e for e in journal if e["event"] == "table3-bulk-refused")
    assert refused["reason"] == "access-refused" and refused["error_type"] == "CredentialRefusedError"
    (refusal,) = (e for e in journal if e["event"] == "refusal" and e["stage"] == "table3:bulk")
    assert refusal["credential_refused"] is True


#: law_code_sections as the last clean read left it: both sessions, stamped 2026-09-30.
HELD_SECTIONS = [{"congress": "119", "session": session, "seq": str(seq), "observed_at": "2026-09-30T01:34:14Z"}
                 for session in ("1", "2") for seq in range(2)]


#: What uscode.house.gov answered with status 200 on 2026-10-02 and -03, for the classification index and (by the
#: 07:35Z audit) a session table: house.gov's "Under Maintenance" page, cut to its title, heading and notice (run
#: 37105584505 retained the whole page as ``bd7439d9…``).
MAINTENANCE_PAGE = (
    b'<html lang="en" dir="ltr" class=" js"><head>\n    <meta charset="utf-8">\n    <title>Under Maintenance</title>\n'
    b"  </head>\n  <body>\n  <div><h1>Site is currently under maintenance</h1>\n"
    b"\t\t<p>The  site you requested is currently unavailable.</p>\n</div>\n</body></html>\n"
)


def _maintenance_refusal() -> UsCodeSourceError:
    """The reader refusing the maintenance page served for the index, its capture attached as the acquirer does."""
    page = CapturedBodyResponse(CLASSIFICATION_INDEX_URL, CLASSIFICATION_INDEX_URL, 200, "text/html; charset=utf-8",
                                "2026-10-03T07:12:52.671902Z", MAINTENANCE_PAGE)
    try:
        parse_classification_index(page.body)
    except UsCodeSourceError as error:
        attach_capture(error, page)
        return error
    raise AssertionError("the reader read a maintenance page as the classification index")


def _classification_run(tmp_path, olrc):
    """Run ``olrc`` with evidence over a published law_code_sections holding both sessions: its rows and journal."""
    from spicy_regs.source_evidence import CaptureEvidence

    seed(tmp_path, "law_code_sections", HELD_SECTIONS)
    evidence = CaptureEvidence(tmp_path, "laws")
    _, sections, _, _ = _build(tmp_path, olrc=olrc, evidence=evidence)
    return _rows(sections), _journal(evidence)


def _held(rows, session="") -> set[tuple[str, str, str]]:
    return {(r["session"], r["seq"], r["observed_at"]) for r in rows if r["session"].startswith(session)}


@pytest.mark.parametrize(
    ("index_error", "table_errors", "refused"),
    [
        (CredentialRefusedError(ACCESS_REFUSAL), None, [CLASSIFICATION_INDEX_URL]),
        (None, {(119, 1): CredentialRefusedError(ACCESS_REFUSAL), (119, 2): CredentialRefusedError(ACCESS_REFUSAL)},
         PUBLIC_LAW_TABLES),
    ],
    ids=["index", "every-session-table"],
)
def test_an_access_refusal_on_the_classification_leg_publishes_the_rest_and_journals_it(
    tmp_path, scoped, index_error, table_errors, refused
):
    """The classification route is keyless like Table III's, so its 401/403 is a blocked read: every held
    law_code_sections row stands, the family publishes, and each refused request is journaled by URL and time."""
    rows, journal = _classification_run(tmp_path, StubOlrc(index_error=index_error, table_errors=table_errors))
    assert _held(rows) == _held(HELD_SECTIONS), "every held row stands"
    assert _by_law(tmp_path / "laws.parquet")["119-public-1"]["uslm_outcome"] == "captured"
    (event,) = (e for e in journal if e["event"] == "classification-refused")
    assert event["read"] == [] and [request["url"] for request in event["refused"]] == refused
    for request in event["refused"]:
        assert (request["reason"], request["error_type"]) == ("access-refused", "CredentialRefusedError")
        assert request["message"] == ACCESS_REFUSAL and request["observed_at"]


@pytest.mark.parametrize(
    ("status", "index", "refused", "table3_reason", "blocked"),
    [
        (200, None, {CLASSIFICATION_INDEX_URL: "classification index does not state the expected title"},
         "file-refused", []),
        (200, INDEX_BYTES, dict.fromkeys(PUBLIC_LAW_TABLES, "classification table page states no table heading"),
         "file-refused", []),
        (403, None, {CLASSIFICATION_INDEX_URL: ACCESS_REFUSAL}, "access-refused", ["the classification tables",
                                                                                   "Table III"]),
    ],
    ids=["maintenance-page-everywhere", "maintenance-page-for-the-session-tables", "403-everywhere"],
)
def test_olrc_s_maintenance_page_or_403_through_the_real_acquirer_is_refused_and_journaled(
    tmp_path, scoped, status, index, refused, table3_reason, blocked
):
    """The publisher's states on 2026-10-02 and -03, through spicy-docs' own acquirer and readers: tables.shtml and
    tbl119pl_2nd.htm answering 200 with a maintenance page (07:35Z audit), and the bulk zip answering 403.

    A 200 that is not the page asked for is refused, never read as an empty table or a success: the classification
    reader refuses it by its title or caption, so every held law_code_sections row stands and each refused request
    is journaled with its URL, status, time and retained bytes, and the bulk leg refuses it by its media type. Only
    the 403 is a blocked read that fails the run.
    """
    from spicy_regs.pipelines.rollups import laws as rollup
    from spicy_regs.source_evidence import CaptureEvidence

    def answer(request: httpx.Request) -> httpx.Response:
        if index is not None and str(request.url) == CLASSIFICATION_INDEX_URL:
            return httpx.Response(200, headers={"Content-Type": "text/html"}, stream=httpx.ByteStream(index))
        return httpx.Response(status, headers={"Content-Type": "text/html; charset=utf-8"},
                              stream=httpx.ByteStream(MAINTENANCE_PAGE))

    seed(tmp_path, "law_code_sections", HELD_SECTIONS)
    evidence = CaptureEvidence(tmp_path, "laws")
    unpaced = replace(OLRC_BUDGET, min_request_interval_seconds=0.0)
    with olrc_acquirer(httpx.MockTransport(answer), budget=unpaced) as olrc:
        _, sections, _, _ = _build(tmp_path, olrc=olrc, evidence=evidence)
    assert _held(_rows(sections)) == _held(HELD_SECTIONS), "every held row stands"
    journal = _journal(evidence)
    (event,) = (e for e in journal if e["event"] == "classification-refused")
    assert event["read"] == [] and {r["url"]: r["message"] for r in event["refused"]} == refused
    for request in event["refused"]:
        assert request["observed_at"]
        if status == 200:
            assert (request["reason"], request["status_code"]) == ("page-refused", 200)
            assert request["sha256"] == "sha256:" + hashlib.sha256(MAINTENANCE_PAGE).hexdigest()
        else:
            assert request["reason"] == "access-refused" and "status_code" not in request
    (bulk,) = (e for e in journal if e["event"] == "table3-bulk-refused")
    assert bulk["reason"] == table3_reason
    assert rollup.olrc_access_refused(evidence) == blocked


def test_an_access_refusal_on_some_classification_requests_keeps_the_rest_of_the_leg(tmp_path, scoped):
    """A 401/403 on one session table is that session's gap: the other session is read and replaced, the refused
    one's rows stand, and the journal says which was which."""
    rows, journal = _classification_run(
        tmp_path, StubOlrc(table_errors={(119, 1): CredentialRefusedError(ACCESS_REFUSAL)})
    )
    assert _held(rows, "1") == _held(HELD_SECTIONS, "1"), "the refused session's rows stand"
    assert {r["observed_at"] for r in rows if r["session"] == "2"} == {OBSERVED_AT}, "the read session is replaced"
    (event,) = (e for e in journal if e["event"] == "classification-refused")
    assert event["read"] == PUBLIC_LAW_TABLES[:1]
    assert [(r["url"], r["reason"]) for r in event["refused"]] == [(PUBLIC_LAW_TABLES[1], "access-refused")]


@pytest.mark.parametrize(
    ("olrc", "blocked"),
    [
        (lambda: StubOlrc(bulk=CredentialRefusedError(ACCESS_REFUSAL)), ["Table III"]),
        (lambda: StubOlrc(index_error=CredentialRefusedError(ACCESS_REFUSAL)), ["the classification tables"]),
        (lambda: StubOlrc(index_error=CredentialRefusedError(ACCESS_REFUSAL),
                          bulk=CredentialRefusedError(ACCESS_REFUSAL)), ["the classification tables", "Table III"]),
        (lambda: StubOlrc(table_errors={(119, 1): CredentialRefusedError(ACCESS_REFUSAL)}), []),
        (lambda: StubOlrc(index_error=_maintenance_refusal()), []),
        (StubOlrc, []),
    ],
    ids=["table-iii", "classification", "both", "some-classification-requests", "maintenance-page", "clean"],
)
def test_the_laws_rollup_publishes_then_fails_the_run_on_an_olrc_access_refusal(
    tmp_path, scoped, monkeypatch, olrc, blocked
):
    """The predicate reads the run's own journal, and the rollup raises only after ``run`` has published. A read the
    publisher blocked fails the run; a refusal on only some classification requests, or a page the reader refused,
    is journaled for the nightly check and does not."""
    from spicy_regs.pipelines.rollups import laws as rollup
    from spicy_regs.source_evidence import CaptureEvidence

    evidence = CaptureEvidence(tmp_path, "laws")
    _build(tmp_path, olrc=olrc(), evidence=evidence)
    assert rollup.olrc_access_refused(evidence) == blocked

    published = []
    monkeypatch.setattr(rollup.LegislativeTableRollup, "run", lambda self, **kwargs: published.append(self.name))
    pipeline = rollup.LawsRollup(output_dir=tmp_path, skip_upload=True)
    pipeline.source_evidence = evidence
    if blocked:
        with pytest.raises(RuntimeError, match=" and ".join(blocked)):
            pipeline.run()
    else:
        pipeline.run()
    assert published == ["laws"], "the family went out before the run failed"


def test_the_published_shapes_are_the_contracts(tmp_path, scoped):
    from spicy_docs.schemas import TABLE_CONTRACTS

    for name, path in zip(("laws", "law_code_sections", "table3_records", "law_sections"), _build(tmp_path), strict=True):
        assert path.name == f"{name}.parquet"
        assert pq.read_table(path).schema.names == list(TABLE_CONTRACTS[name].columns)


@pytest.mark.parametrize("number", [1, 2])
def test_private_law_read_is_partial_and_stands_under_the_current_rule(tmp_path, scoped, number):
    """A validated private law states no Statutes citation: ``captured_partial`` is its whole truth, not a retry."""
    from spicy_regs.transforms.build_laws import _law_rows, HeldLaw
    from spicy_docs.schemas.law_tables import shape_law

    body = (FIXTURES / f"plaw-119pvtl{number}.xml").read_bytes()
    selection = PublicLawSelection(119, "private", number)
    meta = validate_public_law_xml(body, selection=selection, final_url=public_law_xml_locator(selection))
    asked = []

    class Source:
        def acquire_public_law(self, selection, *, max_bytes=None):
            asked.append(selection)
            url = public_law_xml_locator(selection)
            return SimpleNamespace(metadata=meta, capture=replace(_Capture(body), requested_url=url, resolved_url=url))

    law = {"number": f"119-{number}", "type": "Private Law"}
    plain = shape_law(LAW_119_1, law)
    old_rule = {str(plain["law_id"]): HeldLaw(plain["update_date"], "not_requested", None)}
    rows = _law_rows([(LAW_119_1, law, plain)], old_rule, Source(), PerRunCap(1, "test"))
    assert rows[0]["uslm_outcome"] == "captured_partial"
    assert rows[0]["uslm_reason"] == "statutes_citation_not_stated"
    assert rows[0]["approved_date"] == "2026-03-26"
    assert rows[0]["uslm_sha256"] == _Capture(body).sha256
    assert json.loads(rows[0]["uslm_citable_as_json"]) == [f"Private Law 119–{number}"]

    current = {str(plain["law_id"]): HeldLaw(plain["update_date"], "captured_partial", USLM_READER_VERSION,
                                          "parsed", rows[0]["law_text_reader_version"])}
    assert _law_rows([(LAW_119_1, law, plain)], current, Source(), PerRunCap(1, "test")) == []
    assert len(asked) == 1, "an unchanged partial read under the current rule is not asked again"


@pytest.mark.parametrize("kind", ["html", "wrong-identity", "unavailable", "transport"])
def test_native_refusals_keep_truthful_states_and_evidence(tmp_path, kind):
    from spicy_regs.source_evidence import CaptureEvidence
    from spicy_regs.transforms.build_laws import _uslm_row
    from spicy_docs.schemas.law_tables import shape_law
    from spicy_docs.sources.govinfo.uslm_acquisition import UslmAcquirer, UslmAcquisitionBudget
    body = b'<html><body>not the requested native XML</body></html>' if kind == "html" else USLM_BYTES
    def answer(request):
        if kind == "transport":
            raise httpx.ConnectError("fixture network failure")
        return httpx.Response(404 if kind == "unavailable" else 200, stream=httpx.ByteStream(body),
                              headers={"content-type": "text/html" if kind == "html" else "application/xml"})
    source = UslmAcquirer(budget=UslmAcquisitionBudget(max_requests=1, max_bytes=1024 * 1024, timeout_seconds=10, min_request_interval_seconds=0),
                          transport=httpx.MockTransport(answer))
    law = {"number": "119-2" if kind == "wrong-identity" else "119-1", "type": "Public Law"}
    evidence = CaptureEvidence(tmp_path, "laws")
    row = _uslm_row(source, LAW_119_1, law, shape_law(LAW_119_1, law), evidence)
    expected = {"html": ("captured_refused", "native_shape_refused"),
                "wrong-identity": ("captured_refused", "native_identity_refused"),
                "unavailable": ("unavailable", "source_unavailable"),
                "transport": ("request_failed", "request_failed")}[kind]
    assert (row["uslm_outcome"], row["uslm_reason"]) == expected
    assert row["uslm_title"] is None and row["approved_date"] is None
    events = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    assert any(e["event"] == "refusal" for e in events)
    if kind != "transport":
        assert any(e["event"] == "capture" for e in events)
    source.close()


def test_uslm_reader_version_invalidates_an_unchanged_complete_row():
    from spicy_regs.transforms.build_laws import _law_rows, HeldLaw
    from spicy_docs.schemas.law_tables import shape_law
    law = LAW_119_1["laws"][0]
    plain = shape_law(LAW_119_1, law)
    source = StubUslm()
    rows = _law_rows([(LAW_119_1, law, plain)],
                     {str(plain["law_id"]): HeldLaw(plain["update_date"], "captured", "old-rule")},
                     source, PerRunCap(1, "test"))
    assert len(source.selections) == 1 and rows[0]["uslm_reader_version"] == USLM_READER_VERSION


@pytest.mark.parametrize("failure", ["transport", "html"])
def test_a_failed_reread_never_replaces_a_validated_prior_row(scoped, failure):
    from spicy_regs.transforms.build_laws import _law_rows, HeldLaw
    from spicy_docs.schemas.law_tables import shape_law
    from spicy_docs.sources.govinfo.uslm_acquisition import UslmAcquirer, UslmAcquisitionBudget

    def answer(request):
        if failure == "transport":
            raise httpx.ConnectError("fixture network failure")
        return httpx.Response(200, stream=httpx.ByteStream(b"<html>blocked</html>"), headers={"content-type": "text/html"})

    law = LAW_119_1["laws"][0]
    plain = shape_law(LAW_119_1, law)
    held = {str(plain["law_id"]): HeldLaw("an older list stamp", "captured", USLM_READER_VERSION)}
    budget = UslmAcquisitionBudget(max_requests=1, max_bytes=1024 * 1024, timeout_seconds=10,
                                   min_request_interval_seconds=0)
    with UslmAcquirer(budget=budget, transport=httpx.MockTransport(answer)) as source:
        assert _law_rows([(LAW_119_1, law, plain)], held, source, PerRunCap(1, "test")) == []


def test_metadata_the_contract_refuses_is_captured_refused_without_its_fields(scoped):
    from spicy_regs.transforms.build_laws import _uslm_row
    from spicy_docs.schemas.law_tables import shape_law

    selection = PublicLawSelection(119, "public", 1)
    meta = validate_public_law_xml(USLM_BYTES, selection=selection, final_url=public_law_xml_locator(selection))

    class Source:
        def acquire_public_law(self, selection, *, max_bytes=None):
            return SimpleNamespace(metadata=meta, capture=_Capture(USLM_BYTES))

    law = {"number": "119-2", "type": "Public Law"}  # the list row names another law than the validated file
    row = _uslm_row(Source(), LAW_119_1, law, shape_law(LAW_119_1, law))
    assert (row["uslm_outcome"], row["uslm_reason"]) == ("captured_refused", "contract_refused")
    assert row["uslm_title"] is None and row["statutes_at_large_cite"] is None


def test_held_classification_rows_take_the_bare_key_and_place_from_their_stored_columns(tmp_path, scoped):
    """M7 (round 6): both OLRC tables key the bare section and state its place, re-derived each run from the stored
    usc_section (and law_code_sections' action), so held rows are corrected without waiting for OLRC, which served
    maintenance pages on 2026-10-02 and -03. The rows are published ones (laws generation of 2026-10-03)."""
    held = {"congress": "119", "session": "1", "observed_at": "2026-09-19T00:00:00Z"}
    seed(tmp_path, "law_code_sections", [
        {**held, "seq": "0", "law_id": "119-public-1", "usc_title": "8", "usc_section": "1101", "action": "nt new",
         "usc_section_key": "1101"},
        {**held, "seq": "16", "law_id": "119-public-4", "usc_title": "5", "usc_section": "5301", "action": "prec",
         "usc_section_key": "5301"},
        {**held, "seq": "820", "law_id": "119-public-37", "usc_title": "38", "usc_section": "5701",
         "action": "nt prec new", "usc_section_key": "5701"},
    ])
    seed(tmp_path, "table3_records", [
        {"act_key": act, "seq": seq, "congress": "119", "usc_title": title, "usc_section": section,
         "usc_section_key": section}
        for act, seq, title, section in (("119-1", "0", "8", "1101 nt"), ("119-21", "193", "26", "prec. 211"),
                                         ("119-60", "1199", "50", "2538a nts"), ("119-37", "34", "38", "nt. prec. 5701"),
                                         ("119-60", "7", "10", "13, 13a"))
    ])
    _, sections, table3, _ = _build(tmp_path, olrc=StubOlrc(bulk=ConnectionError("stub: maintenance")))
    placed = {r["seq"]: (r["usc_section_key"], r["usc_place"]) for r in _rows(sections) if r["session"] == "1"}
    assert placed == {"0": ("1101", "note"), "16": ("5301", "preceding"), "820": ("5701", "note_preceding")}
    assert all(r["usc_place"] is not None for r in _rows(sections) if r["session"] == "2"), "fresh rows too"
    assert {(r["act_key"], r["seq"]): (r["usc_section_key"], r["usc_place"]) for r in _rows(table3)} == {
        ("119-1", "0"): ("1101", "note"), ("119-21", "193"): ("211", "preceding"),
        ("119-60", "1199"): ("2538a", "note"), ("119-37", "34"): ("5701", "note_preceding"),
        ("119-60", "7"): (None, None),  # a list names no single section
    }


def _lookup_bytes(*citations: str) -> bytes:
    import gzip

    payload = [{"citation": key, "filename": key.replace("-", "_") + ".html"} for key in citations]
    return gzip.compress(json.dumps(payload).encode("utf-8"), mtime=0)


def _static_act_bytes(key: str, *, volume: str = "139") -> bytes:
    return (
        f"<!DOCTYPE html><html><head><title>Table III — {key}</title></head><body>"
        f"<div class='table3-page'><div class='documentlevel'><table class='table3act'>"
        f"<caption class='documentcontext'>"
        f"<span class='congress'>119th Cong.</span>"
        f"<span class='statutesatlargevolume'>{volume} Stat.</span>"
        f"<span class='textdate'>Nov. 15, 2026</span>"
        f"<span class='act'>{key.replace('-', '&ndash;')}</span>"
        f"</caption>"
        f"<tr class='table3row_odd'>"
        f"<td class='actsection'>1</td>"
        f"<td class='statutesatlargepage'><a href='/statviewer.html?volume={volume}&page=901'>901</a></td>"
        f"<td class='unitedstatescodetitle'>42</td>"
        f"<td class='unitedstatescodesection'>1983 nt</td>"
        f"<td class='unitedstatescodestatus'></td>"
        f"</tr></table></div></div></body></html>"
    ).encode("utf-8")


def test_table3_bulk_404_falls_back_to_static_lookup_without_refusal_when_held_acts_match(tmp_path, scoped):
    """When bulk zip answers 404 and table3_lookup ends at held acts (119-53 / 119-37 / 119-30), no act pages are
    fetched and zero table3-bulk-refused events are journaled."""
    _, _, first, _ = _build(tmp_path, olrc=StubOlrc(release_point="119-53"))
    published, checkpoints = _rows(first), read_checkpoints(first, "laws-table3")
    _again(tmp_path)

    lookup_body = _lookup_bytes("118-2", "119-30", "119-37", "119-53")

    class StaticLookupFallbackOlrc(StubOlrc):
        def __init__(self):
            super().__init__(
                bulk=UsCodeSourceUnavailableError(_not_found("https://uscode.house.gov/table3/table3-xml-bulk.zip")),
            )
            self.lookup_reads = 0
            self.act_reads: list[tuple[str, bool]] = []

        def acquire_table3_lookup(self, *, max_bytes=None):
            self.lookup_reads += 1
            return SimpleNamespace(result=parse_table3_lookup(lookup_body), capture=_Capture(lookup_body))

        def acquire_table3_act(self, key, *, static=False, max_bytes=None):
            self.act_reads.append((key, static))
            raise AssertionError("held acts must not trigger static act fetches")

    from spicy_regs.source_evidence import CaptureEvidence

    evidence = CaptureEvidence(tmp_path, "laws")
    olrc = StaticLookupFallbackOlrc()
    _, _, table3, _ = _build(tmp_path, olrc=olrc, evidence=evidence)
    journal = _journal(evidence)

    assert olrc.lookup_reads == 1 and olrc.act_reads == []
    assert _rows(table3) == published
    assert read_checkpoints(table3, "laws-table3") == checkpoints
    assert not any(e["event"] == "table3-bulk-refused" for e in journal)
    assert any(e["event"] == "table3-bulk-unavailable" for e in journal)
    (static_ev,) = (e for e in journal if e["event"] == "table3-static-lookup")
    assert (static_ev["lookup_release_point"], static_ev["derived"], static_ev["fetched"]) == ("119-53", False, [])


def test_table3_bulk_404_fetches_only_new_static_act_and_preserves_prior_rows(tmp_path, scoped):
    _, _, first, _ = _build(tmp_path)
    published_count = len(_rows(first))
    _again(tmp_path)

    lookup_body = _lookup_bytes("118-2", "119-30", "119-37", "119-53", "119-74")
    act_body = _static_act_bytes("119-74")

    class NewActStaticOlrc(StubOlrc):
        def __init__(self):
            super().__init__(
                bulk=UsCodeSourceUnavailableError(_not_found("https://uscode.house.gov/table3/table3-xml-bulk.zip")),
                observed_at="2026-11-24T01:00:00Z",
            )
            self.act_reads: list[tuple[str, bool]] = []

        def acquire_table3_lookup(self, *, max_bytes=None):
            return SimpleNamespace(result=parse_table3_lookup(lookup_body), capture=_Capture(lookup_body, self.observed_at))

        def acquire_table3_act(self, key, *, static=False, max_bytes=None):
            self.act_reads.append((key, static))
            assert key == "119-74" and static is True
            return SimpleNamespace(
                result=parse_table3_page(act_body, key=key),
                capture=_Capture(act_body, self.observed_at),
            )

    from spicy_regs.source_evidence import CaptureEvidence

    evidence = CaptureEvidence(tmp_path, "laws")
    olrc = NewActStaticOlrc()
    _, _, table3, _ = _build(tmp_path, olrc=olrc, evidence=evidence)
    rows = _rows(table3)
    journal = _journal(evidence)

    assert olrc.act_reads == [("119-74", True)]
    assert len(rows) == published_count + 1
    (added,) = (r for r in rows if r["act_key"] == "119-74")
    assert (added["release_point"], added["record_volume"], added["record_page"]) == ("119-74", "139", "901")
    assert (added["usc_title"], added["usc_section_key"], added["usc_place"]) == ("42", "1983", "note")
    assert not any(e["event"] == "table3-bulk-refused" for e in journal)
    (static_ev,) = (e for e in journal if e["event"] == "table3-static-lookup")
    assert (static_ev["derived"], static_ev["fetched"], static_ev["rows"]) == (True, ["119-74"], 1)


def test_table3_static_lookup_failure_and_non_404_bulk_error_still_journal_refusal(tmp_path, scoped):
    _build(tmp_path)
    _again(tmp_path)

    class FailingLookupOlrc(StubOlrc):
        def __init__(self, *, bulk_err: bytes | Exception, lookup_err: BaseException):
            super().__init__(bulk=bulk_err)
            self.lookup_err = lookup_err

        def acquire_table3_lookup(self, *, max_bytes=None):
            raise self.lookup_err

    _, _, journal_non404 = _rerun(tmp_path, FailingLookupOlrc(bulk_err=UsCodeSourceError("stub: bad zip"), lookup_err=AssertionError("must not fall back")))
    (ref_non404,) = (e for e in journal_non404 if e["event"] == "table3-bulk-refused")
    assert ref_non404["reason"] == "file-refused"

    _, _, journal_lookup_403 = _rerun(
        tmp_path,
        FailingLookupOlrc(
            bulk_err=UsCodeSourceUnavailableError(_not_found("https://uscode.house.gov/table3/table3-xml-bulk.zip")),
            lookup_err=CredentialRefusedError(ACCESS_REFUSAL),
        ),
    )
    (ref_403,) = (e for e in journal_lookup_403 if e["event"] == "table3-bulk-refused")
    assert ref_403["reason"] == ACCESS_REFUSED


def _plaw_zip(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(zipfile.ZipInfo(name, date_time=(2026, 12, 3, 0, 0, 0)), data)
    return buf.getvalue()


class StubBulkUslm(StubUslm):
    """Serves keyless PLAW-{congress}-{kind}.zip archives through spicy-docs' real archive reader."""

    def __init__(self, archives: dict[tuple[int, str], bytes | Exception], **kwargs):
        super().__init__(**kwargs)
        self.archives = archives
        self.archive_calls: list[tuple[int, str]] = []

    def acquire_public_law_archive(self, congress: int, kind: Any, *, max_bytes=None, max_entry_bytes=None, max_entries=None):
        from spicy_docs.sources.govinfo.uslm import public_law_archive_locator, read_public_law_archive

        self.archive_calls.append((congress, kind))
        entry = self.archives.get((congress, kind))
        url = public_law_archive_locator(congress, kind)
        if entry is None:
            raise UslmSourceUnavailableError(_not_found(url, self.observed_at))
        if isinstance(entry, Exception):
            raise entry
        archive = read_public_law_archive(entry, congress=congress, kind=kind)
        capture = CapturedBodyResponse(url, url, 200, "application/zip", self.observed_at, entry)
        return SimpleNamespace(selection=(congress, kind), archive=archive, capture=capture)


def test_plaw_bulk_archive_acquires_whole_congress_without_per_law_requests_or_cap(tmp_path, scoped):
    from spicy_regs.source_evidence import CaptureEvidence

    pvtl1 = (FIXTURES / "plaw-119pvtl1.xml").read_bytes()
    pvtl2 = (FIXTURES / "plaw-119pvtl2.xml").read_bytes()
    pub_zip = _plaw_zip({"PLAW-119publ1.xml": USLM_BYTES})
    priv_zip = _plaw_zip({"PLAW-119pvtl1.xml": pvtl1, "PLAW-119pvtl2.xml": pvtl2})

    pvtl_records = [
        {
            "congress": 119,
            "type": "S",
            "number": str(10 + n),
            "title": f"Private bill {n}",
            "originChamber": "Senate",
            "originChamberCode": "S",
            "latestAction": {"actionDate": "2026-07-01", "text": f"Became Private Law No: 119-{n}."},
            "updateDate": "2026-07-02",
            "updateDateIncludingText": "2026-07-02",
            "url": f"https://api.congress.gov/v3/bill/119/s/{10 + n}?format=json",
            "laws": [{"type": "Private Law", "number": f"119-{n}"}],
        }
        for n in (1, 2)
    ]
    reader = StubListingReader({119: [LAW_119_1, *pvtl_records]})
    uslm = StubBulkUslm({(119, "public"): pub_zip, (119, "private"): priv_zip})
    evidence = CaptureEvidence(tmp_path, "laws")

    # Even with max_uslm=1, all 3 laws across both archives resolve with 0 per-law HTTP calls.
    laws, _, _, sections = _build(tmp_path, reader=reader, uslm=uslm, max_uslm=1, evidence=evidence)

    assert uslm.archive_calls == [(119, "private"), (119, "public")] or set(uslm.archive_calls) == {
        (119, "public"),
        (119, "private"),
    }
    assert uslm.selections == []
    by_law = _by_law(laws)
    assert by_law["119-public-1"]["uslm_outcome"] == "captured"
    assert by_law["119-public-1"]["statutes_at_large_cite"] == "139 Stat. 3"
    assert by_law["119-public-1"]["law_text_outcome"] == "parsed"
    assert by_law["119-public-1"]["law_text_url"] == "https://www.govinfo.gov/bulkdata/PLAW/119/public/PLAW-119-public.zip"
    assert by_law["119-private-1"]["uslm_outcome"] == "captured_partial"
    assert by_law["119-private-1"]["uslm_reason"] == "statutes_citation_not_stated"
    assert by_law["119-private-2"]["law_text_outcome"] == "parsed"
    sec_rows = _rows(sections)
    assert {r["law_id"] for r in sec_rows} == {"119-public-1", "119-private-1", "119-private-2"}
    assert all(r["source_sha256"] == by_law[r["law_id"]]["uslm_sha256"] for r in sec_rows)
    journal = _journal(evidence)
    archive_captures = [e for e in journal if e["event"] == "capture" and str(e.get("stage", "")).startswith("uslm-archive:")]
    assert len(archive_captures) == 2

    # Unchanged rerun skips fetching the bulk archives completely.
    for path in (laws, sections):
        shutil.copyfile(path, tmp_path / f"_{path.stem}_prior.parquet")
    uslm2 = StubBulkUslm({(119, "public"): pub_zip, (119, "private"): priv_zip})
    _build(tmp_path, reader=reader, uslm=uslm2)
    assert uslm2.archive_calls == [] and uslm2.selections == []


def test_plaw_bulk_archive_falls_back_per_law_only_for_missing_lagging_law(tmp_path, scoped):
    pub_zip = _plaw_zip({"PLAW-119publ1.xml": USLM_BYTES})
    uslm = StubBulkUslm({(119, "public"): pub_zip}, unavailable={110, 109, 104})
    laws, _, _, _ = _build(tmp_path, uslm=uslm)

    assert uslm.archive_calls == [(119, "public")]
    # Only laws absent from the zip hit the per-law fallback.
    assert [s.number for s in uslm.selections] == [110, 109, 104]
    by_law = _by_law(laws)
    assert by_law["119-public-1"]["uslm_outcome"] == "captured"
    assert by_law["119-public-1"]["law_text_url"] == "https://www.govinfo.gov/bulkdata/PLAW/119/public/PLAW-119-public.zip"
    assert by_law["119-public-110"]["uslm_outcome"] == "unavailable"


def test_pre_113_congress_skips_plaw_uslm_without_http_404(tmp_path, monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "112")
    law_112 = {
        **LAW_119_1,
        "congress": 112,
        "laws": [{"type": "Public Law", "number": "112-1"}],
    }
    uslm = StubBulkUslm({})
    laws, _, _, sections = _build(tmp_path, reader=StubListingReader({112: [law_112]}), uslm=uslm)
    assert uslm.archive_calls == []
    assert uslm.selections == []
    row = _by_law(laws)["112-public-1"]
    assert row["uslm_outcome"] == "not_requested"
    assert row["law_text_outcome"] == "not_requested"
    assert _rows(sections) == []


def test_plaw_bulk_archive_403_aborts_and_refused_zip_journals_and_falls_back(tmp_path, scoped):
    from spicy_regs.source_evidence import CaptureEvidence

    with pytest.raises(CredentialRefusedError):
        _build(tmp_path, uslm=StubBulkUslm({(119, "public"): CredentialRefusedError("stub: 403")}))

    evidence = CaptureEvidence(tmp_path, "laws")
    uslm = StubBulkUslm({(119, "public"): UslmSourceError("stub: corrupt zip")}, unavailable={110, 109, 104})
    laws, _, _, _ = _build(tmp_path, uslm=uslm, evidence=evidence)
    assert uslm.archive_calls == [(119, "public")]
    assert [s.number for s in uslm.selections] == [110, 109, 104, 1]
    assert _by_law(laws)["119-public-1"]["uslm_outcome"] == "captured"
    assert any(e["event"] == "uslm-archive-refused" for e in _journal(evidence))


def test_plaw_bulk_multi_congress_closes_prior_archives_on_transition_and_skips_pre_113(tmp_path, monkeypatch):
    """Multi-Congress run (112, 118, 119): closes each Congress's ZipFile on transition and skips <113."""
    from spicy_regs.transforms import build_laws as build_laws_mod

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "112,118,119")
    uslm_118 = USLM_BYTES.replace(b"119", b"118")
    law_118 = {
        **LAW_119_1,
        "congress": 118,
        "url": "https://api.congress.gov/v3/bill/118/s/5?format=json",
        "laws": [{"type": "Public Law", "number": "118-1"}],
    }
    law_112 = {
        **LAW_119_1,
        "congress": 112,
        "url": "https://api.congress.gov/v3/bill/112/s/5?format=json",
        "laws": [{"type": "Public Law", "number": "112-1"}],
    }
    reader = StubListingReader({112: [law_112], 118: [law_118], 119: [LAW_119_1]})
    uslm = StubBulkUslm({
        (119, "public"): _plaw_zip({"PLAW-119publ1.xml": USLM_BYTES}),
        (118, "public"): _plaw_zip({"PLAW-118publ1.xml": uslm_118}),
    })

    real_open_archive = build_laws_mod._open_plaw_archive
    opened_archives: list[tuple[int, str, zipfile.ZipFile]] = []
    prior_closed_on_transition: list[bool] = []

    def tracking_open_archive(acquire_archive, congress, kind, evidence):
        if opened_archives:
            # Prior Congress archive must already be closed by _close_archives() before opening the next Congress's ZIP.
            prior_closed_on_transition.append(all(zf.fp is None for _, _, zf in opened_archives))
        result = real_open_archive(acquire_archive, congress, kind, evidence)
        if result is not None:
            opened_archives.append((congress, kind, result[1]))
        return result

    monkeypatch.setattr(build_laws_mod, "_open_plaw_archive", tracking_open_archive)
    laws, _, _, sections = _build(tmp_path, reader=reader, uslm=uslm)

    assert uslm.archive_calls == [(119, "public"), (118, "public")]
    assert uslm.selections == []
    assert [(c, k) for c, k, _ in opened_archives] == [(119, "public"), (118, "public")]
    assert prior_closed_on_transition == [True]
    assert all(zf.fp is None for _, _, zf in opened_archives)

    by_law = _by_law(laws)
    assert by_law["119-public-1"]["uslm_outcome"] == "captured"
    assert by_law["118-public-1"]["uslm_outcome"] == "captured"
    assert by_law["112-public-1"]["uslm_outcome"] == "not_requested"
    assert by_law["112-public-1"]["law_text_outcome"] == "not_requested"
    assert {r["law_id"] for r in _rows(sections)} == {"119-public-1", "118-public-1"}


def test_plaw_max_uslm_zero_disables_bulk_archive_and_per_law_acquisition(tmp_path, scoped):
    pub_zip = _plaw_zip({"PLAW-119publ1.xml": USLM_BYTES})
    uslm = StubBulkUslm({(119, "public"): pub_zip})
    laws, _, _, sections = _build(tmp_path, reader=StubListingReader({119: [LAW_119_1]}), uslm=uslm, max_uslm=0)

    assert uslm.archive_calls == []
    assert uslm.selections == []
    row = _by_law(laws)["119-public-1"]
    assert row["uslm_outcome"] == "not_requested"
    assert row["law_text_outcome"] == "not_requested"
    assert _rows(sections) == []
