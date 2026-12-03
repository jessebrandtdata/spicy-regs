"""Tests for dated revision retention and explicit current selection (ss-49tz + ss-l2dt).

Covers ``amendments`` (``congress-subjects/2``), ``nominations`` (``congress-subjects/4``),
and ``treaties`` (``congress-subjects/3``) end-to-end across transforms, policies,
table merge, scorecard resolution, relationship views, and Explorer navigation.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.congress_receipts import PROMOTED_VERSIONS, policy
from spicy_regs.congress_revisions import (
    REVISION_IDENTITIES,
    compatible_list_observation,
    compatible_list_to_detail_completion,
    effective_update_date,
    list_record_sha256,
    revision_sha256,
    select_current_rows,
)
from spicy_regs.congress_subjects import IDENTITIES, INPUT_COLUMNS
from spicy_regs.congress_tables import as_builder_input, to_public
from spicy_regs.explorer_navigation import array_sql_relationships, declarations, lookup_current_targets
from spicy_regs.relationship_views.core import install_arrays
from spicy_regs.scorecards.analysis_inputs import read_published_native_resolver_rows
from spicy_regs.scorecards.resolution import resolve_scorecard_links
from spicy_regs.transforms.build_amendments import build_amendments
from spicy_regs.transforms.build_congress_index import (
    INDEX_SPECS,
    _held_revision_rows,
    _unread_prior_nominations,
    _windows,
    build_nominations,
    build_treaties,
)
from spicy_regs.transforms.table_merge import merge_table, prior_scratch_path
from tests.test_congress_index import FixtureReader, Journal
from tests.test_incremental_rollups import PageStubReader, no_download

FIXTURES = Path(__file__).parent / "fixtures" / "congress_index"
REV_FIXTURES = Path(__file__).parent / "fixtures" / "congress_revisions"

# Bounded retained Congress.gov /amendment records (see tests/fixtures/congress_revisions/README.md).
RETAINED_HAMDT_258_T1: dict[str, Any] = json.loads(
    (REV_FIXTURES / "amendments-control-2026-09-01.json").read_text()
)["amendments"][0]
RETAINED_SAMDT_6769_T1: dict[str, Any] = json.loads(
    (REV_FIXTURES / "amendments-list-2026-09-15.json").read_text()
)["amendments"][0]


class _AmendmentsStubReader(PageStubReader):
    """Paged list + detail reader supporting multi-pass pooling and optional list/detail timestamps."""

    def __init__(self, passes: list[tuple[list[dict[str, Any]], int]], details: dict[str, dict[str, Any]]):
        super().__init__()
        self.passes = list(passes)
        self.details = details
        self.detail_urls: list[str] = []

    def records(self, route, url, *, max_pages=100):
        if route.name == "amendment-detail":
            self.detail_urls.append(url)
            path = url.split("/v3/", 1)[1].split("?", 1)[0]
            parts = path.split("/")
            aid = f"{parts[1]}-{parts[2]}-{parts[3]}"
            rec = self.details.get(aid)
            return iter((SimpleNamespace(records=(rec,) if rec is not None else (), declared_count=None),))
        self.urls.append(url)
        recs, declared = self.passes.pop(0)
        return iter((SimpleNamespace(records=tuple(recs), declared_count=declared),))


class _NominationTreatyReader(PageStubReader):
    """Flexible paged reader for nominations and treaties multi-revision tests."""

    def __init__(
        self,
        *,
        list_passes: dict[str, list[tuple[list[dict[str, Any]], int]]],
        details: dict[str, dict[str, Any]] | None = None,
        committees: dict[str, list[dict[str, Any]]] | None = None,
        hearings: dict[str, list[dict[str, Any]]] | None = None,
    ):
        super().__init__()
        self.list_passes = {k: list(v) for k, v in list_passes.items()}
        self.details = details or {}
        self.committees = committees or {}
        self.hearings = hearings or {}
        self.detail_calls: list[str] = []

    def records(self, route, url, *, max_pages=100):
        self.urls.append(url)
        path = url.split("/v3/", 1)[1].split("?", 1)[0]
        if route.name in ("nomination", "treaty"):
            passes = self.list_passes.get(path)
            if not passes:
                return iter((SimpleNamespace(records=(), declared_count=0),))
            recs, declared = passes.pop(0)
            return iter((SimpleNamespace(records=tuple(recs), declared_count=declared),))
        self.detail_calls.append(path)
        if route.name == "nomination-detail":
            rec = self.details[path]
            return iter((SimpleNamespace(records=(rec,), declared_count=None),))
        if route.name == "nomination-committees":
            items = self.committees.get(path.removesuffix("/committees"), [])
            return iter((SimpleNamespace(records=tuple(items), declared_count=len(items)),))
        if route.name == "nomination-hearings":
            items = self.hearings.get(path.removesuffix("/hearings"), [])
            return iter((SimpleNamespace(records=tuple(items), declared_count=len(items)),))
        if route.name == "treaty-detail":
            rec = self.details[path]
            return iter((SimpleNamespace(records=(rec,), declared_count=None),))
        raise AssertionError(f"Unexpected route {route.name}")


def _write_pre_revision_prior(tmp_path: Path, table: str, rows: list[dict[str, Any]]) -> Path:
    cols = [
        c
        for c in INPUT_COLUMNS[table]
        if c not in ("source_revision_sha256", "list_update_date", "detail_update_date")
    ]
    filled = [{c: row.get(c) for c in cols} for row in rows]
    path = prior_scratch_path(tmp_path, table)
    pq.write_table(pa.Table.from_pylist(filled, schema=pa.schema([(c, pa.string()) for c in cols])), path)
    return path


def _amendment_detail(
    *,
    bioguide: str = "S001",
    bill: tuple[int, str, str] = (119, "HR", "1"),
    update_date: str | None = None,
    include_update_date: bool = False,
) -> dict[str, Any]:
    detail: dict[str, Any] = {
        "sponsors": [{"bioguideId": bioguide, "fullName": f"Rep. {bioguide}", "party": "D"}],
        "amendedBill": {"congress": bill[0], "type": bill[1], "number": bill[2]},
        "chamber": "House",
    }
    if include_update_date:
        detail["updateDate"] = update_date
    return detail


def _minimal_scorecard_bundle(amendments: list[dict[str, Any]]) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
    pin = {
        "sha256": "sha256:" + "a" * 64,
        "artifactDigest": "sha256:" + "b" * 64,
        "family": "test-family",
        "byteSize": 100,
    }
    from spicy_regs.scorecards.resolution import INPUT_TABLES

    official = {
        "members": [{"bioguide_id": "S001", "name_first": "Jane", "name_last": "Smith", "bioguide_previous_json": "[]"}],
        "member_terms": [],
        "congress_bills": [{"bill_id": "119-hr-1"}],
        "amendments": amendments,
        "roll_call_votes": [],
    }
    source = {
        "scorecards": [{
            "scorecard_id": "sc1",
            "edition_key": "sc1",
            "congress_text": "119",
            "timespan_text": None,
            "year_text": None,
            "periods_json": "[]",
            "snapshot_id": "snap1",
            "capture_id": "cap1",
            "source_url": "https://example.test/sc1",
            "source_path": "/sc1",
        }],
        "scorecard_members": [],
        "scorecard_items": [{
            "scorecard_id": "sc1",
            "item_id": "item1",
            "reference_id": "ref1",
            "source_reference_id": "ref1",
            "kind": "amendment",
            "citation_text": "H.Amdt. 258",
            "amendment_citation_text": "119-hamdt-258",
            "congress_text": "119",
            "chamber_text": "House",
            "session_text": None,
            "roll_number_text": None,
            "item_date_text": None,
            "period_text": None,
            "year_text": None,
            "snapshot_id": "snap1",
            "capture_id": "cap1",
            "source_url": "https://example.test/item1",
            "source_path": "/item1",
        }],
    }
    pins = {table: pin for table in INPUT_TABLES}
    return {**source, **official}, pins


# --------------------------------------------------------------------------- #
# Policy versions, schemas, and canonical Merkle digest invariants
# --------------------------------------------------------------------------- #
def test_revision_policy_versions_identities_and_digest_invariants():
    assert PROMOTED_VERSIONS["amendments"] == "congress-subjects/2"
    assert PROMOTED_VERSIONS["nominations"] == "congress-subjects/4"
    assert PROMOTED_VERSIONS["treaties"] == "congress-subjects/3"

    assert IDENTITIES["amendments"] == ("amendment_id", "update_date", "source_revision_sha256")
    assert IDENTITIES["nominations"] == ("congress", "citation", "update_date", "source_revision_sha256")
    assert IDENTITIES["treaties"] == ("congress_received", "number", "suffix", "update_date", "source_revision_sha256")
    assert REVISION_IDENTITIES == {k: IDENTITIES[k] for k in ("amendments", "nominations", "treaties")}

    for dataset in ("amendments", "nominations", "treaties"):
        pol = policy(dataset)
        assert pol.identity_fields == IDENTITIES[dataset]
        for col in ("source_revision_sha256", "list_update_date", "detail_update_date", "detail_read"):
            assert col in pol.subject_schema.names

    # Other congress index tables keep current-only grain untouched.
    assert IDENTITIES["committee_meetings"] == ("congress", "chamber", "event_id")
    assert IDENTITIES["house_communications"] == ("communication_id",)
    assert IDENTITIES["record_issues"] == ("volume", "issue")

    # Resuming from list-only prior sha256 yields identical Merkle digest to reading list+detail together.
    detail = _amendment_detail(update_date="2026-09-02T00:00:00Z", include_update_date=True)
    list_sha = list_record_sha256("amendments", RETAINED_HAMDT_258_T1)
    assert revision_sha256("amendments", list_record=RETAINED_HAMDT_258_T1, detail_record=detail) == revision_sha256(
        "amendments", list_sha256=list_sha, detail_record=detail
    )
    assert revision_sha256("amendments", list_record=RETAINED_HAMDT_258_T1) == list_sha

    # Greatest valid instant wins across timezones; naive or invalid strings refuse.
    assert (
        effective_update_date("2026-09-01T10:00:00Z", "2026-09-01T07:00:00-04:00", table="amendments")
        == "2026-09-01T07:00:00-04:00"
    )
    assert (
        effective_update_date("2026-09-01T12:00:00Z", "2026-09-01T07:00:00-04:00", table="amendments")
        == "2026-09-01T12:00:00Z"
    )
    with pytest.raises(ValueError):
        effective_update_date("2026-09-01", None, table="amendments")
    with pytest.raises(ValueError):
        effective_update_date("2026-09-01T00:00:00Z", "not-a-timestamp", table="amendments")

    # Nomination digests distinguish unread vs stated-empty [] vs stated-populated committees/hearings.
    nom_base = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"][0]
    nom_unread = revision_sha256("nominations", list_record=nom_base, detail_record={**nom_base})
    nom_empty = revision_sha256(
        "nominations", list_record=nom_base, detail_record={**nom_base, "committee_records": [], "hearing_records": []}
    )
    nom_comm = revision_sha256(
        "nominations",
        list_record=nom_base,
        detail_record={**nom_base, "committee_records": [{"systemCode": "ssfr00"}], "hearing_records": []},
    )
    assert len({list_record_sha256("nominations", nom_base), nom_unread, nom_empty, nom_comm}) == 4


# --------------------------------------------------------------------------- #
# Amendments (ss-49tz): retained-source revisions, pooled passes, older replay,
# same-date conflicts, pre-revision refusal, scorecard & Explorer single row.
# --------------------------------------------------------------------------- #
def test_amendments_retains_revisions_across_passes_and_refreshes_and_protects_against_older_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)

    hamdt_t1 = dict(RETAINED_HAMDT_258_T1)
    hamdt_t2 = {
        **RETAINED_HAMDT_258_T1,
        "purpose": "Updated purpose at T2",
        "updateDate": "2026-09-16T08:09:18Z",
    }
    samdt_t1 = dict(RETAINED_SAMDT_6769_T1)

    # Pass 0 serves HAMDT 258 at T1 (repeated to force 2-pass pooling); Pass 1 serves HAMDT 258 at T2 + SAMDT 6769.
    r1 = _AmendmentsStubReader(
        passes=[
            ([hamdt_t1, hamdt_t1], 2),
            ([hamdt_t2, samdt_t1], 2),
        ],
        details={
            "119-hamdt-258": _amendment_detail(
                bioguide="S002", bill=(119, "HR", "2"), update_date="2026-09-17T00:00:00Z", include_update_date=True
            ),
            "119-samdt-6769": _amendment_detail(bioguide="S6769", bill=(119, "S", "10")),
        },
    )
    out1 = build_amendments(tmp_path, reader=r1, download_prior=no_download)
    rows1 = pq.read_table(out1).to_pylist()
    # Expect 3 physical rows: hamdt T1 (list-only), hamdt T2/T3 (detail-read at 2026-09-17), samdt T1 (detail-read).
    assert len(rows1) == 3
    # Older T1 must NOT receive current /detail (only 2 detail calls total).
    assert len(r1.detail_urls) == 2

    hamdt_rows = sorted((r for r in rows1 if r["amendment_id"] == "119-hamdt-258"), key=lambda r: r["update_date"])
    assert len(hamdt_rows) == 2
    hist, curr = hamdt_rows
    assert (hist["update_date"], hist["list_update_date"], hist["detail_update_date"], hist["detail_read"]) == (
        "2026-09-01T08:09:18Z",
        "2026-09-01T08:09:18Z",
        None,
        "false",
    )
    assert hist["sponsor_bioguide_id"] is None and hist["amended_bill_id"] is None
    assert (curr["update_date"], curr["list_update_date"], curr["detail_update_date"], curr["detail_read"]) == (
        "2026-09-17T00:00:00Z",
        "2026-09-16T08:09:18Z",
        "2026-09-17T00:00:00Z",
        "true",
    )
    assert curr["sponsor_bioguide_id"] == "S002" and curr["amended_bill_id"] == "119-hr-2"

    # Unchanged rerun adds no duplicates and reuses held details without re-fetching.
    prior_scratch_path(tmp_path, "amendments").write_bytes(out1.read_bytes())
    r2 = _AmendmentsStubReader(
        passes=[([hamdt_t2, samdt_t1], 2)],
        details={},
    )
    out2 = build_amendments(tmp_path, reader=r2, since=None, download_prior=no_download)
    assert r2.detail_urls == []
    assert len(pq.read_table(out2).to_pylist()) == 3

    # Older-source replay (only T1 + T0 observed) never clobbers T3 current state and keeps T0 list-only.
    prior_scratch_path(tmp_path, "amendments").write_bytes(out2.read_bytes())
    hamdt_t0 = {**RETAINED_HAMDT_258_T1, "purpose": "Earlier draft at T0", "updateDate": "2026-08-15T00:00:00Z"}
    r3 = _AmendmentsStubReader(
        passes=[([hamdt_t1, hamdt_t0], 1)],
        details={},
    )
    out3 = build_amendments(
        tmp_path,
        reader=r3,
        since=None,
        download_prior=no_download,
    )
    assert r3.detail_urls == []
    rows3 = pq.read_table(out3).to_pylist()
    assert len(rows3) == 4
    current3 = select_current_rows(rows3, "amendments")
    assert set(current3) == {("119-hamdt-258",), ("119-samdt-6769",)}
    assert current3[("119-hamdt-258",)]["update_date"] == "2026-09-17T00:00:00Z"
    assert current3[("119-hamdt-258",)]["sponsor_bioguide_id"] == "S002"


def test_amendments_list_to_detail_completion_coalesces_and_same_date_conflict_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)

    # Run 1: capture list-only with max_details=0.
    r1 = _AmendmentsStubReader(passes=[([RETAINED_HAMDT_258_T1], 1)], details={})
    out1 = build_amendments(tmp_path, reader=r1, max_details=0, download_prior=no_download)
    (row1,) = pq.read_table(out1).to_pylist()
    assert row1["detail_read"] == "false"
    list_digest = row1["source_revision_sha256"]

    # Run 2: resume detail capture at unchanged effective date -> coalesces "false" -> "true" with 1 row.
    detail = _amendment_detail(bioguide="S001", bill=(119, "HR", "1"))
    prior_scratch_path(tmp_path, "amendments").write_bytes(out1.read_bytes())
    r2 = _AmendmentsStubReader(passes=[([], 0)], details={"119-hamdt-258": detail})
    out2 = build_amendments(tmp_path, reader=r2, max_details=1, download_prior=no_download)
    (row2,) = pq.read_table(out2).to_pylist()
    assert row2["detail_read"] == "true"
    assert row2["update_date"] == row1["update_date"]
    assert row2["source_revision_sha256"] == revision_sha256(
        "amendments", list_sha256=list_digest, detail_record=detail
    )

    # Conflicting same-date list mutation refuses without inventing a winner.
    prior_scratch_path(tmp_path, "amendments").write_bytes(out2.read_bytes())
    mutated = {**RETAINED_HAMDT_258_T1, "purpose": "Silently altered same timestamp"}
    r3 = _AmendmentsStubReader(passes=[([mutated], 1)], details={})
    with pytest.raises(ValueError, match="conflicting same-date"):
        build_amendments(tmp_path, reader=r3, download_prior=no_download)


def test_amendments_pre_revision_prior_refuses_explicitly_without_fetching(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    _write_pre_revision_prior(
        tmp_path,
        "amendments",
        [{
            "amendment_id": "119-hamdt-258",
            "congress": "119",
            "amendment_type": "hamdt",
            "amendment_number": "258",
            "update_date": "2026-09-01T08:09:18Z",
        }],
    )

    class FailingReader(PageStubReader):
        def records(self, route, url, *, max_pages=100):
            raise AssertionError("Must refuse pre-revision prior before touching network")

    with pytest.raises(ValueError, match="rebuild from selected originals"):
        build_amendments(tmp_path, reader=FailingReader(), download_prior=no_download)

    with pytest.raises(ValueError, match="rebuild from selected originals"):
        as_builder_input("amendments", [prior_scratch_path(tmp_path, "amendments")], tmp_path / "out.parquet")


def test_amendments_downstream_scorecard_and_explorer_select_single_current_row(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)

    t1 = dict(RETAINED_HAMDT_258_T1)
    t2 = {**RETAINED_HAMDT_258_T1, "purpose": "Moved target at T2", "updateDate": "2026-09-16T08:09:18Z"}
    out = build_amendments(
        tmp_path,
        reader=_AmendmentsStubReader(
            passes=[([t1, t2], 1)],
            details={"119-hamdt-258": _amendment_detail(bioguide="S001", bill=(119, "HR", "1"))},
        ),
        download_prior=no_download,
    )
    rows = pq.read_table(out).to_pylist()
    assert len(rows) == 2

    # Build scorecard links over full multi-revision rows: only 1 resolved item link for 119-hamdt-258.
    inputs, pins = _minimal_scorecard_bundle(rows)
    resolved = resolve_scorecard_links(
        {k: inputs[k] for k in ("scorecards", "scorecard_members", "scorecard_items")},
        {k: inputs[k] for k in ("members", "member_terms", "congress_bills", "amendments", "roll_call_votes")},
        pins,
    )
    item_links = resolved["scorecard_item_links"]
    assert len(item_links) == 1
    assert item_links[0]["amendment_id"] == "119-hamdt-258"
    assert item_links[0]["resolution_status"] == "resolved"

    # Conflicting same-date amendments refuse inside scorecard resolver too.
    conflict_rows = [
        rows[0],
        {**rows[0], "source_revision_sha256": "sha256:" + "f" * 64, "purpose": "conflict"},
    ]
    bad_inputs, bad_pins = _minimal_scorecard_bundle(conflict_rows)
    with pytest.raises(ValueError, match="conflicting same-date"):
        resolve_scorecard_links(
            {k: bad_inputs[k] for k in ("scorecards", "scorecard_members", "scorecard_items")},
            {k: bad_inputs[k] for k in ("members", "member_terms", "congress_bills", "amendments", "roll_call_votes")},
            bad_pins,
        )

    # Published native resolver reader collapses multi-revision amendments while checking total parquet rows.
    pub = tmp_path / "amendments.public.parquet"
    to_public("amendments", out, pub)
    raw_bytes = pub.read_bytes()
    amdt_sha = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
    snap = {
        "families": {
            "amendments": {
                "prefix": "generations/amendments/test",
                "tables": {
                    "amendments.parquet": {"sha256": amdt_sha, "byteSize": len(raw_bytes), "rows": len(rows)}
                },
            }
        }
    }
    native_rows = read_published_native_resolver_rows(snap, "amendments", [pub])
    assert native_rows == [{"amendment_id": "119-hamdt-258", "amended_bill_id": "119-hr-1"}]

    # Explorer navigation declarations expose currentSelection metadata & DuckDB target lookup returns 1 row.
    vote_amdt = next(s for s in declarations() if s["id"] == "vote_amendments")
    assert vote_amdt["targets"][0]["currentSelection"]["logicalKey"] == ["amendment_id"]
    with duckdb.connect() as con:
        con.execute(f"CREATE TABLE amendments AS SELECT * FROM read_parquet('{out}')")
        hits = lookup_current_targets(con, "amendments", ("amendment_id",), ("119-hamdt-258",))
        assert len(hits) == 1 and hits[0]["update_date"] == "2026-09-16T08:09:18Z"
        con.execute(
            "INSERT INTO amendments SELECT * REPLACE ('sha256:' || repeat('e', 64) AS source_revision_sha256) "
            "FROM amendments WHERE update_date = '2026-09-16T08:09:18Z'"
        )
        with pytest.raises(duckdb.Error, match="conflicting same-date"):
            lookup_current_targets(con, "amendments", ("amendment_id",), ("119-hamdt-258",))


# --------------------------------------------------------------------------- #
# Nominations & Treaties (ss-l2dt): revisions, relationships, partitions,
# windowing, unread priors, DuckDB relationship views & Explorer lookup.
# --------------------------------------------------------------------------- #
def test_nominations_retains_revisions_and_isolates_older_relationships_and_views(tmp_path: Path):
    listed = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"]
    pn_1273_t1 = {**listed[0], "description": "Initial nomination description", "updateDate": "2026-09-14T10:00:00-04:00"}
    pn_1273_t2 = dict(listed[0])  # 2026-09-19T11:00:27Z (strictly newer than 14:00Z on Sep 14)
    pn_937 = dict(listed[1])  # 2026-09-18T11:00:36Z

    reader1 = _NominationTreatyReader(
        list_passes={"nomination/119": [([pn_1273_t1, pn_1273_t1], 2), ([pn_1273_t2, pn_937], 2)]},
        details={
            "nomination/119/1273-8": pn_1273_t2,
            "nomination/119/937-10": pn_937,
        },
        committees={
            "nomination/119/1273-8": [{"systemCode": "ssfr00", "name": "Foreign Relations"}],
            "nomination/119/937-10": [],
        },
        hearings={
            "nomination/119/1273-8": [{"citation": "S.Hrg. 119-101", "chamber": "Senate", "jacketNumber": 99001}],
            "nomination/119/937-10": [],
        },
    )
    out1 = build_nominations(tmp_path, reader=reader1, congresses=[119], max_details=1, download_prior=no_download)
    rows1 = pq.read_table(out1).to_pylist()
    # 3 physical rows: PN1273-8 T1 (historical list-only), PN1273-8 T2 (detail read), PN937-10 (deferred -> detail_read=false).
    assert len(rows1) == 3
    by_pn1273 = sorted((r for r in rows1 if r["citation"] == "PN1273-8"), key=lambda r: r["update_date"])
    assert len(by_pn1273) == 2
    old_1273, cur_1273 = by_pn1273
    assert old_1273["detail_read"] == "false"
    assert old_1273["committees_json"] is None and old_1273["hearings_json"] is None
    assert cur_1273["detail_read"] == "true"
    assert cur_1273["nomination_id"] == "119-pn-1273-8"
    assert json.loads(cur_1273["committees_json"])[0]["systemCode"] == "ssfr00"
    assert len(reader1.detail_calls) == 3  # detail + committees + hearings strictly for current PN1273-8 only

    pn937_run1 = next(r for r in rows1 if r["citation"] == "PN937-10")
    assert pn937_run1["detail_read"] == "false"
    list_sha_937 = pn937_run1["source_revision_sha256"]

    # _held_revision_rows + _windows + _unread_prior_nominations operate on single current row per logical key.
    prior_file = prior_scratch_path(tmp_path, "nominations")
    prior_file.write_bytes(out1.read_bytes())
    held, _ = _held_revision_rows(prior_file, INDEX_SPECS["nominations"])
    assert set(held) == {("119", "PN1273-8"), ("119", "PN937-10")}
    assert held[("119", "PN1273-8")].stamp == "2026-09-19T11:00:27Z"
    assert _windows(held, [119, 118], table="nominations") == {}
    unread = _unread_prior_nominations(prior_file, held, frozenset(), [119], {("119", "PN1273-8")})
    assert [u.key for u in unread] == [("119", "PN937-10")]

    # Run 2: PN937-10 not in empty list walk -> drained cleanly via _unread_prior_nominations, matching single-pass digest!
    reader2 = _NominationTreatyReader(list_passes={"nomination/119": [([], 0)]}, details={"nomination/119/937-10": pn_937},
                                      committees={"nomination/119/937-10": []}, hearings={"nomination/119/937-10": []})
    out2 = build_nominations(tmp_path, reader=reader2, congresses=[119], max_details=5, download_prior=no_download)
    rows2 = pq.read_table(out2).to_pylist()
    assert len(rows2) == 3
    pn937_run2 = next(r for r in rows2 if r["citation"] == "PN937-10")
    assert pn937_run2["detail_read"] == "true"
    assert pn937_run2["committees_json"] == "[]" and pn937_run2["hearings_json"] == "[]"
    assert pn937_run2["source_revision_sha256"] == revision_sha256(
        "nominations", list_sha256=list_sha_937, detail_record={**pn_937, "committee_records": [], "hearing_records": []}
    )

    # Older replay does not clobber current or fetch older detail.
    prior_file.write_bytes(out2.read_bytes())
    older_1273 = {**pn_1273_t1, "description": "Even older snapshot", "updateDate": "2026-09-10T00:00:00Z"}
    reader3 = _NominationTreatyReader(list_passes={"nomination/119": [([older_1273], 1)]})
    out3 = build_nominations(tmp_path, reader=reader3, congresses=[119], max_details=5, download_prior=no_download)
    assert reader3.detail_calls == []
    rows3 = pq.read_table(out3).to_pylist()
    assert len(rows3) == 4
    assert select_current_rows(rows3, "nominations")[("119", "PN1273-8")]["update_date"] == "2026-09-19T11:00:27Z"

    # Relationship views (nomination_committees, nomination_hearings) expand ONLY current rows (and support field_states).
    nom_specs = [s for s in array_sql_relationships() if s.source_table == "nominations"]
    with duckdb.connect() as con:
        con.execute(f"CREATE TABLE nominations AS SELECT * FROM read_parquet('{out3}')")
        res = install_arrays(con, ("nominations",), nom_specs)
        assert res["nomination_committees_occurrences"]["status"] == "available"
        assert res["nomination_committees_occurrences"]["metadata"]["column_lineage"]["congress"] == ["nominations", "congress"]
        comm_rows = con.execute("SELECT citation, target_key FROM nomination_committees_pairs ORDER BY citation").fetchall()
        assert comm_rows == [("PN1273-8", "ssfr00")]
        hear_rows = con.execute("SELECT citation, target_key FROM nomination_hearings_pairs ORDER BY citation").fetchall()
        assert hear_rows == [("PN1273-8", "119:senate:99001")]
        states = con.execute(
            "SELECT citation, field_state FROM nomination_committees_field_states ORDER BY citation"
        ).fetchall()
        assert states == [("PN1273-8", "stated"), ("PN937-10", "stated_empty")]

        # Explorer lookup returns 1 current row and refuses same-date conflicts.
        assert len(lookup_current_targets(con, "nominations", ("congress", "citation"), ("119", "PN1273-8"))) == 1
        con.execute(
            "INSERT INTO nominations SELECT * REPLACE ('sha256:' || repeat('d', 64) AS source_revision_sha256) "
            "FROM nominations WHERE citation = 'PN1273-8' AND update_date = '2026-09-19T11:00:27Z'"
        )
        with pytest.raises(duckdb.Error, match="conflicting same-date"):
            lookup_current_targets(con, "nominations", ("congress", "citation"), ("119", "PN1273-8"))


def test_treaties_retains_revisions_keeps_partitions_list_only_and_refuses_conflicts(tmp_path: Path):
    listed = json.loads((FIXTURES / "treaty-119.json").read_text())["treaties"]
    d1 = json.loads((FIXTURES / "treaty-119-1.json").read_text())["treaty"][0]
    d2 = json.loads((FIXTURES / "treaty-119-2.json").read_text())["treaty"][0]

    t1_old = {**listed[1], "topic": "Old Assistance", "updateDate": "2025-01-10T00:00:00Z"}
    t1_cur = dict(listed[1])
    t_part = {
        "congressConsidered": None,
        "congressReceived": 119,
        "number": 10,
        "parts": {},
        "suffix": "A",
        "topic": "Partitioned Protocol",
        "transmittedDate": "2026-09-15T00:00:00Z",
        "updateDate": "2026-09-16T00:00:00Z",
        "url": "https://api.congress.gov/v3/treaty/119/10/A?format=json",
    }
    reader1 = _NominationTreatyReader(
        list_passes={"treaty/119": [([t1_old, t1_old, t_part], 3), ([t1_cur, listed[0], t_part], 3)]},
        details={
            "treaty/119/1": {**d1, "updateDate": "2025-02-01T00:00:00Z"},
            "treaty/119/2": d2,
        },
    )
    out1 = build_treaties(tmp_path, reader=reader1, congresses=[119], max_details=10, download_prior=no_download)
    rows1 = pq.read_table(out1).to_pylist()
    # 4 rows: treaty 1 old (list-only), treaty 1 cur (detail-read at 2025-02-01), treaty 2 (detail-read), treaty 10-A (list-only).
    assert len(rows1) == 4
    assert sorted(reader1.detail_calls) == ["treaty/119/1", "treaty/119/2"]
    part_row = next(r for r in rows1 if r["suffix"] == "A")
    assert (part_row["treaty_id"], part_row["detail_read"], part_row["package_id"]) == ("119-10-A", "false", None)
    cur_t1 = max((r for r in rows1 if r["number"] == "1" and r["suffix"] == ""), key=lambda r: r["update_date"])
    assert (cur_t1["update_date"], cur_t1["list_update_date"], cur_t1["detail_update_date"], cur_t1["detail_read"]) == (
        "2025-02-01T00:00:00Z",
        "2025-01-15T00:18:16Z",
        "2025-02-01T00:00:00Z",
        "true",
    )

    # Identical rerun adds zero rows and zero detail fetches (and treaty 10-A stays list-only held).
    prior_scratch_path(tmp_path, "treaties").write_bytes(out1.read_bytes())
    reader2 = _NominationTreatyReader(list_passes={"treaty/119": [([t1_cur, listed[0], t_part], 3)]})
    out2 = build_treaties(tmp_path, reader=reader2, congresses=[119], max_details=10, download_prior=no_download)
    assert reader2.detail_calls == []
    assert len(pq.read_table(out2).to_pylist()) == 4

    # Explorer lookup over treaties by both composite logical key AND vote_treaty treaty_id selects 1 current row.
    with duckdb.connect() as con:
        con.execute(f"CREATE TABLE treaties AS SELECT * FROM read_parquet('{out2}')")
        hit_comp = lookup_current_targets(con, "treaties", ("congress_received", "number", "suffix"), ("119", "1", ""))
        hit_tid = lookup_current_targets(con, "treaties", ("treaty_id",), ("119-1",))
        assert len(hit_comp) == 1 and len(hit_tid) == 1
        assert hit_comp[0]["update_date"] == "2025-02-01T00:00:00Z"

    # Same-date conflicting list observation refuses explicitly.
    prior_scratch_path(tmp_path, "treaties").write_bytes(out2.read_bytes())
    bad_part = {**t_part, "topic": "Tampered topic at same timestamp"}
    reader3 = _NominationTreatyReader(list_passes={"treaty/119": [([bad_part], 1)]})
    with pytest.raises(ValueError, match="conflicting same-date"):
        build_treaties(tmp_path, reader=reader3, congresses=[119], max_details=10, download_prior=no_download)


def test_pre_revision_nominations_and_treaties_priors_refuse_everywhere(tmp_path: Path):
    for table, row in (
        ("nominations", {"nomination_id": "119-pn-1", "citation": "PN1", "congress": "119", "update_date": "2026-09-01T00:00:00Z", "detail_read": "true"}),
        ("treaties", {"treaty_id": "119-1", "congress_received": "119", "number": "1", "suffix": "", "update_date": "2026-09-01T00:00:00Z", "detail_read": "true"}),
    ):
        prior = _write_pre_revision_prior(tmp_path, table, [row])
        with pytest.raises(ValueError, match="rebuild from selected originals"):
            as_builder_input(table, [prior], tmp_path / f"{table}.out.parquet")

    # Non-revision index table preserves pre-revision compatibility without error.
    with pytest.raises(ValueError, match="rebuild from selected originals"):
        build_treaties(tmp_path, reader=FixtureReader(), congresses=[119], download_prior=no_download)


def test_merge_table_refuses_corrupt_prior_and_same_date_conflict(tmp_path: Path):
    good = {
        c: None for c in INPUT_COLUMNS["treaties"]
    } | {
        "treaty_id": "119-1",
        "congress_received": "119",
        "number": "1",
        "suffix": "",
        "update_date": "2026-09-15T00:33:28Z",
        "list_update_date": "2026-09-15T00:33:28Z",
        "detail_update_date": None,
        "detail_read": "true",
        "source_revision_sha256": "sha256:" + "1" * 64,
        "topic": "Taxation",
    }
    out = merge_table(
        tmp_path,
        name="treaties",
        columns=INPUT_COLUMNS["treaties"],
        identity=IDENTITIES["treaties"],
        version_column="update_date",
        rows=[good],
        remote_key="treaties.parquet",
        download_prior=no_download,
        prior_present=False,
    )
    prior_scratch_path(tmp_path, "treaties").write_bytes(out.read_bytes())

    conflict = {**good, "source_revision_sha256": "sha256:" + "2" * 64, "topic": "Different topic"}
    with pytest.raises(ValueError, match="conflicting same-date"):
        merge_table(
            tmp_path,
            name="treaties",
            columns=INPUT_COLUMNS["treaties"],
            identity=IDENTITIES["treaties"],
            version_column="update_date",
            rows=[conflict],
            remote_key="treaties.parquet",
            download_prior=no_download,
            prior_present=True,
        )
    # Smoke check Journal import stays used for shared evidence helper coverage.
    assert Journal().events == []


def test_compatible_list_observation_ignores_rederived_nomination_columns():
    listed = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"]
    rec = dict(listed[0])
    from spicy_docs.schemas.congress_index_tables import shape_nomination

    list_row = shape_nomination(rec, None)
    list_row["update_date"] = rec["updateDate"]
    list_row["list_update_date"] = rec["updateDate"]
    list_row["detail_update_date"] = None
    list_row["detail_read"] = "false"
    list_row["source_revision_sha256"] = list_record_sha256("nominations", rec)

    held_row = {
        **list_row,
        "detail_read": "true",
        "source_revision_sha256": revision_sha256(
            "nominations",
            list_record=rec,
            detail_record={**rec, "committee_records": [], "hearing_records": []},
        ),
        # Simulate post-merge _rederive_civilian changing derived columns on held_row.
        "is_civilian": "false" if list_row.get("is_civilian") != "false" else "true",
        "nomination_id": "rederived-override",
    }
    assert compatible_list_observation("nominations", held_row, list_row)

    mutated = {**list_row, "description": "Silently mutated list description"}
    assert not compatible_list_observation("nominations", held_row, mutated)


def test_nominations_earlier_congress_unevidenced_reread_uses_walk_and_skips_unread_helper(tmp_path: Path):
    listed_119 = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"]
    pn5 = {**listed_119[0], "congress": 118, "citation": "PN5", "number": 5, "partNumber": None, "updateDate": "2024-02-01T00:00:00Z"}
    pn10 = {**listed_119[0], "congress": 118, "citation": "PN10", "number": 10, "partNumber": None, "updateDate": "2024-05-10T00:00:00Z"}
    pn20 = {**listed_119[1], "congress": 118, "citation": "PN20", "number": 20, "partNumber": None, "updateDate": "2024-06-20T00:00:00Z"}
    comm = [{"systemCode": "ssju00", "name": "Judiciary"}]

    from spicy_docs.schemas.congress_index_tables import shape_nomination

    def _row_for(rec, detail_read: bool):
        detail = {**rec, "committee_records": comm, "hearing_records": []} if detail_read else None
        row = shape_nomination(rec, detail)
        row["update_date"] = rec["updateDate"]
        row["list_update_date"] = rec["updateDate"]
        row["detail_update_date"] = None
        row["detail_read"] = "true" if detail_read else "false"
        row["source_revision_sha256"] = revision_sha256("nominations", list_record=rec, detail_record=detail)
        return row

    prior_rows = [_row_for(pn5, False), _row_for(pn10, True), _row_for(pn20, True)]
    prior_file = prior_scratch_path(tmp_path, "nominations")
    pq.write_table(
        pa.Table.from_pylist(prior_rows, schema=pa.schema([(c, pa.string()) for c in INPUT_COLUMNS["nominations"]])),
        prior_file,
    )

    held, _ = _held_revision_rows(prior_file, INDEX_SPECS["nominations"])
    assert _windows(held, [118], unevidenced=frozenset(), table="nominations") == {118: "2024-06-18T23:59:59Z"}
    assert _windows(held, [118], unevidenced={("118", "PN10")}, table="nominations") == {118: "2024-05-08T23:59:59Z"}
    unread = _unread_prior_nominations(prior_file, held, {("118", "PN10")}, [118], set())
    assert [u.key for u in unread] == [("118", "PN5")]

    class _EarlierCongressJournalReader(PageStubReader):
        def __init__(self, records_118):
            super().__init__()
            self.records_118 = list(records_118)
            self.detail_calls: list[str] = []

        def records(self, route, url, *, max_pages=100):
            self.urls.append(url)
            path = url.split("/v3/", 1)[1].split("?", 1)[0]
            if route.name == "nomination":
                from urllib.parse import parse_qs, urlparse

                from_dt = parse_qs(urlparse(url).query).get("fromDateTime", [None])[0]
                kept = [r for r in self.records_118 if not from_dt or str(r["updateDate"]) >= from_dt]
                return iter((SimpleNamespace(records=tuple(kept), declared_count=len(kept)),))
            self.detail_calls.append(path)
            by_cit = {r["citation"]: r for r in (pn5, pn10, pn20)}
            cit = "PN" + path.split("/")[2]
            if route.name == "nomination-detail":
                return iter((SimpleNamespace(records=(by_cit[cit],), declared_count=None),))
            if route.name == "nomination-committees":
                return iter((SimpleNamespace(records=tuple(comm), declared_count=len(comm)),))
            if route.name == "nomination-hearings":
                return iter((SimpleNamespace(records=(), declared_count=0),))
            raise AssertionError(f"Unexpected route {route.name}")

    # 1. If the publisher omits an unevidenced read row from the list, _unread_prior_nominations must not
    # synthesize it with a combined digest; it remains safely in unevidenced without crashing merge_table.
    dropped_dir = tmp_path / "dropped"
    dropped_dir.mkdir()
    prior_scratch_path(dropped_dir, "nominations").write_bytes(prior_file.read_bytes())
    dropped_journal = Journal()
    dropped_reader = _EarlierCongressJournalReader([pn20])
    out_dropped = build_nominations(
        dropped_dir, reader=dropped_reader, congresses=[118], max_details=10, download_prior=no_download, evidence=dropped_journal
    )
    assert dropped_journal.selection["unevidenced"] == [["118", "PN10"]]
    assert all(r["detail_read"] == "true" for r in pq.read_table(out_dropped).to_pylist())

    # 2. When PN10 is listed within the widened window, _walk provides genuine list_record_sha256 and re-reads cleanly.
    journal = Journal()
    reader = _EarlierCongressJournalReader([pn5, pn10, pn20])
    out = build_nominations(
        tmp_path, reader=reader, congresses=[118], max_details=10, download_prior=no_download, evidence=journal
    )
    rows = pq.read_table(out).to_pylist()
    assert len(rows) == 3 and all(r["detail_read"] == "true" for r in rows)
    assert journal.selection["unevidenced"] == []
    assert journal.selection["outcomes"] == {"read": 1, "reread": 2}


def test_public_roundtrip_as_builder_input_preserves_compatibility_and_catches_mutations(tmp_path: Path):
    """Public ``to_public`` -> ``as_builder_input`` round-trips must stay compatible on unchanged re-reads and still fail on real same-date mutations."""
    from spicy_docs.schemas.congress_index_tables import shape_nomination, shape_treaty
    from spicy_regs.transforms.build_amendments import _shape_revision_row as _shape_amendment_revision_row

    def _roundtrip(dataset: str, row: dict[str, Any]) -> dict[str, Any]:
        src = tmp_path / f"{dataset}_src.parquet"
        pub = tmp_path / f"{dataset}_pub.parquet"
        rt = tmp_path / f"{dataset}_rt.parquet"
        cols = INPUT_COLUMNS[dataset]
        pq.write_table(
            pa.Table.from_pylist([{c: row.get(c) for c in cols}], schema=pa.schema([(c, pa.string()) for c in cols])),
            src,
        )
        to_public(dataset, src, pub)
        as_builder_input(dataset, [pub], rt)
        return pq.read_table(rt).to_pylist()[0]

    # 1. Amendments: ``url`` is dropped by to_public (None on as_builder_input); unchanged re-list passes (both detail<=list and detail>list), mutation fails.
    a_list = dict(RETAINED_HAMDT_258_T1)
    a_det_same = {**a_list, "sponsors": [{"bioguideId": "A000001"}], "amendedBill": {"congress": 119, "type": "HR", "number": "1"}}
    a_det_newer = {**a_det_same, "updateDate": "2026-09-16T08:09:18Z"}
    a_ld = list_record_sha256("amendments", a_list)
    a_row_list = _shape_amendment_revision_row(a_list, list_digest=a_ld, detail_record=None)
    a_row_det_same = _shape_amendment_revision_row(a_list, list_digest=a_ld, detail_record=a_det_same)
    a_row_det_newer = _shape_amendment_revision_row(a_list, list_digest=a_ld, detail_record=a_det_newer)
    rt_a_same = _roundtrip("amendments", a_row_det_same)
    rt_a_newer = _roundtrip("amendments", a_row_det_newer)
    rt_a_list = _roundtrip("amendments", a_row_list)
    assert rt_a_same["url"] is None
    assert compatible_list_observation("amendments", rt_a_same, a_row_list)
    assert compatible_list_observation("amendments", rt_a_newer, a_row_list)
    assert compatible_list_to_detail_completion("amendments", rt_a_list, a_row_det_same)
    a_mutated = _shape_amendment_revision_row({**a_list, "description": "Silently mutated"}, list_digest=a_ld, detail_record=None)
    assert not compatible_list_observation("amendments", rt_a_same, a_mutated)
    assert not compatible_list_observation("amendments", rt_a_newer, a_mutated)

    # 2. Nominations: ``url`` dropped + ``nomination_type_json`` projected through is_civilian/is_military (civilian & military).
    n_base = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"][0]
    for nom_type, mutated_type in [
        ({"isCivilian": True, "isMilitary": False}, {"isCivilian": False, "isMilitary": True}),
        ({"isMilitary": True}, {"isCivilian": True, "isMilitary": False}),
    ]:
        n_list = {**n_base, "nominationType": nom_type}
        n_det = {**n_list, "committee_records": [{"systemCode": "ssfr00"}], "hearing_records": []}
        n_ld = list_record_sha256("nominations", n_list)
        n_row_list = {
            **shape_nomination(n_list, None),
            "update_date": n_list["updateDate"],
            "list_update_date": n_list["updateDate"],
            "detail_update_date": None,
            "detail_read": "false",
            "source_revision_sha256": n_ld,
        }
        n_row_det = {
            **shape_nomination(n_list, n_det),
            "update_date": n_list["updateDate"],
            "list_update_date": n_list["updateDate"],
            "detail_update_date": n_list["updateDate"],
            "detail_read": "true",
            "source_revision_sha256": revision_sha256("nominations", list_sha256=n_ld, detail_record=n_det),
        }
        rt_n_list = _roundtrip("nominations", n_row_list)
        rt_n_det = _roundtrip("nominations", n_row_det)
        assert rt_n_det["url"] is None
        assert compatible_list_observation("nominations", rt_n_det, n_row_list)
        assert compatible_list_to_detail_completion("nominations", rt_n_list, n_row_det)
        n_mut = {**n_row_list, **shape_nomination({**n_list, "nominationType": mutated_type}, None)}
        assert not compatible_list_observation("nominations", rt_n_det, n_mut)

    # 3. Treaties: ``url``/``package_id_rule``/``actions_url`` dropped + ``parts_json`` ({} -> None, {count, urls} -> {count}).
    t_base = next(t for t in json.loads((FIXTURES / "treaty-119.json").read_text())["treaties"] if str(t["number"]) == "1")
    t_det_base = json.loads((FIXTURES / "treaty-119-1.json").read_text())["treaty"][0]
    for parts_val, mutated_parts in [
        ({}, {"count": 2}),
        ({"count": 2, "urls": ["https://api.congress.gov/v3/treaty/119/1/A"]}, {"count": 3}),
    ]:
        t_list = {**t_base, "parts": parts_val}
        t_det = {**t_det_base, "parts": parts_val}
        t_ld = list_record_sha256("treaties", t_list)
        t_row_list = {
            **shape_treaty(t_list, None),
            "update_date": t_list["updateDate"],
            "list_update_date": t_list["updateDate"],
            "detail_update_date": None,
            "detail_read": "false",
            "source_revision_sha256": t_ld,
        }
        t_row_det = {
            **shape_treaty(t_list, t_det),
            "update_date": t_list["updateDate"],
            "list_update_date": t_list["updateDate"],
            "detail_update_date": t_det["updateDate"],
            "detail_read": "true",
            "source_revision_sha256": revision_sha256("treaties", list_sha256=t_ld, detail_record=t_det),
        }
        rt_t_list = _roundtrip("treaties", t_row_list)
        rt_t_det = _roundtrip("treaties", t_row_det)
        assert rt_t_det["url"] is None and rt_t_det["package_id_rule"] is None
        assert compatible_list_observation("treaties", rt_t_det, t_row_list)
        assert compatible_list_to_detail_completion("treaties", rt_t_list, t_row_det)
        t_mut = {**t_row_list, **shape_treaty({**t_list, "parts": mutated_parts}, None)}
        assert not compatible_list_observation("treaties", rt_t_det, t_mut)


def test_amendments_frozen_list_update_date_latest_action_probe_idempotency_and_fail_closed(tmp_path: Path, monkeypatch):
    """Discovery A: frozen list.updateDate + advancing latestAction probes /detail, stays idempotent, and fails closed on non-latestAction or unchanged detail."""
    import httpx
    from spicy_docs.transport.http import RetryableHTTPStatusError

    monkeypatch.setenv("CONGRESS_CONGRESSES", "119")
    monkeypatch.setenv("AMENDMENTS_SINCE", "2026-11-10")
    monkeypatch.setenv("AMENDMENTS_UNTIL", "2026-11-20")

    frozen_ts = "2026-11-12T16:45:47Z"
    rev1_list = {
        "congress": 119,
        "type": "SAMDT",
        "number": "6890",
        "purpose": "Original purpose",
        "description": "Original description",
        "latestAction": {"actionDate": "2026-11-11", "text": "Considered by Senate."},
        "updateDate": frozen_ts,
        "url": "https://api.congress.gov/v3/amendment/119/samdt/6890?format=json",
    }
    rev1_detail = {
        "congress": 119,
        "type": "SAMDT",
        "number": "6890",
        "purpose": "Original purpose",
        "updateDate": "2026-11-12T16:45:48Z",
        "sponsors": [{"bioguideId": "S000001", "fullName": "Sen. Alpha", "party": "D"}],
        "amendedBill": {"congress": 119, "type": "S", "number": "100"},
    }
    rev2_list = {
        **rev1_list,
        "latestAction": {"actionDate": "2026-11-16", "text": "SA 6890 fell when SA 6889 fell."},
    }
    rev2_detail = {
        **rev1_detail,
        "updateDate": "2026-11-17T12:08:48Z",
        "latestAction": {"actionDate": "2026-11-16", "text": "SA 6890 fell when SA 6889 fell."},
    }

    def _roundtrip_prior(src_parquet: Path, target_dir: Path) -> None:
        pub = target_dir / "pub_amendments.parquet"
        to_public("amendments", src_parquet, pub)
        as_builder_input("amendments", [pub], prior_scratch_path(target_dir, "amendments"))

    # Day 1: capture Rev 1 (list at 16:45:47Z, detail at 16:45:48Z).
    day1_dir = tmp_path / "day1"
    day1_dir.mkdir()
    r1 = _AmendmentsStubReader([([rev1_list], 1)], {"119-samdt-6890": rev1_detail})
    out1 = build_amendments(day1_dir, reader=r1, download_prior=no_download)
    rows1 = pq.read_table(out1).to_pylist()
    assert len(rows1) == 1
    assert rows1[0]["update_date"] == "2026-11-12T16:45:48Z"
    assert rows1[0]["list_update_date"] == frozen_ts
    assert rows1[0]["detail_read"] == "true"

    # Day 5a: max_details=0 deferral keeps Rev 1 untouched and never emits a conflicting list-only stub.
    day5_defer = tmp_path / "day5_defer"
    day5_defer.mkdir()
    _roundtrip_prior(out1, day5_defer)
    r5_defer = _AmendmentsStubReader([([rev2_list], 1)], {"119-samdt-6890": rev2_detail})
    out5_defer = build_amendments(day5_defer, reader=r5_defer, max_details=0, download_prior=no_download)
    assert r5_defer.detail_urls == []
    rows5_defer = pq.read_table(out5_defer).to_pylist()
    assert len(rows5_defer) == 1
    assert rows5_defer[0]["update_date"] == "2026-11-12T16:45:48Z"
    assert rows5_defer[0]["detail_read"] == "true"

    # Day 5b: 5xx refusal on frozen-list probe preserves Rev 1 while healthy sibling succeeds.
    sibling_list = {
        "congress": 119,
        "type": "SAMDT",
        "number": "6891",
        "purpose": "Sibling",
        "description": "Sibling desc",
        "latestAction": {"actionDate": "2026-11-16", "text": "Agreed"},
        "updateDate": "2026-11-16T01:00:00Z",
        "url": "https://api.congress.gov/v3/amendment/119/samdt/6891?format=json",
    }
    sibling_detail = {
        "congress": 119,
        "type": "SAMDT",
        "number": "6891",
        "updateDate": "2026-11-16T01:00:01Z",
        "sponsors": [{"bioguideId": "S000002"}],
    }

    class _5xxFrozenReader(_AmendmentsStubReader):
        def records(self, route, url, *, max_pages=100):
            if route.name == "amendment-detail" and "/6890" in url:
                self.detail_urls.append(url)
                req = httpx.Request("GET", url)
                resp = httpx.Response(500, request=req)
                raise RetryableHTTPStatusError("500 Server Error", request=req, response=resp)
            return super().records(route, url, max_pages=max_pages)

    day5_5xx = tmp_path / "day5_5xx"
    day5_5xx.mkdir()
    _roundtrip_prior(out1, day5_5xx)
    r5_5xx = _5xxFrozenReader([([rev2_list, sibling_list], 2)], {"119-samdt-6891": sibling_detail})
    out5_5xx = build_amendments(day5_5xx, reader=r5_5xx, download_prior=no_download)
    rows5_5xx = pq.read_table(out5_5xx).to_pylist()
    r6890_5xx = [r for r in rows5_5xx if r["amendment_id"] == "119-samdt-6890"]
    assert len(r6890_5xx) == 1 and r6890_5xx[0]["detail_read"] == "true"

    # Day 5c: frozen-list probe succeeds when /detail advances updateDate -> retains BOTH Rev 1 and Rev 2!
    day5_ok = tmp_path / "day5_ok"
    day5_ok.mkdir()
    _roundtrip_prior(out1, day5_ok)
    r5_ok = _AmendmentsStubReader([([rev2_list], 1)], {"119-samdt-6890": rev2_detail})
    out5_ok = build_amendments(day5_ok, reader=r5_ok, download_prior=no_download)
    assert len(r5_ok.detail_urls) == 1
    rows5_ok = sorted(pq.read_table(out5_ok).to_pylist(), key=lambda r: r["update_date"])
    assert [r["update_date"] for r in rows5_ok] == ["2026-11-12T16:45:48Z", "2026-11-17T12:08:48Z"]
    assert all(r["detail_read"] == "true" and r["list_update_date"] == frozen_ts for r in rows5_ok)
    assert rows5_ok[1]["latest_action_text"] == "SA 6890 fell when SA 6889 fell."

    # Day 6: idempotent re-list after public round-trip makes ZERO detail API calls!
    day6_dir = tmp_path / "day6"
    day6_dir.mkdir()
    _roundtrip_prior(out5_ok, day6_dir)
    r6 = _AmendmentsStubReader([([rev2_list], 1)], {"119-samdt-6890": rev2_detail})
    out6 = build_amendments(day6_dir, reader=r6, download_prior=no_download)
    assert r6.detail_urls == [], "Day 6 must match Rev 2 at frozen list_update_date with ZERO API calls"
    assert len(pq.read_table(out6).to_pylist()) == 2

    # Fail-closed 1: non-latestAction mutation (purpose changed) at frozen list.updateDate refuses before calling /detail.
    bad_purpose_dir = tmp_path / "bad_purpose"
    bad_purpose_dir.mkdir()
    _roundtrip_prior(out1, bad_purpose_dir)
    r_bad_purpose = _AmendmentsStubReader([([{**rev2_list, "purpose": "Mutated purpose"}], 1)], {"119-samdt-6890": rev2_detail})
    with pytest.raises(ValueError, match="conflicting same-date list revision"):
        build_amendments(bad_purpose_dir, reader=r_bad_purpose, download_prior=no_download)
    assert r_bad_purpose.detail_urls == []

    # Fail-closed 2: latestAction date regression at frozen list.updateDate refuses before calling /detail.
    bad_regress_dir = tmp_path / "bad_regress"
    bad_regress_dir.mkdir()
    _roundtrip_prior(out5_ok, bad_regress_dir)
    regressed_list = {
        **rev2_list,
        "latestAction": {"actionDate": "2026-11-10", "text": "Backdated action"},
    }
    r_bad_regress = _AmendmentsStubReader([([regressed_list], 1)], {"119-samdt-6890": rev2_detail})
    with pytest.raises(ValueError, match="conflicting same-date list revision"):
        build_amendments(bad_regress_dir, reader=r_bad_regress, download_prior=no_download)
    assert r_bad_regress.detail_urls == []

    # Fail-closed 3: frozen-list probe where /detail updateDate did NOT advance fails closed!
    bad_detail_dir = tmp_path / "bad_detail"
    bad_detail_dir.mkdir()
    _roundtrip_prior(out1, bad_detail_dir)
    r_bad_detail = _AmendmentsStubReader([([rev2_list], 1)], {"119-samdt-6890": rev1_detail})
    with pytest.raises(ValueError, match="conflicting same-date list revision"):
        build_amendments(bad_detail_dir, reader=r_bad_detail, download_prior=no_download)


def test_merge_table_coalesces_cross_instant_list_stub_while_preserving_true_multi_revisions(tmp_path: Path):
    """Discovery B: merge_table coalesces prior detail_read='false' stubs at L when detail_read='true' lands at L+1s, without dropping enriched priors or distinct list_update_dates."""
    from spicy_regs.transforms.build_amendments import _shape_revision_row as _shape_amendment_revision_row

    cols = INPUT_COLUMNS["amendments"]
    ident = REVISION_IDENTITIES["amendments"]

    def _mk_list(num: str, ts: str, action: str = "Introduced") -> dict[str, Any]:
        return {
            "congress": 118,
            "type": "SAMDT",
            "number": num,
            "purpose": f"Purpose {num}",
            "description": f"Desc {num}",
            "latestAction": {"actionDate": "2025-05-12", "text": action},
            "updateDate": ts,
            "url": f"https://api.congress.gov/v3/amendment/118/samdt/{num}?format=json",
        }

    def _mk_detail(num: str, ts: str, sponsor: str, action: str | None = None) -> dict[str, Any]:
        det: dict[str, Any] = {
            "congress": 118,
            "type": "SAMDT",
            "number": num,
            "purpose": f"Purpose {num}",
            "updateDate": ts,
            "sponsors": [{"bioguideId": sponsor}],
        }
        if action is not None:
            det["latestAction"] = {"actionDate": "2025-05-12", "text": action}
        return det

    t_list = "2025-05-13T11:06:21Z"
    t_detail_1s = "2025-05-13T11:06:22Z"

    # A: list-only stub at L -> detail at L+1s with same list_update_date=L -> stub MUST coalesce!
    a_list = _mk_list("1", t_list)
    a_ld = list_record_sha256("amendments", a_list)
    a_stub = _shape_amendment_revision_row(a_list, list_digest=a_ld, detail_record=None)
    a_full = _shape_amendment_revision_row(a_list, list_digest=a_ld, detail_record=_mk_detail("1", t_detail_1s, "S001"))

    # B: already detail_read='true' at L+1s -> new detail at L+5d (same list_update_date=L) -> MUST preserve BOTH!
    b_list = _mk_list("2", t_list, action="Considered")
    b_ld = list_record_sha256("amendments", b_list)
    b_rev1 = _shape_amendment_revision_row(b_list, list_digest=b_ld, detail_record=_mk_detail("2", t_detail_1s, "S002"))
    b_list2 = _mk_list("2", t_list, action="Fell")
    b_ld2 = list_record_sha256("amendments", b_list2)
    b_rev2 = _shape_amendment_revision_row(
        b_list2, list_digest=b_ld2, detail_record=_mk_detail("2", "2025-05-18T11:06:22Z", "S002", action="Fell")
    )

    # C: historical list-only stub at EARLIER L0 -> detail at L+1s with list_update_date=L (L != L0) -> MUST preserve BOTH!
    c_list0 = _mk_list("3", "2025-05-01T00:00:00Z", action="Old")
    c_stub0 = _shape_amendment_revision_row(c_list0, list_digest=list_record_sha256("amendments", c_list0), detail_record=None)
    c_list1 = _mk_list("3", t_list, action="New")
    c_ld1 = list_record_sha256("amendments", c_list1)
    c_full1 = _shape_amendment_revision_row(c_list1, list_digest=c_ld1, detail_record=_mk_detail("3", t_detail_1s, "S003"))

    # D: list-only stub at L with incompatible latestAction -> detail at L+5d with newer latestAction -> MUST preserve BOTH!
    d_list0 = _mk_list("4", t_list, action="Step 1")
    d_stub0 = _shape_amendment_revision_row(d_list0, list_digest=list_record_sha256("amendments", d_list0), detail_record=None)
    d_list1 = _mk_list("4", t_list, action="Step 2")
    d_ld1 = list_record_sha256("amendments", d_list1)
    d_full1 = _shape_amendment_revision_row(
        d_list1, list_digest=d_ld1, detail_record=_mk_detail("4", "2025-05-18T00:00:00Z", "S004", action="Step 2")
    )

    # Round-trip prior through to_public -> as_builder_input just like production!
    run1_dir = tmp_path / "run1"
    run1_dir.mkdir()
    out1 = merge_table(
        run1_dir,
        name="amendments",
        columns=cols,
        identity=ident,
        version_column="update_date",
        rows=[a_stub, b_rev1, c_stub0, d_stub0],
        remote_key="amendments.parquet",
        download_prior=no_download,
    )
    run2_dir = tmp_path / "run2"
    run2_dir.mkdir()
    pub1 = run2_dir / "pub1.parquet"
    to_public("amendments", out1, pub1)
    as_builder_input("amendments", [pub1], prior_scratch_path(run2_dir, "amendments"))

    out2 = merge_table(
        run2_dir,
        name="amendments",
        columns=cols,
        identity=ident,
        version_column="update_date",
        rows=[a_full, b_rev2, c_full1, d_full1],
        remote_key="amendments.parquet",
        download_prior=no_download,
    )
    by_id: dict[str, list[dict[str, Any]]] = {}
    for r in pq.read_table(out2).to_pylist():
        by_id.setdefault(r["amendment_id"], []).append(r)

    assert [r["update_date"] for r in by_id["118-samdt-1"]] == [t_detail_1s]
    assert by_id["118-samdt-1"][0]["detail_read"] == "true"
    assert sorted(r["update_date"] for r in by_id["118-samdt-2"]) == [t_detail_1s, "2025-05-18T11:06:22Z"]
    assert sorted(r["update_date"] for r in by_id["118-samdt-3"]) == ["2025-05-01T00:00:00Z", t_detail_1s]
    assert sorted(r["update_date"] for r in by_id["118-samdt-4"]) == [t_list, "2025-05-18T00:00:00Z"]


def test_findings_2_3_5_6_7_strict_stub_coalescing_frozen_clears_midwalk_and_detail_only_digest(
    tmp_path: Path, monkeypatch
):
    """Covers Findings 2, 3, 5, 6, and 7 in core revision modules (nominations/treaties/amendments)."""
    from spicy_docs.schemas.congress_index_tables import shape_nomination, shape_treaty
    from spicy_regs.congress_revisions import (
        compatible_cross_instant_stub_completion,
        is_frozen_amendment_latest_action_advance,
    )
    from spicy_regs.transforms.build_amendments import _shape_revision_row as _shape_amendment_revision_row

    # --- Finding 7: revision_sha256 allows detail-only ("list": None) and still rejects missing list when detail is None ---
    det_only_sha = revision_sha256("nominations", detail_record={"citation": "PN1189", "congress": 119})
    assert det_only_sha.startswith("sha256:") and len(det_only_sha) == 71
    with pytest.raises(ValueError, match="requires either list_record or list_sha256"):
        revision_sha256("nominations")

    # --- Finding 3: is_frozen_amendment_latest_action_advance rejects clearing latest_action_date, clearing both, clearing description, or clearing list-only fields ---
    base_list = {
        "congress": 119,
        "type": "SAMDT",
        "number": "7001",
        "purpose": "Base purpose",
        "description": "Base description",
        "latestAction": {"actionDate": "2026-11-11", "text": "Considered"},
        "updateDate": "2026-11-12T16:45:47Z",
        "url": "https://api.congress.gov/v3/amendment/119/samdt/7001?format=json",
    }
    base_det = {**base_list, "updateDate": "2026-11-12T16:45:48Z", "sponsors": [{"bioguideId": "S001"}]}
    ld = list_record_sha256("amendments", base_list)
    held_det = _shape_amendment_revision_row(base_list, list_digest=ld, detail_record=base_det)
    held_stub = _shape_amendment_revision_row(base_list, list_digest=ld, detail_record=None)

    cleared_date = _shape_amendment_revision_row(
        {**base_list, "latestAction": {"actionDate": None, "text": "Text without date"}}, list_digest=ld
    )
    assert not is_frozen_amendment_latest_action_advance(held_det, cleared_date)

    cleared_both = _shape_amendment_revision_row({**base_list, "latestAction": None}, list_digest=ld)
    assert not is_frozen_amendment_latest_action_advance(held_det, cleared_both)

    cleared_desc = _shape_amendment_revision_row(
        {**base_list, "description": None, "latestAction": {"actionDate": "2026-11-16", "text": "Fell"}},
        list_digest=ld,
    )
    assert not is_frozen_amendment_latest_action_advance(held_det, cleared_desc)
    assert not is_frozen_amendment_latest_action_advance(held_stub, cleared_desc)

    cleared_purpose_stub = _shape_amendment_revision_row(
        {**base_list, "purpose": None, "latestAction": {"actionDate": "2026-11-16", "text": "Fell"}},
        list_digest=ld,
    )
    assert not is_frozen_amendment_latest_action_advance(held_stub, cleared_purpose_stub)

    # --- Finding 2: compatible_cross_instant_stub_completion & merge_table across amendments (None->non-None), nominations, and treaties ---
    # 2a. Amendments: None -> non-None latestAction transition at frozen list_update_date MUST NOT coalesce stub!
    a_no_la = {**base_list, "latestAction": None}
    a_no_la_ld = list_record_sha256("amendments", a_no_la)
    a_no_la_stub = _shape_amendment_revision_row(a_no_la, list_digest=a_no_la_ld, detail_record=None)
    a_with_la_det = _shape_amendment_revision_row(base_list, list_digest=ld, detail_record=base_det)
    assert not compatible_cross_instant_stub_completion("amendments", a_no_la_stub, a_with_la_det)

    # 2b. Nominations: compatible +1s stub coalesces; incompatible organization/latestAction stub preserved!
    n_base = json.loads((FIXTURES / "nomination-119.json").read_text())["nominations"][0]
    n_t = "2026-09-19T11:00:27Z"
    n_t1 = "2026-09-19T11:00:28Z"
    n1 = {**n_base, "citation": "PN101", "number": 101, "updateDate": n_t, "organization": "State"}
    n1_det = {**n1, "updateDate": n_t1, "committee_records": [{"systemCode": "ssfr00"}], "hearing_records": []}
    n2 = {**n_base, "citation": "PN102", "number": 102, "updateDate": n_t, "organization": "Old Org"}
    n2_det = {**n2, "updateDate": n_t1, "organization": "Mutated Org", "committee_records": [], "hearing_records": []}
    n3 = {**n_base, "citation": "PN103", "number": 103, "updateDate": n_t, "latestAction": None}
    n3_det = {**n3, "updateDate": n_t1, "latestAction": {"actionDate": "2026-09-19", "text": "Confirmed"}, "committee_records": [], "hearing_records": []}

    def _nom_row(lrec, drec=None):
        ld_n = list_record_sha256("nominations", lrec)
        return {
            **shape_nomination(lrec, drec),
            "update_date": drec["updateDate"] if drec is not None else lrec["updateDate"],
            "list_update_date": lrec["updateDate"],
            "detail_update_date": drec["updateDate"] if drec is not None else None,
            "detail_read": "true" if drec is not None else "false",
            "source_revision_sha256": revision_sha256("nominations", list_sha256=ld_n, detail_record=drec),
        }

    nom_r1 = tmp_path / "nom_stub_r1"
    nom_r1.mkdir()
    nom_out1 = merge_table(
        nom_r1,
        name="nominations",
        columns=INPUT_COLUMNS["nominations"],
        identity=REVISION_IDENTITIES["nominations"],
        version_column="update_date",
        rows=[_nom_row(n1), _nom_row(n2), _nom_row(n3)],
        remote_key="nominations.parquet",
        download_prior=no_download,
    )
    nom_r2 = tmp_path / "nom_stub_r2"
    nom_r2.mkdir()
    to_public("nominations", nom_out1, nom_r2 / "pub.parquet")
    as_builder_input("nominations", [nom_r2 / "pub.parquet"], prior_scratch_path(nom_r2, "nominations"))
    nom_out2 = merge_table(
        nom_r2,
        name="nominations",
        columns=INPUT_COLUMNS["nominations"],
        identity=REVISION_IDENTITIES["nominations"],
        version_column="update_date",
        rows=[_nom_row(n1, n1_det), _nom_row(n2, n2_det), _nom_row(n3, n3_det)],
        remote_key="nominations.parquet",
        download_prior=no_download,
    )
    nom_by_cit: dict[str, list[dict[str, Any]]] = {}
    for r in pq.read_table(nom_out2).to_pylist():
        nom_by_cit.setdefault(r["citation"], []).append(r)
    assert [r["update_date"] for r in nom_by_cit["PN101"]] == [n_t1], "Compatible nomination +1s stub must coalesce"
    assert sorted(r["update_date"] for r in nom_by_cit["PN102"]) == [n_t, n_t1], "Incompatible org stub must stay"
    assert sorted(r["update_date"] for r in nom_by_cit["PN103"]) == [n_t, n_t1], "None->non-None latestAction stub must stay"

    # 2c. Treaties: compatible +1s stub coalesces; incompatible topic stub preserved!
    t_base = next(t for t in json.loads((FIXTURES / "treaty-119.json").read_text())["treaties"] if str(t["number"]) == "1")
    t_det_base = json.loads((FIXTURES / "treaty-119-1.json").read_text())["treaty"][0]
    t_t = "2025-01-15T00:18:16Z"
    t_t1 = "2025-01-15T00:18:17Z"
    t1 = {**t_base, "number": 1, "topic": "Extradition", "updateDate": t_t}
    t1_d = {**t_det_base, "number": 1, "topic": "Extradition", "updateDate": t_t1}
    t2 = {**t_base, "number": 2, "topic": "Old Topic", "updateDate": t_t}
    t2_d = {**t_det_base, "number": 2, "topic": "Different Topic", "updateDate": t_t1}

    def _treaty_row(lrec, drec=None):
        ld_t = list_record_sha256("treaties", lrec)
        return {
            **shape_treaty(lrec, drec),
            "update_date": drec["updateDate"] if drec is not None else lrec["updateDate"],
            "list_update_date": lrec["updateDate"],
            "detail_update_date": drec["updateDate"] if drec is not None else None,
            "detail_read": "true" if drec is not None else "false",
            "source_revision_sha256": revision_sha256("treaties", list_sha256=ld_t, detail_record=drec),
        }

    tr_r1 = tmp_path / "tr_stub_r1"
    tr_r1.mkdir()
    tr_out1 = merge_table(
        tr_r1,
        name="treaties",
        columns=INPUT_COLUMNS["treaties"],
        identity=REVISION_IDENTITIES["treaties"],
        version_column="update_date",
        rows=[_treaty_row(t1), _treaty_row(t2)],
        remote_key="treaties.parquet",
        download_prior=no_download,
    )
    tr_r2 = tmp_path / "tr_stub_r2"
    tr_r2.mkdir()
    to_public("treaties", tr_out1, tr_r2 / "pub.parquet")
    as_builder_input("treaties", [tr_r2 / "pub.parquet"], prior_scratch_path(tr_r2, "treaties"))
    tr_out2 = merge_table(
        tr_r2,
        name="treaties",
        columns=INPUT_COLUMNS["treaties"],
        identity=REVISION_IDENTITIES["treaties"],
        version_column="update_date",
        rows=[_treaty_row(t1, t1_d), _treaty_row(t2, t2_d)],
        remote_key="treaties.parquet",
        download_prior=no_download,
    )
    tr_by_num: dict[str, list[dict[str, Any]]] = {}
    for r in pq.read_table(tr_out2).to_pylist():
        tr_by_num.setdefault(r["number"], []).append(r)
    assert [r["update_date"] for r in tr_by_num["1"]] == [t_t1], "Compatible treaty +1s stub must coalesce"
    assert sorted(r["update_date"] for r in tr_by_num["2"]) == [t_t, t_t1], "Incompatible topic treaty stub must stay"

    # --- Finding 5 + Finding 6 extra build_amendments cases ---
    monkeypatch.setenv("CONGRESS_CONGRESSES", "119")
    monkeypatch.setenv("AMENDMENTS_SINCE", "2026-11-10")
    monkeypatch.setenv("AMENDMENTS_UNTIL", "2026-11-25")

    # 5a. Mid-walk pooled frozen-list latestAction advance resolves cleanly without crashing.
    p1 = {**base_list, "latestAction": {"actionDate": "2026-11-11", "text": "Step 1"}}
    p2 = {**base_list, "latestAction": {"actionDate": "2026-11-16", "text": "Step 2"}}
    d_p2 = {**base_det, "updateDate": "2026-11-17T12:00:00Z", "latestAction": {"actionDate": "2026-11-16", "text": "Step 2"}}
    mw_ok = tmp_path / "midwalk_ok"
    mw_ok.mkdir()
    # Two-pass pooled walk: pass 1 has p1 + duplicate (count 2, declared 2 -> 1 distinct < 2 -> forces pass 2 with p2 + sibling!)
    sib = {**base_list, "number": "7002", "updateDate": "2026-11-12T10:00:00Z"}
    d_sib = {**base_det, "number": "7002", "updateDate": "2026-11-12T10:00:01Z"}
    r_mw_ok = _AmendmentsStubReader([([p1, p1], 2), ([p2, sib], 2)], {"119-samdt-7001": d_p2, "119-samdt-7002": d_sib})
    out_mw = build_amendments(mw_ok, reader=r_mw_ok, download_prior=no_download)
    mw_7001 = [r for r in pq.read_table(out_mw).to_pylist() if r["amendment_id"] == "119-samdt-7001"]
    assert len(mw_7001) == 1 and mw_7001[0]["latest_action_text"] == "Step 2"

    # 5b. Mid-walk non-latestAction conflict (purpose changed) still fails closed!
    p2_bad = {**base_list, "purpose": "Silently mutated mid-walk"}
    mw_bad = tmp_path / "midwalk_bad"
    mw_bad.mkdir()
    r_mw_bad = _AmendmentsStubReader([([p1, p1], 2), ([p2_bad, sib], 2)], {"119-samdt-7001": d_p2, "119-samdt-7002": d_sib})
    with pytest.raises(ValueError, match="conflicting same-date list revisions"):
        build_amendments(mw_bad, reader=r_mw_bad, download_prior=no_download)

    # 6a. Frozen-list advance skipped cleanly when strictly newer prior_current already supersedes latestAction.
    sup_dir = tmp_path / "superseded"
    sup_dir.mkdir()
    rev_newer_list = {**base_list, "updateDate": "2026-11-20T00:00:00Z", "latestAction": {"actionDate": "2026-11-19", "text": "Agreed"}}
    rev_newer_det = {**base_det, "updateDate": "2026-11-20T00:00:01Z", "latestAction": {"actionDate": "2026-11-19", "text": "Agreed"}}
    rev_newer_row = _shape_amendment_revision_row(
        rev_newer_list, list_digest=list_record_sha256("amendments", rev_newer_list), detail_record=rev_newer_det
    )
    pq.write_table(
        pa.Table.from_pylist([held_det, rev_newer_row], schema=pa.schema([(c, pa.string()) for c in INPUT_COLUMNS["amendments"]])),
        prior_scratch_path(sup_dir, "amendments"),
    )
    r_sup = _AmendmentsStubReader([([p2], 1)], {"119-samdt-7001": d_p2})
    build_amendments(sup_dir, reader=r_sup, download_prior=no_download)
    assert r_sup.detail_urls == [], "Already-superseded frozen-list advance must make ZERO detail API calls"

    # 6b. Prior holding BOTH a list-only stub AND a detail-read row at the same list_update_date sorts detail first and stays idempotent.
    both_dir = tmp_path / "stub_plus_detail"
    both_dir.mkdir()
    pq.write_table(
        pa.Table.from_pylist([held_stub, held_det], schema=pa.schema([(c, pa.string()) for c in INPUT_COLUMNS["amendments"]])),
        prior_scratch_path(both_dir, "amendments"),
    )
    r_both = _AmendmentsStubReader([([base_list], 1)], {"119-samdt-7001": base_det})
    build_amendments(both_dir, reader=r_both, download_prior=no_download)
    assert r_both.detail_urls == [], "Prior with stub + detail at same list_update_date must match detail with ZERO detail API calls"
