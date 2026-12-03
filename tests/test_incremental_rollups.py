"""Hermetic tests that each incremental rollup actually re-fetches less.

The claim these pin is "a steady-state run does not pay for what it already
published". A docstring saying so is not evidence; each case here seeds a prior
published table, runs the transform with a counting stub, and asserts on what
was requested.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.reading.paged_json import (
    DEFAULT_POOL_PASSES,
    IncompleteWalkError,
    PagedJsonBudget,
    PagedJsonSourceError,
)
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.sources.congress.listing import CongressListingReader

from spicy_regs.congress_revisions import DATED_CONGRESS_TABLES, select_current_rows
from spicy_regs.congress_subjects import INPUT_COLUMNS
from spicy_regs.transforms.table_merge import prior_scratch_path


def _fill_revision_seed_row(table: str, row: dict) -> dict:
    import hashlib
    import json

    merged = dict(row)
    if table == "amendments" and not merged.get("amendment_id"):
        congress = merged.get("congress")
        atype = merged.get("amendment_type")
        num = merged.get("amendment_number")
        if congress and atype and num:
            merged["amendment_id"] = f"{congress}-{str(atype).lower()}-{num}"
    if "list_update_date" not in merged:
        merged["list_update_date"] = merged.get("update_date")
    if "detail_read" not in merged:
        if table == "amendments":
            has_detail = any(
                merged.get(col) is not None
                for col in ("sponsor_bioguide_id", "sponsor_full_name", "amended_bill_id", "amended_amendment_id")
            )
            merged["detail_read"] = "true" if has_detail else "false"
        elif table == "treaties":
            merged["detail_read"] = "true" if merged.get("titles_json") is not None else "false"
        else:
            merged["detail_read"] = "false"
    if not merged.get("source_revision_sha256"):
        digest = hashlib.sha256(json.dumps(merged, sort_keys=True, default=str).encode()).hexdigest()
        merged["source_revision_sha256"] = f"sha256:{digest}"
    return merged


def seed(output_dir: Path, table: str, rows: list[dict]) -> None:
    """Write a prior published table where the transform will look for it."""
    columns = INPUT_COLUMNS[table] if table in DATED_CONGRESS_TABLES else TABLE_CONTRACTS[table].columns
    filled = [
        {c: None for c in columns} | (_fill_revision_seed_row(table, row) if table in DATED_CONGRESS_TABLES else row)
        for row in rows
    ]
    pq.write_table(
        pa.Table.from_pylist(filled, schema=pa.schema([(c, pa.string()) for c in columns])),
        prior_scratch_path(output_dir, table),
    )


def no_download(remote_key: str, local_path: Path) -> bool:
    return False


# --------------------------------------------------------------------------- #
# Amendments: a window, not a full walk.
# --------------------------------------------------------------------------- #
class PageStubReader(CongressListingReader):
    """spicy-docs' reader with its pages stubbed, so ``pooled`` (walk order, page size, settling) runs for real."""

    def __init__(self):
        super().__init__(
            budget=PagedJsonBudget(
                max_requests=1, max_page_bytes=1024, timeout_seconds=1, min_request_interval_seconds=0
            ),
            api_key="stub-key",
        )
        self.urls: list[str] = []


class StubListingReader(PageStubReader):
    """Records the URLs asked for and serves an empty window."""

    def records(self, route, url, *, max_pages=100):
        self.urls.append(url)
        return iter((SimpleNamespace(records=(), declared_count=0),))


def test_amendments_windows_from_the_prior_watermark(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)
    seed(
        tmp_path,
        "amendments",
        [
            {
                "amendment_id": "119-samdt-1",
                "congress": "119",
                "amendment_type": "samdt",
                "amendment_number": "1",
                "update_date": "2026-09-10T00:00:00Z",
                "detail_read": "true",
            }
        ],
    )

    reader = StubListingReader()
    build_amendments(tmp_path, reader=reader, download_prior=no_download)

    assert len(reader.urls) == 1
    url = reader.urls[0]
    # Watermark 2026-09-10 minus the 3-day overlap.
    assert "fromDateTime=2026-09-07" in url, url
    assert "toDateTime=" in url


def test_amendments_walks_everything_with_no_prior(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)

    reader = StubListingReader()
    build_amendments(tmp_path, reader=reader, download_prior=no_download)
    assert "fromDateTime" not in reader.urls[0], "a cold start must not bound the walk"


def test_amendments_caps_the_window(tmp_path, monkeypatch):
    """A deep backfill converges over runs instead of timing out in one."""
    from spicy_regs.transforms.build_amendments import MAX_WINDOW_DAYS, build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    reader = StubListingReader()
    build_amendments(
        tmp_path, reader=reader, since=date(2020, 1, 1), until=date(2026, 1, 1), download_prior=no_download
    )
    url = reader.urls[0]
    assert "fromDateTime=2020-01-01" in url
    capped = date(2020, 1, 1).toordinal() + MAX_WINDOW_DAYS
    assert f"toDateTime={date.fromordinal(capped).isoformat()}" in url, url


def _amendment(number: int, update: str = "2026-01-01T00:00:00Z") -> dict:
    return {
        "congress": 119,
        "type": "SAMDT",
        "number": str(number),
        "updateDate": update,
        "url": f"https://api.congress.gov/v3/amendment/119/samdt/{number}?format=json",
    }


class ShiftingListingReader(PageStubReader):
    """Each pass returns the declared count of rows, but repeats one amendment and skips another."""

    def __init__(self, passes):
        super().__init__()
        self.passes = list(passes)

    def records(self, route, url, *, max_pages=100):
        if route.name == "amendment-detail":
            number = url.split("?")[0].rsplit("/", 1)[1]
            detail = {
                "sponsors": [{"bioguideId": f"S{number}", "fullName": f"Sen. {number}", "party": "D"}],
                "amendedBill": {"congress": 119, "type": "HR", "number": "1"},
                "chamber": "Senate",
            }
            return iter((SimpleNamespace(records=(detail,) if number != "404" else (), declared_count=None),))
        self.urls.append(url)
        records, declared = self.passes.pop(0)
        return iter((SimpleNamespace(records=tuple(records), declared_count=declared),))


def test_amendments_pool_opposite_sort_passes_until_the_declared_count(tmp_path, monkeypatch):
    """A single pass that repeats #2 and skips #3 still matches the declared count by rows; pooling catches it.

    Neither walk is clean, so the pool of both settles the query; each amendment keeps its newest ``updateDate``.
    """
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    reader = ShiftingListingReader(
        [
            ([_amendment(1), _amendment(2), _amendment(2)], 3),
            ([_amendment(3), _amendment(3), _amendment(2, "2026-02-01T00:00:00Z")], 3),
        ]
    )
    out = build_amendments(tmp_path, reader=reader, download_prior=no_download)
    all_rows = pq.read_table(out).to_pylist()
    assert sorted({row["amendment_number"] for row in all_rows}) == ["1", "2", "3"]
    rev_2 = sorted((r["update_date"], r["detail_read"]) for r in all_rows if r["amendment_number"] == "2")
    assert rev_2 == [("2026-01-01T00:00:00Z", "false"), ("2026-02-01T00:00:00Z", "true")]
    current = select_current_rows(all_rows, "amendments")
    assert current[("119-samdt-2",)]["update_date"] == "2026-02-01T00:00:00Z", "the later observation wins"
    assert "sort=updateDate+desc" in reader.urls[0] and "sort=updateDate+asc" in reader.urls[1]
    assert "limit=250" in reader.urls[0] and "limit=237" in reader.urls[1], "each walk moves its page boundaries"


def test_amendments_refuse_a_walk_that_never_reaches_its_declared_count(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    reader = ShiftingListingReader([([_amendment(1), _amendment(1)], 2)] * DEFAULT_POOL_PASSES)
    with pytest.raises(IncompleteWalkError, match="pooled 1 of 2 declared"):
        build_amendments(tmp_path, reader=reader, download_prior=no_download)
    assert len(reader.urls) == DEFAULT_POOL_PASSES


def test_amendments_refuse_a_record_without_an_update_date(tmp_path, monkeypatch):
    """The version ranks two observations of one amendment; a missing one refuses rather than ranking first."""
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    undated = {key: value for key, value in _amendment(1).items() if key != "updateDate"}
    reader = ShiftingListingReader([([undated], 1)])
    with pytest.raises(PagedJsonSourceError, match="could not read a record's version"):
        build_amendments(tmp_path, reader=reader, download_prior=no_download)


def test_amendments_refuse_a_pool_holding_more_than_the_declared_count(tmp_path, monkeypatch):
    """A record replaced under an unchanged total overfills the pool; it refuses rather than settling on a surplus."""
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    first = [_amendment(1), _amendment(1), _amendment(2)]
    reader = ShiftingListingReader(
        [(first, 3), ([_amendment(3), _amendment(4), _amendment(4)], 3)] + [(first, 3)] * (DEFAULT_POOL_PASSES - 2)
    )
    with pytest.raises(IncompleteWalkError, match="pooled 4 records, more than the 3 declared"):
        build_amendments(tmp_path, reader=reader, download_prior=no_download)


def test_amendments_degrade_gracefully_on_isolated_detail_500_and_fail_closed_on_429_or_outage(tmp_path, monkeypatch):
    import json
    from datetime import timedelta
    from typing import Any, cast

    import httpx
    from spicy_docs.transport.http import RetryableHTTPStatusError
    from spicy_regs.transforms import build_amendments as mod

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "112")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)
    monkeypatch.delenv("AMENDMENTS_MAX_DETAILS", raising=False)

    fake_today = [date(2026, 3, 1)]
    monkeypatch.setattr(
        mod,
        "date",
        type("FakeDate", (date,), {"today": classmethod(lambda cls: fake_today[0])}),
    )

    annotations: list[tuple[str, str, str]] = []
    monkeypatch.setattr(mod, "annotate", lambda level, title, msg: annotations.append((level, title, msg)))

    def _http_err(status_code: int, url: str) -> RetryableHTTPStatusError:
        req = httpx.Request("GET", f"{url}?api_key=TOPSECRETKEY")
        resp = httpx.Response(status_code, request=req, text='{"error":"MemberTerm DoesNotExist"}')
        return RetryableHTTPStatusError(
            f"HTTP {status_code} for {url}?api_key=TOPSECRETKEY", request=req, response=resp
        )

    class DetailFaultReader(PageStubReader):
        def __init__(self, list_items, fail_map, sponsor="S000001"):
            super().__init__()
            self.api_key = "TOPSECRETKEY"
            self.list_items = list_items
            self.fail_map = fail_map
            self.sponsor = sponsor
            self.detail_calls: list[str] = []

        def records(self, route, url, *, max_pages=100):
            if route.name == "amendment-detail":
                self.detail_calls.append(url)
                path = url.split("?")[0]
                for needle, status in self.fail_map.items():
                    if path.endswith(needle):
                        raise _http_err(status, path)
                return iter((SimpleNamespace(
                    records=({"sponsors": [{"bioguideId": self.sponsor}], "amendedBill": {"congress": 112, "type": "S", "number": "1"}},),
                    declared_count=1,
                ),))
            return iter((SimpleNamespace(records=tuple(self.list_items), declared_count=len(self.list_items)),))

    class StubEvidence:
        def __init__(self):
            self.credential = "TOPSECRETKEY"
            self.refusals: list[tuple[BaseException, str]] = []
            self.events: list[tuple[str, dict]] = []

        def refusal(self, error: BaseException, *, stage: str) -> None:
            self.refusals.append((error, stage))

        def event(self, name: str, **fields) -> None:
            self.events.append((name, fields))

    def _item(num: int, stamp: str = "2026-01-01T00:00:00Z"):
        return {"congress": 112, "type": "SAMDT", "number": str(num), "updateDate": stamp}

    def _read_refused(path: Path) -> dict[str, Any] | None:
        raw = (pq.read_metadata(path).metadata or {}).get(mod.DETAIL_REFUSED_KEY.encode())
        return None if raw is None else json.loads(raw)

    def _require_refused(path: Path) -> dict[str, Any]:
        refused = _read_refused(path)
        assert refused is not None
        return refused

    def _current_by_number(path: Path) -> dict[str, dict[str, Any]]:
        current = select_current_rows(pq.read_table(path).to_pylist(), "amendments")
        return {row["amendment_number"]: row for row in current.values()}

    # 1. Isolated HTTP 500 on 3339 preserves healthy siblings 3340 & 3338, archives evidence.refusal, scrubs key.
    ev1 = StubEvidence()
    reader1 = DetailFaultReader([_item(3340), _item(3339), _item(3338)], {"/3339": 500})
    out1 = mod.build_amendments(
        tmp_path, reader=reader1, max_details=10, download_prior=no_download, evidence=cast(Any, ev1)
    )
    rows1 = _current_by_number(out1)
    assert rows1["3340"]["sponsor_bioguide_id"] == "S000001"
    assert rows1["3340"]["detail_read"] == "true"
    assert rows1["3338"]["sponsor_bioguide_id"] == "S000001"
    assert rows1["3338"]["detail_read"] == "true"
    assert rows1["3339"]["sponsor_bioguide_id"] is None
    assert rows1["3339"]["detail_read"] == "false"
    refused1 = _read_refused(out1)
    assert refused1 == {
        "112:samdt:3339": {"observed_at": "2026-03-01", "status_code": 500, "update_date": "2026-01-01T00:00:00Z"}
    }
    assert len(ev1.refusals) == 1 and ev1.refusals[0][1] == "amendment-detail"
    refusal_events = [f for name, f in ev1.events if name == "amendment-detail-refusal"]
    assert len(refusal_events) == 1 and "TOPSECRETKEY" not in refusal_events[0]["message"]

    # 2. Same-day cooldown skip with healthy sibling preserves DETAIL_REFUSED_KEY; empty-list run preserves rows + metadata.
    prior = prior_scratch_path(tmp_path, "amendments")
    prior.parent.mkdir(parents=True, exist_ok=True)
    prior.write_bytes(out1.read_bytes())
    reader2 = DetailFaultReader([_item(3341)], {"/3339": 500})
    out2 = mod.build_amendments(tmp_path, reader=reader2, max_details=10, download_prior=no_download)
    assert all("/3339" not in u for u in reader2.detail_calls)
    assert any("/3341" in u for u in reader2.detail_calls)
    assert pq.read_table(out2).num_rows == 4
    assert _read_refused(out2) == refused1

    prior.write_bytes(out2.read_bytes())
    reader2_empty = DetailFaultReader([], {"/3339": 500})
    out2_empty = mod.build_amendments(tmp_path, reader=reader2_empty, max_details=10, download_prior=no_download)
    assert reader2_empty.detail_calls == []
    assert pq.read_table(out2_empty).num_rows == 4
    assert _read_refused(out2_empty) == refused1
    assert mod.CHECKED_THROUGH_KEY.encode() in (pq.read_metadata(out2_empty).metadata or {})

    # 3. Unenriched prior row updated to newer updateDate (still 500) retains prior revision & refreshes current + cooldown.
    prior.write_bytes(out2_empty.read_bytes())
    reader_upd_500 = DetailFaultReader([_item(3339, "2026-01-15T00:00:00Z")], {"/3339": 500})
    out_upd_500 = mod.build_amendments(tmp_path, reader=reader_upd_500, max_details=10, download_prior=no_download)
    all_upd_rows = pq.read_table(out_upd_500).to_pylist()
    assert sorted(r["update_date"] for r in all_upd_rows if r["amendment_number"] == "3339") == [
        "2026-01-01T00:00:00Z",
        "2026-01-15T00:00:00Z",
    ]
    rows_upd = _current_by_number(out_upd_500)
    assert rows_upd["3339"]["update_date"] == "2026-01-15T00:00:00Z"
    assert rows_upd["3339"]["detail_read"] == "false"
    assert _require_refused(out_upd_500)["112:samdt:3339"]["update_date"] == "2026-01-15T00:00:00Z"
    upd_500_bytes = out_upd_500.read_bytes()
    # Subsequent empty-list run sees matching update_date in prior Parquet and honors cooldown!
    prior.write_bytes(upd_500_bytes)
    reader_upd_skip = DetailFaultReader([], {"/3339": 500})
    mod.build_amendments(tmp_path, reader=reader_upd_skip, max_details=10, download_prior=no_download)
    assert reader_upd_skip.detail_calls == []

    def _subdir_with_prior(name: str, payload: bytes) -> Path:
        sub = tmp_path / name
        sub.mkdir()
        p = prior_scratch_path(sub, "amendments")
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(payload)
        return sub

    # 4. Already-enriched prior row re-listed with newer updateDate hitting 500 preserves sponsor & amended_bill_id.
    enr_dir = _subdir_with_prior("case_enriched_500", upd_500_bytes)
    reader_enr_500 = DetailFaultReader(
        [_item(3340, "2026-01-20T00:00:00Z"), _item(3342, "2026-01-20T00:00:00Z")], {"/3340": 500}
    )
    out_enr_500 = mod.build_amendments(enr_dir, reader=reader_enr_500, max_details=10, download_prior=no_download)
    rows_enr = _current_by_number(out_enr_500)
    assert rows_enr["3340"]["sponsor_bioguide_id"] == "S000001"
    assert rows_enr["3340"]["amended_bill_id"] == "112-s-1"
    assert rows_enr["3340"]["detail_read"] == "true"
    assert rows_enr["3342"]["sponsor_bioguide_id"] == "S000001"
    assert "112:samdt:3340" in _require_refused(out_enr_500)

    # 5. max_details=0 persists new list row, preserves prior refusals, does NOT emit bogus cooldown warning,
    #    and does NOT shadow an already-enriched amendment (or cooldown-refused enriched amendment) re-listed newer.
    annotations.clear()
    zero_dir = _subdir_with_prior("case_zero_budget", out_enr_500.read_bytes())
    reader_zero = DetailFaultReader(
        [
            _item(3345, "2026-01-21T00:00:00Z"),
            _item(3342, "2026-01-25T00:00:00Z"),  # already enriched at 2026-01-20
            _item(3340, "2026-01-20T00:00:00Z"),  # already enriched + in 5xx refusal cooldown
        ],
        {"/3339": 500, "/3340": 500},
    )
    out_zero = mod.build_amendments(zero_dir, reader=reader_zero, max_details=0, download_prior=no_download)
    assert reader_zero.detail_calls == []
    assert annotations == []
    cur_zero = _current_by_number(out_zero)
    assert "3345" in cur_zero and cur_zero["3345"]["detail_read"] == "false"
    assert cur_zero["3342"]["sponsor_bioguide_id"] == "S000001" and cur_zero["3342"]["detail_read"] == "true"
    assert cur_zero["3340"]["sponsor_bioguide_id"] == "S000001" and cur_zero["3340"]["detail_read"] == "true"
    assert _require_refused(out_zero)["112:samdt:3339"] == {
        "observed_at": "2026-03-01",
        "status_code": 500,
        "update_date": "2026-01-15T00:00:00Z",
    }
    assert "112:samdt:3340" in _require_refused(out_zero)

    # 5b. Multi-pass pooling with intermediate revision T0 < T1 < T2 on an already-enriched amendment:
    #     if T2 hits 500 (or max_details=0), T1 MUST NOT be emitted to shadow T0; once T2 succeeds, both T1 & T2 emit.
    class _MultiPassFaultReader(PageStubReader):
        def __init__(self, passes, fail_map):
            super().__init__()
            self.api_key = "TOPSECRETKEY"
            self.passes = list(passes)
            self.fail_map = fail_map

        def records(self, route, url, *, max_pages=100):
            if route.name == "amendment-detail":
                path = url.split("?")[0]
                for needle, status in self.fail_map.items():
                    if path.endswith(needle):
                        raise _http_err(status, path)
                return iter((SimpleNamespace(
                    records=({"sponsors": [{"bioguideId": "S000002"}], "amendedBill": {"congress": 112, "type": "S", "number": "2"}},),
                    declared_count=1,
                ),))
            recs, declared = self.passes.pop(0)
            return iter((SimpleNamespace(records=tuple(recs), declared_count=declared),))

    mp_500_dir = _subdir_with_prior("case_multipass_500", upd_500_bytes)
    mp_reader_500 = _MultiPassFaultReader(
        passes=[
            ([_item(3340, "2026-01-10T00:00:00Z"), _item(3340, "2026-01-10T00:00:00Z")], 2),
            ([_item(3340, "2026-01-20T00:00:00Z"), _item(3346, "2026-01-20T00:00:00Z")], 2),
        ],
        fail_map={"/3340": 500},
    )
    out_mp_500 = mod.build_amendments(mp_500_dir, reader=mp_reader_500, max_details=10, download_prior=no_download)
    revs_3340_mp = [r for r in pq.read_table(out_mp_500).to_pylist() if r["amendment_number"] == "3340"]
    assert [r["update_date"] for r in revs_3340_mp] == ["2026-01-01T00:00:00Z"]
    assert _current_by_number(out_mp_500)["3340"]["sponsor_bioguide_id"] == "S000001"
    assert _current_by_number(out_mp_500)["3340"]["detail_read"] == "true"

    mp_ok_dir = _subdir_with_prior("case_multipass_ok", upd_500_bytes)
    mp_reader_ok = _MultiPassFaultReader(
        passes=[
            ([_item(3340, "2026-01-10T00:00:00Z"), _item(3340, "2026-01-10T00:00:00Z")], 2),
            ([_item(3340, "2026-01-20T00:00:00Z"), _item(3346, "2026-01-20T00:00:00Z")], 2),
        ],
        fail_map={},
    )
    out_mp_ok = mod.build_amendments(mp_ok_dir, reader=mp_reader_ok, max_details=10, download_prior=no_download)
    revs_3340_ok = sorted(
        (r["update_date"], r["detail_read"])
        for r in pq.read_table(out_mp_ok).to_pylist()
        if r["amendment_number"] == "3340"
    )
    assert revs_3340_ok == [
        ("2026-01-01T00:00:00Z", "true"),
        ("2026-01-10T00:00:00Z", "false"),
        ("2026-01-20T00:00:00Z", "true"),
    ]

    # 6. Cooldown expiration (+7 days) with 0 healthy siblings does NOT deadlock: re-probes, refreshes observed_at.
    fake_today[0] = date(2026, 3, 1) + timedelta(days=mod.DETAIL_REFUSAL_COOLDOWN_DAYS)
    exp_dir = _subdir_with_prior("case_cooldown_expiry", upd_500_bytes)
    reader_exp_500 = DetailFaultReader([], {"/3339": 500})
    out_exp_500 = mod.build_amendments(exp_dir, reader=reader_exp_500, max_details=10, download_prior=no_download)
    assert len(reader_exp_500.detail_calls) == 1 and "/3339" in reader_exp_500.detail_calls[0]
    assert _require_refused(out_exp_500)["112:samdt:3339"]["observed_at"] == fake_today[0].isoformat()
    exp_500_bytes = out_exp_500.read_bytes()

    # 6b. Cooldown expiration with a NEW unrelated 500 (0 healthy) STILL fails closed!
    case_mixed_dir = _subdir_with_prior("case_mixed_outage", upd_500_bytes)
    with pytest.raises(RetryableHTTPStatusError):
        mod.build_amendments(
            case_mixed_dir,
            reader=DetailFaultReader([_item(3399, "2026-03-08T00:00:00Z")], {"/3339": 500, "/3399": 500}),
            max_details=10,
            download_prior=no_download,
        )
    assert not (case_mixed_dir / "amendments.parquet").exists()

    # 6c. Cooldown expiration when Congress.gov heals (200) enriches 3339, retains historical rev, removes DETAIL_REFUSED_KEY.
    fake_today[0] = fake_today[0] + timedelta(days=mod.DETAIL_REFUSAL_COOLDOWN_DAYS)
    heal_dir = _subdir_with_prior("case_cooldown_heal", exp_500_bytes)
    reader_heal = DetailFaultReader([], {})
    out_heal = mod.build_amendments(heal_dir, reader=reader_heal, max_details=10, download_prior=no_download)
    heal_3339_revs = sorted(
        (r["update_date"], r["detail_read"])
        for r in pq.read_table(out_heal).to_pylist()
        if r["amendment_number"] == "3339"
    )
    assert heal_3339_revs == [("2026-01-01T00:00:00Z", "false"), ("2026-01-15T00:00:00Z", "true")]
    rows_heal = _current_by_number(out_heal)
    assert rows_heal["3339"]["sponsor_bioguide_id"] == "S000001"
    assert rows_heal["3339"]["detail_read"] == "true"
    assert _read_refused(out_heal) is None

    # 7. max_details=None preserves prior enriched rows on transient 500 AND honors cooldown on next run!
    none_dir = _subdir_with_prior("case_max_details_none", out_heal.read_bytes())
    none_prior = prior_scratch_path(none_dir, "amendments")
    reader_none_1 = DetailFaultReader(
        [_item(3340, "2026-03-10T00:00:00Z"), _item(3343, "2026-03-10T00:00:00Z")], {"/3340": 500}
    )
    out_none_1 = mod.build_amendments(none_dir, reader=reader_none_1, max_details=None, download_prior=no_download)
    rows_none_1 = _current_by_number(out_none_1)
    assert rows_none_1["3340"]["sponsor_bioguide_id"] == "S000001"
    assert rows_none_1["3340"]["amended_bill_id"] == "112-s-1"
    assert rows_none_1["3340"]["detail_read"] == "true"
    assert rows_none_1["3343"]["sponsor_bioguide_id"] == "S000001"
    assert "112:samdt:3340" in _require_refused(out_none_1)
    # Next max_details=None run skips 3340 in cooldown even when it is the ONLY listed item (no crash, no overwrite).
    none_prior.write_bytes(out_none_1.read_bytes())
    reader_none_2 = DetailFaultReader([_item(3340, "2026-03-10T00:00:00Z")], {"/3340": 500})
    out_none_2 = mod.build_amendments(none_dir, reader=reader_none_2, max_details=None, download_prior=no_download)
    assert reader_none_2.detail_calls == []
    rows_none_2 = _current_by_number(out_none_2)
    assert rows_none_2["3340"]["sponsor_bioguide_id"] == "S000001"
    assert rows_none_2["3340"]["detail_read"] == "true"

    # 8. Clock skew (future observed_at) & malformed DETAIL_REFUSED_KEY metadata recover cleanly.
    assert not mod._is_refusal_in_cooldown(
        {"update_date": "2026-01-01T00:00:00Z", "observed_at": (fake_today[0] + timedelta(days=2)).isoformat()},
        "2026-01-01T00:00:00Z",
        fake_today[0],
    )
    corrupt_path = tmp_path / "corrupt.parquet"
    tbl = pq.read_table(out_heal)
    for bad_val in (b"{not-json", b"[]"):
        pq.write_table(tbl.replace_schema_metadata({mod.DETAIL_REFUSED_KEY.encode(): bad_val}), corrupt_path)
        assert mod._prior_detail_refused(corrupt_path) == {}

    # 9. HTTP 429 STILL fails closed immediately EVEN AFTER a healthy 200 sibling ("2" sorts before "1"), writing no output.
    out_429_dir = tmp_path / "case429"
    out_429_dir.mkdir()
    reader_429 = DetailFaultReader([_item(1), _item(2)], {"/1": 429})
    with pytest.raises(RetryableHTTPStatusError):
        mod.build_amendments(out_429_dir, reader=reader_429, max_details=10, download_prior=no_download)
    assert any("/2" in u for u in reader_429.detail_calls) and any("/1" in u for u in reader_429.detail_calls)
    assert not (out_429_dir / "amendments.parquet").exists()

    # 10. Total HTTP 500 outage (0 succeeded) STILL fails closed without publishing.
    out_outage_dir = tmp_path / "case_outage"
    out_outage_dir.mkdir()
    with pytest.raises(RetryableHTTPStatusError):
        mod.build_amendments(
            out_outage_dir, reader=DetailFaultReader([_item(1), _item(2)], {"/1": 500, "/2": 500}),
            max_details=10, download_prior=no_download,
        )
    assert not (out_outage_dir / "amendments.parquet").exists()

    # 11. MAX_DETAIL_REFUSALS_PER_RUN circuit breaker: exactly cap (25) + 1 healthy succeeds; cap+1 (26) fails closed!
    cap = mod.MAX_DETAIL_REFUSALS_PER_RUN
    cap_ok_dir = tmp_path / "case_cap_ok"
    cap_ok_dir.mkdir()
    items_ok = [_item(999)] + [_item(100 + i) for i in range(cap)]
    fails_ok = {f"/{100 + i}": 500 for i in range(cap)}
    out_cap_ok = mod.build_amendments(
        cap_ok_dir, reader=DetailFaultReader(items_ok, fails_ok), max_details=cap + 5, download_prior=no_download
    )
    assert len(_require_refused(out_cap_ok)) == cap

    cap_fail_dir = tmp_path / "case_cap_fail"
    cap_fail_dir.mkdir()
    items_fail = [_item(999)] + [_item(100 + i) for i in range(cap + 1)]
    fails_fail = {f"/{100 + i}": 500 for i in range(cap + 1)}
    with pytest.raises(RetryableHTTPStatusError):
        mod.build_amendments(
            cap_fail_dir, reader=DetailFaultReader(items_fail, fails_fail),
            max_details=cap + 5, download_prior=no_download,
        )
    assert not (cap_fail_dir / "amendments.parquet").exists()


# --------------------------------------------------------------------------- #
# Roll-call votes: held roll calls are not re-read from the Clerk.
# --------------------------------------------------------------------------- #
class CountingVoteAcquirer:
    def __init__(self):
        self.requested: list[int] = []

    def acquire(self, locator, *, crosswalk=None):
        self.requested.append(locator.roll_number)
        raise _Unavailable("stub: no Clerk file in a hermetic test")

    def list_house_votes(self, congress, session, *, start_roll=1):
        """The Clerk's roll files for the 119th's first session: rolls 1-40, newest first."""
        from types import SimpleNamespace

        from spicy_docs.sources.congress.votes import ClerkVoteIndex, ClerkVoteIndexEntry

        rolls = range(40, 0, -1) if session == 1 else ()
        entries = tuple(ClerkVoteIndexEntry(n) for n in rolls)
        return SimpleNamespace(index=ClerkVoteIndex(congress, session, 2024 + session, entries))

    def list_senate_votes(self, congress, session):
        from types import SimpleNamespace

        return SimpleNamespace(menu=SimpleNamespace(votes=()))


class _Unavailable(Exception):
    pass


@pytest.fixture(autouse=True)
def _vote_error(monkeypatch):
    """Make the stub's refusal the type the transform counts rather than raises."""
    import spicy_regs.transforms.build_roll_call_votes as module

    monkeypatch.setattr(module, "VoteSourceError", _Unavailable)


def test_roll_call_votes_skips_what_it_already_published(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_roll_call_votes import build_roll_call_votes

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    # Every listed roll call is already published with a real tally.
    seed(
        tmp_path,
        "roll_call_votes",
        [
            {
                "vote_id": f"119-house-1-{n}",
                "congress": "119",
                "chamber": "house",
                "session": "1",
                "roll_number": str(n),
                "yea": "220",
                "legis_num": "H R 3424",
                "clerk_body_element": "chamber",
                "party_totals_json": "[]",
            }
            for n in range(1, 41)
        ],
    )

    acquirer = CountingVoteAcquirer()
    build_roll_call_votes(
        tmp_path,
        acquirer=acquirer,
        overlap=5,
        download_prior=no_download,
        open_congresses=(119,),
    )
    # Only the overlap is re-read; the other 35 are not fetched again.
    assert len(acquirer.requested) == 5
    assert sorted(acquirer.requested, reverse=True) == [40, 39, 38, 37, 36]


def test_roll_call_votes_fetches_everything_with_no_prior(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_roll_call_votes import build_roll_call_votes

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    acquirer = CountingVoteAcquirer()
    build_roll_call_votes(
        tmp_path, acquirer=acquirer, overlap=5, download_prior=no_download
    )
    assert len(acquirer.requested) == 40


def test_a_linkage_only_row_is_not_treated_as_held(tmp_path, monkeypatch):
    """A row with no tally means the Clerk file was never read; try it again."""
    from spicy_regs.transforms.build_roll_call_votes import build_roll_call_votes

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    seed(
        tmp_path,
        "roll_call_votes",
        [
            {
                "vote_id": f"119-house-1-{n}",
                "congress": "119",
                "chamber": "house",
                "session": "1",
                "roll_number": str(n),
                "yea": None,
            }
            for n in range(1, 41)
        ],
    )
    acquirer = CountingVoteAcquirer()
    build_roll_call_votes(
        tmp_path, acquirer=acquirer, overlap=5, download_prior=no_download
    )
    assert len(acquirer.requested) == 40


# --------------------------------------------------------------------------- #
# Committee reports: watermark, and held packages are not re-fetched.
# --------------------------------------------------------------------------- #
def test_committee_reports_history_does_not_establish_a_live_watermark(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_committee_reports import _since

    monkeypatch.delenv("COMMITTEE_REPORTS_SINCE", raising=False)
    seed(tmp_path, "committee_reports", [{"package_id": "CRPT-119hrpt1", "last_modified": "2026-09-10T12:00:00Z"}])
    from datetime import UTC, datetime
    since = _since(prior_scratch_path(tmp_path, "committee_reports"), now=datetime(2026, 11, 6, tzinfo=UTC))
    assert since == "2026-10-07T00:00:00Z"


def test_committee_reports_cold_start_uses_the_default_window(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_committee_reports import _since

    monkeypatch.delenv("COMMITTEE_REPORTS_SINCE", raising=False)
    since = _since(None)
    assert since.endswith("Z")
    # Thirty days back, not a watermark.
    assert since < date.today().isoformat()


def test_committee_reports_env_override_wins(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_committee_reports import _since

    monkeypatch.setenv("COMMITTEE_REPORTS_SINCE", "2020-01-01")
    seed(tmp_path, "committee_reports", [{"package_id": "CRPT-119hrpt1", "last_modified": "2026-09-10T12:00:00Z"}])
    assert _since(prior_scratch_path(tmp_path, "committee_reports")) == "2020-01-01T00:00:00Z"


def test_committee_reports_skips_packages_it_holds(tmp_path, monkeypatch):
    from spicy_regs.transforms import build_committee_reports as module

    monkeypatch.delenv("COMMITTEE_REPORTS_SINCE", raising=False)
    seed(
        tmp_path,
        "committee_reports",
        [{"package_id": "CRPT-119hrpt1", "last_modified": "2026-09-10T12:00:00Z"}],
    )

    from spicy_regs.transforms.committee_report_reads import READS_TABLE, RULE_VERSIONS
    from spicy_regs.transforms.table_merge import prior_scratch_path

    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "package_id": "CRPT-119hrpt1",
                    "last_modified": "2026-09-10T12:00:00Z",
                    "outcome": "complete",
                    "rule_version": RULE_VERSIONS["CRPT"],
                    "observed_at": "2026-09-20",
                }
            ]
        ),
        prior_scratch_path(tmp_path, READS_TABLE),
    )

    class Reader:
        """Serves each collection its own packages, as GovInfo does."""

        def packages(self, url, *, max_pages=40):
            collection = "CRPT" if "CRPT" in url else "CHRG"

            class Page:
                records = (
                    {"packageId": f"{collection}-119hrpt1"},
                    {"packageId": f"{collection}-119hrpt2"},
                )

            return iter((Page(),))

    class CountingAcquirer:
        def __init__(self):
            self.requested: list[str] = []

        def acquire(self, package_id, *, prefer=(), max_bytes=None):
            self.requested.append(package_id)
            raise LookupError("stub: no body in a hermetic test")

        acquire_parts = acquire

    acquirer = CountingAcquirer()

    class NoHearings:
        def records(self, route, url, *, max_pages=1):
            raise AssertionError("no package body was read, so no hearing detail may be asked for")

    module.build_committee_reports(
        tmp_path, reader=Reader(), acquirer=acquirer, hearings=NoHearings(), download_prior=no_download
    )
    assert "CRPT-119hrpt1" not in acquirer.requested, "a held package must not be re-fetched"
    assert "CRPT-119hrpt2" in acquirer.requested


@pytest.mark.parametrize("change", ["release", "unrelated_code", "reader"])
def test_a_report_is_re_read_only_for_a_report_reader_change(tmp_path, monkeypatch, change):
    """Release and whole-package churn once caused rereads without changing report derivation."""
    import importlib
    import importlib.metadata

    from spicy_docs.schemas import committee_report_tables

    from spicy_regs import generations
    from spicy_regs.transforms import build_committee_reports as module
    from spicy_regs.transforms import committee_report_reads as reads
    from spicy_regs.transforms.table_merge import prior_scratch_path

    monkeypatch.delenv("COMMITTEE_REPORTS_SINCE", raising=False)
    held = {"package_id": "CRPT-119hrpt1", "last_modified": "2026-09-10T12:00:00Z"}
    seed(tmp_path, "committee_reports", [held])
    original_rules = reads.RULE_VERSIONS
    checkpoint = held | {"outcome": "complete", "rule_version": original_rules["CRPT"], "observed_at": "2026-09-20"}
    pq.write_table(pa.Table.from_pylist([checkpoint]), prior_scratch_path(tmp_path, reads.READS_TABLE))

    class Reader:
        def packages(self, url, *, max_pages=40):
            return iter(())

    class Acquirer:
        def __init__(self):
            self.requested: list[str] = []

        def acquire_parts(self, package_id, *, prefer=(), max_bytes=None):
            self.requested.append(package_id)
            raise LookupError("stub: no body in a hermetic test")

        acquire = acquire_parts

    class NoHearings:
        def records(self, route, url, *, max_pages=1):
            raise AssertionError("no hearing is pending")

    try:
        with monkeypatch.context() as patch:
            if change == "release":
                real = importlib.metadata.version
                patch.setattr(importlib.metadata, "version", lambda name: "9.9.9" if name == "spicy-docs" else real(name))
            elif change == "unrelated_code":
                patch.setattr(generations, "spicy_docs_code", lambda: "0" * 64)
            else:
                patch.setattr(committee_report_tables, "REPORT_SECTION_READER_VERSION", "report-headings-test-bump")
            importlib.reload(reads)
            patch.setattr(module, "RULE_VERSIONS", reads.RULE_VERSIONS)
            assert (reads.RULE_VERSIONS["CRPT"] == checkpoint["rule_version"]) is (change != "reader")

            acquirer = Acquirer()
            module.build_committee_reports(
                tmp_path, reader=Reader(), acquirer=acquirer, hearings=NoHearings(), download_prior=no_download,
            )
            assert acquirer.requested == ([held["package_id"]] if change == "reader" else [])
    finally:
        # Reload unpatched reader inputs without detaching existing importers from the rule map.
        importlib.reload(reads)
        reads.RULE_VERSIONS = original_rules


def test_amendments_carry_the_detail_routes_sponsor_and_amended_bill(tmp_path, monkeypatch):
    """The list route states neither; each amendment's detail record does."""
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    reader = ShiftingListingReader([([_amendment(7)], 1)])
    rows = pq.read_table(build_amendments(tmp_path, reader=reader, download_prior=no_download)).to_pylist()
    assert [(r["sponsor_bioguide_id"], r["amended_bill_id"], r["chamber"], r["url"]) for r in rows] == [
        ("S7", "119-hr-1", "Senate", "https://api.congress.gov/v3/amendment/119/samdt/7?format=json")
    ]


def test_amendments_refuse_a_detail_that_answers_nothing(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    reader = ShiftingListingReader([([_amendment(404)], 1)])
    with pytest.raises(RuntimeError, match="answered 0 records"):
        build_amendments(tmp_path, reader=reader, download_prior=no_download)


def test_amendments_per_congress_watermark_and_bounded_max_details_drain_across_runs(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_amendments import build_amendments

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "118-119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)
    seed(
        tmp_path,
        "amendments",
        [
            {
                "amendment_id": "119-samdt-1",
                "congress": "119",
                "amendment_type": "samdt",
                "amendment_number": "1",
                "update_date": "2026-09-10T00:00:00Z",
                "sponsor_bioguide_id": "S1",
                "amended_bill_id": "119-hr-1",
            }
        ],
    )
    a118_old = {**_amendment(10, "2024-03-01T00:00:00Z"), "congress": 118}
    a118_new = {**_amendment(20, "2024-04-01T00:00:00Z"), "congress": 118}

    class MultiCongressReader(PageStubReader):
        def __init__(self, c118_records):
            super().__init__()
            self.c118_records = c118_records
            self.detail_urls: list[str] = []

        def records(self, route, url, *, max_pages=100):
            if route.name == "amendment-detail":
                self.detail_urls.append(url)
                number = url.split("?")[0].rsplit("/", 1)[1]
                detail = {
                    "sponsors": [{"bioguideId": f"S{number}", "fullName": f"Sen. {number}", "party": "D"}],
                    "amendedBill": {"congress": 118, "type": "S", "number": "1"},
                    "chamber": "Senate",
                }
                return iter((SimpleNamespace(records=(detail,), declared_count=None),))
            self.urls.append(url)
            if "/amendment/118" in url:
                return iter((SimpleNamespace(records=tuple(self.c118_records), declared_count=len(self.c118_records)),))
            return iter((SimpleNamespace(records=(), declared_count=0),))

    r1 = MultiCongressReader([a118_old, a118_new])
    out1 = build_amendments(tmp_path, reader=r1, max_details=1, download_prior=no_download)
    assert any("/amendment/118" in u and "fromDateTime" not in u for u in r1.urls), (
        "cold 118th Congress walks from the beginning even when 119th has a 2026 watermark"
    )
    assert any("/amendment/119" in u and "fromDateTime=2026-09-07" in u for u in r1.urls)
    assert len(r1.detail_urls) == 1 and r1.detail_urls[0].split("?")[0].endswith("/118/samdt/20")
    rows1 = {row["amendment_id"]: row for row in pq.read_table(out1).to_pylist()}
    assert set(rows1) == {"119-samdt-1", "118-samdt-10", "118-samdt-20"}
    assert rows1["118-samdt-20"]["sponsor_bioguide_id"] == "S20"
    assert rows1["118-samdt-10"]["sponsor_bioguide_id"] is None

    seed(tmp_path, "amendments", list(rows1.values()))
    r2 = MultiCongressReader([])
    out2 = build_amendments(tmp_path, reader=r2, max_details=1, download_prior=no_download)
    assert any("/amendment/118" in u and "fromDateTime=2024-03-29" in u for u in r2.urls)
    assert len(r2.detail_urls) == 1 and r2.detail_urls[0].split("?")[0].endswith("/118/samdt/10")
    rows2 = {row["amendment_id"]: row for row in pq.read_table(out2).to_pylist()}
    assert rows2["118-samdt-10"]["sponsor_bioguide_id"] == "S10"
    assert rows2["118-samdt-10"]["amended_bill_id"] == "118-s-1"

    # When an already-enriched row is re-listed with a newer updateDate but deferred by max_details,
    # its held enriched revision (2024-04-01, S20) stays current (not shadowed by a detail_read="false"
    # row), and Run 4's overlap window re-lists 2024-05-01 and enriches it alongside the 2024-04-01 revision.
    seed(tmp_path, "amendments", list(rows2.values()))
    r3 = MultiCongressReader(
        [
            {**_amendment(30, "2024-05-02T00:00:00Z"), "congress": 118},
            {**_amendment(20, "2024-05-01T00:00:00Z"), "congress": 118},
        ]
    )
    out3 = build_amendments(tmp_path, reader=r3, max_details=1, download_prior=no_download)
    all3 = pq.read_table(out3).to_pylist()
    current3 = select_current_rows(all3, "amendments")
    assert current3[("118-samdt-30",)]["sponsor_bioguide_id"] == "S30"
    assert current3[("118-samdt-20",)]["update_date"] == "2024-04-01T00:00:00Z"
    assert current3[("118-samdt-20",)]["sponsor_bioguide_id"] == "S20"
    assert current3[("118-samdt-20",)]["amended_bill_id"] == "118-s-1"
    assert current3[("118-samdt-20",)]["detail_read"] == "true"

    seed(tmp_path, "amendments", all3)
    r4 = MultiCongressReader([{**_amendment(20, "2024-05-01T00:00:00Z"), "congress": 118}])
    out4 = build_amendments(tmp_path, reader=r4, max_details=1, download_prior=no_download)
    assert any("/amendment/118" in u and "fromDateTime=2024-04-29" in u for u in r4.urls)
    assert len(r4.detail_urls) == 1 and r4.detail_urls[0].split("?")[0].endswith("/118/samdt/20")
    revs_20_after = {r["update_date"]: r for r in pq.read_table(out4).to_pylist() if r["amendment_id"] == "118-samdt-20"}
    assert revs_20_after["2024-04-01T00:00:00Z"]["detail_read"] == "true"
    assert revs_20_after["2024-05-01T00:00:00Z"]["detail_read"] == "true"
    assert revs_20_after["2024-05-01T00:00:00Z"]["sponsor_bioguide_id"] == "S20"


def test_amendments_quiet_prior_congress_advances_past_90_day_window(tmp_path, monkeypatch):
    """A quiet prior Congress advances its checked-through watermark across runs up to today instead of looping."""
    import shutil
    from datetime import timedelta

    from spicy_regs.transforms import build_amendments as ba

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "118")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)
    fake_today = date(2025, 8, 1)
    monkeypatch.setattr(
        ba,
        "date",
        type("FakeDate", (date,), {"today": classmethod(lambda cls: fake_today)}),
    )

    seed(
        tmp_path,
        "amendments",
        [
            {
                "amendment_id": "118-samdt-1",
                "congress": "118",
                "amendment_type": "samdt",
                "amendment_number": "1",
                "update_date": "2024-12-20T00:00:00Z",
                "sponsor_bioguide_id": "S1",
                "amended_bill_id": "118-hr-1",
            }
        ],
    )

    windows: list[tuple[str, str]] = []
    for run in range(4):
        reader = StubListingReader()
        out = ba.build_amendments(tmp_path, reader=reader, download_prior=no_download)
        assert len(reader.urls) == 1
        url = reader.urls[0]
        from_part = next(p.split("=", 1)[1] for p in url.split("&") if p.startswith("fromDateTime="))[:10]
        to_part = next(p.split("=", 1)[1] for p in url.split("&") if p.startswith("toDateTime="))[:10]
        windows.append((from_part, to_part))
        # Carry this run's output as the next run's prior (including its KV_METADATA).
        shutil.copyfile(out, tmp_path / "_amendments_prior.parquet")

    # Run 0: watermark 2024-12-20 - 3d = 2024-12-17 .. +90d = 2025-03-17
    # Run 1: checked_through 2025-03-17 - 3d = 2025-03-14 .. +90d = 2025-06-12
    # Run 2: checked_through 2025-06-12 - 3d = 2025-06-09 .. min(2025-08-01, +90d) = 2025-08-01
    # Run 3: steady-state 2025-08-01 - 3d = 2025-07-29 .. 2025-08-01
    expected_w0_end = date(2024, 12, 17) + timedelta(days=ba.MAX_WINDOW_DAYS)
    expected_w1_start = expected_w0_end - timedelta(days=ba.OVERLAP_DAYS)
    expected_w1_end = expected_w1_start + timedelta(days=ba.MAX_WINDOW_DAYS)
    expected_w2_start = expected_w1_end - timedelta(days=ba.OVERLAP_DAYS)
    expected_w3_start = fake_today - timedelta(days=ba.OVERLAP_DAYS)
    assert windows == [
        ("2024-12-17", expected_w0_end.isoformat()),
        (expected_w1_start.isoformat(), expected_w1_end.isoformat()),
        (expected_w2_start.isoformat(), fake_today.isoformat()),
        (expected_w3_start.isoformat(), fake_today.isoformat()),
    ]
