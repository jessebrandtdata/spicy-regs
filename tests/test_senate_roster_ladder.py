"""Today's Senate committee file through the shared walled-fetch ladder (ss-ehci): fake rungs, no network or keys."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.congress.committee_rosters import (
    HOUSE_MEMBER_DATA_URL,
    CommitteeRosterBudget,
    CommitteeRosterError,
    CommitteeRosterRefusedError,
)
from spicy_docs.sources.firecrawl import FirecrawlTransportError
from spicy_docs.sources.walled_fetch import DEFAULT_SESSION_MAX_ATTEMPTS, ProxyFetchers
from spicy_docs.sources.zyte import ZyteTransportError

from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources.senate_roster_ladder import LadderCommitteeRosterAcquirer, is_senate_xml
from spicy_regs.transforms import build_committee_rosters as bcr
from tests.test_committee_rosters import StubListingReader
from tests.test_incremental_rollups import no_download
from tests.test_source_evidence import journal

FIXTURES = Path(__file__).parent / "fixtures" / "congress_rosters"
XML = (FIXTURES / "cvc-member-data-excerpt.xml").read_bytes()
HOUSE_XML = (FIXTURES / "memberdata-119-excerpt.xml").read_bytes()
HTML = b"<!DOCTYPE html><html><head><title>U.S. Senate</title></head><body>Committee membership</body></html>"
BUDGET = CommitteeRosterBudget(
    max_requests=3 + DEFAULT_SESSION_MAX_ATTEMPTS,
    max_bytes=4 << 20,
    timeout_seconds=30,
    min_request_interval_seconds=0,
)


class Fetcher:
    """One provider rung: answers ``body`` (or raises ``error``) and counts its calls."""

    def __init__(self, body=None, error=None, content_type="text/xml", resolved_url=None, session=None):
        self.body, self.error, self.content_type, self.resolved_url, self.calls = (
            body, error, content_type, resolved_url, 0,
        )  # fmt: skip
        self.session = session  # Zyte's browser-session answer; None fails as the provider has (HTTP 520)

    def fetch_in_session(self, url, *, session_url, timeout_seconds, max_bytes):
        assert session_url == "https://www.senate.gov/"  # the origin root, then the file fetched same-origin
        if self.session is None:
            raise ZyteTransportError("Zyte acquisition failed with HTTP 520 (/download/temporary-error)")
        if isinstance(self.session, list):
            return self.session.pop(0).fetch(url, timeout_seconds=timeout_seconds, max_bytes=max_bytes)
        return self.session.fetch(url, timeout_seconds=timeout_seconds, max_bytes=max_bytes)

    def fetch(self, url, *, timeout_seconds, max_bytes, mode=None):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return SimpleNamespace(resolved_url=self.resolved_url or url, status_code=200,
                               content_type=self.content_type, body=self.body, request_id="req-1")  # fmt: skip


class Evidence:
    def __init__(self):
        self.captures, self.events = [], []

    def capture(self, capture, *, stage, **fields):
        self.captures.append((stage, capture, fields))

    def event(self, name, **fields):
        self.events.append((name, fields))


def publisher(request: httpx.Request) -> httpx.Response:
    """The publishers as measured: the Clerk answers, the Senate refuses direct clients."""
    if str(request.url) == HOUSE_MEMBER_DATA_URL:
        return httpx.Response(200, headers={"content-type": "text/xml"}, stream=httpx.ByteStream(HOUSE_XML))
    return httpx.Response(403, headers={"content-type": "text/html"}, stream=httpx.ByteStream(b"Forbidden"))


def acquirer(zyte, firecrawl, evidence=None, budget=BUDGET) -> LadderCommitteeRosterAcquirer:
    source = LadderCommitteeRosterAcquirer(budget=budget, transport=httpx.MockTransport(publisher), evidence=evidence)
    source._proxies = ProxyFetchers(cast(Any, zyte), cast(Any, firecrawl))
    return source


def test_zyte_serves_the_file_and_the_rung_is_recorded():
    zyte, firecrawl, evidence = Fetcher(XML), Fetcher(XML), Evidence()
    got = acquirer(zyte, firecrawl, evidence).acquire_senate()
    assert got.roster.senators and got.capture.body == XML and (zyte.calls, firecrawl.calls) == (1, 0)
    assert evidence.captures == [("senate-cvc:zyte_http", got.capture,
                                  {"transport": "zyte_http", "provider_request_id": "req-1"})]
    assert evidence.events[:1] == [("senate-roster-rung", {"rung": "zyte_http", "provider_request_id": "req-1",
                                                       "sha256": got.capture.sha256, "bytes": len(XML)})]  # fmt: skip


def test_firecrawl_serves_when_zyte_fails():
    zyte, firecrawl, evidence = Fetcher(error=ZyteTransportError("Zyte acquisition failed")), Fetcher(XML), Evidence()
    acquirer(zyte, firecrawl, evidence).acquire_senate()
    assert (zyte.calls, firecrawl.calls) == (1, 1)
    assert [stage for stage, _, _ in evidence.captures] == ["senate-cvc:firecrawl_raw"]


def test_every_rung_failing_stops_the_run_with_each_rungs_outcome():
    zyte = Fetcher(error=ZyteTransportError("Zyte acquisition failed"))
    firecrawl = Fetcher(error=FirecrawlTransportError("Firecrawl acquisition failed with HTTP 500"))
    with pytest.raises(CommitteeRosterRefusedError) as refused:
        acquirer(zyte, firecrawl).acquire_senate()
    outcomes = refused.value.__dict__["rung_outcomes"]
    assert [(o.transport.value, o.kind) for o in outcomes] == [
        ("direct", "publisher-refused"), ("zyte_http", "transport-error"), ("firecrawl_raw", "transport-error"),
        ("zyte_session", "transport-error"), ("zyte_session", "transport-error"), ("zyte_session", "transport-error"),
    ]  # fmt: skip


def test_the_session_rung_serves_when_the_other_three_fail():
    """As measured 2026-11-09: direct 403, Zyte HTTP 520, Firecrawl 500; Zyte's same-origin session served the file."""
    session = Fetcher(XML)
    zyte = Fetcher(error=ZyteTransportError("Zyte acquisition failed with HTTP 520"), session=session)
    firecrawl, evidence = (
        Fetcher(error=FirecrawlTransportError("Firecrawl acquisition failed with HTTP 500")),
        Evidence(),
    )
    got = acquirer(zyte, firecrawl, evidence).acquire_senate()
    assert got.capture.body == XML and (zyte.calls, firecrawl.calls, session.calls) == (1, 1, 1)
    assert [stage for stage, _, _ in evidence.captures] == ["senate-cvc:zyte_session"]
    assert evidence.events[0][1]["rung"] == "zyte_session"


def test_a_budget_short_of_the_session_rung_is_refused_before_any_paid_call():
    session = Fetcher(XML)
    zyte, firecrawl = Fetcher(XML, session=session), Fetcher(XML)
    short = CommitteeRosterBudget(max_requests=3, max_bytes=4 << 20, timeout_seconds=30, min_request_interval_seconds=0)
    source = acquirer(zyte, firecrawl, budget=short)
    with pytest.raises(CommitteeRosterRefusedError) as refused:
        source.acquire_senate()
    assert "stops before the session rung, which is attempt 4" in str(refused.value.__cause__)
    assert source.request_count == 0
    assert (zyte.calls, firecrawl.calls, session.calls) == (0, 0, 0)
    assert bcr.ROSTER_BUDGET.max_requests == 3 + DEFAULT_SESSION_MAX_ATTEMPTS


def test_session_rung_recovers_after_single_failure_and_logs_rung_outcomes():
    session_fail = Fetcher(error=ZyteTransportError("Zyte session HTTP 520 (/download/temporary-error)"))
    session_ok = Fetcher(XML)
    zyte = Fetcher(error=ZyteTransportError("Zyte acquisition failed with HTTP 520"), session=[session_fail, session_ok])
    firecrawl = Fetcher(error=FirecrawlTransportError("Firecrawl acquisition failed with HTTP 500"))
    evidence = Evidence()
    roster_budget = replace(bcr.ROSTER_BUDGET, min_request_interval_seconds=0)

    got = acquirer(zyte, firecrawl, evidence, budget=roster_budget).acquire_senate()

    assert got.capture.body == XML
    assert got.request_count == 5
    assert (zyte.calls, firecrawl.calls, session_fail.calls, session_ok.calls) == (1, 1, 1, 1)
    [outcomes_event] = [fields for name, fields in evidence.events if name == "senate-roster-rung-outcomes"]
    assert outcomes_event["serving_rung"] == "zyte_session"
    assert outcomes_event["provider_request_id"] == "req-1"
    assert [(entry["transport"], entry["kind"]) for entry in outcomes_event["rung_outcomes"]] == [
        ("direct", "publisher-refused"),
        ("zyte_http", "transport-error"),
        ("firecrawl_raw", "transport-error"),
        ("zyte_session", "transport-error"),
    ]


def test_refusal_records_rung_outcomes_in_capture_evidence_with_sanitized_paths(tmp_path):
    evidence = CaptureEvidence(tmp_path, "committee_rosters")
    session_fail = [
        Fetcher(error=ZyteTransportError("Zyte session failure from /Users/runner/tmp/session.json"))
        for _ in range(DEFAULT_SESSION_MAX_ATTEMPTS)
    ]
    zyte = Fetcher(error=ZyteTransportError("Zyte HTTP 520"), session=session_fail)
    firecrawl = Fetcher(error=FirecrawlTransportError("Firecrawl HTTP 500"))
    roster_budget = replace(bcr.ROSTER_BUDGET, min_request_interval_seconds=0)

    with pytest.raises(CommitteeRosterRefusedError):
        acquirer(zyte, firecrawl, evidence, budget=roster_budget).acquire_senate()

    [outcomes_event] = [row for row in journal(evidence) if row["event"] == "senate-roster-rung-outcomes"]
    assert outcomes_event["serving_rung"] is None
    assert [(entry["transport"], entry["kind"]) for entry in outcomes_event["rung_outcomes"]] == [
        ("direct", "publisher-refused"),
        ("zyte_http", "transport-error"),
        ("firecrawl_raw", "transport-error"),
        ("zyte_session", "transport-error"),
        ("zyte_session", "transport-error"),
        ("zyte_session", "transport-error"),
    ]
    assert "<local>/session.json" in (outcomes_event["rung_outcomes"][-1]["detail"] or "")


@pytest.mark.parametrize("content_type", ["text/html", "text/xml"])
def test_an_html_page_escalates_to_the_next_rung(content_type):
    """A 2xx page about the file, however labeled, is an error page: the ladder asks Firecrawl (spicy-docs 0.80.0)."""
    zyte, firecrawl, evidence = Fetcher(HTML, content_type=content_type), Fetcher(XML), Evidence()
    got = acquirer(zyte, firecrawl, evidence).acquire_senate()
    assert got.capture.body == XML and (zyte.calls, firecrawl.calls) == (1, 1)
    assert [stage for stage, _, _ in evidence.captures] == ["senate-cvc:firecrawl_raw"]


def test_error_pages_on_every_rung_stop_the_run_unread():
    evidence = Evidence()
    zyte, firecrawl = Fetcher(HTML, content_type="text/html"), Fetcher(HTML, content_type="text/xml")
    with pytest.raises(CommitteeRosterRefusedError) as refused:
        acquirer(zyte, firecrawl, evidence).acquire_senate()
    assert [(o.transport.value, o.kind) for o in refused.value.__dict__["rung_outcomes"]] == [
        ("direct", "publisher-refused"), ("zyte_http", "error-page"), ("firecrawl_raw", "error-page"),
        ("zyte_session", "transport-error"), ("zyte_session", "transport-error"), ("zyte_session", "transport-error"),
    ]  # fmt: skip
    assert evidence.captures == []


@pytest.mark.parametrize(("content_type", "resolved_url", "reason"), [
    ("text/html", None, "Content-Type"),  # the file itself, under another media type
    ("text/xml", "https://www.senate.gov/legislative/LIS_MEMBER/other.xml", "final URL"),
])  # fmt: skip
def test_the_file_with_a_wrong_label_stops_the_ladder_unread(content_type, resolved_url, reason):
    """Not an error page, so no escalation: the capture's own checks refuse it and Firecrawl is never asked."""
    zyte, firecrawl, evidence = (
        Fetcher(XML, content_type=content_type, resolved_url=resolved_url),
        Fetcher(XML),
        Evidence(),
    )
    with pytest.raises(CommitteeRosterError, match=reason):
        acquirer(zyte, firecrawl, evidence).acquire_senate()
    assert firecrawl.calls == 0 and evidence.captures == []


def test_a_byte_order_mark_before_the_xml_is_the_file():
    assert is_senate_xml(b"\xef\xbb\xbf" + XML) and not is_senate_xml(b"\xef\xbb\xbf" + HTML)
    got = acquirer(Fetcher(b"\xef\xbb\xbf" + XML), Fetcher(XML)).acquire_senate()
    assert got.roster.senators


@pytest.fixture(autouse=True)
def scoped(monkeypatch):
    monkeypatch.setattr(bcr, "current_congress", lambda: 119)
    monkeypatch.setattr("spicy_docs.sources.walled_fetch.time.sleep", lambda _seconds: None)


def test_the_ladder_acquirer_changes_only_the_senate_request(tmp_path):
    _, assignments, _ = bcr.build_committee_rosters(
        tmp_path, reader=StubListingReader(), rosters=acquirer(Fetcher(XML), Fetcher(XML)), download_prior=no_download
    )
    assert {row["chamber"] for row in pq.read_table(assignments).to_pylist()} == {"house", "senate"}


def test_the_run_still_stops_when_every_rung_fails(tmp_path):
    zyte = Fetcher(error=ZyteTransportError("Zyte acquisition failed"))
    firecrawl = Fetcher(error=FirecrawlTransportError("Firecrawl acquisition failed with HTTP 500"))
    with pytest.raises(CommitteeRosterRefusedError):
        bcr.build_committee_rosters(
            tmp_path, reader=StubListingReader(), rosters=acquirer(zyte, firecrawl), download_prior=no_download
        )


def test_the_opt_in_builds_the_ladder_acquirer(monkeypatch, tmp_path):
    built = {}

    class Recording(LadderCommitteeRosterAcquirer):
        def __init__(self, **kwargs):
            built.update(kwargs)
            super().__init__(**kwargs, transport=httpx.MockTransport(publisher))
            self._proxies = ProxyFetchers(cast(Any, Fetcher(XML)), cast(Any, Fetcher(XML)))

    monkeypatch.setattr("spicy_regs.sources.senate_roster_ladder.LadderCommitteeRosterAcquirer", Recording)
    bcr.build_committee_rosters(tmp_path, reader=StubListingReader(), download_prior=no_download,
                                senate_paid_ladder=True)  # fmt: skip
    assert built["budget"] is bcr.ROSTER_BUDGET and "evidence" in built


def test_the_hosted_rollup_gates_the_ladder_flag_and_keys_behind_explicit_opt_in():
    import yaml

    workflows = Path(__file__).parents[1] / ".github" / "workflows"
    shared_text = (workflows / "_rollup.yml").read_text()
    shared_doc = yaml.safe_load(shared_text)
    shared_on = shared_doc[True] if True in shared_doc else shared_doc["on"]
    ladder_input = shared_on["workflow_call"]["inputs"]["senate_paid_ladder"]
    assert ladder_input["type"] == "boolean"
    assert ladder_input["default"] is False
    assert ladder_input.get("required", False) is False

    run_step = next(step for step in shared_doc["jobs"]["rollup"]["steps"] if step.get("name") == "Run rollup")
    env = run_step["env"]
    assert env["SENATE_PAID_LADDER"] == "${{ inputs.senate_paid_ladder }}"
    assert "if [ \"$COMMAND\" = 'run-rollup-committee-rosters' ]; then\n" not in run_step["run"]
    assert (
        "if [ \"$COMMAND\" = 'run-rollup-committee-rosters' ] && [ \"$SENATE_PAID_LADDER\" = \"true\" ]; then\n"
        "  ARGS+=(--senate-paid-ladder)\n"
        "fi"
        in run_step["run"]
    )
    assert "(inputs.command == 'run-rollup-committee-rosters' && inputs.senate_paid_ladder)" in env["ZYTE_TOKEN"]
    assert (
        env["FIRECRAWL_API_KEY"]
        == "${{ (inputs.command == 'run-rollup-committee-rosters' && inputs.senate_paid_ladder) && secrets.FIRECRAWL_API_KEY || '' }}"
    )

    caller_doc = yaml.safe_load((workflows / "rollup-committee-rosters.yml").read_text())
    caller_on = caller_doc[True] if True in caller_doc else caller_doc["on"]
    dispatch_input = caller_on["workflow_dispatch"]["inputs"]["senate_paid_ladder"]
    assert dispatch_input["type"] == "boolean"
    assert dispatch_input["default"] is False
    assert (
        caller_doc["jobs"]["run"]["with"]["senate_paid_ladder"]
        == "${{ github.event_name == 'workflow_dispatch' && inputs.senate_paid_ladder || false }}"
    )


def test_default_committee_rosters_build_does_not_enable_paid_ladder(monkeypatch, tmp_path):
    from spicy_regs.pipelines.rollups.committee_rosters import CommitteeRostersRollup

    assert CommitteeRostersRollup.senate_paid_ladder is False

    def _forbid_ladder(**kwargs):
        raise AssertionError("LadderCommitteeRosterAcquirer must not be built without explicit opt-in")

    monkeypatch.setattr("spicy_regs.sources.senate_roster_ladder.LadderCommitteeRosterAcquirer", _forbid_ladder)

    class _DirectAcquirer:
        def __init__(self, *, budget):
            self.budget = budget

        def acquire_house(self, *, congress, session=None, max_bytes=None, archived_at=None):
            from spicy_docs.sources.congress.committee_rosters import parse_house_member_data

            return SimpleNamespace(
                roster=parse_house_member_data(HOUSE_XML, congress=congress, session=session),
                capture=SimpleNamespace(observed_at="2026-11-26T00:00:00Z"),
            )

        def acquire_senate(self, *, max_bytes=None, archived_at=None):
            from spicy_docs.sources.congress.committee_rosters import parse_senate_cvc

            return SimpleNamespace(
                roster=parse_senate_cvc(XML),
                capture=SimpleNamespace(observed_at="2026-11-26T00:00:00Z"),
            )

    monkeypatch.setattr(bcr, "CommitteeRosterAcquirer", _DirectAcquirer)
    _, assignments, _ = bcr.build_committee_rosters(tmp_path, reader=StubListingReader(), download_prior=no_download)
    assert {row["chamber"] for row in pq.read_table(assignments).to_pylist()} == {"house", "senate"}
