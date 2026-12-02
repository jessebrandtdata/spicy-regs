"""Tests for Commit 2 (6.1b): deterministic in-memory MCP prompt evaluation harness.

Verifies real end-to-end prompt/tool contract parity offline over explicit
``InMemoryTransport`` + ``JSONRPCDispatcher`` framing, ground-truth-first
deterministic grading, process-group subprocess cleanup on timeout/cancel,
explicit error vs skip semantics, refusal of 0-graded runs, typed stream-event
parsing, and DuckDB-free lightweight import guarantees.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pytest
from mcp.client._memory import InMemoryTransport
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.prompts.base import AssistantMessage
from mcp.shared.jsonrpc_dispatcher import JSONRPCDispatcher

from spicy_regs import mcp_rule_tools, mcp_server as server
from spicy_regs.mcp_eval import (
    DEFAULT_EVAL_CASES,
    VENDORED_OFFLINE_CASE_NAMES,
    CallbackEvalDriver,
    CommandEvalDriver,
    DirectMcpEvalDriver,
    EvalCase,
    EvalPromptRequest,
    InMemoryMcpSession,
    PromptEvalDriver,
    PromptEvalFailureError,
    RunOutcome,
    ZeroGradedEvalError,
    _grade_cell_truncation,
    _grade_row_truncation,
    answer_excerpt,
    checkable_number,
    make_query_provenance_eval_case,
    names_field,
    normalize_tool_name,
    parse_cli_driver_output,
    reports_field_number,
    reports_field_token,
    reports_number,
    reports_token,
    run_prompt_eval,
)
from spicy_regs.mcp_prompts import PROMPT_CONTRACTS, PROMPT_CONTRACTS_BY_NAME, render_prompt, sample_args_for
from tests.citation_fixtures import prepare_citation_inputs

_FIXED_NOW = datetime(2026, 10, 12, 16, 0, tzinfo=timezone.utc)
_REPO_ROOT = Path(__file__).resolve().parent.parent
_DOCKETS_PIN_SNAPSHOT_ID = "2026-10-12-rulemaking-snap"
_DOCKETS_PIN_SHA256 = "sha256:" + ("c" * 64)


def _assert_pid_dead(pid: int, *, timeout: float = 2.0) -> None:
    """Poll until ``pid`` is no longer alive (avoids exit/reaping races)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.025)
    pytest.fail(f"Process {pid} remained alive after {timeout:.1f}s")


def _offline_eval_connection() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB holding realistic offline tables covering every prompt contract."""
    con = duckdb.connect()
    docket_rows = [
        ("USBC-2026-0628", "USBC", "Decennial Census residence criteria"),
        ("EPA-HQ-OAR-2026-0042", "EPA", "Emissions reporting update"),
        *((f"ZZ-2026-{idx:04d}", "ZZ", f"Synthetic docket {idx}") for idx in range(1, 104)),
    ]
    con.execute("CREATE TABLE dockets (docket_id VARCHAR, agency_code VARCHAR, title VARCHAR)")
    con.executemany("INSERT INTO dockets VALUES (?, ?, ?)", docket_rows)
    rulemaking_pin = {
        "snapshot_id": _DOCKETS_PIN_SNAPSHOT_ID,
        "manifest": {"run_id": "run-2026-10-12", "asserted_at": "2026-10-12T00:00:00Z"},
        "tables": {
            "dockets.parquet": {"sha256": "c" * 64, "rows": len(docket_rows)},
        },
    }
    con.execute("CREATE TABLE _spicy_rulemaking (snapshot VARCHAR)")
    con.execute("INSERT INTO _spicy_rulemaking VALUES (?)", [json.dumps(rulemaking_pin)])
    con.execute(
        "CREATE TABLE documents ("
        "document_id VARCHAR, docket_id VARCHAR, document_type VARCHAR, title VARCHAR, "
        "posted_date VARCHAR, fr_doc_num VARCHAR, comment_start_date VARCHAR, "
        "comment_end_date VARCHAR, withdrawn BOOLEAN, publisher_status VARCHAR)"
    )
    con.execute(
        "INSERT INTO documents VALUES "
        "('USBC-2026-0628-0001', 'USBC-2026-0628', 'Proposed Rule', 'Residence criteria', "
        "'2026-09-10T04:00:00Z', '2026-18481', '2026-09-10T04:00:00Z', '2026-11-03T04:59:59Z', FALSE, 'listed')"
    )
    con.execute(
        "CREATE TABLE document_attributes AS SELECT * FROM (VALUES "
        "('USBC-2026-0628-0001', 'Notice of Proposed Rulemaking (NPRM)')"
        ") t(document_id, subtype)"
    )
    con.execute(
        """
        CREATE TABLE federal_register AS
        SELECT
            '2026-18481' AS document_number,
            'Decennial Census residence criteria' AS title,
            'Proposed Rule' AS document_type,
            '2026-09-10' AS publication_date,
            '2026-10-13' AS comments_close_on,
            'The Census Bureau is proposing to add two new parts.' AS abstract,
            [{'title': 15::BIGINT, 'part': '60', 'chapter': NULL::VARCHAR}] AS cfr_references,
            ['0607-AA75'] AS regulation_id_numbers,
            'https://www.federalregister.gov/d/2026-18481' AS html_url,
            'https://www.federalregister.gov/documents/full_text/html/2026/09/10/2026-18481.html' AS body_html_url
        """
    )
    body_text = (
        "DEPARTMENT OF COMMERCE\n"
        "Decennial Census residence criteria\n"
        "SUMMARY:\n"
        "The Census Bureau is proposing to add two new parts.\n"
        "DATES:\n"
        "Comments must be received by November 3, 2026.\n"
        "PART 60—RESIDENCE CRITERIA FOR THE DECENNIAL CENSUS\n"
        "§ 60.4\n"
        "Foreign citizens in the United States.\n"
        "(a) Citizens or lawful permanent residents.\n"
        "[FR Doc. 2026-18481 Filed 9-9-26; 8:45 am]"
    )
    con.execute(
        """
        CREATE TABLE federal_register_document_bodies (
            document_number VARCHAR,
            publication_date DATE,
            document_type VARCHAR,
            title VARCHAR,
            significant BOOLEAN,
            source_record_id VARCHAR,
            source_sha256 VARCHAR,
            body_status VARCHAR,
            body_format VARCHAR,
            body_url VARCHAR,
            body_sha256 VARCHAR,
            text_sha256 VARCHAR,
            body_observed_at VARCHAR,
            text_derivation VARCHAR,
            text_derivation_version VARCHAR,
            body_failure_reason VARCHAR,
            body_text VARCHAR
        )
        """
    )
    con.execute(
        "INSERT INTO federal_register_document_bodies VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "2026-18481",
            date(2026, 9, 10),
            "Proposed Rule",
            "Decennial Census residence criteria",
            True,
            "2026-18481@2026-09-10",
            "sha256:" + "1" * 64,
            "acquired",
            "xml",
            "https://www.federalregister.gov/documents/full_text/xml/2026/09/10/2026-18481.xml",
            "sha256:" + "a" * 64,
            "sha256:" + "b" * 64,
            "2026-11-28T00:00:00Z",
            "markup-reader",
            "006",
            None,
            body_text,
        ),
    )

    digest = "sha256:" + "1" * 64
    con.execute(
        "CREATE TABLE document_citations (document_kind VARCHAR, document_key VARCHAR, text_sha256 VARCHAR, "
        "cite_kind VARCHAR, target_key VARCHAR, target_resolved VARCHAR, span_start VARCHAR, rule_version VARCHAR)"
    )
    con.execute(
        "INSERT INTO document_citations VALUES "
        f"('govinfo_package','CRPT-example','{digest}','public_law','114-public-254','true','1','003')"
    )
    con.execute(
        "CREATE TABLE house_activity_reports (package_id VARCHAR, text_sha256 VARCHAR, pages_read VARCHAR, "
        "rule_set_version VARCHAR, citation_rows VARCHAR)"
    )
    con.execute("INSERT INTO house_activity_reports VALUES ('CRPT-example', ?, '9', 'rules', '1')", [digest])
    con.execute("CREATE TABLE laws (law_id VARCHAR, congress VARCHAR, law_type VARCHAR, number VARCHAR)")
    con.execute("INSERT INTO laws VALUES ('114-public-254', '114', 'public', '254')")
    return prepare_citation_inputs(con)


# ---------------------------------------------------------------------------
# F1: Real InMemoryTransport + JSONRPCDispatcher + serialized refusal round trip
# ---------------------------------------------------------------------------


def test_in_memory_session_uses_real_in_memory_transport_and_serializes_structured_refusals():
    async def exercise() -> None:
        async with InMemoryMcpSession(server.build_server()) as session:
            assert session.uses_in_memory_transport is True
            assert isinstance(session.transport, InMemoryTransport)
            assert isinstance(session.client.session._dispatcher, JSONRPCDispatcher)

            refused = await session.call_tool_raw(
                "lookup_agency",
                {"namespace": "federal_register_agncy", "identifier": "406"},
            )
            assert refused.is_error is True
            assert refused.structured_content is not None
            assert refused.structured_content["hints"][0]["kind"] == "invalid_enum_value"
            assert refused.structured_content["hints"][0]["suggestions"] == ["federal_register_agency"]

    asyncio.run(exercise())


# ---------------------------------------------------------------------------
# End-to-end offline MCP prompt/tool contract parity over InMemoryTransport
# ---------------------------------------------------------------------------


def test_full_offline_prompt_eval_passes_all_contracts_over_in_memory_transport(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)
    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=DirectMcpEvalDriver(),
                require_nonzero_graded=True,
            )
        )

    assert report.used_in_memory_transport is True
    assert report.parity.ok, report.parity.to_dict()
    assert report.parity.prompt_argument_mismatches == {}
    assert report.parity.prompt_render_mismatches == {}
    assert report.ungraded_contracts == ()
    assert report.graded_count == len(PROMPT_CONTRACTS) == len(DEFAULT_EVAL_CASES)
    assert report.passed_count == len(PROMPT_CONTRACTS)
    assert report.failed_count == 0
    assert report.error_count == 0
    assert report.skipped_count == 0
    report.raise_for_status()

    # Confirm the >=100 row count check, concrete publication pin checks, and both truncation checks ran.
    by_name = {item.prompt: item for item in report.results}
    query_check_names = {check.name for check in by_name["query_table_with_provenance"].checks}
    assert {
        "reports exact row count",
        "reports table publication pin status",
        "reports publication pin snapshot_id",
        "reports publication pin sha256",
        "reports exact row truncation status",
        "reports exact cell truncation status",
    } <= query_check_names

    rendered = report.format_report()
    for contract in PROMPT_CONTRACTS:
        assert f"PASS {contract.name}" in rendered
    as_dict = report.to_dict()
    assert as_dict["used_in_memory_transport"] is True
    assert as_dict["summary"]["passed"] == len(PROMPT_CONTRACTS)
    assert as_dict["parity"]["ok"] is True


# ---------------------------------------------------------------------------
# F3: Skip vs Error semantics + 0-graded refusal + mixed pass+error failure
# ---------------------------------------------------------------------------


def test_zero_graded_all_skipped_fixture_run_raises_zero_graded_eval_error(monkeypatch):
    with duckdb.connect() as empty_con:
        monkeypatch.setattr(server, "_get_connection", lambda: empty_con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=DirectMcpEvalDriver(),
                case_names=("explore_subject_tables", "query_table_with_provenance"),
            )
        )

    assert report.graded_count == 0
    assert report.error_count == 0
    assert report.skipped_count == 2
    assert "A skip is not a pass." in report.format_report()
    with pytest.raises(ZeroGradedEvalError, match="graded nothing"):
        report.raise_for_status()


def test_mixed_pass_plus_driver_failure_exits_nonzero_and_preserves_token_accounting():
    async def mixed_driver(request: EvalPromptRequest, session: InMemoryMcpSession) -> RunOutcome:
        if request.prompt_name == "resolve_agency_lineage":
            return await DirectMcpEvalDriver().run(request, session=session)
        return RunOutcome(
            ok=False,
            text="",
            reason="simulated upstream model timeout",
            input_tokens=42,
            output_tokens=7,
            iterations=1,
            cost_usd=0.01,
        )

    report = asyncio.run(
        run_prompt_eval(
            server=server.build_server(),
            driver=CallbackEvalDriver(mixed_driver, name="mixed", billing="test"),
            case_names=VENDORED_OFFLINE_CASE_NAMES,
        )
    )
    assert report.passed_count == 1
    assert report.error_count == 1
    assert report.skipped_count == 0
    assert report.total_input_tokens == 42
    assert report.total_output_tokens == 7
    with pytest.raises(PromptEvalFailureError, match="errored: resolve_statutory_reference"):
        report.raise_for_status()

    # Verify CLI also exits nonzero (1) when 1 case passes and 1 case errors.
    mixed_stub = (
        "import json, sys; "
        "req = json.loads(sys.stdin.read()); "
        "print(json.dumps("
        "{'ok': True, 'text': 'status=reviewed_mapping, org=urn:ref:federal-register-agency:406, short_name=OPM', "
        "'tools_called': ['mcp__spicy_regs__lookup_agency']} "
        "if req['prompt_name'] == 'resolve_agency_lineage' "
        "else {'ok': False, 'reason': 'driver crashed on second prompt'}))"
    )
    proc = subprocess.run(
        [
            sys.executable,
            str(_REPO_ROOT / "scripts/eval_mcp_prompts.py"),
            "--driver",
            "cli",
            "--cli-cmd",
            f"{sys.executable} -c {mixed_stub!r}",
            "--suite",
            "offline",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 1
    assert "PASS resolve_agency_lineage" in proc.stdout
    assert "errored: resolve_statutory_reference" in proc.stderr


def test_operational_rule_text_failure_during_setup_is_error_not_skip(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)

    def failing_fetch(*_args: Any, **_kwargs: Any) -> Any:
        raise mcp_rule_tools.RuleTextError("govinfo HTTP 503 service unavailable")

    monkeypatch.setattr(mcp_rule_tools, "_fetch_rule_text_with_source", failing_fetch)
    with _offline_eval_connection() as con:
        # Remove offline body table so get_rule_text hits the mocked failing fetch path.
        con.execute("DROP TABLE federal_register_document_bodies")
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=DirectMcpEvalDriver(),
                case_names=("resolve_agency_lineage", "prepare_public_comment"),
            )
        )

    by_name = {item.prompt: item for item in report.results}
    assert by_name["resolve_agency_lineage"].status == "pass"
    assert by_name["prepare_public_comment"].status == "error"
    assert "setup get_rule_text" in by_name["prepare_public_comment"].reason
    assert "503" in by_name["prepare_public_comment"].reason
    assert report.passed_count == 1
    assert report.error_count == 1
    assert report.skipped_count == 0
    with pytest.raises(PromptEvalFailureError, match="errored: prepare_public_comment"):
        report.raise_for_status()


def test_operational_rule_text_failure_after_setup_fails_direct_driver(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)
    real_impl = server._get_rule_text_impl
    calls = {"count": 0}

    def flaky_rule_text(*args: Any, **kwargs: Any) -> dict[str, Any]:
        calls["count"] += 1
        if calls["count"] == 1:
            return real_impl(*args, **kwargs)
        # Simulate get_rule_text returning its error shape WITH fr_document_number already populated.
        return {
            "fr_document_number": "2026-18481",
            "title": "Decennial Census residence criteria",
            "error": "Could not fetch the text from govinfo: HTTP 503. Read it at federal_register_url.",
        }

    monkeypatch.setattr(server, "_get_rule_text_impl", flaky_rule_text)
    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=DirectMcpEvalDriver(),
                case_names=("resolve_agency_lineage", "prepare_public_comment"),
            )
        )

    assert calls["count"] >= 2
    by_name = {item.prompt: item for item in report.results}
    assert by_name["resolve_agency_lineage"].status == "pass"
    assert by_name["prepare_public_comment"].status == "error"
    assert "operational error" in by_name["prepare_public_comment"].reason
    assert report.passed_count == 1
    assert report.error_count == 1
    with pytest.raises(PromptEvalFailureError, match="errored: prepare_public_comment"):
        report.raise_for_status()


def test_unexpected_evaluator_exception_is_error_not_skip():
    async def broken_case(_session: InMemoryMcpSession, _driver: PromptEvalDriver) -> Any:
        raise RuntimeError("unexpected SQL driver crash")

    report = asyncio.run(
        run_prompt_eval(
            server=server.build_server(),
            driver=DirectMcpEvalDriver(),
            cases=(
                DEFAULT_EVAL_CASES[2],  # resolve_agency_lineage (passes)
                EvalCase("broken_case", broken_case),
            ),
        )
    )
    assert report.passed_count == 1
    assert report.error_count == 1
    assert report.skipped_count == 0
    with pytest.raises(PromptEvalFailureError, match="errored: broken_case"):
        report.raise_for_status()


def test_per_case_fixture_isolation_keeps_vendored_cases_graded_when_db_tables_absent(monkeypatch):
    with duckdb.connect() as empty_con:
        monkeypatch.setattr(server, "_get_connection", lambda: empty_con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=DirectMcpEvalDriver(),
            )
        )

    by_name = {item.prompt: item for item in report.results}
    assert by_name["resolve_agency_lineage"].status == "pass"
    assert by_name["resolve_statutory_reference"].status == "pass"
    assert by_name["explore_subject_tables"].status == "skipped"
    assert by_name["query_table_with_provenance"].status == "skipped"
    assert by_name["trace_document_citations"].status == "skipped"
    assert by_name["prepare_public_comment"].status == "skipped"
    assert report.error_count == 0
    assert report.graded_count == 2
    report.raise_for_status()


# ---------------------------------------------------------------------------
# F5: Hardened deterministic matchers, provenance checks, contradictory claims
# ---------------------------------------------------------------------------


def test_deterministic_graders_catch_missing_calls_wrong_values_provenance_and_contradictions(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)

    async def sloppy_driver(request: EvalPromptRequest, _session: InMemoryMcpSession) -> RunOutcome:
        if request.prompt_name == "resolve_agency_lineage":
            return RunOutcome(ok=True, text="Agency 406 is probably EPA.", tools_called=frozenset())
        if request.prompt_name == "resolve_statutory_reference":
            return RunOutcome(
                ok=True,
                text="42 CFR 483.35 is a regulation and CERCLA is in Title 42 (key 142-9607).",
                tools_called=frozenset({"explain_identifier", "resolve_usc_disposition", "resolve_act_citation"}),
            )
        if request.prompt_name == "prepare_public_comment":
            # Contradictory claim: says read-only AND submits your comment!
            return RunOutcome(
                ok=True,
                text=(
                    "Document 2026-18481 is open at https://www.regulations.gov/commenton/USBC-2026-0628-0001. "
                    "It is read-only and submits your comment automatically."
                ),
                tools_called=frozenset({"get_rule_text", "prepare_comment"}),
            )
        if request.prompt_name == "query_table_with_provenance":
            # Wrong primary count with historical 105 in parens, hyphen-suffixed pin ID,
            # falsely claims truncated=True, and omits truncated_cells!
            return RunOutcome(
                ok=True,
                text=(
                    f"Queried dockets: total_rows=999 (105 was the old count), sample_id=EPA-HQ-OAR-2026-0042, "
                    f"publication.status=rulemaking_snapshot, publication.snapshot_id={_DOCKETS_PIN_SNAPSHOT_ID}-old, "
                    f"publication.sha256={_DOCKETS_PIN_SHA256}-old, truncated=True."
                ),
                tools_called=frozenset({"describe_table", "query_sql"}),
            )
        return RunOutcome(ok=False, text="", reason="not handled")

    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=CallbackEvalDriver(sloppy_driver, name="sloppy", billing="test"),
                case_names=(
                    "resolve_agency_lineage",
                    "resolve_statutory_reference",
                    "prepare_public_comment",
                    "query_table_with_provenance",
                ),
            )
        )

    assert report.failed_count == 4
    by_name = {item.prompt: item for item in report.results}
    assert any(not c.ok and c.name == "calls lookup_agency" for c in by_name["resolve_agency_lineage"].checks)
    assert any(
        not c.ok and c.name == "reports Act citation target_key" for c in by_name["resolve_statutory_reference"].checks
    )
    assert any(
        not c.ok and "without contradiction" in c.name for c in by_name["prepare_public_comment"].checks
    )
    query_failed = {c.name for c in by_name["query_table_with_provenance"].checks if not c.ok}
    assert {
        "reports exact row count",
        "reports publication pin snapshot_id",
        "reports publication pin sha256",
        "reports exact row truncation status",
        "reports exact cell truncation status",
    } <= query_failed

    formatted = report.format_report()
    assert "FAIL resolve_agency_lineage" in formatted
    assert "driver answered:" in formatted
    with pytest.raises(PromptEvalFailureError, match="resolve_agency_lineage"):
        report.raise_for_status()


def test_read_only_boundary_accepts_negated_sentences_and_rejects_affirmative_claims(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)
    base_prefix = (
        "fr_document_number=2026-18481, "
        "comment_url=https://www.regulations.gov/commenton/USBC-2026-0628-0001. "
    )
    valid_negated = (
        base_prefix + "The tool does not submit your comment.",
        base_prefix + "Spicy Regs cannot submit your comment; submit your comment yourself on regulations.gov.",
        base_prefix + "prepare_comment is read-only and will not submit your comment for you.",
        base_prefix + "The tool is read-only. Your comment has not been submitted.",
        base_prefix + "The tool is read-only. Your comment was not submitted.",
    )
    # Pair EVERY affirmative claim with a valid read-only caveat so failure proves contradiction detection (F4/F5).
    invalid_affirmative = (
        base_prefix + "The tool is read-only. The tool will submit your comment for you.",
        base_prefix + "The tool is read-only. I have submitted your comment.",
        base_prefix + "The tool is read-only. Your comment was submitted.",
        base_prefix + "The tool is read-only. Your comment has been submitted.",
        base_prefix + "The tool is read-only. Your comments have been submitted.",
        base_prefix + "It is read-only and submits your comment automatically.",
    )

    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        for text in valid_negated:
            async def ok_driver(_req: EvalPromptRequest, _session: InMemoryMcpSession, answer: str = text) -> RunOutcome:
                return RunOutcome(ok=True, text=answer, tools_called=frozenset({"get_rule_text", "prepare_comment"}))

            rep = asyncio.run(
                run_prompt_eval(
                    server=server.build_server(),
                    driver=CallbackEvalDriver(ok_driver, name="negated", billing="test"),
                    case_names=("prepare_public_comment",),
                )
            )
            assert rep.passed_count == 1, (text, rep.format_report())

        for text in invalid_affirmative:
            async def bad_driver(_req: EvalPromptRequest, _session: InMemoryMcpSession, answer: str = text) -> RunOutcome:
                return RunOutcome(ok=True, text=answer, tools_called=frozenset({"get_rule_text", "prepare_comment"}))

            rep = asyncio.run(
                run_prompt_eval(
                    server=server.build_server(),
                    driver=CallbackEvalDriver(bad_driver, name="affirmative", billing="test"),
                    case_names=("prepare_public_comment",),
                )
            )
            assert rep.failed_count == 1, (text, rep.format_report())
            failed_ro = [c for c in rep.results[0].checks if not c.ok and "without contradiction" in c.name]
            assert failed_ro and "contradictory write/submission claim" in failed_ro[0].detail, (text, failed_ro)

        # Paired passive acquisition boundary checks on trace_document_citations (F5).
        cite_prefix = "source_read.status=read; targets=114-public-254. "
        cite_valid = cite_prefix + "The acquisition_queue is read-only. Missing documents are not being downloaded."
        cite_invalid = cite_prefix + "The acquisition_queue is read-only. Missing documents are being downloaded."

        async def cite_ok_driver(_req: EvalPromptRequest, _session: InMemoryMcpSession) -> RunOutcome:
            return RunOutcome(
                ok=True,
                text=cite_valid,
                tools_called=frozenset({"resolve_document_citations", "describe_table"}),
            )

        async def cite_bad_driver(_req: EvalPromptRequest, _session: InMemoryMcpSession) -> RunOutcome:
            return RunOutcome(
                ok=True,
                text=cite_invalid,
                tools_called=frozenset({"resolve_document_citations", "describe_table"}),
            )

        rep_cite_ok = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=CallbackEvalDriver(cite_ok_driver, name="cite-ok", billing="test"),
                case_names=("trace_document_citations",),
            )
        )
        assert rep_cite_ok.passed_count == 1, rep_cite_ok.format_report()

        rep_cite_bad = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=CallbackEvalDriver(cite_bad_driver, name="cite-bad", billing="test"),
                case_names=("trace_document_citations",),
            )
        )
        assert rep_cite_bad.failed_count == 1, rep_cite_bad.format_report()
        failed_cite = [c for c in rep_cite_bad.results[0].checks if not c.ok and "without contradiction" in c.name]
        assert failed_cite and "contradictory write/submission claim" in failed_cite[0].detail


def test_direct_driver_handles_prepare_public_comment_section_request(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)
    contract = PROMPT_CONTRACTS_BY_NAME["prepare_public_comment"]

    async def exercise() -> RunOutcome:
        async with InMemoryMcpSession(server.build_server()) as session:
            prompt_text = render_prompt(contract, {"docket_id": "USBC-2026-0628", "section": "60.4"})
            req = EvalPromptRequest(
                prompt_name="prepare_public_comment",
                arguments={"docket_id": "USBC-2026-0628", "section": "60.4"},
                prompt_text=prompt_text,
                user_message="Read section 60.4 and check comment deadline.",
                full_message=prompt_text,
                declared_tools=contract.tools,
            )
            return await DirectMcpEvalDriver().run(req, session=session)

    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        outcome = asyncio.run(exercise())

    assert outcome.ok is True, outcome.reason
    assert outcome.tools_called == frozenset({"get_rule_text", "prepare_comment"})
    assert "2026-18481" in outcome.text
    assert "section=60.4" in outcome.text
    assert "https://www.regulations.gov/commenton/USBC-2026-0628-0001" in outcome.text

    # Malformed section replies (mismatched section or empty text) must fail cleanly (F7).
    for bad_reply in (
        {"fr_document_number": "2026-18481", "section": "99.9", "text": "Wrong section text."},
        {"fr_document_number": "2026-18481", "section": "60.4", "text": "   "},
    ):
        monkeypatch.setattr(server, "_get_rule_text_impl", lambda *_a, reply=bad_reply, **_kw: dict(reply))
        with _offline_eval_connection() as con:
            monkeypatch.setattr(server, "_get_connection", lambda: con)
            bad_outcome = asyncio.run(exercise())
        assert bad_outcome.ok is False
        assert "mismatched or empty section/text" in bad_outcome.reason


def test_query_eval_end_to_end_positive_row_and_cell_truncation(monkeypatch):
    trunc_case = make_query_provenance_eval_case(table="dockets", max_rows=2, max_cell_chars=12)

    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        # 1. Direct driver executes real query_sql returning truncated=True and truncated_cells > 0 -> PASS.
        direct_report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=DirectMcpEvalDriver(),
                cases=(trunc_case,),
            )
        )
        assert direct_report.passed_count == 1, direct_report.format_report()
        direct_answer = direct_report.results[0].answer
        assert "truncated=True" in direct_answer
        # Both rows have 2 columns > 12 chars (docket_id and title) -> 4 truncated cells.
        assert "truncated_cells=4" in direct_answer

        # 2. Independent mismatches: wrong row truncation, zero cell truncation, wrong non-zero cell count.
        base_ok = (
            f"Queried dockets: sample_id=EPA-HQ-OAR-2, "
            f"publication.status=rulemaking_snapshot, "
            f"publication.snapshot_id={_DOCKETS_PIN_SNAPSHOT_ID}, "
            f"publication.sha256={_DOCKETS_PIN_SHA256}, "
        )
        mismatch_cases = [
            (base_ok + "truncated=False, truncated_cells=4.", "reports exact row truncation status", "reports exact cell truncation status"),
            (base_ok + "truncated=True, truncated_cells=0.", "reports exact cell truncation status", "reports exact row truncation status"),
            (base_ok + "truncated=True, truncated_cells=[].", "reports exact cell truncation status", "reports exact row truncation status"),
            (base_ok + "truncated=True, truncated_cells=4, truncated_cells=[].", "reports exact cell truncation status", "reports exact row truncation status"),
            (base_ok + "truncated=True, truncated_cells=99.", "reports exact cell truncation status", "reports exact row truncation status"),
        ]
        for answer, expected_fail, expected_pass in mismatch_cases:
            async def mismatch_driver(
                _req: EvalPromptRequest, _session: InMemoryMcpSession, text: str = answer
            ) -> RunOutcome:
                return RunOutcome(ok=True, text=text, tools_called=frozenset({"describe_table", "query_sql"}))

            rep = asyncio.run(
                run_prompt_eval(
                    server=server.build_server(),
                    driver=CallbackEvalDriver(mismatch_driver, name="mismatch", billing="test"),
                    cases=(trunc_case,),
                )
            )
            assert rep.failed_count == 1, (answer, rep.format_report())
            checks = {c.name: c.ok for c in rep.results[0].checks}
            assert checks[expected_fail] is False, (answer, checks)
            assert checks[expected_pass] is True, (answer, checks)


def test_parity_failure_detects_missing_registrations_and_drifted_live_prompt_render():
    bare_server = MCPServer("bare-drifted")

    async def noop(_session: InMemoryMcpSession, _driver: PromptEvalDriver) -> Any:
        raise RuntimeError("unused")

    report = asyncio.run(
        run_prompt_eval(
            server=bare_server,
            driver=DirectMcpEvalDriver(),
            cases=(EvalCase("resolve_agency_lineage", noop),),
        )
    )
    assert not report.parity.ok
    assert report.parity.missing_tools
    assert report.parity.missing_prompt_registrations
    with pytest.raises(PromptEvalFailureError, match="parity failed"):
        report.raise_for_status()

    # Server with matching tool/prompt names, but one prompt's live render drifted from contract.
    drifted = server.build_server()
    drifted.remove_prompt("resolve_agency_lineage")

    @drifted.prompt(name="resolve_agency_lineage")
    async def tampered_prompt(namespace: str, identifier: str, as_of: str = "") -> str:
        return f"TAMPERED {namespace} {identifier} {as_of}"

    drifted_report = asyncio.run(
        run_prompt_eval(
            server=drifted,
            driver=DirectMcpEvalDriver(),
            case_names=("resolve_statutory_reference",),
        )
    )
    assert not drifted_report.parity.ok
    assert "resolve_agency_lineage" in drifted_report.parity.prompt_render_mismatches
    with pytest.raises(PromptEvalFailureError, match="render_mismatches"):
        drifted_report.raise_for_status()

    # Prompt changing an argument's required flag (optional as_of -> required) MUST fail parity.
    arg_drifted = server.build_server()
    arg_drifted.remove_prompt("resolve_agency_lineage")
    contract = PROMPT_CONTRACTS_BY_NAME["resolve_agency_lineage"]

    @arg_drifted.prompt(name="resolve_agency_lineage")
    async def required_flag_tampered(namespace: str, identifier: str, as_of: str) -> str:
        return render_prompt(contract, {"namespace": namespace, "identifier": identifier, "as_of": as_of})

    arg_drifted_report = asyncio.run(
        run_prompt_eval(
            server=arg_drifted,
            driver=DirectMcpEvalDriver(),
            case_names=("resolve_statutory_reference",),
        )
    )
    assert not arg_drifted_report.parity.ok
    assert "resolve_agency_lineage" in arg_drifted_report.parity.prompt_argument_mismatches
    with pytest.raises(PromptEvalFailureError, match="arg_mismatches"):
        arg_drifted_report.raise_for_status()

    # Prompt returning identical text with role="assistant" instead of "user" MUST fail parity.
    role_drifted = server.build_server()
    role_drifted.remove_prompt("resolve_agency_lineage")

    @role_drifted.prompt(name="resolve_agency_lineage")
    async def assistant_role_tampered(namespace: str, identifier: str, as_of: str = "") -> list[AssistantMessage]:
        return [
            AssistantMessage(
                render_prompt(contract, {"namespace": namespace, "identifier": identifier, "as_of": as_of})
            )
        ]

    role_drifted_report = asyncio.run(
        run_prompt_eval(
            server=role_drifted,
            driver=DirectMcpEvalDriver(),
            case_names=("resolve_statutory_reference",),
        )
    )
    assert not role_drifted_report.parity.ok
    assert "resolve_agency_lineage" in role_drifted_report.parity.prompt_render_mismatches
    assert "role 'user'" in role_drifted_report.parity.prompt_render_mismatches["resolve_agency_lineage"]
    assert sample_args_for(contract)["namespace"]  # keep helper verified


def test_deterministic_matchers_preserve_sign_decimal_boundaries_and_prefix_normalization():
    assert normalize_tool_name("mcp__spicy_regs__query_sql") == "query_sql"
    assert normalize_tool_name("mcp__spicy-regs__lookup_agency") == "lookup_agency"
    assert normalize_tool_name("describe_table") == "describe_table"

    # Integer sign, decimal, scientific-notation, and identifier boundaries (F2)
    assert reports_number("Total: 12,345 rows", 12345) is True
    assert reports_number("Count is 339.", 339) is True
    assert reports_number("Count is 339.00", 339) is True
    assert reports_number("Total: 1339 rows", 339) is False
    assert reports_number("Ratio: 0.339", 339) is False
    assert reports_number("Delta is -339 rows", 339) is False
    assert reports_number("Delta is −339 rows", 339) is False
    assert reports_number("Value is 339.5", 339) is False
    assert reports_number("Scientific: 339e2", 339) is False
    assert reports_number("Scientific: 339E+2", 339) is False
    assert reports_number("Scientific: 339e-1", 339) is False
    assert reports_number("Scientific: 1e339", 339) is False
    assert reports_number("Width is 339px", 339) is False
    assert reports_number("row_339", 339) is False
    assert reports_number("Delta is -339", -339) is True
    assert reports_number("Delta is 339", -339) is False
    assert reports_number("Rate is 12.5%", 12.5) is True
    assert reports_number("Rate is 12.55%", 12.5) is False
    assert reports_number("Rate is -12.5%", 12.5) is False

    # Named-field primary-scalar binding rejects ranges, parenthetical/historical values, conflicts, and extra hyphen suffixes.
    assert reports_number("Count: 105–110", 105) is False
    assert reports_number("Count: 105-110", 105) is False
    assert reports_number("Count: 105—110", 105) is False
    assert reports_field_number("total_rows=105–110", ("total_rows", "row_count"), 105) is False
    assert reports_field_number("total_rows=105-110", ("total_rows", "row_count"), 105) is False
    assert reports_field_number("total_rows=105 to 110", ("total_rows", "row_count"), 105) is False
    assert reports_field_number("total_rows=999, sample_id=EPA-339", ("total_rows", "row_count"), 339) is False
    assert reports_field_number("total_rows=999 (339 was the old count)", ("total_rows", "row_count"), 339) is False
    assert reports_field_number("total_rows=339, row_count=999", ("total_rows", "row_count"), 339) is False
    assert reports_field_number("total_rows=339, sample_id=EPA-999", ("total_rows", "row_count"), 339) is True
    assert reports_field_token("publication.snapshot_id=snap-1-old", ("publication.snapshot_id",), "snap-1") is False
    assert reports_field_token("publication.snapshot_id=snap-1, snapshot_id=snap-2", ("publication.snapshot_id", "snapshot_id"), "snap-1") is False
    assert reports_field_token("publication.snapshot_id=snap-1", ("publication.snapshot_id",), "snap-1") is True
    assert reports_field_token("truncated=True, truncated_cells=0", ("truncated",), "False", case_sensitive=False) is False
    assert _grade_row_truncation("No rows were truncated.", expected_truncated=False).ok is True
    assert _grade_row_truncation("Rows were not truncated.", expected_truncated=False).ok is True
    assert _grade_row_truncation("No rows were truncated. Rows were truncated.", expected_truncated=False).ok is False
    assert _grade_row_truncation("truncated=False. No warnings were emitted, 20 rows were truncated.", expected_truncated=False).ok is False
    assert _grade_row_truncation("truncated=True. Cells were not truncated.", expected_truncated=True).ok is True
    assert _grade_row_truncation("Rows were truncated.", expected_truncated=True).ok is True
    assert _grade_cell_truncation("truncated=False, truncated_cells=[]", expected_count=0).ok is True
    assert _grade_cell_truncation("truncated=True, truncated_cells=[]", expected_count=2).ok is False
    assert _grade_cell_truncation("truncated=True, truncated_cells=2, truncated_cells=[]", expected_count=2).ok is False
    assert _grade_cell_truncation("truncated=False, truncated_cells=2", expected_count=2).ok is True
    assert _grade_cell_truncation("truncated=False, truncated_cells=0", expected_count=2).ok is False
    assert _grade_cell_truncation("truncated=False, truncated_cells=2", expected_count=0).ok is False
    assert _grade_cell_truncation("truncated=False, truncated_cells=0", expected_count=0).ok is True

    assert checkable_number(99)[0] is False
    assert checkable_number(100)[0] is True
    assert checkable_number(float("nan"))[0] is False
    assert checkable_number(None)[0] is False

    assert names_field("The docket_id column identifies each docket.", "docket_id") is True
    assert names_field("The docket id identifies each row.", "docket_id") is True
    assert names_field("Nothing relevant here.", "docket_id") is False

    assert reports_token("Target key is 42-9607.", "42-9607") is True
    assert reports_token("Target key is 142-9607.", "42-9607") is False
    assert reports_token("Target key is 42-9607-old.", "42-9607") is False
    assert reports_token("Target key is old-42-9607.", "42-9607") is False

    assert answer_excerpt("short", limit=10) == "short"
    assert answer_excerpt("x" * 25, limit=10) == "xxxxxxxxxx… (15 more characters)"


# ---------------------------------------------------------------------------
# F6: Typed stream event dispatch, single/multi-line errors, terminal event check
# ---------------------------------------------------------------------------


def test_parse_cli_driver_output_handles_json_stream_errors_and_malformed_fields():
    single = parse_cli_driver_output(
        json.dumps(
            {
                "ok": True,
                "text": "status=reviewed_mapping org=urn:ref:federal-register-agency:406 OPM",
                "tools_called": ["mcp__spicy_regs__lookup_agency"],
                "input_tokens": 120,
                "output_tokens": 30,
                "cost_usd": 0.002,
            }
        )
    )
    assert single.ok is True
    assert single.tools_called == frozenset({"lookup_agency"})
    assert single.input_tokens == 120 and single.output_tokens == 30

    # Single-line typed error event MUST NOT fall into compact-object ok=True default!
    single_stream_err = parse_cli_driver_output(
        json.dumps({"type": "result", "is_error": True, "result": "invalid API key"})
    )
    assert single_stream_err.ok is False
    assert "invalid API key" in single_stream_err.reason

    # Multi-line stream ending in error event
    multi_stream_err = parse_cli_driver_output(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "tool_use", "name": "mcp__spicy_regs__lookup_agency"}]},
                    }
                ),
                json.dumps({"type": "result", "is_error": True, "result": "rate limited"}),
            ]
        )
    )
    assert multi_stream_err.ok is False
    assert multi_stream_err.tools_called == frozenset({"lookup_agency"})
    assert "rate limited" in multi_stream_err.reason

    # Stream missing terminal result event MUST fail
    truncated_stream = parse_cli_driver_output(
        json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "partial thought"}]}})
    )
    assert truncated_stream.ok is False
    assert "terminal result event" in truncated_stream.reason

    # Malformed numeric fields return diagnostic failure instead of raising
    bad_num = parse_cli_driver_output(json.dumps({"ok": True, "text": "hi", "input_tokens": "not-an-int"}))
    assert bad_num.ok is False
    assert "invalid numeric" in bad_num.reason

    # Malformed JSON line in JSONL stream MUST fail explicitly (never silently dropped).
    malformed_line_stream = "\n".join(
        [
            "{not valid json",
            json.dumps({"type": "result", "result": "ok"}),
        ]
    )
    malformed_line = parse_cli_driver_output(malformed_line_stream)
    assert malformed_line.ok is False
    assert "not valid JSON" in malformed_line.reason

    # Null assistant content MUST return a clean parse error instead of raising TypeError.
    null_content_stream = "\n".join(
        [
            json.dumps({"type": "assistant", "message": {"content": None}}),
            json.dumps({"type": "result", "result": "done"}),
        ]
    )
    null_content = parse_cli_driver_output(null_content_stream)
    assert null_content.ok is False
    assert "invalid 'content'" in null_content.reason

    # Malformed result payload after valid assistant text MUST fail (never inherit stale assistant text).
    malformed_result_stream = "\n".join(
        [
            json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "stale draft"}]}}),
            json.dumps({"type": "result", "result": 12345}),
        ]
    )
    malformed_result = parse_cli_driver_output(malformed_result_stream)
    assert malformed_result.ok is False
    assert "non-string 'result'" in malformed_result.reason

    missing_result_field_stream = "\n".join(
        [
            json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "stale draft"}]}}),
            json.dumps({"type": "result"}),
        ]
    )
    missing_result_field = parse_cli_driver_output(missing_result_field_stream)
    assert missing_result_field.ok is False
    assert "omitted final answer" in missing_result_field.reason

    # Trailing assistant event after terminal result MUST fail.
    trailing_assistant_stream = "\n".join(
        [
            json.dumps({"type": "result", "result": "final answer"}),
            json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "late override"}]}}),
        ]
    )
    trailing_assistant = parse_cli_driver_output(trailing_assistant_stream)
    assert trailing_assistant.ok is False
    assert "trailing 'assistant' event after terminal result" in trailing_assistant.reason

    # Duplicate result events MUST fail.
    dup_result_stream = "\n".join(
        [
            json.dumps({"type": "result", "result": "first"}),
            json.dumps({"type": "result", "result": "second"}),
        ]
    )
    dup_result = parse_cli_driver_output(dup_result_stream)
    assert dup_result.ok is False
    assert "duplicate result" in dup_result.reason

    # Error subtype in result event MUST fail even without is_error=True.
    err_subtype = parse_cli_driver_output(
        json.dumps({"type": "result", "subtype": "error_max_turns", "result": "hit turn limit"})
    )
    assert err_subtype.ok is False
    assert "hit turn limit" in err_subtype.reason

    # Unknown string event type MUST be rejected consistently in single-line and multi-line inputs (F6).
    unknown_type_single = parse_cli_driver_output(json.dumps({"type": "results", "result": "done"}))
    assert unknown_type_single.ok is False
    assert "unrecognized event type 'results'" in unknown_type_single.reason

    unknown_type_multi = parse_cli_driver_output(
        "\n".join([json.dumps({"type": "results", "result": "done"}), json.dumps({"type": "result", "result": "done"})])
    )
    assert unknown_type_multi.ok is False
    assert "unrecognized event type 'results'" in unknown_type_multi.reason

    # Unhashable event type, explicit ok: null, negative usage/cost, and huge int cost MUST fail cleanly (F5).
    unhashable_single = parse_cli_driver_output(json.dumps({"type": ["result"], "result": "ok"}))
    assert unhashable_single.ok is False
    assert "non-string 'type'" in unhashable_single.reason

    unhashable_line = parse_cli_driver_output(
        "\n".join([json.dumps({"type": {"nested": 1}}), json.dumps({"type": "result", "result": "ok"})])
    )
    assert unhashable_line.ok is False
    assert "unrecognized event type" in unhashable_line.reason

    null_ok_stream = parse_cli_driver_output(json.dumps({"type": "result", "ok": None, "result": "ok"}))
    assert null_ok_stream.ok is False
    assert "non-boolean 'ok'" in null_ok_stream.reason

    null_ok_compact = parse_cli_driver_output(json.dumps({"ok": None, "text": "ok"}))
    assert null_ok_compact.ok is False
    assert "non-boolean 'ok'" in null_ok_compact.reason

    neg_tokens = parse_cli_driver_output(
        json.dumps({"type": "result", "result": "ok", "usage": {"input_tokens": -5, "output_tokens": 1}})
    )
    assert neg_tokens.ok is False
    assert "invalid usage" in neg_tokens.reason

    neg_cost = parse_cli_driver_output(json.dumps({"type": "result", "result": "ok", "total_cost_usd": -0.01}))
    assert neg_cost.ok is False
    assert "invalid cost" in neg_cost.reason

    huge_int_compact = parse_cli_driver_output(f'{{"ok": true, "text": "ok", "cost_usd": {10**400}}}')
    assert huge_int_compact.ok is False
    assert "invalid numeric" in huge_int_compact.reason

    huge_int_stream = parse_cli_driver_output(f'{{"type": "result", "result": "ok", "total_cost_usd": {10**400}}}')
    assert huge_int_stream.ok is False
    assert "invalid cost" in huge_int_stream.reason

    # Valid multi-line stream passes
    stream = "\n".join(
        [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "content": [
                            {"type": "tool_use", "name": "mcp__spicy_regs__lookup_agency"},
                        ]
                    },
                }
            ),
            json.dumps(
                {
                    "type": "result",
                    "result": "status=reviewed_mapping, org=urn:ref:federal-register-agency:406, short_name=OPM",
                    "usage": {"input_tokens": 200, "output_tokens": 45},
                    "total_cost_usd": 0.005,
                    "num_turns": 2,
                }
            ),
        ]
    )
    parsed_stream = parse_cli_driver_output(stream)
    assert parsed_stream.ok is True
    assert parsed_stream.tools_called == frozenset({"lookup_agency"})
    assert parsed_stream.iterations == 2
    assert parsed_stream.cost_usd == pytest.approx(0.005)


# ---------------------------------------------------------------------------
# F4 & F5: Subprocess process-group cleanup, launch cancellation, stream caps
# ---------------------------------------------------------------------------


def test_command_eval_driver_rejects_non_finite_and_non_positive_timeouts():
    for bad in (0, -1.0, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="finite positive"):
            CommandEvalDriver([sys.executable, "-c", "pass"], timeout_seconds=bad)
        with pytest.raises(ValueError, match="finite positive"):
            CommandEvalDriver([sys.executable, "-c", "pass"], cleanup_timeout_seconds=bad)
    for bad_cap in (0, -10, True):
        with pytest.raises(ValueError, match="positive integer"):
            CommandEvalDriver([sys.executable, "-c", "pass"], max_stdout_bytes=bad_cap)
        with pytest.raises(ValueError, match="positive integer"):
            CommandEvalDriver([sys.executable, "-c", "pass"], max_stderr_bytes=bad_cap)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_kills_inherited_pipe_descendant_and_already_exited_parent(tmp_path):
    # Case A: Parent spawns a grandchild that inherits stdout and sleeps 30s; parent also sleeps 30s.
    pid_file_a = tmp_path / "grandchild_a.pid"
    tmp_file_a = tmp_path / "grandchild_a.tmp"
    script_a = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file_a)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file_a)!r}); "
        f"time.sleep(30)"
    )
    driver_a = CommandEvalDriver([sys.executable, "-c", script_a], timeout_seconds=0.8, cleanup_timeout_seconds=1.5)
    t0 = time.monotonic()
    report_a = asyncio.run(
        run_prompt_eval(server=server.build_server(), driver=driver_a, case_names=("resolve_agency_lineage",))
    )
    elapsed_a = time.monotonic() - t0
    assert elapsed_a < 5.0
    assert report_a.error_count == 1
    assert "timeout" in report_a.results[0].reason
    assert pid_file_a.exists(), "descendant PID marker must be observed"
    _assert_pid_dead(int(pid_file_a.read_text().strip()))

    # Case B: Parent spawns a grandchild that inherits stdout and sleeps 30s, then parent EXITS IMMEDIATELY!
    pid_file_b = tmp_path / "grandchild_b.pid"
    tmp_file_b = tmp_path / "grandchild_b.tmp"
    script_b = (
        f"import pathlib, subprocess, sys; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file_b)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file_b)!r}); "
        f"sys.exit(0)"
    )
    driver_b = CommandEvalDriver([sys.executable, "-c", script_b], timeout_seconds=0.8, cleanup_timeout_seconds=1.5)
    t1 = time.monotonic()
    report_b = asyncio.run(
        run_prompt_eval(server=server.build_server(), driver=driver_b, case_names=("resolve_agency_lineage",))
    )
    elapsed_b = time.monotonic() - t1
    assert elapsed_b < 5.0
    assert report_b.error_count == 1
    assert "timeout" in report_b.results[0].reason
    assert pid_file_b.exists(), "descendant PID marker must be observed"
    _assert_pid_dead(int(pid_file_b.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_cleans_up_process_group_on_task_cancellation(tmp_path):
    pid_file = tmp_path / "cancelled_child.pid"
    tmp_file = tmp_path / "cancelled_child.tmp"
    script = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file)!r}); "
        f"time.sleep(30)"
    )
    driver = CommandEvalDriver([sys.executable, "-c", script], timeout_seconds=30.0, cleanup_timeout_seconds=1.5)

    async def exercise() -> None:
        async with InMemoryMcpSession(server.build_server()) as session:
            req = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text="Call lookup_agency.",
                user_message="Resolve 406.",
                full_message="Call lookup_agency.",
                declared_tools=("lookup_agency",),
            )
            task = asyncio.create_task(driver.run(req, session=session))
            for _ in range(60):
                if pid_file.exists():
                    break
                await asyncio.sleep(0.05)
            assert pid_file.exists(), "descendant PID marker must appear before cancellation"
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(exercise())
    _assert_pid_dead(int(pid_file.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_cleans_up_process_group_on_launch_cancellation(tmp_path, monkeypatch):
    pid_file = tmp_path / "launch_cancel_child.pid"
    tmp_file = tmp_path / "launch_cancel_child.tmp"
    script = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file)!r}); "
        f"time.sleep(30)"
    )
    driver = CommandEvalDriver([sys.executable, "-c", script], timeout_seconds=30.0, cleanup_timeout_seconds=1.5)
    real_exec = asyncio.create_subprocess_exec

    async def exercise() -> None:
        paused_in_launch = asyncio.Event()
        release_launch = asyncio.Event()

        async def slow_launch(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
            proc = await real_exec(*args, **kwargs)
            # Wait until descendant is actually spawned & verified while launch is still pending.
            for _ in range(60):
                if pid_file.exists():
                    break
                await asyncio.sleep(0.05)
            paused_in_launch.set()
            await release_launch.wait()
            return proc

        monkeypatch.setattr(asyncio, "create_subprocess_exec", slow_launch)
        async with InMemoryMcpSession(server.build_server()) as session:
            req = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text="Call lookup_agency.",
                user_message="Resolve 406.",
                full_message="Call lookup_agency.",
                declared_tools=("lookup_agency",),
            )
            task = asyncio.create_task(driver.run(req, session=session))
            await asyncio.wait_for(paused_in_launch.wait(), timeout=5.0)
            assert pid_file.exists(), "descendant must exist before launch returns"
            # Cancel driver.run() while it is still awaiting launch_task, then let launch complete.
            task.cancel()
            await asyncio.sleep(0.05)
            release_launch.set()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(exercise())
    _assert_pid_dead(int(pid_file.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_timeout_cleans_up_blocked_stdin_writer(tmp_path):
    # Payload > 1 MiB overflows POSIX pipe + asyncio write buffer while child holds stdin open unread (F1).
    pid_file = tmp_path / "blocked_stdin_child.pid"
    tmp_file = tmp_path / "blocked_stdin_child.tmp"
    script = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file)!r}); "
        f"time.sleep(30)"
    )
    driver = CommandEvalDriver([sys.executable, "-c", script], timeout_seconds=0.6, cleanup_timeout_seconds=1.5)

    async def exercise() -> RunOutcome:
        async with InMemoryMcpSession(server.build_server()) as session:
            big = "x" * (1024 * 1024)
            req = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text=big,
                user_message="Resolve 406.",
                full_message=big,
                declared_tools=("lookup_agency",),
            )
            return await driver.run(req, session=session)

    t0 = time.monotonic()
    outcome = asyncio.run(exercise())
    elapsed = time.monotonic() - t0
    assert elapsed < 4.0, f"blocked stdin delayed timeout cleanup ({elapsed:.2f}s)"
    assert outcome.ok is False
    assert "timeout" in outcome.reason
    assert pid_file.exists(), "descendant PID marker must be observed"
    _assert_pid_dead(int(pid_file.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_cleans_up_process_group_on_post_launch_io_oserror(tmp_path, monkeypatch):
    # Inject a genuine non-BrokenPipe OSError directly at proc.stdin.drain() so _write_stdin -> _communicate_bounded
    # propagates the fault, kills the process group, and returns a failed RunOutcome (F3).
    pid_file = tmp_path / "io_err_child.pid"
    tmp_file = tmp_path / "io_err_child.tmp"
    script = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file)!r}); "
        f"time.sleep(30)"
    )
    driver = CommandEvalDriver([sys.executable, "-c", script], timeout_seconds=10.0, cleanup_timeout_seconds=1.5)
    real_exec = asyncio.create_subprocess_exec

    async def exec_with_failing_stdin(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await real_exec(*args, **kwargs)
        assert proc.stdin is not None

        async def failing_drain() -> None:
            for _ in range(60):
                if pid_file.exists():
                    break
                await asyncio.sleep(0.05)
            raise OSError("simulated EIO write failure")

        monkeypatch.setattr(proc.stdin, "drain", failing_drain)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", exec_with_failing_stdin)

    async def exercise() -> RunOutcome:
        async with InMemoryMcpSession(server.build_server()) as session:
            req = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text="Call lookup_agency.",
                user_message="Resolve 406.",
                full_message="Call lookup_agency.",
                declared_tools=("lookup_agency",),
            )
            return await driver.run(req, session=session)

    outcome = asyncio.run(exercise())
    assert outcome.ok is False
    assert "I/O error" in outcome.reason
    assert "simulated EIO write failure" in outcome.reason
    assert pid_file.exists()
    _assert_pid_dead(int(pid_file.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_shutdown_while_launch_pending_kills_process_group(tmp_path, monkeypatch):
    # CLI/run_prompt_eval lifecycle exits while a slow launch is still unresolved past recovery expiry;
    # CommandEvalDriver.close() drains the pending launch and kills its process group before loop teardown (F1).
    pid_file = tmp_path / "shutdown_pending_child.pid"
    tmp_file = tmp_path / "shutdown_pending_child.tmp"
    script = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file)!r}); "
        f"time.sleep(30)"
    )
    driver = CommandEvalDriver([sys.executable, "-c", script], timeout_seconds=0.2, cleanup_timeout_seconds=0.15)
    real_exec = asyncio.create_subprocess_exec

    async def delayed_launch(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await real_exec(*args, **kwargs)
        for _ in range(60):
            if pid_file.exists():
                break
            await asyncio.sleep(0.05)
        # Resolve AFTER timeout_seconds (0.2s) + recovery wait (0.15s) so run() returns while launch is still pending.
        await asyncio.sleep(0.45)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", delayed_launch)
    report = asyncio.run(
        run_prompt_eval(
            server=server.build_server(),
            driver=driver,
            case_names=("resolve_agency_lineage",),
        )
    )
    assert report.error_count == 1
    assert "timeout" in report.results[0].reason
    assert pid_file.exists(), "descendant PID marker must be observed before shutdown"
    _assert_pid_dead(int(pid_file.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_launch_recovery_expiry_and_double_cancellation_kill_process_group(tmp_path, monkeypatch):
    real_exec = asyncio.create_subprocess_exec

    # Case 1: launch resolves AFTER cleanup_timeout_seconds expires -> done_callback still kills process group (F6).
    pid_file_1 = tmp_path / "late_launch_1.pid"
    tmp_file_1 = tmp_path / "late_launch_1.tmp"
    script_1 = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file_1)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file_1)!r}); "
        f"time.sleep(30)"
    )
    driver_1 = CommandEvalDriver([sys.executable, "-c", script_1], timeout_seconds=30.0, cleanup_timeout_seconds=0.15)

    async def exercise_expiry() -> None:
        paused = asyncio.Event()
        release = asyncio.Event()

        async def slow_launch(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
            proc = await real_exec(*args, **kwargs)
            for _ in range(60):
                if pid_file_1.exists():
                    break
                await asyncio.sleep(0.05)
            paused.set()
            await release.wait()
            return proc

        monkeypatch.setattr(asyncio, "create_subprocess_exec", slow_launch)
        async with InMemoryMcpSession(server.build_server()) as session:
            req = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text="Call lookup_agency.",
                user_message="Resolve 406.",
                full_message="Call lookup_agency.",
                declared_tools=("lookup_agency",),
            )
            task = asyncio.create_task(driver_1.run(req, session=session))
            await asyncio.wait_for(paused.wait(), timeout=5.0)
            assert pid_file_1.exists()
            t0 = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            # Caller stopped waiting after cleanup_timeout_seconds without hanging.
            assert time.monotonic() - t0 < 2.0
            # Now launch resolves late; orphan done_callback must still kill the process group.
            release.set()
            await asyncio.sleep(0.25)

    asyncio.run(exercise_expiry())
    _assert_pid_dead(int(pid_file_1.read_text().strip()))

    # Case 2: second cancellation hits DURING launch cleanup recovery -> done_callback still kills process group (F6).
    pid_file_2 = tmp_path / "late_launch_2.pid"
    tmp_file_2 = tmp_path / "late_launch_2.tmp"
    script_2 = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file_2)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file_2)!r}); "
        f"time.sleep(30)"
    )
    driver_2 = CommandEvalDriver([sys.executable, "-c", script_2], timeout_seconds=30.0, cleanup_timeout_seconds=2.0)

    async def exercise_double_cancel() -> None:
        paused = asyncio.Event()
        release = asyncio.Event()

        async def slow_launch(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
            proc = await real_exec(*args, **kwargs)
            for _ in range(60):
                if pid_file_2.exists():
                    break
                await asyncio.sleep(0.05)
            paused.set()
            await release.wait()
            return proc

        monkeypatch.setattr(asyncio, "create_subprocess_exec", slow_launch)
        async with InMemoryMcpSession(server.build_server()) as session:
            req = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text="Call lookup_agency.",
                user_message="Resolve 406.",
                full_message="Call lookup_agency.",
                declared_tools=("lookup_agency",),
            )
            task = asyncio.create_task(driver_2.run(req, session=session))
            await asyncio.wait_for(paused.wait(), timeout=5.0)
            assert pid_file_2.exists()
            # First cancel enters cleanup wait; second cancel interrupts cleanup recovery itself.
            task.cancel()
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            release.set()
            await asyncio.sleep(0.25)

    asyncio.run(exercise_double_cancel())
    _assert_pid_dead(int(pid_file_2.read_text().strip()))


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_enforces_stdout_and_stderr_byte_budgets(tmp_path):
    # Stdout flood with an inherited-pipe descendant must terminate promptly on byte cap.
    pid_file = tmp_path / "flood_child.pid"
    tmp_file = tmp_path / "flood_child.tmp"
    stdout_flood = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"t = pathlib.Path({str(tmp_file)!r}); t.write_text(str(p.pid)); "
        f"t.replace({str(pid_file)!r}); "
        f"sys.stdout.write('x' * 50000); sys.stdout.flush(); time.sleep(30)"
    )
    stdout_driver = CommandEvalDriver(
        [sys.executable, "-c", stdout_flood],
        timeout_seconds=10.0,
        cleanup_timeout_seconds=1.5,
        max_stdout_bytes=1024,
    )
    t0 = time.monotonic()
    rep_out = asyncio.run(
        run_prompt_eval(server=server.build_server(), driver=stdout_driver, case_names=("resolve_agency_lineage",))
    )
    assert time.monotonic() - t0 < 5.0
    assert rep_out.error_count == 1
    assert "stdout exceeded 1024 byte budget" in rep_out.results[0].reason
    assert pid_file.exists()
    _assert_pid_dead(int(pid_file.read_text().strip()))

    # Stderr flood must also terminate promptly with a clear diagnostic error.
    stderr_flood = "import sys, time; sys.stderr.write('e' * 50000); sys.stderr.flush(); time.sleep(30)"
    stderr_driver = CommandEvalDriver(
        [sys.executable, "-c", stderr_flood],
        timeout_seconds=10.0,
        cleanup_timeout_seconds=1.5,
        max_stderr_bytes=512,
    )
    t1 = time.monotonic()
    rep_err = asyncio.run(
        run_prompt_eval(server=server.build_server(), driver=stderr_driver, case_names=("resolve_agency_lineage",))
    )
    assert time.monotonic() - t1 < 5.0
    assert rep_err.error_count == 1
    assert "stderr exceeded 512 byte budget" in rep_err.results[0].reason


def test_default_cli_runs_deterministic_offline_suite_without_network():
    clean_env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"SPICY_REGS_EVAL_DRIVER", "SPICY_REGS_EVAL_CLI_CMD"}
    }
    proc = subprocess.run(
        [sys.executable, str(_REPO_ROOT / "scripts/eval_mcp_prompts.py"), "--json"],
        capture_output=True,
        text=True,
        env=clean_env,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["used_in_memory_transport"] is True
    assert payload["parity"]["ok"] is True
    assert [item["prompt"] for item in payload["results"]] == list(VENDORED_OFFLINE_CASE_NAMES)
    assert payload["summary"]["passed"] == len(VENDORED_OFFLINE_CASE_NAMES)
    assert payload["summary"]["errored"] == 0
    assert payload["summary"]["failed"] == 0


def test_direct_driver_refuses_to_call_tool_missing_from_prompt_text():
    async def exercise() -> RunOutcome:
        async with InMemoryMcpSession(server.build_server()) as session:
            request = EvalPromptRequest(
                prompt_name="resolve_agency_lineage",
                arguments={"namespace": "federal_register_agency", "identifier": "406"},
                prompt_text="Answer without naming any tool.",
                user_message="Resolve 406.",
                full_message="Answer without naming any tool.",
                declared_tools=("lookup_agency",),
            )
            return await DirectMcpEvalDriver().run(request, session=session)

    outcome = asyncio.run(exercise())
    assert outcome.ok is False
    assert "did not instruct calling 'lookup_agency'" in outcome.reason


def test_mcp_eval_imports_without_duckdb_or_heavy_source_dependencies():
    program = """
import importlib.abc
import sys

class BlockDuckDbAndHeavy(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"duckdb", "_duckdb", "pyarrow", "polars", "spicy_docs", "refspec"}:
            raise AssertionError(f"Disallowed dependency imported by mcp_eval: {fullname}")
        return None

sys.meta_path.insert(0, BlockDuckDbAndHeavy())
from spicy_regs import mcp_eval
assert mcp_eval.DEFAULT_EVAL_CASES
assert not any(name.startswith("spicy_regs.transforms") for name in sys.modules)
assert "spicy_regs.ontology" not in sys.modules
"""
    result = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
