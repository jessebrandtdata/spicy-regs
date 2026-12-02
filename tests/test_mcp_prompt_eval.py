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
    answer_excerpt,
    checkable_number,
    names_field,
    normalize_tool_name,
    parse_cli_driver_output,
    reports_number,
    reports_token,
    run_prompt_eval,
)
from spicy_regs.mcp_prompts import PROMPT_CONTRACTS
from tests.citation_fixtures import prepare_citation_inputs

_FIXED_NOW = datetime(2026, 10, 12, 16, 0, tzinfo=timezone.utc)
_REPO_ROOT = Path(__file__).resolve().parent.parent


def _offline_eval_connection() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB holding realistic offline tables covering every prompt contract."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE dockets AS SELECT * FROM (VALUES "
        "('USBC-2026-0628', 'USBC', 'Decennial Census residence criteria'), "
        "('EPA-HQ-OAR-2026-0042', 'EPA', 'Emissions reporting update')"
        ") t(docket_id, agency_code, title)"
    )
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
    assert report.parity.prompt_render_mismatches == {}
    assert report.ungraded_contracts == ()
    assert report.graded_count == len(PROMPT_CONTRACTS) == len(DEFAULT_EVAL_CASES)
    assert report.passed_count == len(PROMPT_CONTRACTS)
    assert report.failed_count == 0
    assert report.error_count == 0
    assert report.skipped_count == 0
    report.raise_for_status()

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
        "{'ok': True, 'text': 'reviewed_mapping urn:ref:federal-register-agency:406 OPM', "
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
    assert "errored: resolve_statutory_reference" in proc.stderr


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
            # Omits publication pin status and falsely claims truncated=True!
            return RunOutcome(
                ok=True,
                text="Queried dockets: sample_id=EPA-HQ-OAR-2026-0042, truncated=True.",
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
    assert any(
        not c.ok and c.name == "reports exact truncation status" for c in by_name["query_table_with_provenance"].checks
    )
    assert any(
        not c.ok and c.name == "reports table publication pin status"
        for c in by_name["query_table_with_provenance"].checks
    )

    formatted = report.format_report()
    assert "FAIL resolve_agency_lineage" in formatted
    assert "driver answered:" in formatted
    with pytest.raises(PromptEvalFailureError, match="resolve_agency_lineage"):
        report.raise_for_status()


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


def test_deterministic_matchers_preserve_sign_decimal_boundaries_and_prefix_normalization():
    assert normalize_tool_name("mcp__spicy_regs__query_sql") == "query_sql"
    assert normalize_tool_name("mcp__spicy-regs__lookup_agency") == "lookup_agency"
    assert normalize_tool_name("describe_table") == "describe_table"

    # Integer sign & decimal boundaries (F5)
    assert reports_number("Total: 12,345 rows", 12345) is True
    assert reports_number("Count is 339.", 339) is True
    assert reports_number("Count is 339.00", 339) is True
    assert reports_number("Total: 1339 rows", 339) is False
    assert reports_number("Ratio: 0.339", 339) is False
    assert reports_number("Delta is -339 rows", 339) is False
    assert reports_number("Delta is −339 rows", 339) is False
    assert reports_number("Value is 339.5", 339) is False
    assert reports_number("Delta is -339", -339) is True
    assert reports_number("Delta is 339", -339) is False
    assert reports_number("Rate is 12.5%", 12.5) is True
    assert reports_number("Rate is 12.55%", 12.5) is False
    assert reports_number("Rate is -12.5%", 12.5) is False

    assert checkable_number(99)[0] is False
    assert checkable_number(100)[0] is True
    assert checkable_number(float("nan"))[0] is False
    assert checkable_number(None)[0] is False

    assert names_field("The docket_id column identifies each docket.", "docket_id") is True
    assert names_field("The docket id identifies each row.", "docket_id") is True
    assert names_field("Nothing relevant here.", "docket_id") is False

    assert reports_token("Target key is 42-9607.", "42-9607") is True
    assert reports_token("Target key is 142-9607.", "42-9607") is False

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
                    "result": "reviewed_mapping urn:ref:federal-register-agency:406 OPM",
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
# F2 & F4: Subprocess process-group cleanup + deterministic default CLI suite
# ---------------------------------------------------------------------------


def test_command_eval_driver_rejects_non_finite_and_non_positive_timeouts():
    for bad in (0, -1.0, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="finite positive"):
            CommandEvalDriver([sys.executable, "-c", "pass"], timeout_seconds=bad)
        with pytest.raises(ValueError, match="finite positive"):
            CommandEvalDriver([sys.executable, "-c", "pass"], cleanup_timeout_seconds=bad)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_kills_inherited_pipe_descendant_and_already_exited_parent(tmp_path):
    # Case A: Parent spawns a grandchild that inherits stdout and sleeps 30s; parent also sleeps 30s.
    pid_file_a = tmp_path / "grandchild_a.pid"
    script_a = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"pathlib.Path({str(pid_file_a)!r}).write_text(str(p.pid)); "
        f"time.sleep(30)"
    )
    driver_a = CommandEvalDriver([sys.executable, "-c", script_a], timeout_seconds=0.4, cleanup_timeout_seconds=1.5)
    t0 = time.monotonic()
    report_a = asyncio.run(
        run_prompt_eval(server=server.build_server(), driver=driver_a, case_names=("resolve_agency_lineage",))
    )
    elapsed_a = time.monotonic() - t0
    assert elapsed_a < 5.0
    assert report_a.error_count == 1
    assert "timeout" in report_a.results[0].reason
    if pid_file_a.exists():
        child_pid_a = int(pid_file_a.read_text().strip())
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid_a, 0)

    # Case B: Parent spawns a grandchild that inherits stdout and sleeps 30s, then parent EXITS IMMEDIATELY!
    pid_file_b = tmp_path / "grandchild_b.pid"
    script_b = (
        f"import pathlib, subprocess, sys; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"pathlib.Path({str(pid_file_b)!r}).write_text(str(p.pid)); "
        f"sys.exit(0)"
    )
    driver_b = CommandEvalDriver([sys.executable, "-c", script_b], timeout_seconds=0.4, cleanup_timeout_seconds=1.5)
    t1 = time.monotonic()
    report_b = asyncio.run(
        run_prompt_eval(server=server.build_server(), driver=driver_b, case_names=("resolve_agency_lineage",))
    )
    elapsed_b = time.monotonic() - t1
    assert elapsed_b < 5.0
    assert report_b.error_count == 1
    assert "timeout" in report_b.results[0].reason
    if pid_file_b.exists():
        child_pid_b = int(pid_file_b.read_text().strip())
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid_b, 0)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_command_eval_driver_cleans_up_process_group_on_task_cancellation(tmp_path):
    pid_file = tmp_path / "cancelled_child.pid"
    script = (
        f"import pathlib, subprocess, sys, time; "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid)); "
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
            for _ in range(40):
                if pid_file.exists():
                    break
                await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(exercise())
    assert pid_file.exists()
    child_pid = int(pid_file.read_text().strip())
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)


def test_default_cli_runs_deterministic_offline_suite_without_network():
    proc = subprocess.run(
        [sys.executable, str(_REPO_ROOT / "scripts/eval_mcp_prompts.py"), "--json"],
        capture_output=True,
        text=True,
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
