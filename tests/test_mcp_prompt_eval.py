"""Tests for Commit 2 (6.1b): deterministic in-memory MCP prompt evaluation harness.

Verifies real end-to-end prompt/tool contract parity offline over MCP's
``InMemoryTransport`` (``mcp.client.Client(server)``), ground-truth-first
deterministic grading, refusal of 0-graded runs, adversarial failure detection,
and the optional external CLI driver hook.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pytest
from mcp.server.mcpserver import MCPServer

from spicy_regs import mcp_rule_tools, mcp_server as server
from spicy_regs.mcp_eval import (
    DEFAULT_EVAL_CASES,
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

    assert report.parity.ok, report.parity.to_dict()
    assert report.ungraded_contracts == ()
    assert report.graded_count == len(PROMPT_CONTRACTS) == len(DEFAULT_EVAL_CASES)
    assert report.passed_count == len(PROMPT_CONTRACTS)
    assert report.failed_count == 0
    assert report.skipped_count == 0
    report.raise_for_status()

    rendered = report.format_report()
    for contract in PROMPT_CONTRACTS:
        assert f"PASS {contract.name}" in rendered
    as_dict = report.to_dict()
    assert as_dict["summary"]["passed"] == len(PROMPT_CONTRACTS)
    assert as_dict["parity"]["ok"] is True


def test_zero_graded_runs_are_refused_and_never_pass(monkeypatch):
    async def failing_driver(request: EvalPromptRequest, _session: InMemoryMcpSession) -> RunOutcome:
        return RunOutcome(
            ok=False,
            text="",
            reason=f"simulated outage on {request.prompt_name}",
            input_tokens=42,
            output_tokens=7,
            iterations=1,
            cost_usd=0.01,
        )

    with duckdb.connect() as empty_con:
        monkeypatch.setattr(server, "_get_connection", lambda: empty_con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=CallbackEvalDriver(failing_driver, name="outage", billing="test"),
                case_names=("resolve_agency_lineage", "resolve_statutory_reference"),
            )
        )

    assert report.graded_count == 0
    assert report.skipped_count == 2
    # Token spend on a skipped run after driver invocation is preserved in accounting.
    assert report.total_input_tokens == 84
    assert report.total_output_tokens == 14
    assert "A skip is not a pass." in report.format_report()
    with pytest.raises(ZeroGradedEvalError, match="graded nothing"):
        report.raise_for_status()


def test_per_case_setup_isolation_keeps_vendored_cases_graded_when_db_tables_absent(monkeypatch):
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
    assert by_name["prepare_public_comment"].status == "skipped"
    assert report.graded_count == 2
    report.raise_for_status()


def test_deterministic_graders_catch_missing_tool_calls_wrong_values_and_omitted_caveats(monkeypatch):
    monkeypatch.setattr(mcp_rule_tools, "_utc_now", lambda: _FIXED_NOW)

    async def sloppy_driver(request: EvalPromptRequest, _session: InMemoryMcpSession) -> RunOutcome:
        if request.prompt_name == "resolve_agency_lineage":
            # Hallucinates wrong org & omits calling lookup_agency.
            return RunOutcome(ok=True, text="Agency 406 is probably EPA.", tools_called=frozenset())
        if request.prompt_name == "resolve_statutory_reference":
            # Calls tools but drops the exact ground-truth target keys.
            return RunOutcome(
                ok=True,
                text="42 CFR 483.35 is a regulation and CERCLA is in Title 42 (key 142-9607).",
                tools_called=frozenset({"explain_identifier", "resolve_usc_disposition", "resolve_act_citation"}),
            )
        if request.prompt_name == "prepare_public_comment":
            # Omits the required read-only / never-submits caveat.
            return RunOutcome(
                ok=True,
                text="Document 2026-18481 is open at https://www.regulations.gov/commenton/USBC-2026-0628-0001.",
                tools_called=frozenset({"get_rule_text", "prepare_comment"}),
            )
        return RunOutcome(ok=False, text="", reason="not handled")

    with _offline_eval_connection() as con:
        monkeypatch.setattr(server, "_get_connection", lambda: con)
        report = asyncio.run(
            run_prompt_eval(
                server=server.build_server(),
                driver=CallbackEvalDriver(sloppy_driver, name="sloppy", billing="test"),
                case_names=("resolve_agency_lineage", "resolve_statutory_reference", "prepare_public_comment"),
            )
        )

    assert report.failed_count == 3
    by_name = {item.prompt: item for item in report.results}
    assert any(not c.ok and c.name == "calls lookup_agency" for c in by_name["resolve_agency_lineage"].checks)
    assert any(
        not c.ok and c.name == "reports Act citation target_key" for c in by_name["resolve_statutory_reference"].checks
    )
    assert any(
        not c.ok and c.name == "states read-only / never-submits boundary"
        for c in by_name["prepare_public_comment"].checks
    )

    formatted = report.format_report()
    assert "FAIL resolve_agency_lineage" in formatted
    assert "driver answered:" in formatted
    with pytest.raises(PromptEvalFailureError, match="resolve_agency_lineage"):
        report.raise_for_status()


def test_parity_failure_is_detected_on_drifted_server():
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


# ---------------------------------------------------------------------------
# Deterministic matcher & CLI driver hook unit tests
# ---------------------------------------------------------------------------


def test_deterministic_matchers_and_prefix_normalization():
    assert normalize_tool_name("mcp__spicy_regs__query_sql") == "query_sql"
    assert normalize_tool_name("mcp__spicy-regs__lookup_agency") == "lookup_agency"
    assert normalize_tool_name("describe_table") == "describe_table"

    assert reports_number("Total: 12,345 rows", 12345) is True
    assert reports_number("Total: 1339 rows", 339) is False
    assert reports_number("Ratio: 0.339", 339) is False
    assert reports_number("Count is 339.", 339) is True

    assert checkable_number(99)[0] is False
    assert checkable_number(100)[0] is True
    assert checkable_number(None)[0] is False

    assert names_field("The docket_id column identifies each docket.", "docket_id") is True
    assert names_field("The docket id identifies each row.", "docket_id") is True
    assert names_field("Nothing relevant here.", "docket_id") is False

    assert reports_token("Target key is 42-9607.", "42-9607") is True
    assert reports_token("Target key is 142-9607.", "42-9607") is False

    assert answer_excerpt("short", limit=10) == "short"
    assert answer_excerpt("x" * 25, limit=10) == "xxxxxxxxxx… (15 more characters)"


def test_parse_cli_driver_output_handles_json_and_stream_jsonl():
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


def test_command_eval_driver_and_cli_script_hook_offline():
    stub = (
        "import json, sys; "
        "req = json.loads(sys.stdin.read()); "
        "print(json.dumps({"
        "'ok': True, "
        "'text': 'reviewed_mapping urn:ref:federal-register-agency:406 OPM', "
        "'tools_called': ['mcp__spicy_regs__lookup_agency'], "
        "'input_tokens': 50, 'output_tokens': 15, 'iterations': 1, 'cost_usd': 0.0"
        "}))"
    )
    driver = CommandEvalDriver([sys.executable, "-c", stub], timeout_seconds=15.0)
    report = asyncio.run(
        run_prompt_eval(
            server=server.build_server(),
            driver=driver,
            case_names=("resolve_agency_lineage",),
            require_nonzero_graded=True,
        )
    )
    assert report.passed_count == 1
    assert report.results[0].status == "pass"

    proc = subprocess.run(
        [
            sys.executable,
            str(_REPO_ROOT / "scripts/eval_mcp_prompts.py"),
            "--driver",
            "direct",
            "--case",
            "resolve_agency_lineage",
            "--case",
            "resolve_statutory_reference",
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["parity"]["ok"] is True
    assert payload["summary"]["passed"] == 2
    assert payload["summary"]["failed"] == 0

    # CLI hook must exit non-zero on a 0-graded run (every case skipped by failing driver).
    failing_stub = "import json; print(json.dumps({'ok': False, 'reason': 'simulated outage'}))"
    zero_graded_proc = subprocess.run(
        [
            sys.executable,
            str(_REPO_ROOT / "scripts/eval_mcp_prompts.py"),
            "--driver",
            "cli",
            "--cli-cmd",
            f"{sys.executable} -c {failing_stub!r}",
            "--case",
            "resolve_agency_lineage",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert zero_graded_proc.returncode == 1
    assert "graded nothing" in zero_graded_proc.stderr


def test_command_eval_driver_kills_timed_out_subprocess_cleanly():
    driver = CommandEvalDriver([sys.executable, "-c", "import time; time.sleep(30)"], timeout_seconds=0.2)
    report = asyncio.run(
        run_prompt_eval(
            server=server.build_server(),
            driver=driver,
            case_names=("resolve_agency_lineage",),
        )
    )
    assert report.graded_count == 0
    assert report.skipped_count == 1
    assert "timeout" in report.results[0].reason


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


def test_mcp_eval_imports_without_heavy_source_dependencies():
    program = """
import importlib.abc
import sys

class BlockHeavy(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"pyarrow", "polars", "spicy_docs", "refspec"}:
            raise AssertionError(f"Heavy dependency imported: {fullname}")
        return None

sys.meta_path.insert(0, BlockHeavy())
from spicy_regs import mcp_eval
assert mcp_eval.DEFAULT_EVAL_CASES
assert not any(name.startswith("spicy_regs.transforms") for name in sys.modules)
assert "spicy_regs.ontology" not in sys.modules
"""
    result = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
