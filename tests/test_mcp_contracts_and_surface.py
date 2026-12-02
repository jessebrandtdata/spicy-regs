"""Tests for Commit 1 (6.1a): PromptContract/tool_ref, closed-world MCP capability surface,
structured nearest-match parameter hints, and caller-side post-prefix context helpers.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest
from mcp.client import Client
from mcp.client._memory import InMemoryTransport
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.shared.jsonrpc_dispatcher import JSONRPCDispatcher
from mcp.types import INVALID_PARAMS, CallToolResult, TextContent
from starlette.responses import PlainTextResponse
from starlette.routing import Mount, Route
from starlette.testclient import TestClient

from spicy_regs import mcp_server as server
from spicy_regs.mcp_hints import (
    MAX_ECHO_CHARS,
    MAX_HINTS,
    ParameterHint,
    StructuredToolError,
    nearest_names,
    schema_enum_values,
    select_unknown_keys,
)
from spicy_regs.mcp_prompts import (
    PROMPT_CONTRACTS,
    SERVER_INSTRUCTIONS_CONTRACT,
    DynamicContextBlock,
    PromptArg,
    PromptContract,
    attach_post_prefix_context,
    build_table_prefetch_block,
    detect_mentioned_tables,
    diff_prompt_contract,
    extract_user_text,
    render_prompt,
    sample_args_for,
    toolRef,
    tool_ref,
)
from spicy_regs.mcp_surface import (
    EXPOSED_CAPABILITIES,
    EXPOSED_HTTP_ROUTES,
    EXPOSED_TOOLS,
    ORDERED_TOOL_NAMES,
    TOOL_NAMES,
    UNEXPOSED_CAPABILITIES,
    UNEXPOSED_HTTP_ROUTES,
    capability_surface_manifest,
    diff_capability_surface,
    routes_from_app,
)
from tests.citation_fixtures import prepare_citation_inputs
from tests.test_mcp_relationships import citation_connection


def _first_text(result: CallToolResult) -> str:
    block = result.content[0]
    assert isinstance(block, TextContent)
    return block.text


def _http_mcp_post(client: TestClient, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    response = client.post(
        "/mcp",
        headers={"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"},
        json={"jsonrpc": "2.0", "id": f"test-{method}", "method": method, **({"params": params} if params else {})},
    )
    assert response.status_code == 200, response.text
    messages = [json.loads(line[5:]) for line in response.text.splitlines() if line.startswith("data:")]
    return messages[-1]["result"]


# ---------------------------------------------------------------------------
# Closed-world MCP capability surface manifest (F9)
# ---------------------------------------------------------------------------


def test_capability_surface_matches_live_server_tools_and_http_routes():
    mcp = server.build_server()
    registered = [tool.name for tool in asyncio.run(mcp.list_tools())]
    assert tuple(registered) == ORDERED_TOOL_NAMES

    app = server.build_app()
    app_routes = routes_from_app(app)
    drift = diff_capability_surface(registered, http_routes=app_routes)
    assert drift.ok, drift
    assert drift.unknown_tools == ()
    assert drift.missing_tools == ()
    assert drift.unknown_routes == ()
    assert drift.missing_routes == ()

    # Verify the mounted /mcp route actually serves the MCP JSON-RPC protocol.
    with TestClient(app) as http:
        listed_tools = _http_mcp_post(http, "tools/list")
        assert tuple(item["name"] for item in listed_tools["tools"]) == ORDERED_TOOL_NAMES
        listed_prompts = _http_mcp_post(http, "prompts/list")
        assert [item["name"] for item in listed_prompts["prompts"]] == [c.name for c in PROMPT_CONTRACTS]


def test_routes_from_app_rejects_duplicate_and_unclassified_routes():
    async def dummy(_request: Any) -> PlainTextResponse:
        return PlainTextResponse("ok")

    async def dummy_asgi(_scope: Any, _receive: Any, _send: Any) -> None:
        return None

    dup_app = SimpleNamespace(
        routes=[
            Route("/", dummy, methods=["GET"]),
            Route("/", dummy, methods=["GET"]),
        ]
    )
    with pytest.raises(ValueError, match="Duplicate HTTP route"):
        routes_from_app(dup_app)

    fake_mcp_app = SimpleNamespace(routes=[Mount("/mcp", app=dummy_asgi)])
    with pytest.raises(ValueError, match="Unclassified methodless route at '/mcp'"):
        routes_from_app(fake_mcp_app)

    # A spoofed class sharing only the class name "StreamableHTTPASGIApp" must also be rejected.
    class StreamableHTTPASGIApp:
        async def __call__(self, _scope: Any, _receive: Any, _send: Any) -> None:
            return None

    spoofed_mcp_app = SimpleNamespace(routes=[Mount("/mcp", app=StreamableHTTPASGIApp())])
    with pytest.raises(ValueError, match="Unclassified methodless route at '/mcp'"):
        routes_from_app(spoofed_mcp_app)

    pathless_app = SimpleNamespace(routes=[SimpleNamespace(methods=["GET"])])
    with pytest.raises(ValueError, match="Unclassified Starlette route"):
        routes_from_app(pathless_app)


def test_unexposed_capabilities_and_routes_have_rationales_and_are_disjoint():
    assert not (set(EXPOSED_CAPABILITIES) & set(UNEXPOSED_CAPABILITIES))
    assert not (set(EXPOSED_HTTP_ROUTES) & set(UNEXPOSED_HTTP_ROUTES))
    assert len(EXPOSED_TOOLS) == len(TOOL_NAMES) == len(EXPOSED_CAPABILITIES)

    for cap_id, rationale in UNEXPOSED_CAPABILITIES.items():
        assert len(rationale.strip()) > 20, cap_id
    for route, rationale in UNEXPOSED_HTTP_ROUTES.items():
        assert len(rationale.strip()) > 20, route
        assert " " in route and route.split(" ", 1)[1].startswith("/"), route

    manifest = capability_surface_manifest()
    assert [item["name"] for item in manifest["exposed_tools"]] == list(ORDERED_TOOL_NAMES)
    assert set(manifest["unexposed_capabilities"]) == set(UNEXPOSED_CAPABILITIES)
    assert set(manifest["exposed_http_routes"]) == set(EXPOSED_HTTP_ROUTES)
    assert set(manifest["unexposed_http_routes"]) == set(UNEXPOSED_HTTP_ROUTES)


def test_diff_capability_surface_catches_drift_in_both_directions():
    drift = diff_capability_surface(
        registered_tools=[*TOOL_NAMES - {"query_sql"}, "rogue_admin_tool"],
        http_routes=["GET /", "GET /icon.png", "POST /v1/undocumented"],
        observed_capabilities=[*EXPOSED_CAPABILITIES, "mystery.capability"],
    )
    assert not drift.ok
    assert drift.unknown_tools == ("rogue_admin_tool",)
    assert drift.missing_tools == ("query_sql",)
    assert drift.unknown_routes == ("POST /v1/undocumented",)
    assert "MCP /mcp" in drift.missing_routes
    assert "GET /mcp/usc-history" in drift.missing_routes
    assert drift.unknown_capabilities == ("mystery.capability",)
    assert set(drift.missing_capabilities) == set(UNEXPOSED_CAPABILITIES)


def test_runtime_probes_enforce_documented_unexposed_sql_and_pin_capabilities(monkeypatch):
    with duckdb.connect() as con:
        con.execute("CREATE TABLE dockets AS SELECT 'USBC-1' AS docket_id")
        con.execute("CREATE TABLE _spicy_publication (snapshot VARCHAR)")
        monkeypatch.setattr(server, "_get_connection", lambda: con)

        async def exercise() -> None:
            mcp = server.build_server()
            transport = InMemoryTransport(mcp)
            async with Client(transport, mode="legacy") as client:
                assert isinstance(client.session._dispatcher, JSONRPCDispatcher)
                write_res = await client.call_tool("query_sql", {"sql": "DELETE FROM dockets"})
                assert write_res.is_error is True and "read-only" in _first_text(write_res)

                explain_res = await client.call_tool("query_sql", {"sql": "EXPLAIN SELECT * FROM dockets"})
                assert explain_res.is_error is True and "read-only" in _first_text(explain_res)

                pin_res = await client.call_tool("query_sql", {"sql": "SELECT * FROM _spicy_publication"})
                assert pin_res.is_error is True and "Internal relations" in _first_text(pin_res)

        asyncio.run(exercise())


# ---------------------------------------------------------------------------
# Compiled PromptContract / tool_ref / diff_prompt_contract + prompts/get errors (F11)
# ---------------------------------------------------------------------------


def test_all_prompt_contracts_and_server_instructions_have_zero_drift():
    registered_tools = {tool.name for tool in asyncio.run(server.build_server().list_tools())}
    assert registered_tools == TOOL_NAMES

    instructions_drift = diff_prompt_contract(SERVER_INSTRUCTIONS_CONTRACT, {}, registered_tools)
    assert instructions_drift.ok, instructions_drift
    assert server.INSTRUCTIONS == render_prompt(SERVER_INSTRUCTIONS_CONTRACT, {})

    names = [contract.name for contract in PROMPT_CONTRACTS]
    assert len(names) == len(set(names))
    assert len(PROMPT_CONTRACTS) >= 5

    for contract in PROMPT_CONTRACTS:
        sample = sample_args_for(contract)
        drift = diff_prompt_contract(contract, sample, registered_tools)
        assert drift.ok, (contract.name, drift)
        rendered = render_prompt(contract, sample)
        for arg_value in sample.values():
            assert arg_value in rendered, (contract.name, arg_value)


def test_prompt_contracts_and_invalid_prompt_args_round_trip_over_in_memory_transport():
    async def exercise() -> None:
        mcp = server.build_server()
        transport = InMemoryTransport(mcp)
        async with Client(transport, mode="legacy") as client:
            assert isinstance(client.session._dispatcher, JSONRPCDispatcher)
            assert transport._cm is not None

            listed = await client.list_prompts()
            listed_names = [prompt.name for prompt in listed.prompts]
            assert listed_names == [contract.name for contract in PROMPT_CONTRACTS]

            for contract in PROMPT_CONTRACTS:
                sample = sample_args_for(contract)
                fetched = await client.get_prompt(contract.name, sample)
                assert len(fetched.messages) == 1
                msg = fetched.messages[0]
                assert isinstance(msg.content, TextContent)
                assert msg.content.text == render_prompt(contract, sample)

            # Misspelled prompt argument -> MCP INVALID_PARAMS (-32602) with nearest-match detail
            with pytest.raises(MCPError) as misspelled:
                await client.get_prompt("resolve_agency_lineage", {"namespce": "name", "identifier": "OPM"})
            assert misspelled.value.code == INVALID_PARAMS
            assert "did you mean namespace?" in str(misspelled.value)
            assert isinstance(misspelled.value.data, dict)
            assert misspelled.value.data["suggestions"]["namespce"] == ["namespace"]

            # Missing required prompt argument -> MCP INVALID_PARAMS (-32602) naming missing arg
            with pytest.raises(MCPError) as missing:
                await client.get_prompt("explore_subject_tables", {"subject": "rulemaking"})
            assert missing.value.code == INVALID_PARAMS
            assert "requires argument 'table'" in str(missing.value)
            assert isinstance(missing.value.data, dict)
            assert missing.value.data["missing_arguments"] == ["table"]

            # Blank required prompt argument -> MCP INVALID_PARAMS (-32602)
            with pytest.raises(MCPError) as blank:
                await client.get_prompt("explore_subject_tables", {"subject": "rulemaking", "table": "   "})
            assert blank.value.code == INVALID_PARAMS
            assert "requires non-empty argument 'table'" in str(blank.value)

            # Many unknown prompt arguments stay bounded without copying or enumerating all keys
            many_prompt_args = {f"unknown_{idx:02d}": "x" * 1000 for idx in range(40)}
            many_prompt_args["subject"] = "rulemaking"
            many_prompt_args["table"] = "dockets"
            with pytest.raises(MCPError) as many_bad:
                await client.get_prompt("explore_subject_tables", many_prompt_args)
            assert many_bad.value.code == INVALID_PARAMS
            assert isinstance(many_bad.value.data, dict)
            assert len(many_bad.value.data["unknown_arguments"]) == 10
            assert many_bad.value.data["omitted_unknown_arguments"] == 30
            assert "and 30 more" in str(many_bad.value)

    asyncio.run(exercise())


def test_tool_ref_refuses_undeclared_tool_and_offers_closest_declared():
    assert toolRef is tool_ref
    ref = tool_ref(["query_sql", "describe_table"])
    assert ref("query_sql") == "query_sql"
    with pytest.raises(ValueError, match="does not declare.*describe_table"):
        ref("describe_tables")


def test_diff_prompt_contract_catches_unknown_unused_and_undeclared_tools():
    stale_unknown = PromptContract(
        name="stale_unknown",
        title="Stale unknown",
        description="Declares a renamed tool.",
        args=(PromptArg("table", "Table name"),),
        tools=("describe_table_v2",),
        text=lambda a, tool: f"Call {tool('describe_table_v2')} on {a['table']}.",
    )
    with pytest.raises(ValueError, match="unregistered tool.*describe_table_v2"):
        render_prompt(stale_unknown, {"table": "dockets"}, registered=TOOL_NAMES)
    drift_unknown = diff_prompt_contract(stale_unknown, {"table": "dockets"})
    assert not drift_unknown.ok
    assert drift_unknown.unknown_tools == ("describe_table_v2",)
    assert drift_unknown.unused_tools == ()

    stale_unused = PromptContract(
        name="stale_unused",
        title="Stale unused",
        description="Leaves behind a declared tool that prose no longer uses.",
        args=(PromptArg("table", "Table name"),),
        tools=("describe_table", "query_sql"),
        text=lambda a, tool: f"Call {tool('describe_table')} on {a['table']}.",
    )
    drift_unused = diff_prompt_contract(stale_unused, {"table": "dockets"})
    assert not drift_unused.ok
    assert drift_unused.unknown_tools == ()
    assert drift_unused.unused_tools == ("query_sql",)

    raw_mention = PromptContract(
        name="raw_mention",
        title="Raw mention",
        description="Mentions a registered tool in prose without declaring it.",
        args=(PromptArg("table", "Table name"),),
        tools=("describe_table",),
        text=lambda a, tool: f"Call {tool('describe_table')} on {a['table']}, then query_sql.",
    )
    drift_mention = diff_prompt_contract(raw_mention, {"table": "dockets"})
    assert not drift_mention.ok
    assert drift_mention.undeclared_mentions == ("query_sql",)


def test_render_prompt_validates_required_optional_and_unknown_arguments():
    contract = next(c for c in PROMPT_CONTRACTS if c.name == "resolve_agency_lineage")
    without_optional = render_prompt(contract, {"namespace": "name", "identifier": "OPM"})
    assert "as_of=" not in without_optional
    with_optional = render_prompt(contract, {"namespace": "name", "identifier": "OPM", "as_of": "2020-01-01"})
    assert "as_of='2020-01-01'" in with_optional

    with pytest.raises(ValueError, match="requires argument 'identifier'"):
        render_prompt(contract, {"namespace": "name"})

    with pytest.raises(ValueError, match="requires non-empty argument 'identifier'"):
        render_prompt(contract, {"namespace": "name", "identifier": "   "})

    with pytest.raises(ValueError, match=r"unknown argument.*namespce \(did you mean namespace\?\)"):
        render_prompt(contract, {"namespce": "name", "identifier": "OPM"})

    # Custom Mapping proving render_prompt never accesses or copies values of unknown keys (F8).
    from collections.abc import Iterator, Mapping as AbcMapping

    class GuardedArgs(AbcMapping[str, str]):
        def __init__(self, declared: dict[str, str], unknown_keys: list[str]) -> None:
            self._declared = declared
            self._unknown = set(unknown_keys)
            self._all_keys = [*declared.keys(), *unknown_keys]

        def __getitem__(self, key: str) -> str:
            if key in self._unknown:
                raise AssertionError(f"Unknown prompt argument value accessed: {key!r}")
            return self._declared[key]

        def __iter__(self) -> Iterator[str]:
            return iter(self._all_keys)

        def __len__(self) -> int:
            return len(self._all_keys)

    guarded = GuardedArgs({"namespace": "name", "identifier": "OPM"}, [f"bogus_{i:02d}" for i in range(40)])
    with pytest.raises(ValueError, match="and 30 more") as exc_info:
        render_prompt(contract, guarded)
    assert getattr(exc_info.value, "data")["omitted_unknown_arguments"] == 30
    assert len(getattr(exc_info.value, "data")["unknown_arguments"]) == 10


# ---------------------------------------------------------------------------
# Self-correcting structured nearest-match hints + input-amplification caps (F1, F7)
# ---------------------------------------------------------------------------


def test_nearest_names_matches_typos_and_token_overlaps_without_false_positives():
    assert nearest_names("offest", ["cite_kind", "document_key", "document_kind", "max_occurrences", "offset"]) == [
        "offset"
    ]
    assert nearest_names("offest", ["max_cell_chars", "max_rows", "sql"]) == []
    assert nearest_names("detail", ["subject"]) == []
    assert nearest_names("limit", ["max_cell_chars", "max_rows", "sql"]) == []
    assert nearest_names("max_row", ["max_cell_chars", "max_rows", "sql"])[0] == "max_rows"
    assert nearest_names("filing_fcc", ["fcc_filings", "fcc_proceedings", "dockets"])[0] == "fcc_filings"
    assert nearest_names("federal_register_agncy", ["regulations.gov:agency", "federal_register_agency", "name"]) == [
        "federal_register_agency"
    ]
    assert nearest_names("named_laws", ["named_law"]) == ["named_law"]
    assert nearest_names("rulemakng", ["rulemaking", "congress", "spending", "views"]) == ["rulemaking"]
    assert nearest_names("public_laws", ["bill_number", "public_law", "usc_section"]) == ["public_law"]
    # Oversized needles (including whitespace-padded ones) short-circuit immediately before normalization.
    assert nearest_names("offset" + "x" * 500, ["offset"]) == []
    assert nearest_names((" " * 500) + "offset", ["offset"]) == []

    # Bounded unknown-key selector returns lexicographically smallest K keys and exact omitted count.
    many_keys = {f"z_key_{idx:03d}": idx for idx in range(50)}
    many_keys["allowed_a"] = 1
    many_keys["a_first"] = 2
    many_keys["b_second"] = 3
    selected, omitted = select_unknown_keys(many_keys, {"allowed_a"}, limit=4)
    assert selected == ["a_first", "b_second", "z_key_000", "z_key_001"]
    assert omitted == 48


def test_schema_enum_values_extracts_direct_and_union_enums():
    assert schema_enum_values({"enum": ["a", "b"]}) == ("a", "b")
    assert schema_enum_values({"anyOf": [{"enum": ["named_law"]}, {"type": "null"}]}) == ("named_law",)
    assert schema_enum_values({"anyOf": [{"const": "named_law"}, {"type": "null"}]}) == ("named_law",)
    assert schema_enum_values({"type": "string"}) == ()


def test_wire_refusals_carry_structured_nearest_match_hints(monkeypatch):
    with duckdb.connect() as catalog_con, citation_connection() as cite_con:
        catalog_con.execute("CREATE TABLE dockets AS SELECT 'EPA-1' AS docket_id")
        catalog_con.execute("CREATE TABLE fcc_filings AS SELECT 'OPEN' AS status")
        monkeypatch.setattr(server, "_get_connection", lambda: catalog_con)

        async def exercise_catalog() -> None:
            mcp = server.build_server()
            transport = InMemoryTransport(mcp)
            async with Client(transport, mode="legacy") as client:
                assert isinstance(client.session._dispatcher, JSONRPCDispatcher)

                # 1. Misspelled tool name -> nearest registered tool
                unknown_tool = await client.call_tool("query_sqll", {"sql": "SELECT 1"})
                assert unknown_tool.is_error is True
                assert unknown_tool.structured_content is not None
                assert unknown_tool.structured_content["hints"][0]["kind"] == "unknown_tool"
                assert "query_sql" in unknown_tool.structured_content["hints"][0]["suggestions"]
                assert "Closest tools: query_sql" in _first_text(unknown_tool)

                # 2. Misspelled argument name on a tool with a close parameter
                bad_arg = await client.call_tool(
                    "resolve_document_citations",
                    {"document_kind": "govinfo_package", "document_key": "CRPT-example", "offest": 5},
                )
                assert bad_arg.is_error is True
                assert bad_arg.structured_content is not None
                assert bad_arg.structured_content["hints"][0]["kind"] == "unknown_argument"
                assert bad_arg.structured_content["hints"][0]["suggestions"] == ["offset"]
                assert "Closest matches: offest -> offset." in _first_text(bad_arg)

                # 3. Invalid enum value on lookup_agency.namespace
                bad_ns = await client.call_tool(
                    "lookup_agency",
                    {"namespace": "federal_register_agncy", "identifier": "406"},
                )
                assert bad_ns.is_error is True
                assert bad_ns.structured_content is not None
                ns_hint = bad_ns.structured_content["hints"][0]
                assert ns_hint["kind"] == "invalid_enum_value"
                assert ns_hint["suggestions"] == ["federal_register_agency"]
                assert set(ns_hint["allowed_values"]) == {
                    "regulations.gov:agency",
                    "federal_register_agency",
                    "name",
                }
                assert "Closest matches: namespace -> 'federal_register_agency'." in _first_text(bad_ns)

                # 4. Invalid optional enum value on lookup_concept.scope
                bad_scope = await client.call_tool(
                    "lookup_concept",
                    {"query": "clean air act", "scope": "named_laws"},
                )
                assert bad_scope.is_error is True
                assert bad_scope.structured_content is not None
                scope_hint = bad_scope.structured_content["hints"][0]
                assert scope_hint["kind"] == "invalid_enum_value"
                assert scope_hint["suggestions"] == ["named_law"]
                assert scope_hint["allowed_values"] == ["named_law"]

                # 5. Misspelled subject on list_sources
                bad_subject = await client.call_tool("list_sources", {"subject": "rulemakng"})
                assert bad_subject.is_error is True
                assert bad_subject.structured_content is not None
                subj_hint = bad_subject.structured_content["hints"][0]
                assert subj_hint["kind"] == "unknown_subject"
                assert subj_hint["suggestions"][0] == "rulemaking"

                # 6. Reordered table name on describe_table
                bad_table = await client.call_tool("describe_table", {"table": "filing_fcc"})
                assert bad_table.is_error is True
                assert bad_table.structured_content is not None
                tbl_hint = bad_table.structured_content["hints"][0]
                assert tbl_hint["kind"] == "unknown_table"
                assert tbl_hint["suggestions"][0] == "fcc_filings"

                # 7. Invalid document_kind on resolve_document_citations
                bad_kind = await client.call_tool(
                    "resolve_document_citations",
                    {"document_kind": "court_opinion", "document_key": "CRPT-example"},
                )
                assert bad_kind.is_error is True
                assert bad_kind.structured_content is not None
                kind_hint = bad_kind.structured_content["hints"][0]
                assert kind_hint["kind"] == "unsupported_document_kind"
                assert kind_hint["suggestions"] == ["court_opinion_derived_pdf"]

        asyncio.run(exercise_catalog())

        prepared_cite = prepare_citation_inputs(cite_con)
        monkeypatch.setattr(server, "_get_connection", lambda: prepared_cite)

        async def exercise_citations() -> None:
            mcp = server.build_server()
            transport = InMemoryTransport(mcp)
            async with Client(transport, mode="legacy") as client:
                assert isinstance(client.session._dispatcher, JSONRPCDispatcher)
                # 8. Invalid cite_kind on resolve_document_citations
                bad_cite = await client.call_tool(
                    "resolve_document_citations",
                    {"document_kind": "govinfo_package", "document_key": "CRPT-example", "cite_kind": "public_laws"},
                )
                assert bad_cite.is_error is True
                assert bad_cite.structured_content is not None
                cite_hint = bad_cite.structured_content["hints"][0]
                assert cite_hint["kind"] == "invalid_cite_kind"
                assert cite_hint["suggestions"][0] == "public_law"
                assert "Closest supported kind: 'public_law'." in _first_text(bad_cite)

        asyncio.run(exercise_citations())


def test_oversized_unknown_tool_and_many_unknown_keys_stay_bounded(caplog):
    async def exercise() -> None:
        mcp = server.build_server()
        transport = InMemoryTransport(mcp)
        async with Client(transport, mode="legacy") as client:
            assert isinstance(client.session._dispatcher, JSONRPCDispatcher)

            # Long unknown tool name (5,000 chars)
            long_tool = "query_sql_" + ("z" * 5_000)
            res_tool = await client.call_tool(long_tool, {})
            assert res_tool.is_error is True
            assert res_tool.structured_content is not None
            assert len(res_tool.structured_content["tool"]) == MAX_ECHO_CHARS
            assert len(_first_text(res_tool)) < 512
            assert len(json.dumps(res_tool.structured_content)) < 2048
            assert "suggestions" not in res_tool.structured_content["hints"][0]

            # 40 unknown argument keys, including a 4,000-char key
            many_args: dict[str, Any] = {"sql": "SELECT 1", "k_" + ("x" * 4_000): 1}
            for idx in range(39):
                many_args[f"bad_arg_{idx:02d}"] = idx
            res_args = await client.call_tool("query_sql", many_args)
            assert res_args.is_error is True
            assert res_args.structured_content is not None
            assert len(res_args.structured_content["hints"]) == MAX_HINTS
            assert res_args.structured_content["omitted_hints"] == 30
            assert "more undeclared argument(s)" in _first_text(res_args)
            assert len(json.dumps(res_args.structured_content)) < 4096

    with caplog.at_level("INFO", logger="spicy_regs.mcp_server"):
        asyncio.run(exercise())
    assert all(len(record.getMessage()) < 600 for record in caplog.records)


def test_structured_tool_error_remains_a_tool_error_subclass():
    huge = "z" * 500
    hint = ParameterHint(kind="unknown_argument", parameter=huge, invalid_value=huge).to_dict()
    assert len(hint["parameter"]) == MAX_ECHO_CHARS and hint["parameter"].endswith("…")
    assert len(hint["invalid_value"]) == MAX_ECHO_CHARS and hint["invalid_value"].endswith("…")
    err = StructuredToolError("bad parameter", payload={"error": "bad parameter", "hints": [hint]})
    assert isinstance(err, ToolError)
    assert err.payload["hints"][0]["parameter"].startswith("z")


# ---------------------------------------------------------------------------
# Caller-side cache-preserving post-prefix dynamic context attachment (F10, F12)
# ---------------------------------------------------------------------------


def test_post_prefix_context_keeps_static_prefix_byte_identical():
    static_prefix = server.INSTRUCTIONS
    base = attach_post_prefix_context(static_prefix, None)
    assert base.text == static_prefix
    assert base.dynamic_suffix == ""
    assert base.attached_sources == ()
    assert base.prefix_bytes == len(static_prefix.encode("utf-8"))

    whitespace_only = attach_post_prefix_context(static_prefix, ["   ", DynamicContextBlock("Empty", "  ")])
    assert whitespace_only.text == static_prefix
    assert whitespace_only.prefix_sha256 == base.prefix_sha256

    block_a = DynamicContextBlock(heading="PINNED GENERATION", body='{"generation":"gen-1"}', source="pins")
    block_b = DynamicContextBlock(heading="PINNED GENERATION", body='{"generation":"gen-2"}', source="pins")
    assembled_a = attach_post_prefix_context(static_prefix, block_a)
    assembled_b = attach_post_prefix_context(static_prefix, [block_b, "Extra note"])

    assert assembled_a.prefix_sha256 == assembled_b.prefix_sha256 == base.prefix_sha256
    assert assembled_a.text.encode("utf-8")[: assembled_a.prefix_bytes] == static_prefix.encode("utf-8")
    assert assembled_b.text.encode("utf-8")[: assembled_b.prefix_bytes] == static_prefix.encode("utf-8")
    assert assembled_a.text.startswith(static_prefix + "\n\n### PINNED GENERATION\n")
    assert assembled_b.attached_sources == ("pins", "dynamic_context")


def test_post_prefix_context_truncates_only_dynamic_suffix_and_drops_cut_sources():
    static_prefix = "STATIC PREFIX DO NOT TOUCH"
    first = DynamicContextBlock(heading="FIRST", body="a" * 80, source="first_source")
    second = DynamicContextBlock(heading="SECOND", body="b" * 80, source="second_source")

    # Cutoff inside first block drops second_source from attached_sources.
    cut_in_first = attach_post_prefix_context(static_prefix, [first, second], max_context_chars=60)
    assert cut_in_first.truncated is True
    assert cut_in_first.text.startswith(static_prefix + "\n\n")
    assert len(cut_in_first.dynamic_suffix) <= 60
    assert cut_in_first.dynamic_suffix.endswith("… [dynamic context truncated]")
    assert cut_in_first.attached_sources == ("first_source",)

    # Cutoff landing inside the second block's heading (zero body chars kept) MUST omit second_source.
    # first = "### FIRST\n" + "a"*80 (90 chars), "\n\n" (2 chars), second heading = "### SECOND\n" (11 chars)
    # -> second block starts at 92, its body starts at 103. With notice len 29, max_context_chars=129 keeps 100 chars.
    cut_in_second_heading = attach_post_prefix_context(static_prefix, [first, second], max_context_chars=129)
    assert cut_in_second_heading.truncated is True
    assert "### SEC" in cut_in_second_heading.dynamic_suffix
    assert "b" not in cut_in_second_heading.dynamic_suffix
    assert cut_in_second_heading.attached_sources == ("first_source",)

    # Larger cutoff that reaches into second block's body preserves both surviving sources.
    cut_in_second = attach_post_prefix_context(static_prefix, [first, second], max_context_chars=150)
    assert cut_in_second.truncated is True
    assert cut_in_second.attached_sources == ("first_source", "second_source")

    # Tight budget that leaves zero body characters even for the first block yields empty attached_sources.
    cut_in_first_heading = attach_post_prefix_context(static_prefix, [first], max_context_chars=35)
    assert cut_in_first_heading.truncated is True
    assert cut_in_first_heading.attached_sources == ()


def test_conversation_table_prefetch_stays_stable_across_follow_up_turns():
    known = ("dockets", "documents", "federal_register", "laws")
    turn_1 = [
        {"role": "user", "content": "Inspect the dockets table for EPA rules."},
    ]
    turn_2 = [
        *turn_1,
        {"role": "assistant", "content": "I can also look at laws if needed."},
        {"role": "user", "content": [{"type": "text", "text": "Now filter by 2025."}]},
    ]
    assert extract_user_text(turn_2) == "Inspect the dockets table for EPA rules.\nNow filter by 2025."
    # Assistant mention of "laws" is ignored; earlier user mention of "dockets" stays stable on turn 2.
    assert detect_mentioned_tables(turn_1, known) == ("dockets",)
    assert detect_mentioned_tables(turn_2, known) == ("dockets",)

    calls: list[str] = []

    def fake_describe(table: str) -> dict[str, Any]:
        calls.append(table)
        return {"table": table, "columns": ["docket_id", "agency_code"]}

    block_1 = build_table_prefetch_block(["dockets", "dockets"], fake_describe)
    block_2 = build_table_prefetch_block(detect_mentioned_tables(turn_2, known), fake_describe)
    assert block_1 is not None and block_2 == block_1
    assert calls == ["dockets", "dockets"]

    prompt_1 = attach_post_prefix_context(server.INSTRUCTIONS, block_1)
    prompt_2 = attach_post_prefix_context(server.INSTRUCTIONS, block_2)
    assert prompt_1.text == prompt_2.text
    assert prompt_1.prefix_sha256 == prompt_2.prefix_sha256
    assert '"table":"dockets"' in prompt_1.dynamic_suffix

    # build_table_prefetch_block enforces max_chars by keeping only complete sections that fit.
    bounded_block = build_table_prefetch_block(["dockets", "documents"], fake_describe, max_chars=len(block_1.body))
    assert bounded_block is not None
    assert "#### dockets" in bounded_block.body
    assert "#### documents" not in bounded_block.body
    assert len(bounded_block.body) <= len(block_1.body)
    assert build_table_prefetch_block(["dockets"], fake_describe, max_chars=50) is None


# ---------------------------------------------------------------------------
# Import-boundary guarantees (F8) + locked DuckDB invariant
# ---------------------------------------------------------------------------


def test_new_mcp_helper_modules_import_without_duckdb_or_heavy_dependencies():
    program = """
import importlib.abc
import sys

class BlockDuckDbAndSourceDeps(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"duckdb", "_duckdb", "pyarrow", "polars", "spicy_docs", "refspec"}:
            raise AssertionError(f"Disallowed dependency imported by MCP helper: {fullname}")
        return None

sys.meta_path.insert(0, BlockDuckDbAndSourceDeps())
from spicy_regs import mcp_hints, mcp_prompts, mcp_surface
assert mcp_surface.TOOL_NAMES
assert mcp_prompts.PROMPT_CONTRACTS
assert mcp_hints.nearest_names("offest", ["offset"]) == ["offset"]
assert not any(name.startswith("spicy_regs.transforms") for name in sys.modules)
assert "spicy_regs.ontology" not in sys.modules
"""
    result = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_mcp_server_imports_without_source_dependencies_after_changes():
    program = """
import importlib.abc
import sys

class BlockSourceDeps(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"pyarrow", "polars", "spicy_docs", "refspec"}:
            raise AssertionError(f"Source dependency imported by mcp_server: {fullname}")
        return None

sys.meta_path.insert(0, BlockSourceDeps())
from spicy_regs import mcp_server
assert mcp_server.INSTRUCTIONS
assert not any(name.startswith("spicy_regs.transforms") for name in sys.modules)
assert "spicy_regs.ontology" not in sys.modules
"""
    result = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_locked_duckdb_invariant_preserved_after_server_changes():
    with duckdb.connect() as con:
        server._apply_security_settings(con, allowed_paths=[])
        assert con.execute("SELECT current_setting('lock_configuration')").fetchone() == (True,)
        assert con.execute("SELECT current_setting('enable_external_access')").fetchone() == (False,)
        with pytest.raises(duckdb.Error):
            con.execute("SET enable_external_access=true")
