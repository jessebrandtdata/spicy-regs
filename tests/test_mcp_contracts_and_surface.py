"""Tests for Commit 1 (6.1a): PromptContract/tool_ref, closed-world MCP capability surface,
structured nearest-match parameter hints, and cache-preserving post-prefix context helpers.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
from typing import Any

import duckdb
import pytest
from mcp.client import Client
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, TextContent

from spicy_regs import mcp_server as server
from spicy_regs.mcp_hints import ParameterHint, StructuredToolError, nearest_names, schema_enum_values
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


# ---------------------------------------------------------------------------
# Closed-world MCP capability surface manifest
# ---------------------------------------------------------------------------


def test_capability_surface_matches_live_server_tools_and_http_routes():
    mcp = server.build_server()
    registered = [tool.name for tool in asyncio.run(mcp.list_tools())]
    assert tuple(registered) == ORDERED_TOOL_NAMES

    app_routes = routes_from_app(server.build_app())
    drift = diff_capability_surface(registered, http_routes=app_routes)
    assert drift.ok, drift
    assert drift.unknown_tools == ()
    assert drift.missing_tools == ()
    assert drift.unknown_routes == ()
    assert drift.missing_routes == ()
    assert drift.unknown_capabilities == ()
    assert drift.missing_capabilities == ()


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


# ---------------------------------------------------------------------------
# Compiled PromptContract / tool_ref / diff_prompt_contract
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


def test_prompt_contracts_are_registered_and_renderable_over_in_memory_mcp():
    async def exercise() -> None:
        mcp = server.build_server()
        async with Client(mcp) as client:
            listed = await client.list_prompts()
            listed_names = [prompt.name for prompt in listed.prompts]
            assert listed_names == [contract.name for contract in PROMPT_CONTRACTS]

            for contract in PROMPT_CONTRACTS:
                sample = sample_args_for(contract)
                fetched = await client.get_prompt(contract.name, sample)
                assert len(fetched.messages) == 1
                msg = fetched.messages[0]
                assert msg.content.type == "text"
                assert msg.content.text == render_prompt(contract, sample)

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


# ---------------------------------------------------------------------------
# Self-correcting structured nearest-match hints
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


def test_schema_enum_values_extracts_direct_and_union_enums():
    assert schema_enum_values({"enum": ["a", "b"]}) == ("a", "b")
    assert schema_enum_values({"anyOf": [{"enum": ["named_law"]}, {"type": "null"}]}) == ("named_law",)
    assert schema_enum_values({"anyOf": [{"const": "named_law"}, {"type": "null"}]}) == ("named_law",)
    assert schema_enum_values({"type": "string"}) == ()


def _first_text(result: CallToolResult) -> str:
    block = result.content[0]
    assert isinstance(block, TextContent)
    return block.text


def test_wire_refusals_carry_structured_nearest_match_hints(monkeypatch):
    with duckdb.connect() as catalog_con, citation_connection() as cite_con:
        catalog_con.execute("CREATE TABLE dockets AS SELECT 'EPA-1' AS docket_id")
        catalog_con.execute("CREATE TABLE fcc_filings AS SELECT 'OPEN' AS status")
        monkeypatch.setattr(server, "_get_connection", lambda: catalog_con)

        async def exercise_catalog() -> None:
            mcp = server.build_server()
            async with Client(mcp) as client:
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
            async with Client(mcp) as client:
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


def test_structured_tool_error_remains_a_tool_error_subclass():
    huge = "z" * 500
    hint = ParameterHint(kind="unknown_argument", parameter="x", invalid_value=huge).to_dict()
    assert len(hint["invalid_value"]) == 128 and hint["invalid_value"].endswith("…")
    err = StructuredToolError("bad parameter", payload={"error": "bad parameter", "hints": [hint]})
    assert isinstance(err, ToolError)
    assert err.payload["hints"][0]["parameter"] == "x"


# ---------------------------------------------------------------------------
# Cache-preserving post-prefix dynamic context attachment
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


def test_post_prefix_context_truncates_only_dynamic_suffix_never_prefix():
    static_prefix = "STATIC PREFIX DO NOT TOUCH"
    assembled = attach_post_prefix_context(
        static_prefix,
        DynamicContextBlock(heading="LARGE", body="x" * 500, source="prefetch"),
        max_context_chars=60,
    )
    assert assembled.truncated is True
    assert assembled.text.startswith(static_prefix + "\n\n")
    assert len(assembled.dynamic_suffix) <= 60
    assert assembled.dynamic_suffix.endswith("… [dynamic context truncated]")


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


def test_new_mcp_contract_modules_import_without_heavy_dependencies():
    program = """
import importlib.abc
import sys

class BlockHeavy(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"pyarrow", "polars", "spicy_docs", "refspec"}:
            raise AssertionError(f"Heavy dependency imported: {fullname}")
        return None

sys.meta_path.insert(0, BlockHeavy())
from spicy_regs import mcp_hints, mcp_prompts, mcp_surface, mcp_server
assert mcp_surface.TOOL_NAMES
assert mcp_prompts.PROMPT_CONTRACTS
assert mcp_hints.nearest_names("offest", ["offset"]) == ["offset"]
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
