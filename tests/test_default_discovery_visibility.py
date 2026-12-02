"""Default visibility changes neither table access nor the retained dictionary."""
import asyncio

import duckdb
import pytest
from mcp.server.mcpserver.exceptions import ToolError

from spicy_regs import mcp_server

# Independently pinned owner scope: four intentional-empty tables. Generic
# sampled coverage is not this policy.
HIDDEN = ("financial_changes", "section_classifications", "bill_summaries", "diff_summaries")


def call(server, name, arguments):
    return asyncio.run(server.call_tool(name, arguments)).structured_content


@pytest.fixture
def local_reader(monkeypatch):
    connection = duckdb.connect(config={"threads": 1, "memory_limit": "64MB"})
    monkeypatch.setattr(mcp_server, "_get_connection", lambda: connection)
    yield connection, mcp_server.build_server()
    connection.close()


@pytest.mark.parametrize("name", HIDDEN)
def test_hidden_default_table_remains_explicitly_described_and_queryable(local_reader, name):
    connection, server = local_reader
    connection.execute(f'CREATE TABLE "{name}" AS SELECT 7 AS marker')
    metadata = mcp_server._table_metadata()[name]
    default = call(server, "list_sources", {})
    assert default["subjects"] == []
    explicit = call(server, "list_sources", {"subject": metadata["subject"]})
    assert [entry["table"] for entry in explicit["subjects"][0]["tables"]] == [name]
    description = call(server, "describe_table", {"table": name})
    assert name in mcp_server.TABLES and description["available"] is True
    assert description["publication"]["coverage"] == metadata["kind"]
    result = call(server, "query_sql", {"sql": f'SELECT marker FROM "{name}"'})
    assert result["rows"] == [[7]]


def test_default_unavailable_preview_and_count_omit_only_owner_scope(local_reader):
    _, server = local_reader
    default = call(server, "list_sources", {})
    explicit = call(server, "list_sources", {"subject": "views"})
    assert not set(default["unavailable_tables"]) & set(HIDDEN)
    assert set(HIDDEN) <= set(explicit["unavailable_tables"])
    assert default["unavailable_table_count"] == len(explicit["unavailable_tables"]) - len(HIDDEN)
    for name in HIDDEN:
        description = call(server, "describe_table", {"table": name})
        assert description["available"] is False and description["columns"]
        assert description["metadata"]["summary"]


def test_small_empty_sampled_and_unknown_non_targets_stay_visible(local_reader, monkeypatch):
    connection, server = local_reader
    visible = ("dockets", "documents", "fec_source_records", "administration_policy_statements")
    metadata = {name: dict(value) for name, value in mcp_server._table_metadata().items()}
    metadata["dockets"]["kind"] = "unknown"
    monkeypatch.setattr(mcp_server, "_table_metadata", lambda: metadata)
    for name in visible:
        connection.execute(f'CREATE TABLE "{name}" (marker INTEGER)')
    default = call(server, "list_sources", {})
    names = {name for group in default["subjects"] for name in group["tables"]}
    assert names == set(visible)
    with pytest.raises(ToolError, match="Unknown subject"):
        call(server, "list_sources", {"subject": "not_a_subject"})


def test_keep_rationale_descriptors_stay_aligned_with_managed_only_and_closeout_doc():
    import ast
    from pathlib import Path

    from spicy_regs import generation_retention, table_joins

    assert mcp_server.DEFAULT_DISCOVERY_EXCLUDED_TABLES == frozenset(HIDDEN)
    metadata = mcp_server._table_metadata()
    for name in HIDDEN:
        assert metadata[name]["kind"] == "empty"
        assert any(join.child == name and "decision 34" in join.reason for join in table_joins.JOINS)

    repo_root = Path(__file__).resolve().parents[1]
    tree = ast.parse((repo_root / "src/spicy_regs/mcp_server.py").read_text(encoding="utf-8"))
    managed_only: set[str] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "managed_only" for target in node.targets)
            and isinstance(node.value, ast.Set)
        ):
            managed_only = {elt.value for elt in node.value.elts if isinstance(elt, ast.Constant) and isinstance(elt.value, str)}
    assert {"court_opinion_texts", "ecfr_snapshot_sections", "ecfr_snapshots", "federal_register_issues"} <= managed_only
    assert not (managed_only - set(mcp_server.TABLES))

    import re

    closeout = (repo_root / "docs/greenfield-audit-closeout.md").read_text(encoding="utf-8")
    assert not re.search(r"(?<![0-9a-f])[0-9a-f]{8,64}(?![0-9a-f])", closeout)
    assert generation_retention.load_explicit_pins().generations == {}
