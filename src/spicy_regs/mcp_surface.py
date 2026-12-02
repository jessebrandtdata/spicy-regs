"""Closed-world MCP capability and HTTP route surface manifest for Spicy Regs.

Every registered MCP tool, every intentionally unexposed capability, and every
HTTP route on ``build_app()`` is accounted for here so additions, renames, or
removals fail tests instead of drifting silently.

Runtime boundary: stdlib only — never import ETL, source-reader, or DuckDB
packages here.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ToolCapability:
    """One public MCP tool registered by ``spicy_regs.mcp_server.build_server``."""

    name: str
    capability_id: str
    summary: str
    read_only: bool = True


#: Exposed MCP tools in canonical registration order.
EXPOSED_TOOLS: tuple[ToolCapability, ...] = (
    ToolCapability(
        name="lookup_agency",
        capability_id="agency.lookup",
        summary="Resolve agency identifiers or reviewed names via RefSpec Agency Registry View 1.5.",
    ),
    ToolCapability(
        name="lookup_concept",
        capability_id="vocabulary.lookup",
        summary="Search RefSpec's pinned U.S. civic vocabulary pack with optional scheme or named-law scope.",
    ),
    ToolCapability(
        name="explain_identifier",
        capability_id="identifier.explain",
        summary="Explain CFR, U.S. Code, Federal Register, RIN, FERC docket, or OMB control identifiers.",
    ),
    ToolCapability(
        name="list_sources",
        capability_id="catalog.list_sources",
        summary="List loaded tables by subject and inspect discovery pages for views, receipts, and archive releases.",
    ),
    ToolCapability(
        name="describe_table",
        capability_id="catalog.describe_table",
        summary="Inspect actual and declared columns, meanings, canonical joins, pins, ledger audit, and release compatibility.",
    ),
    ToolCapability(
        name="query_sql",
        capability_id="sql.query_readonly",
        summary="Execute read-only DuckDB SELECT statements over published Spicy Regs tables with bounded replies.",
    ),
    ToolCapability(
        name="resolve_document_citations",
        capability_id="citations.resolve_document",
        summary="Resolve bounded held document citations against selected targets and return a read-only acquisition plan.",
    ),
    ToolCapability(
        name="resolve_usc_disposition",
        capability_id="citations.resolve_usc_disposition",
        summary="Resolve historical recodified U.S.C. sections via SHA-256-pinned statutory disposition tables.",
    ),
    ToolCapability(
        name="resolve_act_citation",
        capability_id="citations.resolve_act",
        summary="Resolve named-Act statutory citations via pinned OLRC Popular Names, Table III, and source credits.",
    ),
    ToolCapability(
        name="prepare_comment",
        capability_id="rulemaking.prepare_comment",
        summary="Inspect open rulemaking comment windows and check draft length against the regulations.gov limit without submitting.",
    ),
    ToolCapability(
        name="get_rule_text",
        capability_id="rulemaking.get_rule_text",
        summary="Read proposed or final Federal Register rule outlines and sections from local bodies or official GPO/FR HTML.",
    ),
    ToolCapability(
        name="connection_status",
        capability_id="diagnostics.connection_status",
        summary="Read bounded active and recent server phase timings without opening a connection or consuming a worker slot.",
    ),
)

#: Map from canonical capability ID to exposed MCP tool name.
EXPOSED_CAPABILITIES: Mapping[str, str] = {entry.capability_id: entry.name for entry in EXPOSED_TOOLS}

#: Authoritative set of exposed MCP tool names, shared by the prompt-contract checker.
TOOL_NAMES: frozenset[str] = frozenset(entry.name for entry in EXPOSED_TOOLS)

#: Canonical ordered tuple of exposed MCP tool names.
ORDERED_TOOL_NAMES: tuple[str, ...] = tuple(entry.name for entry in EXPOSED_TOOLS)

#: Documented policy exclusions: capabilities deliberately excluded from the public MCP tool surface,
#: each with its rationale. Runtime enforcement is verified by dedicated guard/tool tests; silence
#: reads as drift when checked through ``diff_capability_surface``.
UNEXPOSED_CAPABILITIES: Mapping[str, str] = {
    "rulemaking.submit_comment": (
        "Regulations.gov POST /v4/comments requires a commenting key certifying human authorship under strict "
        "per-key rate limits; the public MCP server is strictly read-only and never submits comments."
    ),
    "sql.write_and_ddl": (
        "Write statements, DDL, configuration changes, and EXPLAIN (whose ANALYZE form can execute writes) are "
        "refused by the DuckDB parser guard and lock_configuration=true on this unauthenticated public endpoint."
    ),
    "catalog.direct_iceberg": (
        "Direct R2 Iceberg REST catalog attachment is refused before setup because dynamically discovered "
        "manifest and data paths are not scoped to DuckDB's allowed_paths file boundary; serve pinned Parquet instead."
    ),
    "diagnostics.internal_pin_tables": (
        "Internal _spicy_* tables and dynamic SQL functions (query, query_table, json_execute_serialized_sql, "
        "pragma_storage_info) bypass named-relation guards; callers inspect pins via list_sources, describe_table, "
        "and query_sql replies."
    ),
    "citations.execute_acquisition": (
        "Automated fetching or storage ingestion of missing cited targets is excluded from the public reader; "
        "resolve_document_citations returns a read-only acquisition_queue plan only."
    ),
    "operations.etl_and_publish": (
        "ETL pipelines, local generation publishing, R2 uploads, and admin CLI commands mutate storage and require "
        "operator credentials; the MCP server is a read-only serving layer."
    ),
}

#: HTTP routes on ``build_app()`` that expose the MCP protocol itself.
EXPOSED_HTTP_ROUTES: Mapping[str, str] = {
    "MCP /mcp": "Streamable HTTP MCP JSON-RPC protocol endpoint serving all registered tools and prompts.",
}

#: Non-MCP HTTP routes on ``build_app()`` that are intentionally not exposed as MCP tools.
UNEXPOSED_HTTP_ROUTES: Mapping[str, str] = {
    "GET /": "Human-facing HTML setup page served alongside /mcp, not a JSON tool for agents.",
    "GET /icon.png": "Binary PNG server icon asset for web/client branding; MCP clients receive ICON_DATA_URI via ICONS.",
    "GET /mcp/usc-history": (
        "Interactive HTML historical U.S.C. browser for people; agents use resolve_usc_disposition and query_sql."
    ),
}


@dataclass(frozen=True)
class SurfaceDrift:
    """Diff between the declared capability/route manifest and live server registrations."""

    unknown_tools: tuple[str, ...]
    missing_tools: tuple[str, ...]
    unknown_routes: tuple[str, ...]
    missing_routes: tuple[str, ...]
    unknown_capabilities: tuple[str, ...]
    missing_capabilities: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return not (
            self.unknown_tools
            or self.missing_tools
            or self.unknown_routes
            or self.missing_routes
            or self.unknown_capabilities
            or self.missing_capabilities
        )


_MCP_ASGI_APP_TYPES = frozenset({"StreamableHTTPASGIApp"})


def _is_mcp_protocol_route(route: Any) -> bool:
    """Return True only when a methodless route actually mounts the MCP streamable-HTTP handler."""
    for attr in ("app", "endpoint"):
        target = getattr(route, attr, None)
        if target is None:
            continue
        if type(target).__name__ in _MCP_ASGI_APP_TYPES:
            return True
    return False


def routes_from_app(app: Any) -> tuple[str, ...]:
    """Extract canonical route keys (``METHOD /path`` or ``MCP /mcp``) from a Starlette ASGI app.

    Fails closed by raising ``ValueError`` on duplicate routes, routes missing a
    string path, or methodless routes that are not the MCP streamable-HTTP ASGI
    handler.
    """
    routes: list[str] = []
    seen: set[str] = set()

    def _record(key: str) -> None:
        if key in seen:
            raise ValueError(f"Duplicate HTTP route registered on app: {key!r}")
        seen.add(key)
        routes.append(key)

    for route in getattr(app, "routes", ()):
        path = getattr(route, "path", None)
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError(f"Unclassified Starlette route without canonical path: {route!r}")
        methods = getattr(route, "methods", None)
        if not methods:
            if not _is_mcp_protocol_route(route):
                raise ValueError(
                    f"Unclassified methodless route at {path!r}: expected StreamableHTTPASGIApp, got {route!r}"
                )
            _record(f"MCP {path}")
            continue
        upper_methods = {str(method).upper() for method in methods}
        for method in sorted(upper_methods):
            if method == "HEAD" and "GET" in upper_methods:
                continue
            _record(f"{method} {path}")
    return tuple(sorted(routes))


def diff_capability_surface(
    registered_tools: Iterable[str],
    *,
    http_routes: Iterable[str] | None = None,
    observed_capabilities: Iterable[str] | None = None,
) -> SurfaceDrift:
    """Compare live tools, HTTP routes, and optional capability IDs against the closed-world manifest."""
    served_tools = set(registered_tools)
    unknown_tools = tuple(sorted(served_tools - TOOL_NAMES))
    missing_tools = tuple(sorted(TOOL_NAMES - served_tools))

    unknown_routes: tuple[str, ...] = ()
    missing_routes: tuple[str, ...] = ()
    if http_routes is not None:
        accounted_routes = set(EXPOSED_HTTP_ROUTES) | set(UNEXPOSED_HTTP_ROUTES)
        served_routes = set(http_routes)
        unknown_routes = tuple(sorted(served_routes - accounted_routes))
        missing_routes = tuple(sorted(accounted_routes - served_routes))

    unknown_capabilities: tuple[str, ...] = ()
    missing_capabilities: tuple[str, ...] = ()
    if observed_capabilities is not None:
        accounted_capabilities = set(EXPOSED_CAPABILITIES) | set(UNEXPOSED_CAPABILITIES)
        seen_capabilities = set(observed_capabilities)
        unknown_capabilities = tuple(sorted(seen_capabilities - accounted_capabilities))
        missing_capabilities = tuple(sorted(accounted_capabilities - seen_capabilities))

    return SurfaceDrift(
        unknown_tools=unknown_tools,
        missing_tools=missing_tools,
        unknown_routes=unknown_routes,
        missing_routes=missing_routes,
        unknown_capabilities=unknown_capabilities,
        missing_capabilities=missing_capabilities,
    )


def capability_surface_manifest() -> dict[str, Any]:
    """Return a JSON-serializable snapshot of the closed-world MCP capability surface."""
    return {
        "exposed_tools": [
            {
                "name": entry.name,
                "capability_id": entry.capability_id,
                "summary": entry.summary,
                "read_only": entry.read_only,
            }
            for entry in EXPOSED_TOOLS
        ],
        "unexposed_capabilities": dict(UNEXPOSED_CAPABILITIES),
        "exposed_http_routes": dict(EXPOSED_HTTP_ROUTES),
        "unexposed_http_routes": dict(UNEXPOSED_HTTP_ROUTES),
    }
