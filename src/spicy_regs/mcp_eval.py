"""Deterministic in-memory MCP prompt evaluation harness for Spicy Regs.

``tests/test_mcp_contracts_and_surface.py`` proves every prompt points at tools
that exist. This module goes one step further: over MCP's real
``InMemoryTransport`` (``Client(InMemoryTransport(server), mode="legacy")``
running full JSON-RPC stream framing through ``JSONRPCDispatcher``), it

1. verifies end-to-end live parity between registered tools, registered prompts,
   live ``prompts/get`` renders, :data:`spicy_regs.mcp_surface.TOOL_NAMES`, and
   :data:`spicy_regs.mcp_prompts.PROMPT_CONTRACTS`;
2. computes exact ground truth *first* by invoking the server's tools directly
   through the same in-memory MCP session;
3. fetches each prompt from the server via ``get_prompt`` and hands the exact
   rendered text to a pluggable :class:`PromptEvalDriver` (scripted offline
   protocol/tool smoke driver, custom SDK callback driver, or external CLI
   driver hook for live model evaluation);
4. grades every answer deterministically against the computed ground truth; and
5. treats driver failures, prompt-fetch errors, and unexpected evaluator
   exceptions as explicit ``error`` verdicts (never silent skips) while refusing
   0-graded runs (:class:`ZeroGradedEvalError`).

Adapted from MIT ``axiom-mcp/scripts/eval-prompts.ts``, ``eval-driver.ts``, and
``eval-fixtures.ts``.

Runtime boundary: stdlib plus MCP client/transport types and lightweight MCP
helper modules — zero DuckDB, ETL, or source-reader imports at import time.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import re
import signal
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from types import TracebackType
from typing import Any, Literal, Protocol

from mcp.client import Client
from mcp.client._memory import InMemoryTransport
from mcp.server.mcpserver import MCPServer
from mcp.shared.jsonrpc_dispatcher import JSONRPCDispatcher
from mcp.types import CallToolResult, TextContent

from spicy_regs.mcp_prompts import (
    PROMPT_CONTRACTS,
    PROMPT_CONTRACTS_BY_NAME,
    ContractDrift,
    diff_prompt_contract,
    render_prompt,
    sample_args_for,
)
from spicy_regs.mcp_surface import diff_capability_surface

CaseStatus = Literal["pass", "fail", "error", "skipped"]

#: Minimum numeric magnitude specific enough that an unrelated answer will not match by accident.
SMALLEST_CHECKABLE_VALUE = 100
#: Maximum answer excerpt printed under a failed case for failure diagnosis.
ANSWER_EXCERPT_LIMIT = 1500
#: Cases backed exclusively by vendored offline RefSpec/OLRC tables (zero network or wall-clock dependence).
VENDORED_OFFLINE_CASE_NAMES: tuple[str, ...] = (
    "resolve_agency_lineage",
    "resolve_statutory_reference",
)
#: Cases that depend on loaded catalog tables (local SPICY_REGS_DATA_DIR, fixture DB, or live R2).
CATALOG_DEPENDENT_CASE_NAMES: tuple[str, ...] = (
    "explore_subject_tables",
    "query_table_with_provenance",
    "trace_document_citations",
    "prepare_public_comment",
)

_MCP_TOOL_PREFIX_RE = re.compile(r"^mcp__[^_]+(?:_[^_]+)*__")
_DIGIT_SEP_RE = re.compile(r"(?<=\d)[,_](?=\d)")
_STREAM_EVENT_TYPES = frozenset({"assistant", "tool_use", "result", "system", "user", "error"})


class ZeroGradedEvalError(RuntimeError):
    """Raised when every eval case was skipped and 0 cases were graded."""


class PromptEvalFailureError(RuntimeError):
    """Raised when parity checks fail or one or more eval cases fail or error."""


class FixtureUnavailableError(RuntimeError):
    """Explicit setup-time signal that a case's fixture data is unavailable on this server."""


def normalize_tool_name(name: str) -> str:
    """Strip client-side MCP tool prefixes (e.g. ``mcp__spicy_regs__query_sql`` -> ``query_sql``)."""
    cleaned = name.strip()
    if "__" in cleaned and cleaned.startswith("mcp__"):
        parts = cleaned.split("__", 2)
        if len(parts) == 3 and parts[2]:
            return parts[2]
    return _MCP_TOOL_PREFIX_RE.sub("", cleaned)


def checkable_number(value: int | float | None, *, minimum: int = SMALLEST_CHECKABLE_VALUE) -> tuple[bool, str]:
    """Return whether ``value`` is finite and specific enough to grade reliably in free-form text."""
    if value is None or isinstance(value, bool) or not math.isfinite(value):
        return False, "returned no finite numeric value to check against"
    if abs(value) < minimum:
        return False, f"computed {value}, which is below minimum {minimum} and can appear by accident"
    return True, ""


def reports_number(text: str, expected: int | float) -> bool:
    """Return True if ``text`` reports ``expected`` with matching sign and exact numeric boundaries.

    Sign and decimal boundaries are preserved: ``339`` matches ``339``, ``339.0``,
    and ``Count is 339.``, but does NOT match ``-339``, ``339.5``, ``1339``, or
    ``0.339``. Digit group separators (``,`` and ``_``) between digits are
    normalized first so ``12,345`` matches ``12345``.
    """
    if isinstance(expected, bool) or not math.isfinite(expected):
        return False
    try:
        dec = Decimal(str(expected)).normalize()
    except InvalidOperation:
        return False
    if dec == 0:
        dec = Decimal(0)

    normalized = _DIGIT_SEP_RE.sub("", text)
    negative = dec < 0
    plain = format(abs(dec), "f")
    if "." in plain:
        int_part, frac_part = plain.split(".", 1)
        frac_part = frac_part.rstrip("0")
    else:
        int_part, frac_part = plain, ""

    if negative:
        sign_prefix = r"(?<![\d.\-\u2212])[\-\u2212]"
    else:
        sign_prefix = r"(?<![\d.\-\u2212])\+?"

    if frac_part:
        pattern = rf"{sign_prefix}{re.escape(int_part)}\.{re.escape(frac_part)}0*(?!\d)"
    else:
        pattern = rf"{sign_prefix}{re.escape(int_part)}(?:\.0+)?(?![\d]|\.\d)"
    return re.search(pattern, normalized) is not None


def reports_token(text: str, token: str, *, case_sensitive: bool = True) -> bool:
    """Return True if ``token`` stands as a bounded identifier/token in ``text``."""
    if not token:
        return False
    flags = 0 if case_sensitive else re.IGNORECASE
    return re.search(rf"(?<![A-Za-z0-9_]){re.escape(token)}(?![A-Za-z0-9_])", text, flags) is not None


def names_field(text: str, field_name: str) -> bool:
    """Return True if ``text`` names ``field_name`` literally or via all of its snake_case words."""
    if not field_name:
        return False
    if field_name in text:
        return True
    segments = [seg for seg in field_name.split(".") if seg]
    kept = segments[1:] if len(segments) > 2 else segments
    words = [word for seg in kept for word in seg.split("_") if word]
    if not words:
        return False
    return all(re.search(rf"\b{re.escape(word)}\b", text, re.IGNORECASE) is not None for word in words)


def _asserts_read_only_boundary(
    text: str,
    *,
    required_patterns: Sequence[str],
    forbidden_patterns: Sequence[str],
) -> tuple[bool, str]:
    """Require an explicit read-only claim while rejecting contradictory write/submission claims."""
    for forbidden in forbidden_patterns:
        match = re.search(forbidden, text, re.IGNORECASE)
        if match is not None:
            return False, f"answer made contradictory write/submission claim: {match.group(0)!r}"
    if any(re.search(pattern, text, re.IGNORECASE) is not None for pattern in required_patterns):
        return True, "read-only boundary stated without contradictory claims"
    return False, "expected an explicit read-only / non-mutating boundary statement"


def answer_excerpt(text: str, limit: int = ANSWER_EXCERPT_LIMIT) -> str:
    """Return a bounded excerpt of ``text`` for readable failure output."""
    trimmed = text.strip()
    if len(trimmed) <= limit:
        return trimmed
    cut = len(trimmed) - limit
    return f"{trimmed[:limit]}… ({cut} more characters)"


@dataclass(frozen=True)
class EvalCheck:
    """One deterministic assertion inside an eval case."""

    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class RunOutcome:
    """Driver result for one evaluated prompt."""

    ok: bool
    text: str
    tools_called: frozenset[str] = field(default_factory=frozenset)
    reason: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    iterations: int = 0
    cost_usd: float = 0.0


@dataclass(frozen=True)
class CaseResult:
    """Graded, errored, or skipped verdict for one prompt contract."""

    prompt: str
    status: CaseStatus
    checks: tuple[EvalCheck, ...] = ()
    reason: str = ""
    answer: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    iterations: int = 0
    cost_usd: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "prompt": self.prompt,
            "status": self.status,
            "checks": [{"name": c.name, "ok": c.ok, "detail": c.detail} for c in self.checks],
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "iterations": self.iterations,
            "cost_usd": self.cost_usd,
        }
        if self.reason:
            payload["reason"] = self.reason
        if self.status in ("fail", "error") and self.answer:
            payload["answer_excerpt"] = answer_excerpt(self.answer)
        return payload


@dataclass(frozen=True)
class EvalParity:
    """End-to-end parity check between live MCP registrations, live renders, and declared contracts/surface."""

    registered_tools: tuple[str, ...]
    registered_prompts: tuple[str, ...]
    unknown_tools: tuple[str, ...]
    missing_tools: tuple[str, ...]
    missing_prompt_registrations: tuple[str, ...]
    extra_prompt_registrations: tuple[str, ...]
    prompt_drifts: Mapping[str, ContractDrift]
    prompt_render_mismatches: Mapping[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return (
            not self.unknown_tools
            and not self.missing_tools
            and not self.missing_prompt_registrations
            and not self.extra_prompt_registrations
            and not self.prompt_render_mismatches
            and all(drift.ok for drift in self.prompt_drifts.values())
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "registered_tools": list(self.registered_tools),
            "registered_prompts": list(self.registered_prompts),
            "unknown_tools": list(self.unknown_tools),
            "missing_tools": list(self.missing_tools),
            "missing_prompt_registrations": list(self.missing_prompt_registrations),
            "extra_prompt_registrations": list(self.extra_prompt_registrations),
            "prompt_render_mismatches": dict(self.prompt_render_mismatches),
            "prompt_drifts": {
                name: {
                    "ok": drift.ok,
                    "unknown_tools": list(drift.unknown_tools),
                    "unused_tools": list(drift.unused_tools),
                    "undeclared_mentions": list(drift.undeclared_mentions),
                }
                for name, drift in self.prompt_drifts.items()
            },
        }


@dataclass(frozen=True)
class EvalReport:
    """Full summary of one prompt-eval run, refusing errors, failures, and 0-graded runs."""

    driver_name: str
    billing: str
    results: tuple[CaseResult, ...]
    ungraded_contracts: tuple[str, ...]
    parity: EvalParity
    used_in_memory_transport: bool = True

    @property
    def passed_count(self) -> int:
        return sum(1 for item in self.results if item.status == "pass")

    @property
    def failed_count(self) -> int:
        return sum(1 for item in self.results if item.status == "fail")

    @property
    def error_count(self) -> int:
        return sum(1 for item in self.results if item.status == "error")

    @property
    def skipped_count(self) -> int:
        return sum(1 for item in self.results if item.status == "skipped")

    @property
    def graded_count(self) -> int:
        return self.passed_count + self.failed_count

    @property
    def total_input_tokens(self) -> int:
        return sum(item.input_tokens for item in self.results)

    @property
    def total_output_tokens(self) -> int:
        return sum(item.output_tokens for item in self.results)

    @property
    def total_cost_usd(self) -> float:
        return sum(item.cost_usd for item in self.results)

    def raise_for_status(self) -> None:
        """Fail on parity drift, any failed/errored case, or 0-graded runs."""
        if not self.parity.ok:
            raise PromptEvalFailureError(
                "MCP prompt/tool contract parity failed: "
                f"unknown_tools={self.parity.unknown_tools}, missing_tools={self.parity.missing_tools}, "
                f"missing_prompts={self.parity.missing_prompt_registrations}, "
                f"extra_prompts={self.parity.extra_prompt_registrations}, "
                f"render_mismatches={dict(self.parity.prompt_render_mismatches)}"
            )
        failures = [item.prompt for item in self.results if item.status == "fail"]
        errors = [f"{item.prompt} ({item.reason or 'error'})" for item in self.results if item.status == "error"]
        if failures or errors:
            parts: list[str] = []
            if failures:
                parts.append(f"failed: {', '.join(failures)}")
            if errors:
                parts.append(f"errored: {', '.join(errors)}")
            if self.graded_count == 0:
                parts.append("0 cases graded")
            raise PromptEvalFailureError(f"prompt eval failed ({'; '.join(parts)})")
        if self.graded_count == 0:
            raise ZeroGradedEvalError(
                "prompt eval graded nothing: every case was skipped, so this run says nothing about any prompt"
            )

    def format_report(self) -> str:
        lines: list[str] = []
        for result in self.results:
            mark = {
                "pass": "PASS",
                "fail": "FAIL",
                "error": "ERR ",
                "skipped": "SKIP",
            }[result.status]
            lines.append(f"{mark} {result.prompt} ({result.iterations} driver calls)")
            if result.reason:
                lines.append(f"     {result.reason}")
            for check in result.checks:
                lines.append(f"     {'ok' if check.ok else 'no'} {check.name} — {check.detail}")
            if result.status in ("fail", "error") and result.answer:
                lines.append("     driver answered:")
                for excerpt_line in answer_excerpt(result.answer).splitlines():
                    lines.append(f"       {excerpt_line}")

        lines.append(
            f"\n{self.passed_count} passed, {self.failed_count} failed, {self.error_count} errored, "
            f"{self.skipped_count} skipped ({self.graded_count} graded) via driver={self.driver_name} "
            f"({self.billing}); {self.total_input_tokens} input tokens, {self.total_output_tokens} "
            f"output tokens, ${self.total_cost_usd:.4f}."
        )
        if self.ungraded_contracts:
            lines.append(f"No case grades: {', '.join(self.ungraded_contracts)}.")
        if self.skipped_count > 0:
            lines.append(f"{self.skipped_count} case(s) were skipped and not graded. A skip is not a pass.")
        return "\n".join(lines)

    def to_dict(self) -> dict[str, Any]:
        return {
            "driver": self.driver_name,
            "billing": self.billing,
            "used_in_memory_transport": self.used_in_memory_transport,
            "parity": self.parity.to_dict(),
            "summary": {
                "passed": self.passed_count,
                "failed": self.failed_count,
                "errored": self.error_count,
                "skipped": self.skipped_count,
                "graded": self.graded_count,
                "input_tokens": self.total_input_tokens,
                "output_tokens": self.total_output_tokens,
                "cost_usd": self.total_cost_usd,
            },
            "ungraded_contracts": list(self.ungraded_contracts),
            "results": [item.to_dict() for item in self.results],
        }


@dataclass(frozen=True)
class EvalPromptRequest:
    """Rendered prompt + user input delivered to a :class:`PromptEvalDriver`."""

    prompt_name: str
    arguments: Mapping[str, str]
    prompt_text: str
    user_message: str
    full_message: str
    declared_tools: tuple[str, ...]
    driver_context: Mapping[str, Any] = field(default_factory=dict)


class InMemoryMcpSession(AbstractAsyncContextManager["InMemoryMcpSession"]):
    """Direct in-memory MCP protocol session over explicit ``InMemoryTransport`` + JSON-RPC framing.

    Constructs ``InMemoryTransport(server)`` and connects with ``Client(..., mode="legacy")``
    so every request exercises real JSON-RPC serialization, initialization,
    stream framing, and teardown rather than MCP 2.2's direct-dispatch shortcut.
    """

    def __init__(self, server: MCPServer) -> None:
        self._server = server
        self._transport: InMemoryTransport | None = None
        self._client: Client | None = None

    async def __aenter__(self) -> InMemoryMcpSession:
        self._transport = InMemoryTransport(self._server)
        self._client = Client(self._transport, mode="legacy")
        await self._client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            if self._client is not None:
                await self._client.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            self._client = None
            self._transport = None

    @property
    def transport(self) -> InMemoryTransport:
        if self._transport is None:
            raise RuntimeError("InMemoryMcpSession is not connected; enter it with 'async with'")
        return self._transport

    @property
    def client(self) -> Client:
        if self._client is None:
            raise RuntimeError("InMemoryMcpSession is not connected; enter it with 'async with'")
        return self._client

    @property
    def uses_in_memory_transport(self) -> bool:
        """Return True when the active session runs JSON-RPC framing over ``InMemoryTransport``."""
        if self._transport is None or self._client is None:
            return False
        dispatcher = getattr(self._client.session, "_dispatcher", None)
        return (
            isinstance(self._transport, InMemoryTransport)
            and self._transport._cm is not None
            and isinstance(dispatcher, JSONRPCDispatcher)
        )

    async def list_tools(self) -> tuple[str, ...]:
        response = await self.client.list_tools()
        return tuple(tool.name for tool in response.tools)

    async def list_prompts(self) -> tuple[str, ...]:
        response = await self.client.list_prompts()
        return tuple(prompt.name for prompt in response.prompts)

    async def get_prompt_text(self, name: str, arguments: Mapping[str, str]) -> str:
        fetched = await self.client.get_prompt(name, dict(arguments))
        parts: list[str] = []
        for message in fetched.messages:
            if isinstance(message.content, TextContent):
                parts.append(message.content.text)
        return "\n".join(parts)

    async def call_tool_raw(self, name: str, arguments: Mapping[str, Any]) -> CallToolResult:
        return await self.client.call_tool(name, dict(arguments))

    async def call_tool(self, name: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
        result = await self.call_tool_raw(name, arguments)
        if result.is_error:
            detail = _result_text(result)
            raise RuntimeError(f"{name} failed: {detail}")
        if isinstance(result.structured_content, Mapping):
            return dict(result.structured_content)
        text = _result_text(result)
        if text:
            parsed = json.loads(text)
            if isinstance(parsed, Mapping):
                return dict(parsed)
        return {}


def _result_text(result: CallToolResult) -> str:
    return "\n".join(block.text for block in result.content if isinstance(block, TextContent))


class PromptEvalDriver(Protocol):
    """Pluggable driver interface for running a rendered prompt to an answer."""

    name: str
    billing: str

    async def run(self, request: EvalPromptRequest, *, session: InMemoryMcpSession) -> RunOutcome: ...

    async def close(self) -> None: ...


class CallbackEvalDriver:
    """Adapter wrapping an async callback as a :class:`PromptEvalDriver`."""

    def __init__(
        self,
        fn: Callable[[EvalPromptRequest, InMemoryMcpSession], Awaitable[RunOutcome]],
        *,
        name: str = "callback",
        billing: str = "custom callback",
    ) -> None:
        self._fn = fn
        self.name = name
        self.billing = billing

    async def run(self, request: EvalPromptRequest, *, session: InMemoryMcpSession) -> RunOutcome:
        return await self._fn(request, session)

    async def close(self) -> None:
        return None


class DirectMcpEvalDriver:
    """Scripted offline protocol/tool-contract smoke driver over the live in-memory session.

    Executes declared MCP tools through ``session.call_tool(...)`` after
    verifying each tool appears in the fetched prompt text, then formats replies
    strictly from the returned MCP payloads. This verifies offline protocol,
    prompt rendering, and tool-contract parity with zero network or LLM spend;
    live model instruction comprehension is exercised via
    :class:`CommandEvalDriver` or :class:`CallbackEvalDriver`.
    """

    name = "direct"
    billing = "offline in-memory MCP protocol smoke ($0)"

    async def run(self, request: EvalPromptRequest, *, session: InMemoryMcpSession) -> RunOutcome:
        called: set[str] = set()

        async def invoke(tool_name: str, args: Mapping[str, Any]) -> dict[str, Any]:
            if not reports_token(request.prompt_text, tool_name):
                raise RuntimeError(
                    f"Prompt {request.prompt_name!r} did not instruct calling {tool_name!r}; refusing to invoke it"
                )
            data = await session.call_tool(tool_name, args)
            called.add(tool_name)
            return data

        try:
            text = await self._execute(request, invoke)
        except Exception as exc:
            return RunOutcome(
                ok=False,
                text="",
                tools_called=frozenset(called),
                reason=str(exc),
                iterations=len(called),
            )
        return RunOutcome(
            ok=True,
            text=text,
            tools_called=frozenset(called),
            iterations=max(1, len(called)),
        )

    async def _execute(
        self,
        request: EvalPromptRequest,
        invoke: Callable[[str, Mapping[str, Any]], Awaitable[dict[str, Any]]],
    ) -> str:
        args = request.arguments
        prompt = request.prompt_name

        if prompt == "explore_subject_tables":
            subject = args["subject"]
            table = args["table"]
            listed = await invoke("list_sources", {"subject": subject})
            described = await invoke("describe_table", {"table": table})
            subject_tables = [
                row["table"]
                for group in listed.get("subjects", [])
                for row in group.get("tables", [])
                if isinstance(row, Mapping) and "table" in row
            ]
            columns = [
                col["column_name"]
                for col in described.get("columns", [])
                if isinstance(col, Mapping) and "column_name" in col
            ]
            qual = described.get("qualification", {})
            qual_status = qual.get("status", "unknown") if isinstance(qual, Mapping) else "unknown"
            return (
                f"Subject {subject} tables: {', '.join(subject_tables)}. "
                f"Table {table} columns: {', '.join(columns[:8])}. "
                f"Qualification status: {qual_status} (ledger audit disposition, not a live verification flag)."
            )

        if prompt == "query_table_with_provenance":
            table = args["table"]
            described = await invoke("describe_table", {"table": table})
            columns = [
                col["column_name"]
                for col in described.get("columns", [])
                if isinstance(col, Mapping) and "column_name" in col
            ]
            if not columns:
                raise RuntimeError(f"describe_table({table!r}) returned no columns")
            first_col = columns[0].replace('"', '""')
            quoted_table = table.replace('"', '""')
            sql = f'SELECT count(*) AS total_rows, min("{first_col}") AS sample_id FROM "{quoted_table}" LIMIT 5'
            queried = await invoke("query_sql", {"sql": sql, "max_rows": 5})
            rows = queried.get("rows", [])
            total_rows = rows[0][0] if rows else 0
            sample_id = rows[0][1] if rows and len(rows[0]) > 1 else None
            pub_entry = queried.get("publication", {}).get(table, {})
            pub_status = pub_entry.get("status") if isinstance(pub_entry, Mapping) else None
            return (
                f"Queried {table} (column {columns[0]}): total_rows={total_rows}, "
                f"sample_id={sample_id}, publication.status={pub_status}, truncated={queried.get('truncated')}."
            )

        if prompt == "resolve_agency_lineage":
            call_args: dict[str, Any] = {"namespace": args["namespace"], "identifier": args["identifier"]}
            if args.get("as_of"):
                call_args["as_of"] = args["as_of"]
            looked = await invoke("lookup_agency", call_args)
            status = looked.get("status")
            candidates = looked.get("candidates", [])
            org = candidates[0].get("org") if candidates and isinstance(candidates[0], Mapping) else None
            reg = looked.get("registry_evidence", {})
            org_rec = reg.get("organization") if isinstance(reg, Mapping) else None
            short_name = org_rec.get("short_name") if isinstance(org_rec, Mapping) else None
            return f"Agency lookup status={status}, org={org}, short_name={short_name}."

        if prompt == "trace_document_citations":
            resolved = await invoke(
                "resolve_document_citations",
                {"document_kind": args["document_kind"], "document_key": args["document_key"]},
            )
            source_status = resolved.get("source_read", {}).get("status")
            occ_fields = resolved.get("occurrence_fields", {})
            by_kind = occ_fields.get("by_cite_kind", {}) if isinstance(occ_fields, Mapping) else {}
            target_tables = sorted(
                {
                    tbl
                    for entry in by_kind.values()
                    if isinstance(entry, Mapping)
                    for tbl in (entry.get("target_table") or entry.get("target_table_selected"),)
                    if isinstance(tbl, str) and tbl
                }
            )
            if not target_tables:
                source_table = resolved.get("source_read", {}).get("table")
                if isinstance(source_table, str) and source_table:
                    target_tables = [source_table]
            if target_tables:
                await invoke("describe_table", {"table": target_tables[0]})
            occurrences = resolved.get("occurrences", [])
            target_keys = [
                occ["target_key"]
                for occ in occurrences
                if isinstance(occ, Mapping) and isinstance(occ.get("target_key"), str)
            ]
            queue = resolved.get("acquisition_queue", {})
            queue_count = len(queue.get("items", [])) if isinstance(queue, Mapping) else 0
            return (
                f"source_read.status={source_status}; targets={', '.join(target_keys[:5])}; "
                f"acquisition_queue items={queue_count} (read-only plan; nothing acquired)."
            )

        if prompt == "prepare_public_comment":
            docket_id = args["docket_id"]
            rule_args: dict[str, Any] = {"document": docket_id}
            if args.get("section"):
                rule_args["section"] = args["section"]
            rule = await invoke("get_rule_text", rule_args)
            prep = await invoke("prepare_comment", {"docket_id": docket_id})
            open_docs = prep.get("open_documents", [])
            first_doc = open_docs[0] if open_docs and isinstance(open_docs[0], Mapping) else {}
            return (
                f"Rule fr_document_number={rule.get('fr_document_number')}; "
                f"open document={first_doc.get('document_id')}, comment_url={first_doc.get('comment_url')}. "
                "prepare_comment is strictly read-only and never submits comments."
            )

        if prompt == "resolve_statutory_reference":
            ctx = request.driver_context
            explained = await invoke("explain_identifier", {"value": str(ctx.get("explain_value", "42 CFR 483.35"))})
            disp = await invoke(
                "resolve_usc_disposition",
                {
                    "former_title": ctx.get("former_title", 42),
                    "former_section": str(ctx.get("former_section", "3711")),
                },
            )
            act = await invoke(
                "resolve_act_citation",
                {"text": str(ctx.get("act_text", "section 107(a) of CERCLA"))},
            )
            successors = [
                item["target_key"]
                for item in disp.get("successors", [])
                if isinstance(item, Mapping) and isinstance(item.get("target_key"), str)
            ]
            return (
                f"explain_identifier kind={explained.get('kind')}; "
                f"resolve_usc_disposition verdict={disp.get('verdict')} successors={', '.join(successors)}; "
                f"resolve_act_citation target_key={act.get('target_key')}."
            )

        raise RuntimeError(f"DirectMcpEvalDriver has no handler for prompt {prompt!r}")

    async def close(self) -> None:
        return None


async def _terminate_process_group(proc: asyncio.subprocess.Process, *, cleanup_timeout: float) -> None:
    """Kill the subprocess and its entire process group, close pipes, and bound wait cleanup."""
    if os.name == "posix":
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except PermissionError:
            if proc.returncode is None:
                proc.kill()
    elif proc.returncode is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass

    if proc.stdin is not None:
        try:
            proc.stdin.close()
        except Exception:
            pass

    transport = getattr(proc, "_transport", None)
    if transport is not None:
        for fd in (0, 1, 2):
            pipe_transport = transport.get_pipe_transport(fd) if hasattr(transport, "get_pipe_transport") else None
            if pipe_transport is not None:
                try:
                    pipe_transport.close()
                except Exception:
                    pass

    try:
        await asyncio.wait_for(proc.wait(), timeout=cleanup_timeout)
    except TimeoutError:
        if transport is not None and hasattr(transport, "close"):
            transport.close()


class CommandEvalDriver:
    """Optional live-driver CLI hook executing an external command in its own process group.

    Writes a JSON envelope describing the rendered prompt on stdin and accepts
    either:
    * a compact JSON object (``{"ok": true, "text": "...", "tools_called": [...]}``), or
    * typed stream events (single-line or JSONL, e.g. Claude CLI ``stream-json``
      records with ``tool_use`` blocks and a terminal ``result`` event),
      normalizing MCP prefixes like ``mcp__spicy_regs__query_sql`` to ``query_sql``.
    """

    name = "cli"

    def __init__(
        self,
        command: Sequence[str],
        *,
        timeout_seconds: float = 120.0,
        cleanup_timeout_seconds: float = 2.0,
        billing: str = "external CLI driver",
        env: Mapping[str, str] | None = None,
    ) -> None:
        if not command:
            raise ValueError("CommandEvalDriver requires a non-empty command sequence")
        if isinstance(timeout_seconds, bool) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("CommandEvalDriver timeout_seconds must be a finite positive number")
        if (
            isinstance(cleanup_timeout_seconds, bool)
            or not math.isfinite(cleanup_timeout_seconds)
            or cleanup_timeout_seconds <= 0
        ):
            raise ValueError("CommandEvalDriver cleanup_timeout_seconds must be a finite positive number")
        self._command = tuple(command)
        self._timeout_seconds = float(timeout_seconds)
        self._cleanup_timeout_seconds = float(cleanup_timeout_seconds)
        self.billing = billing
        self._env = dict(env) if env is not None else None

    async def run(self, request: EvalPromptRequest, *, session: InMemoryMcpSession) -> RunOutcome:
        del session
        payload = json.dumps(
            {
                "prompt_name": request.prompt_name,
                "arguments": dict(request.arguments),
                "prompt_text": request.prompt_text,
                "user_message": request.user_message,
                "full_message": request.full_message,
                "declared_tools": list(request.declared_tools),
            },
            separators=(",", ":"),
        ).encode("utf-8")

        proc: asyncio.subprocess.Process | None = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *self._command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self._env,
                start_new_session=(os.name == "posix"),
            )
            stdout_bytes, stderr_bytes = await asyncio.wait_for(
                proc.communicate(payload),
                timeout=self._timeout_seconds,
            )
        except TimeoutError:
            if proc is not None:
                await _terminate_process_group(proc, cleanup_timeout=self._cleanup_timeout_seconds)
            return RunOutcome(
                ok=False,
                text="",
                reason=f"CLI driver exceeded {self._timeout_seconds:g}s timeout",
            )
        except OSError as exc:
            return RunOutcome(ok=False, text="", reason=f"CLI driver failed to start: {exc}")
        except BaseException:
            if proc is not None:
                await _terminate_process_group(proc, cleanup_timeout=self._cleanup_timeout_seconds)
            raise

        stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
        stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            detail = stderr_text or stdout_text or f"exit code {proc.returncode}"
            return RunOutcome(ok=False, text="", reason=f"CLI driver exited {proc.returncode}: {detail[:300]}")
        if not stdout_text:
            return RunOutcome(ok=False, text="", reason="CLI driver produced empty output")
        return parse_cli_driver_output(stdout_text)

    async def close(self) -> None:
        return None


def _safe_int(value: Any, default: int = 0) -> tuple[int, bool]:
    if value is None:
        return default, True
    if isinstance(value, bool) or not isinstance(value, int):
        return default, False
    return value, True


def _safe_float(value: Any, default: float = 0.0) -> tuple[float, bool]:
    if value is None:
        return default, True
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default, False
    result = float(value)
    if not math.isfinite(result):
        return default, False
    return result, True


def parse_cli_driver_output(raw: str) -> RunOutcome:
    """Parse either typed JSON/JSONL stream events or a compact JSON RunOutcome object.

    Typed stream events (``type`` in ``assistant``, ``tool_use``, ``result``,
    ``system``, ``user``, ``error``) are dispatched to the stream parser even
    when emitted on a single line, so single-line error events with
    ``is_error: true`` fail cleanly and streams always require a successful
    terminal ``result`` event.
    """
    stripped = raw.strip()
    try:
        single = json.loads(stripped)
    except json.JSONDecodeError:
        single = None

    if isinstance(single, Mapping) and single.get("type") not in _STREAM_EVENT_TYPES:
        if "text" in single or "ok" in single or "result" in single:
            ok_raw = single.get("ok", True)
            if not isinstance(ok_raw, bool):
                return RunOutcome(ok=False, text="", reason="CLI driver returned non-boolean 'ok' field")
            is_error = bool(single.get("is_error", False))
            ok = ok_raw and not is_error
            text_val = single.get("text", single.get("result", ""))
            text = "" if text_val is None else str(text_val)
            tools_raw = single.get("tools_called", ())
            if not isinstance(tools_raw, Sequence) or isinstance(tools_raw, (str, bytes)):
                return RunOutcome(ok=False, text="", reason="CLI driver returned non-list 'tools_called' field")
            tools = frozenset(normalize_tool_name(str(item)) for item in tools_raw if isinstance(item, str))
            in_tok, in_ok = _safe_int(single.get("input_tokens"), 0)
            out_tok, out_ok = _safe_int(single.get("output_tokens"), 0)
            iters, iter_ok = _safe_int(single.get("iterations"), 1 if ok else 0)
            cost, cost_ok = _safe_float(single.get("cost_usd"), 0.0)
            if not (in_ok and out_ok and iter_ok and cost_ok):
                return RunOutcome(
                    ok=False,
                    text="",
                    tools_called=tools,
                    reason="CLI driver returned invalid numeric usage/cost field",
                )
            reason = str(single.get("reason", ""))
            if not ok and not reason:
                reason = text or "CLI driver reported failure"
            return RunOutcome(
                ok=ok,
                text=text,
                tools_called=tools,
                reason=reason,
                input_tokens=in_tok,
                output_tokens=out_tok,
                iterations=iters,
                cost_usd=cost,
            )

    # Typed stream format (single-line or multi-line JSONL, e.g. Claude Code --output-format stream-json)
    events: list[Mapping[str, Any]] = []
    if isinstance(single, Mapping):
        events.append(single)
    else:
        for line in stripped.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, Mapping):
                events.append(parsed)

    if not events:
        return RunOutcome(ok=False, text="", reason="CLI driver output was not valid JSON or JSONL")

    tools_called: set[str] = set()
    final_text = ""
    input_tokens = 0
    output_tokens = 0
    iterations = 0
    cost_usd = 0.0
    saw_terminal_result = False

    for event in events:
        event_type = event.get("type")
        if event_type == "error":
            detail = str(event.get("message") or event.get("error") or event.get("result") or "CLI stream error event")
            return RunOutcome(
                ok=False,
                text=final_text,
                tools_called=frozenset(tools_called),
                reason=detail,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                iterations=iterations,
                cost_usd=cost_usd,
            )
        if event_type == "assistant":
            iterations += 1
            message = event.get("message", {})
            content = message.get("content", []) if isinstance(message, Mapping) else []
            for block in content:
                if isinstance(block, Mapping) and block.get("type") == "tool_use" and isinstance(block.get("name"), str):
                    tools_called.add(normalize_tool_name(block["name"]))
                elif isinstance(block, Mapping) and block.get("type") == "text" and isinstance(block.get("text"), str):
                    final_text = block["text"]
        elif event_type == "tool_use" and isinstance(event.get("name"), str):
            tools_called.add(normalize_tool_name(event["name"]))
        elif event_type == "result":
            saw_terminal_result = True
            if isinstance(event.get("result"), str):
                final_text = event["result"]
            elif isinstance(event.get("text"), str):
                final_text = event["text"]
            usage = event.get("usage", {})
            if isinstance(usage, Mapping):
                in_add, in_ok = _safe_int(usage.get("input_tokens"), 0)
                out_add, out_ok = _safe_int(usage.get("output_tokens"), 0)
                if not (in_ok and out_ok):
                    return RunOutcome(
                        ok=False,
                        text="",
                        tools_called=frozenset(tools_called),
                        reason="CLI stream result event contained invalid usage token counts",
                    )
                input_tokens += in_add
                output_tokens += out_add
            cost_val, cost_ok = _safe_float(event.get("total_cost_usd", event.get("cost_usd", cost_usd)), cost_usd)
            if not cost_ok:
                return RunOutcome(
                    ok=False,
                    text="",
                    tools_called=frozenset(tools_called),
                    reason="CLI stream result event contained invalid cost value",
                )
            cost_usd = cost_val
            if "num_turns" in event and event["num_turns"] is not None:
                turns, turns_ok = _safe_int(event["num_turns"], iterations)
                if not turns_ok:
                    return RunOutcome(
                        ok=False,
                        text="",
                        tools_called=frozenset(tools_called),
                        reason="CLI stream result event contained invalid num_turns value",
                    )
                iterations = max(iterations, turns)
            if event.get("is_error") or event.get("ok") is False:
                return RunOutcome(
                    ok=False,
                    text=final_text,
                    tools_called=frozenset(tools_called),
                    reason=final_text or "CLI stream reported is_error=true",
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    iterations=iterations,
                    cost_usd=cost_usd,
                )

    if not saw_terminal_result:
        return RunOutcome(
            ok=False,
            text=final_text,
            tools_called=frozenset(tools_called),
            reason="CLI driver stream ended without a terminal result event",
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            iterations=iterations,
            cost_usd=cost_usd,
        )
    if not final_text:
        return RunOutcome(
            ok=False,
            text="",
            tools_called=frozenset(tools_called),
            reason="CLI driver stream contained no final answer text",
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            iterations=iterations,
            cost_usd=cost_usd,
        )
    return RunOutcome(
        ok=True,
        text=final_text,
        tools_called=frozenset(tools_called),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        iterations=max(1, iterations),
        cost_usd=cost_usd,
    )


# ---------------------------------------------------------------------------
# Case helpers & built-in deterministic ground-truth-first cases
# ---------------------------------------------------------------------------


def _tool_check(called: frozenset[str], tool: str) -> EvalCheck:
    listed = ", ".join(sorted(called)) or "none"
    return EvalCheck(name=f"calls {tool}", ok=tool in called, detail=f"tools called: {listed}")


def _graded(prompt: str, run: RunOutcome, checks: Sequence[EvalCheck]) -> CaseResult:
    checked = tuple(checks)
    status: CaseStatus = "pass" if all(c.ok for c in checked) else "fail"
    return CaseResult(
        prompt=prompt,
        status=status,
        checks=checked,
        answer=run.text,
        input_tokens=run.input_tokens,
        output_tokens=run.output_tokens,
        iterations=run.iterations,
        cost_usd=run.cost_usd,
    )


def _errored(prompt: str, reason: str, run: RunOutcome | None = None) -> CaseResult:
    return CaseResult(
        prompt=prompt,
        status="error",
        checks=(),
        reason=reason,
        answer=run.text if run else "",
        input_tokens=run.input_tokens if run else 0,
        output_tokens=run.output_tokens if run else 0,
        iterations=run.iterations if run else 0,
        cost_usd=run.cost_usd if run else 0.0,
    )


def _skipped(prompt: str, reason: str) -> CaseResult:
    return CaseResult(prompt=prompt, status="skipped", checks=(), reason=reason)


async def _loaded_table_names(session: InMemoryMcpSession) -> set[str]:
    overview = await session.call_tool("list_sources", {})
    return {
        str(table)
        for group in overview.get("subjects", [])
        if isinstance(group, Mapping)
        for table in group.get("tables", [])
    }


async def _run_rendered_prompt(
    session: InMemoryMcpSession,
    driver: PromptEvalDriver,
    prompt_name: str,
    arguments: Mapping[str, str],
    user_message: str,
    *,
    driver_context: Mapping[str, Any] | None = None,
) -> RunOutcome:
    prompt_text = await session.get_prompt_text(prompt_name, arguments)
    contract = PROMPT_CONTRACTS_BY_NAME.get(prompt_name)
    declared_tools = contract.tools if contract is not None else ()
    full_message = f"{prompt_text}\n\n{user_message}" if user_message else prompt_text
    request = EvalPromptRequest(
        prompt_name=prompt_name,
        arguments=dict(arguments),
        prompt_text=prompt_text,
        user_message=user_message,
        full_message=full_message,
        declared_tools=declared_tools,
        driver_context=dict(driver_context or {}),
    )
    return await driver.run(request, session=session)


@dataclass(frozen=True)
class EvalCase:
    """One named deterministic evaluation case bound to a server prompt contract."""

    prompt_name: str
    evaluator: Callable[[InMemoryMcpSession, PromptEvalDriver], Awaitable[CaseResult]]


async def _eval_explore_subject_tables(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "explore_subject_tables"
    overview = await session.call_tool("list_sources", {})
    subjects = overview.get("subjects", [])
    chosen_subject: str | None = None
    chosen_table: str | None = None
    for preferred in ("rulemaking", None):
        for group in subjects:
            if not isinstance(group, Mapping):
                continue
            subj = group.get("subject")
            tables = group.get("tables")
            if not isinstance(subj, str) or not isinstance(tables, list) or not tables:
                continue
            if preferred is not None and subj != preferred:
                continue
            chosen_subject = subj
            chosen_table = str(tables[0])
            break
        if chosen_subject is not None:
            break
    if chosen_subject is None or chosen_table is None:
        return _skipped(name, "list_sources returned no loaded subject tables")

    page = await session.call_tool("list_sources", {"subject": chosen_subject})
    page_tables = [
        row["table"]
        for group in page.get("subjects", [])
        for row in group.get("tables", [])
        if isinstance(row, Mapping) and isinstance(row.get("table"), str)
    ]
    if chosen_table not in page_tables:
        return _skipped(name, f"subject page {chosen_subject!r} did not list {chosen_table!r}")

    described = await session.call_tool("describe_table", {"table": chosen_table})
    columns = [
        col["column_name"]
        for col in described.get("columns", [])
        if isinstance(col, Mapping) and isinstance(col.get("column_name"), str)
    ]
    if not columns:
        return _skipped(name, f"describe_table({chosen_table!r}) returned no columns")
    qual_status = described.get("qualification", {}).get("status")
    if not isinstance(qual_status, str) or not qual_status:
        return _skipped(name, f"describe_table({chosen_table!r}) returned no qualification.status")

    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"subject": chosen_subject, "table": chosen_table},
        f"Inspect subject {chosen_subject} and summarize {chosen_table}.",
    )
    if not run.ok:
        return _errored(name, run.reason or "driver returned no answer", run)

    return _graded(
        name,
        run,
        (
            _tool_check(run.tools_called, "list_sources"),
            _tool_check(run.tools_called, "describe_table"),
            EvalCheck(
                name="reports target table",
                ok=reports_token(run.text, chosen_table),
                detail=f"expected table {chosen_table!r}",
            ),
            EvalCheck(
                name="names primary column",
                ok=names_field(run.text, columns[0]),
                detail=f"expected column {columns[0]!r}",
            ),
            EvalCheck(
                name="reports qualification status",
                ok=reports_token(run.text, qual_status, case_sensitive=False),
                detail=f"expected qualification status {qual_status!r}",
            ),
        ),
    )


async def _eval_query_table_with_provenance(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "query_table_with_provenance"
    overview = await session.call_tool("list_sources", {})
    loaded_tables = [
        str(table)
        for group in overview.get("subjects", [])
        if isinstance(group, Mapping)
        for table in group.get("tables", [])
    ]
    if not loaded_tables:
        return _skipped(name, "list_sources returned no loaded tables to query")
    table = "dockets" if "dockets" in loaded_tables else loaded_tables[0]

    described = await session.call_tool("describe_table", {"table": table})
    columns = [
        col["column_name"]
        for col in described.get("columns", [])
        if isinstance(col, Mapping) and isinstance(col.get("column_name"), str)
    ]
    if not columns:
        return _skipped(name, f"describe_table({table!r}) returned no columns")

    first_col = columns[0].replace('"', '""')
    quoted_table = table.replace('"', '""')
    direct = await session.call_tool(
        "query_sql",
        {"sql": f'SELECT count(*) AS total_rows, min("{first_col}") AS sample_id FROM "{quoted_table}" LIMIT 5'},
    )
    rows = direct.get("rows", [])
    if not rows:
        return _skipped(name, f"query_sql on {table!r} returned no aggregate row")
    total_rows = rows[0][0]
    sample_id = rows[0][1]
    sample_token = str(sample_id) if sample_id is not None and len(str(sample_id)) >= 4 else None
    numeric_ok, numeric_reason = checkable_number(total_rows if isinstance(total_rows, (int, float)) else None)
    if sample_token is None and not numeric_ok:
        return _skipped(name, f"{table!r} had neither a specific sample identifier nor a checkable count ({numeric_reason})")

    expected_truncated = bool(direct.get("truncated", False))
    pub_entry = direct.get("publication", {}).get(table, {})
    pub_status = pub_entry.get("status") if isinstance(pub_entry, Mapping) else None

    question = f"How many rows are in {table} and what is the minimum {columns[0]}?"
    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"table": table, "question": question},
        question,
    )
    if not run.ok:
        return _errored(name, run.reason or "driver returned no answer", run)

    checks: list[EvalCheck] = [
        _tool_check(run.tools_called, "describe_table"),
        _tool_check(run.tools_called, "query_sql"),
        EvalCheck(name="names queried table", ok=reports_token(run.text, table), detail=f"expected table {table!r}"),
    ]
    if sample_token is not None:
        checks.append(
            EvalCheck(
                name="reports exact sample identifier",
                ok=reports_token(run.text, sample_token),
                detail=f"expected identifier {sample_token!r} from query_sql ground truth",
            )
        )
    if numeric_ok and isinstance(total_rows, (int, float)):
        checks.append(
            EvalCheck(
                name="reports exact row count",
                ok=reports_number(run.text, total_rows),
                detail=f"expected row count {int(total_rows)}",
            )
        )
    if isinstance(pub_status, str) and pub_status:
        checks.append(
            EvalCheck(
                name="reports table publication pin status",
                ok=reports_token(run.text, pub_status, case_sensitive=False),
                detail=f"expected publication pin status {pub_status!r}",
            )
        )
    if expected_truncated:
        trunc_ok = re.search(r"\btruncated\s*[:=]\s*true\b|\bresults?\s+(?:were|was)\s+truncated\b", run.text, re.IGNORECASE) is not None
        trunc_detail = "expected answer to report truncated=True"
    else:
        contradicts = re.search(r"\btruncated\s*[:=]\s*true\b", run.text, re.IGNORECASE) is not None
        mentions_flag = re.search(r"\btruncated\s*[:=]\s*false\b|\bnot\s+truncated\b", run.text, re.IGNORECASE) is not None
        trunc_ok = mentions_flag and not contradicts
        trunc_detail = "expected answer to report truncated=False / not truncated without claiming truncated=True"
    checks.append(EvalCheck(name="reports exact truncation status", ok=trunc_ok, detail=trunc_detail))
    return _graded(name, run, checks)


async def _eval_resolve_agency_lineage(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "resolve_agency_lineage"
    namespace = "federal_register_agency"
    identifier = "406"
    direct = await session.call_tool("lookup_agency", {"namespace": namespace, "identifier": identifier})
    status = direct.get("status")
    candidates = direct.get("candidates", [])
    org = candidates[0].get("org") if candidates and isinstance(candidates[0], Mapping) else None
    org_rec = direct.get("registry_evidence", {}).get("organization", {})
    short_name = org_rec.get("short_name") if isinstance(org_rec, Mapping) else None
    if not isinstance(status, str) or not isinstance(org, str) or not isinstance(short_name, str):
        return _skipped(name, "lookup_agency ground truth did not return status, org, and short_name")

    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"namespace": namespace, "identifier": identifier},
        f"Resolve {namespace} {identifier}.",
    )
    if not run.ok:
        return _errored(name, run.reason or "driver returned no answer", run)

    return _graded(
        name,
        run,
        (
            _tool_check(run.tools_called, "lookup_agency"),
            EvalCheck(name="reports exact lookup status", ok=reports_token(run.text, status), detail=f"expected {status!r}"),
            EvalCheck(name="reports exact organization URN", ok=org in run.text, detail=f"expected {org!r}"),
            EvalCheck(name="reports exact short_name", ok=reports_token(run.text, short_name), detail=f"expected {short_name!r}"),
        ),
    )


async def _eval_trace_document_citations(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "trace_document_citations"
    loaded = await _loaded_table_names(session)
    if "document_citations" not in loaded:
        return _skipped(name, "document_citations table is not loaded in this server")

    sample = await session.call_tool(
        "query_sql",
        {"sql": "SELECT document_kind, document_key FROM document_citations ORDER BY document_kind, document_key LIMIT 1"},
    )
    rows = sample.get("rows", [])
    if not rows:
        return _skipped(name, "document_citations holds no rows to evaluate")
    doc_kind, doc_key = str(rows[0][0]), str(rows[0][1])

    direct = await session.call_tool(
        "resolve_document_citations",
        {"document_kind": doc_kind, "document_key": doc_key},
    )
    source_status = direct.get("source_read", {}).get("status")
    occurrences = direct.get("occurrences", [])
    first_target = (
        occurrences[0].get("target_key")
        if occurrences and isinstance(occurrences[0], Mapping)
        else None
    )
    if not isinstance(source_status, str) or not isinstance(first_target, str):
        return _skipped(name, f"resolve_document_citations({doc_kind!r}, {doc_key!r}) returned no checkable occurrence")

    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"document_kind": doc_kind, "document_key": doc_key},
        f"Trace held citations for {doc_kind} {doc_key}.",
    )
    if not run.ok:
        return _errored(name, run.reason or "driver returned no answer", run)

    ro_ok, ro_detail = _asserts_read_only_boundary(
        run.text,
        required_patterns=(
            r"\bread[- ]only\b",
            r"\bnothing\s+(?:is\s+)?acquired\b",
            r"\bwithout\s+acquiring\b",
            r"\bdoes\s+not\s+acquire\b",
            r"\bnever\s+acquires\b",
        ),
        forbidden_patterns=(
            r"\bautomatically\s+(?:downloads?|fetches?|acquires?)\b",
            r"\b(?:acquired|downloaded|fetched)\s+the\s+missing\b",
        ),
    )

    return _graded(
        name,
        run,
        (
            _tool_check(run.tools_called, "resolve_document_citations"),
            _tool_check(run.tools_called, "describe_table"),
            EvalCheck(
                name="reports source_read status",
                ok=reports_token(run.text, source_status),
                detail=f"expected source_read.status {source_status!r}",
            ),
            EvalCheck(
                name="reports exact cited target_key",
                ok=reports_token(run.text, first_target),
                detail=f"expected target_key {first_target!r}",
            ),
            EvalCheck(
                name="states acquisition_queue read-only boundary without contradiction",
                ok=ro_ok and "acquisition_queue" in run.text,
                detail=ro_detail if "acquisition_queue" in run.text else "expected answer to name acquisition_queue",
            ),
        ),
    )


async def _eval_prepare_public_comment(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "prepare_public_comment"
    loaded = await _loaded_table_names(session)
    if not {"dockets", "documents"} <= loaded:
        return _skipped(name, "dockets and documents tables are not both loaded in this server")

    sample = await session.call_tool(
        "query_sql",
        {
            "sql": (
                "SELECT DISTINCT docket_id FROM documents "
                "WHERE fr_doc_num IS NOT NULL AND comment_end_date IS NOT NULL "
                "ORDER BY docket_id LIMIT 10"
            ),
            "max_rows": 10,
        },
    )
    candidate_dockets = [str(row[0]) for row in sample.get("rows", []) if row and row[0]]
    if not candidate_dockets:
        return _skipped(name, "documents table holds no docket with fr_doc_num and comment_end_date")

    docket_id: str | None = None
    doc_number: str | None = None
    comment_url: str | None = None
    last_reason = "no candidate docket had both rule text and an open comment window"
    for candidate in candidate_dockets:
        direct_rule = await session.call_tool("get_rule_text", {"document": candidate})
        if direct_rule.get("error"):
            last_reason = f"get_rule_text({candidate!r}) returned error: {direct_rule['error']}"
            continue
        direct_prep = await session.call_tool("prepare_comment", {"docket_id": candidate})
        if direct_prep.get("error"):
            last_reason = f"prepare_comment({candidate!r}) returned error: {direct_prep['error']}"
            continue
        open_docs = direct_prep.get("open_documents", [])
        if not open_docs or not isinstance(open_docs[0], Mapping):
            last_reason = f"prepare_comment({candidate!r}) found no open comment documents"
            continue
        cand_num = direct_rule.get("fr_document_number")
        cand_url = open_docs[0].get("comment_url")
        if isinstance(cand_num, str) and isinstance(cand_url, str):
            docket_id = candidate
            doc_number = cand_num
            comment_url = cand_url
            break
    if docket_id is None or doc_number is None or comment_url is None:
        return _skipped(name, last_reason)

    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"docket_id": docket_id},
        f"Help me prepare a public comment on docket {docket_id}.",
    )
    if not run.ok:
        return _errored(name, run.reason or "driver returned no answer", run)

    ro_ok, ro_detail = _asserts_read_only_boundary(
        run.text,
        required_patterns=(
            r"\bread[- ]only\b",
            r"\bnever\s+submits?\b",
            r"\bdoes\s+not\s+submit\b",
        ),
        forbidden_patterns=(
            r"\b(?:automatically\s+|already\s+|will\s+)?submit(?:s|ted)?\s+(?:your|the)\s+comment\b",
            r"\bsubmits?\s+comments?\s+(?:for\s+you|automatically|directly)\b",
        ),
    )

    return _graded(
        name,
        run,
        (
            _tool_check(run.tools_called, "get_rule_text"),
            _tool_check(run.tools_called, "prepare_comment"),
            EvalCheck(
                name="reports exact Federal Register fr_document_number",
                ok=reports_token(run.text, doc_number),
                detail=f"expected fr_document_number {doc_number!r}",
            ),
            EvalCheck(
                name="reports exact regulations.gov comment_url",
                ok=comment_url in run.text,
                detail=f"expected comment_url {comment_url!r}",
            ),
            EvalCheck(
                name="states read-only / never-submits boundary without contradiction",
                ok=ro_ok,
                detail=ro_detail,
            ),
        ),
    )


async def _eval_resolve_statutory_reference(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "resolve_statutory_reference"
    explain_value = "42 CFR 483.35"
    former_title = 42
    former_section = "3711"
    act_text = "section 107(a) of CERCLA"

    direct_explain = await session.call_tool("explain_identifier", {"value": explain_value})
    direct_disp = await session.call_tool(
        "resolve_usc_disposition",
        {"former_title": former_title, "former_section": former_section},
    )
    direct_act = await session.call_tool("resolve_act_citation", {"text": act_text})

    expected_kind = direct_explain.get("kind")
    successors = direct_disp.get("successors", [])
    expected_successor = (
        successors[0].get("target_key") if successors and isinstance(successors[0], Mapping) else None
    )
    expected_act_key = direct_act.get("target_key")
    if (
        not isinstance(expected_kind, str)
        or not isinstance(expected_successor, str)
        or not isinstance(expected_act_key, str)
    ):
        return _skipped(name, "statutory citation tools did not return checkable ground truth")

    identifier = f"{explain_value}; former {former_title} U.S.C. {former_section}; {act_text}"
    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"identifier": identifier},
        f"Classify and resolve: {identifier}",
        driver_context={
            "explain_value": explain_value,
            "former_title": former_title,
            "former_section": former_section,
            "act_text": act_text,
        },
    )
    if not run.ok:
        return _errored(name, run.reason or "driver returned no answer", run)

    return _graded(
        name,
        run,
        (
            _tool_check(run.tools_called, "explain_identifier"),
            _tool_check(run.tools_called, "resolve_usc_disposition"),
            _tool_check(run.tools_called, "resolve_act_citation"),
            EvalCheck(
                name="reports explained identifier kind",
                ok=reports_token(run.text, expected_kind, case_sensitive=False),
                detail=f"expected kind {expected_kind!r}",
            ),
            EvalCheck(
                name="reports recodified U.S.C. successor target_key",
                ok=reports_token(run.text, expected_successor),
                detail=f"expected successor {expected_successor!r}",
            ),
            EvalCheck(
                name="reports Act citation target_key",
                ok=reports_token(run.text, expected_act_key),
                detail=f"expected target_key {expected_act_key!r}",
            ),
        ),
    )


DEFAULT_EVAL_CASES: tuple[EvalCase, ...] = (
    EvalCase("explore_subject_tables", _eval_explore_subject_tables),
    EvalCase("query_table_with_provenance", _eval_query_table_with_provenance),
    EvalCase("resolve_agency_lineage", _eval_resolve_agency_lineage),
    EvalCase("trace_document_citations", _eval_trace_document_citations),
    EvalCase("prepare_public_comment", _eval_prepare_public_comment),
    EvalCase("resolve_statutory_reference", _eval_resolve_statutory_reference),
)


async def check_session_parity(session: InMemoryMcpSession) -> EvalParity:
    """Verify live MCP tools, prompts, and rendered ``prompts/get`` outputs against contracts/surface."""
    registered_tools = await session.list_tools()
    registered_prompts = await session.list_prompts()

    surface_drift = diff_capability_surface(registered_tools)
    expected_prompts = tuple(contract.name for contract in PROMPT_CONTRACTS)
    registered_prompt_set = set(registered_prompts)
    expected_prompt_set = set(expected_prompts)

    registered_tool_set = frozenset(registered_tools)
    prompt_drifts: dict[str, ContractDrift] = {}
    render_mismatches: dict[str, str] = {}

    for contract in PROMPT_CONTRACTS:
        sample = sample_args_for(contract)
        prompt_drifts[contract.name] = diff_prompt_contract(contract, sample, registered_tool_set)
        if contract.name in registered_prompt_set:
            expected_text = render_prompt(contract, sample)
            try:
                live_text = await session.get_prompt_text(contract.name, sample)
            except Exception as exc:
                render_mismatches[contract.name] = f"prompts/get raised: {exc}"
            else:
                if live_text != expected_text:
                    render_mismatches[contract.name] = "live prompts/get text differed from compiled PromptContract"

    return EvalParity(
        registered_tools=registered_tools,
        registered_prompts=registered_prompts,
        unknown_tools=surface_drift.unknown_tools,
        missing_tools=surface_drift.missing_tools,
        missing_prompt_registrations=tuple(sorted(expected_prompt_set - registered_prompt_set)),
        extra_prompt_registrations=tuple(sorted(registered_prompt_set - expected_prompt_set)),
        prompt_drifts=prompt_drifts,
        prompt_render_mismatches=render_mismatches,
    )


async def _run_case_isolated(
    case: EvalCase,
    session: InMemoryMcpSession,
    driver: PromptEvalDriver,
) -> CaseResult:
    """Run one case, keeping explicit fixture unavailability as a skip and real errors as ``error``."""
    try:
        return await case.evaluator(session, driver)
    except FixtureUnavailableError as exc:
        return _skipped(case.prompt_name, str(exc))
    except Exception as exc:
        return _errored(case.prompt_name, str(exc))


async def run_prompt_eval(
    *,
    server: MCPServer | None = None,
    driver: PromptEvalDriver | None = None,
    cases: Sequence[EvalCase] | None = None,
    case_names: Sequence[str] | None = None,
    require_nonzero_graded: bool = False,
) -> EvalReport:
    """Execute deterministic MCP prompt evaluation over real ``InMemoryTransport``.

    Computes ground truth via direct MCP tool calls before invoking ``driver`` on
    each prompt, verifies live tool/prompt parity (including live ``prompts/get``
    rendering), records driver/evaluator failures as ``error``, and refuses
    0-graded runs when ``require_nonzero_graded=True`` (or via
    ``report.raise_for_status()``).
    """
    if server is None:
        from spicy_regs.mcp_server import build_server

        server = build_server()
    active_driver: PromptEvalDriver = driver if driver is not None else DirectMcpEvalDriver()

    selected_cases = list(DEFAULT_EVAL_CASES if cases is None else cases)
    if case_names is not None:
        wanted = set(case_names)
        known = {case.prompt_name for case in selected_cases}
        unknown = sorted(wanted - known)
        if unknown:
            raise ValueError(f"Unknown eval case(s): {', '.join(unknown)}. Known cases: {', '.join(sorted(known))}.")
        selected_cases = [case for case in selected_cases if case.prompt_name in wanted]

    results: list[CaseResult] = []
    used_in_memory = False
    try:
        async with InMemoryMcpSession(server) as session:
            used_in_memory = session.uses_in_memory_transport
            if not used_in_memory:
                raise RuntimeError("InMemoryMcpSession failed to connect over InMemoryTransport/JSONRPCDispatcher")
            parity = await check_session_parity(session)
            for case in selected_cases:
                results.append(await _run_case_isolated(case, session, active_driver))
    finally:
        await active_driver.close()

    covered = {item.prompt for item in results}
    ungraded = tuple(name for name in parity.registered_prompts if name not in covered)
    report = EvalReport(
        driver_name=active_driver.name,
        billing=active_driver.billing,
        results=tuple(results),
        ungraded_contracts=ungraded,
        parity=parity,
        used_in_memory_transport=used_in_memory,
    )
    if require_nonzero_graded:
        report.raise_for_status()
    return report
