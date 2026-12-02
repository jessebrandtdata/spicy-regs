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
import time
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
#: Default byte caps on external CLI driver stdout/stderr to prevent memory exhaustion.
DEFAULT_MAX_DRIVER_STDOUT_BYTES = 2 * 1024 * 1024
DEFAULT_MAX_DRIVER_STDERR_BYTES = 256 * 1024
_READ_CHUNK_BYTES = 65_536
#: Publication pin identity fields checked whenever returned by ``query_sql``.
_PUBLICATION_PIN_FIELDS: tuple[str, ...] = (
    "artifact_digest",
    "snapshot_id",
    "generation_id",
    "release_id",
    "sha256",
    "rule_version",
)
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
_NUMERIC_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9_.\-\u2010-\u2015\u2212])"
    r"([+\-\u2212]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+\-\u2212]?\d+)?)"
    r"(?![A-Za-z0-9_]|\.\d|\s*[\-\u2010-\u2015\u2212]\s*\d)"
)
_FIELD_STOP_RE = re.compile(
    r"[\n;}]"
    r"|\.\s"
    r"|,\s*(?:[`'\"*]{0,2}[A-Za-z_][A-Za-z0-9_.]*[`'\"*]{0,2})\s*[:=]"
    r"|\s+[`'\"*]{0,2}[A-Za-z_][A-Za-z0-9_.]*[`'\"*]{0,2}\s*="
    r"|\b(?:and|while|whereas)\s+(?:the\s+)?[`'\"*]{0,2}[A-Za-z_][A-Za-z0-9_.]*[`'\"*]{0,2}\s*(?:[:=]|\b(?:is|was|are|were)\b)",
    re.IGNORECASE,
)
_CLAUSE_SPLIT_RE = re.compile(r"[.!?\n;]+|\b(?:and|but|however|yet)\b", re.IGNORECASE)
_NEGATION_PREFIX_RE = re.compile(
    r"\b(?:not|never|no|cannot|can't|won't|will\s+not|does\s+not|doesn't|"
    r"did\s+not|didn't|do\s+not|don't|unable\s+to|without)\b",
    re.IGNORECASE,
)
_USER_SUBMIT_DIRECTIVE_RE = re.compile(
    r"\b(?:you|the\s+user|the\s+person)\b[^.!?\n;]*\bsubmit\b"
    r"|\bsubmit\b[^.!?\n;]*(?:\byourself\b|\bin\s+(?:your|their)\s+own\s+words\b|\bon\s+regulations\.gov\b)",
    re.IGNORECASE,
)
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


def _parse_decimal_token(raw: str) -> Decimal | None:
    token = raw.replace("\u2212", "-")
    exp_pos = token.lower().find("e")
    if exp_pos != -1:
        try:
            if abs(int(token[exp_pos + 1 :])) > 30:
                return None
        except ValueError:
            return None
    try:
        return Decimal(token)
    except InvalidOperation:
        return None


def _extract_leading_number(segment: str) -> Decimal | None:
    """Parse ONLY the primary leading numeric scalar at the start of a field value span (rejecting ranges)."""
    trimmed = segment.lstrip(" \t\"'`*")
    normalized = _DIGIT_SEP_RE.sub("", trimmed)
    match = re.match(
        r"^([+\-\u2212]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+\-\u2212]?\d+)?)"
        r"(?![A-Za-z0-9_]|\.\d|\s*[\-\u2010-\u2015\u2212]\s*\d|\s+to\s+[+\-\u2212]?\d)",
        normalized,
        re.IGNORECASE,
    )
    if match is None:
        return None
    return _parse_decimal_token(match.group(1))


def _extract_leading_scalar(segment: str) -> str | None:
    """Parse ONLY the primary leading scalar token immediately following a field label."""
    trimmed = segment.lstrip(" \t\"'`*")
    match = re.match(r"^([^\s,;)}\]\"'`*]+)", trimmed)
    if match is None:
        return None
    token = match.group(1).rstrip(".")
    return token or None


def _extract_leading_list_tokens(segment: str) -> list[str]:
    """Parse comma-separated leading scalar tokens for multi-value fields like ``targets``/``successors``."""
    trimmed = segment.lstrip(" \t[")
    prefix = re.split(r"[\])(]", trimmed, maxsplit=1)[0]
    tokens: list[str] = []
    for part in prefix.split(","):
        cleaned = part.strip().strip("\"'`*").rstrip(".")
        if not cleaned or any(ch.isspace() for ch in cleaned):
            break
        tokens.append(cleaned)
    return tokens


def reports_number(text: str, expected: int | float) -> bool:
    """Return True if ``text`` reports ``expected`` with matching sign and exact numeric boundaries.

    Parses complete standalone numeric tokens (including optional scientific
    notation) so ``339`` matches ``339``, ``339.0``, and ``Count is 339.``, but
    does NOT match ``-339``, ``−339``, ``339.5``, ``339e2``, ``339E-1``,
    ``1339``, or ``0.339``. Digit group separators (``,`` and ``_``) between
    digits are normalized first so ``12,345`` matches ``12345``.
    """
    if isinstance(expected, bool) or not math.isfinite(expected):
        return False
    try:
        target = Decimal(str(expected))
    except InvalidOperation:
        return False

    normalized = _DIGIT_SEP_RE.sub("", text)
    for match in _NUMERIC_TOKEN_RE.finditer(normalized):
        parsed = _parse_decimal_token(match.group(1))
        if parsed is not None and parsed == target:
            return True
    return False


def reports_token(text: str, token: str, *, case_sensitive: bool = True) -> bool:
    """Return True if ``token`` stands as a bounded identifier/token in ``text`` (including hyphen boundaries)."""
    if not token:
        return False
    flags = 0 if case_sensitive else re.IGNORECASE
    return re.search(rf"(?<![A-Za-z0-9_-]){re.escape(token)}(?![A-Za-z0-9_-])", text, flags) is not None


def _field_value_segments(
    text: str,
    field_aliases: Sequence[str],
    *,
    max_window: int = 200,
) -> list[str]:
    """Extract non-overlapping bounded value spans explicitly associated with any of ``field_aliases``."""
    raw_matches: list[tuple[int, int]] = []
    for alias in field_aliases:
        if not alias:
            continue
        label_re = re.compile(
            rf"(?<![A-Za-z0-9_.:/=])(?:[`'\"*]{{0,2}}){re.escape(alias)}(?:[`'\"*]{{0,2}})(?![A-Za-z0-9_])"
            r"(?:\s*[:=]\s*|\s+(?:is|was|are|were|equals)\s+)",
            re.IGNORECASE,
        )
        for match in label_re.finditer(text):
            raw_matches.append((match.start(), match.end()))

    raw_matches.sort(key=lambda item: (item[0], -(item[1] - item[0])))
    segments: list[str] = []
    claimed_until = 0
    for start, end in raw_matches:
        if start < claimed_until:
            continue
        tail = text[end : end + max_window]
        stop = _FIELD_STOP_RE.search(tail)
        value_end = end + (stop.start() if stop is not None else len(tail))
        cleaned = text[end:value_end].strip()
        if cleaned:
            segments.append(cleaned)
        claimed_until = value_end
    return segments


def reports_field_token(
    text: str,
    field_aliases: Sequence[str],
    expected: str,
    *,
    case_sensitive: bool = True,
    allow_list: bool = False,
) -> bool:
    """Return True when ``expected`` is the primary scalar value of one of ``field_aliases`` without conflicts."""
    if not expected:
        return False
    segments = _field_value_segments(text, field_aliases)
    if not segments:
        return False
    want = expected if case_sensitive else expected.lower()
    if allow_list:
        return any(
            want in {(tok if case_sensitive else tok.lower()) for tok in _extract_leading_list_tokens(seg)}
            for seg in segments
        )
    parsed_values: list[str] = []
    for seg in segments:
        scalar = _extract_leading_scalar(seg)
        if scalar is not None:
            parsed_values.append(scalar if case_sensitive else scalar.lower())
    if not parsed_values:
        return False
    return want in parsed_values and all(val == want for val in parsed_values)


def reports_field_number(
    text: str,
    field_aliases: Sequence[str],
    expected: int | float,
) -> bool:
    """Return True when ``expected`` is the primary leading numeric value of ``field_aliases`` without conflicts."""
    if isinstance(expected, bool) or not math.isfinite(expected):
        return False
    try:
        target = Decimal(str(expected))
    except InvalidOperation:
        return False
    parsed_values: list[Decimal] = []
    for seg in _field_value_segments(text, field_aliases):
        num = _extract_leading_number(seg)
        if num is not None:
            parsed_values.append(num)
    if not parsed_values:
        return False
    return target in parsed_values and all(val == target for val in parsed_values)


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
    allow_user_submit_directive: bool = False,
) -> tuple[bool, str]:
    """Require an explicit read-only claim while rejecting un-negated contradictory write/submission claims."""
    for clause in _CLAUSE_SPLIT_RE.split(text):
        stripped = clause.strip()
        if not stripped:
            continue
        if allow_user_submit_directive and _USER_SUBMIT_DIRECTIVE_RE.search(stripped):
            continue
        for forbidden in forbidden_patterns:
            for match in re.finditer(forbidden, stripped, re.IGNORECASE):
                prefix = stripped[: match.start()]
                if _NEGATION_PREFIX_RE.search(prefix) is None:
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
    prompt_argument_mismatches: Mapping[str, str] = field(default_factory=dict)
    prompt_render_mismatches: Mapping[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return (
            not self.unknown_tools
            and not self.missing_tools
            and not self.missing_prompt_registrations
            and not self.extra_prompt_registrations
            and not self.prompt_argument_mismatches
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
            "prompt_argument_mismatches": dict(self.prompt_argument_mismatches),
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
                f"arg_mismatches={dict(self.parity.prompt_argument_mismatches)}, "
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

    async def list_prompt_specs(self) -> dict[str, tuple[tuple[str, bool], ...]]:
        response = await self.client.list_prompts()
        specs: dict[str, tuple[tuple[str, bool], ...]] = {}
        for prompt in response.prompts:
            args = tuple((arg.name, bool(arg.required)) for arg in (prompt.arguments or ()))
            specs[prompt.name] = args
        return specs

    async def get_prompt_messages(self, name: str, arguments: Mapping[str, str]) -> list[tuple[str, str | None]]:
        fetched = await self.client.get_prompt(name, dict(arguments))
        return [
            (str(message.role), message.content.text if isinstance(message.content, TextContent) else None)
            for message in fetched.messages
        ]

    async def get_prompt_text(self, name: str, arguments: Mapping[str, str]) -> str:
        messages = await self.get_prompt_messages(name, arguments)
        return "\n".join(text for _, text in messages if text is not None)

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
            if data.get("error"):
                raise RuntimeError(f"{tool_name} returned operational error: {data['error']}")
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
            ctx = request.driver_context
            if isinstance(ctx.get("sql"), str) and ctx["sql"]:
                query_args: dict[str, Any] = {"sql": ctx["sql"]}
                if isinstance(ctx.get("max_rows"), int):
                    query_args["max_rows"] = ctx["max_rows"]
                if isinstance(ctx.get("max_cell_chars"), int):
                    query_args["max_cell_chars"] = ctx["max_cell_chars"]
                queried = await invoke("query_sql", query_args)
                rows = queried.get("rows", [])
                sample_id = rows[0][0] if rows and rows[0] else None
                pub_entry = queried.get("publication", {}).get(table, {})
                pub_status = pub_entry.get("status") if isinstance(pub_entry, Mapping) else None
                pin_parts = [f"publication.status={pub_status}"]
                if isinstance(pub_entry, Mapping):
                    for pin_key, pin_val in _extract_publication_pins(pub_entry):
                        pin_parts.append(f"publication.{pin_key}={pin_val}")
                raw_trunc_cells = queried.get("truncated_cells", [])
                trunc_cells_count = len(raw_trunc_cells) if isinstance(raw_trunc_cells, list) else 0
                return (
                    f"Queried {table} (column {columns[0]}): sample_id={sample_id}, "
                    f"{', '.join(pin_parts)}, "
                    f"truncated={bool(queried.get('truncated', False))}, truncated_cells={trunc_cells_count}."
                )
            first_col = columns[0].replace('"', '""')
            quoted_table = table.replace('"', '""')
            sql = f'SELECT count(*) AS total_rows, min("{first_col}") AS sample_id FROM "{quoted_table}" LIMIT 5'
            queried = await invoke("query_sql", {"sql": sql, "max_rows": 5})
            rows = queried.get("rows", [])
            total_rows = rows[0][0] if rows else 0
            sample_id = rows[0][1] if rows and len(rows[0]) > 1 else None
            pub_entry = queried.get("publication", {}).get(table, {})
            pub_status = pub_entry.get("status") if isinstance(pub_entry, Mapping) else None
            pin_parts = [f"publication.status={pub_status}"]
            if isinstance(pub_entry, Mapping):
                for pin_key, pin_val in _extract_publication_pins(pub_entry):
                    pin_parts.append(f"publication.{pin_key}={pin_val}")
            raw_trunc_cells = queried.get("truncated_cells", [])
            trunc_cells_count = len(raw_trunc_cells) if isinstance(raw_trunc_cells, list) else 0
            return (
                f"Queried {table} (column {columns[0]}): total_rows={total_rows}, "
                f"sample_id={sample_id}, {', '.join(pin_parts)}, "
                f"truncated={bool(queried.get('truncated', False))}, truncated_cells={trunc_cells_count}."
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
            requested_section = args.get("section", "").strip()
            if requested_section:
                rule_args["section"] = requested_section
            rule = await invoke("get_rule_text", rule_args)
            if not isinstance(rule.get("fr_document_number"), str):
                raise RuntimeError("get_rule_text returned an incomplete rule payload without fr_document_number")
            if requested_section:
                returned_section = rule.get("section")
                returned_text = rule.get("text")
                if (
                    not isinstance(returned_section, str)
                    or returned_section.strip().lower() != requested_section.lower()
                    or not isinstance(returned_text, str)
                    or not returned_text.strip()
                ):
                    raise RuntimeError(
                        f"get_rule_text section request for {requested_section!r} returned mismatched or empty section/text"
                    )
            elif rule.get("mode") != "outline":
                raise RuntimeError("get_rule_text outline request returned incomplete payload without mode='outline'")
            prep = await invoke("prepare_comment", {"docket_id": docket_id})
            open_docs = prep.get("open_documents", [])
            first_doc = open_docs[0] if open_docs and isinstance(open_docs[0], Mapping) else None
            if first_doc is None or not isinstance(first_doc.get("comment_url"), str):
                raise RuntimeError(f"prepare_comment({docket_id!r}) returned no open comment document")
            section_note = f" section={rule['section']};" if requested_section else ""
            return (
                f"Rule fr_document_number={rule.get('fr_document_number')};{section_note} "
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


_BACKGROUND_CLEANUP_TASKS: set[asyncio.Task[Any]] = set()


def _abort_stdin_transport(writer: asyncio.StreamWriter | None) -> None:
    """Abort pending stdin writes immediately without waiting for a blocked child pipe to drain."""
    if writer is None:
        return
    transport = getattr(writer, "transport", None)
    if transport is not None and hasattr(transport, "abort"):
        try:
            transport.abort()
            return
        except Exception:
            pass
    try:
        writer.close()
    except Exception:
        pass


def _kill_process_group_now(proc: asyncio.subprocess.Process) -> None:
    """Synchronously SIGKILL the subprocess group and abort/close pipe transports."""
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

    _abort_stdin_transport(proc.stdin)

    transport = getattr(proc, "_transport", None)
    if transport is not None:
        for fd in (0, 1, 2):
            pipe_transport = transport.get_pipe_transport(fd) if hasattr(transport, "get_pipe_transport") else None
            if pipe_transport is not None:
                try:
                    if fd == 0 and hasattr(pipe_transport, "abort"):
                        pipe_transport.abort()
                    else:
                        pipe_transport.close()
                except Exception:
                    pass


async def _terminate_process_group(proc: asyncio.subprocess.Process, *, cleanup_timeout: float) -> None:
    """Kill the subprocess and its entire process group, abort/close pipes, and bound wait cleanup."""
    _kill_process_group_now(proc)
    transport = getattr(proc, "_transport", None)
    try:
        await asyncio.wait_for(proc.wait(), timeout=cleanup_timeout)
    except TimeoutError:
        if transport is not None and hasattr(transport, "close"):
            transport.close()


class _StreamLimitExceededError(RuntimeError):
    """Raised when a subprocess stdout or stderr stream exceeds its configured byte budget."""

    def __init__(self, stream_name: str, limit: int) -> None:
        super().__init__(f"CLI driver {stream_name} exceeded {limit} byte budget")
        self.stream_name = stream_name
        self.limit = limit


async def _write_stdin(writer: asyncio.StreamWriter | None, payload: bytes) -> None:
    if writer is None:
        return
    try:
        if payload:
            writer.write(payload)
            await writer.drain()
    except (BrokenPipeError, ConnectionResetError):
        _abort_stdin_transport(writer)
        return
    except BaseException:
        _abort_stdin_transport(writer)
        raise
    try:
        writer.close()
        await writer.wait_closed()
    except (BrokenPipeError, ConnectionResetError):
        _abort_stdin_transport(writer)
    except BaseException:
        _abort_stdin_transport(writer)
        raise


async def _read_stream_bounded(
    reader: asyncio.StreamReader | None,
    *,
    stream_name: str,
    max_bytes: int,
) -> bytes:
    if reader is None:
        return b""
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk_limit = min(_READ_CHUNK_BYTES, max_bytes - total + 1)
        chunk = await reader.read(chunk_limit)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise _StreamLimitExceededError(stream_name, max_bytes)
        chunks.append(chunk)
    return b"".join(chunks)


async def _communicate_bounded(
    proc: asyncio.subprocess.Process,
    payload: bytes,
    *,
    max_stdout_bytes: int,
    max_stderr_bytes: int,
    cleanup_timeout: float,
) -> tuple[bytes, bytes]:
    """Write stdin and read stdout/stderr concurrently under explicit byte caps.

    On any timeout, cancellation, stream-budget overflow, or I/O error, kills
    the process group and aborts stdin *before* joining cancelled I/O tasks so a
    child holding stdin open without reading can never stall cleanup.
    """
    stdin_task = asyncio.create_task(_write_stdin(proc.stdin, payload))
    stdout_task = asyncio.create_task(
        _read_stream_bounded(proc.stdout, stream_name="stdout", max_bytes=max_stdout_bytes)
    )
    stderr_task = asyncio.create_task(
        _read_stream_bounded(proc.stderr, stream_name="stderr", max_bytes=max_stderr_bytes)
    )
    tasks = (stdin_task, stdout_task, stderr_task)
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
        for finished in done:
            exc = finished.exception()
            if exc is not None:
                raise exc
        if pending:
            await asyncio.gather(*pending)
        await proc.wait()
        return stdout_task.result(), stderr_task.result()
    except BaseException:
        # Abort stdin and SIGKILL the entire process group BEFORE joining cancelled I/O tasks.
        _kill_process_group_now(proc)
        for task in tasks:
            if not task.done():
                task.cancel()
        try:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=cleanup_timeout)
        except BaseException:
            pass
        raise


def _attach_orphan_launch_cleanup(
    launch_task: asyncio.Task[asyncio.subprocess.Process],
    *,
    cleanup_timeout: float,
    cleanup_tasks: set[asyncio.Task[Any]] | None = None,
) -> None:
    """Attach a done callback so a late-resolving launch always kills and reaps its process group."""
    if getattr(launch_task, "_spicy_orphan_cleanup_attached", False):
        return
    setattr(launch_task, "_spicy_orphan_cleanup_attached", True)
    task_bucket = cleanup_tasks if cleanup_tasks is not None else _BACKGROUND_CLEANUP_TASKS

    def _on_done(done_task: asyncio.Task[asyncio.subprocess.Process]) -> None:
        if done_task.cancelled():
            return
        try:
            exc = done_task.exception()
        except BaseException:
            return
        if exc is not None:
            return
        proc = done_task.result()
        _kill_process_group_now(proc)
        try:
            loop = done_task.get_loop()
            if not loop.is_closed():
                reap_task = loop.create_task(_terminate_process_group(proc, cleanup_timeout=cleanup_timeout))
                task_bucket.add(reap_task)
                reap_task.add_done_callback(task_bucket.discard)
                _BACKGROUND_CLEANUP_TASKS.add(reap_task)
                reap_task.add_done_callback(_BACKGROUND_CLEANUP_TASKS.discard)
        except Exception:
            pass

    if launch_task.done():
        _on_done(launch_task)
    else:
        launch_task.add_done_callback(_on_done)


async def _await_launched_process_for_cleanup(
    launch_task: asyncio.Task[asyncio.subprocess.Process],
    *,
    cleanup_timeout: float,
    cleanup_tasks: set[asyncio.Task[Any]] | None = None,
) -> asyncio.subprocess.Process | None:
    """Recover the launched Process handle after cancellation/timeout, retaining orphan cleanup on expiry."""
    if not launch_task.done():
        try:
            return await asyncio.wait_for(asyncio.shield(launch_task), timeout=cleanup_timeout)
        except TimeoutError:
            _attach_orphan_launch_cleanup(
                launch_task,
                cleanup_timeout=cleanup_timeout,
                cleanup_tasks=cleanup_tasks,
            )
            return None
        except BaseException:
            _attach_orphan_launch_cleanup(
                launch_task,
                cleanup_timeout=cleanup_timeout,
                cleanup_tasks=cleanup_tasks,
            )
            raise
    if launch_task.cancelled():
        return None
    if launch_task.exception() is not None:
        return None
    return launch_task.result()


class CommandEvalDriver:
    """Optional live-driver CLI hook executing an external command in its own process group.

    Writes a JSON envelope describing the rendered prompt on stdin, reads
    stdout/stderr concurrently under explicit byte budgets, retains process-group
    ownership across launch/run cancellation (including recovery expiry,
    repeated cancellation, and driver shutdown), and accepts either:
    * a compact JSON object (``{"ok": true, "text": "...", "tools_called": [...]}``), or
    * typed stream events (single-line or JSONL, e.g. Claude CLI ``stream-json``
      records with ``tool_use`` blocks and exactly one terminal ``result`` event),
      normalizing MCP prefixes like ``mcp__spicy_regs__query_sql`` to ``query_sql``.
    """

    name = "cli"

    def __init__(
        self,
        command: Sequence[str],
        *,
        timeout_seconds: float = 120.0,
        cleanup_timeout_seconds: float = 2.0,
        max_stdout_bytes: int = DEFAULT_MAX_DRIVER_STDOUT_BYTES,
        max_stderr_bytes: int = DEFAULT_MAX_DRIVER_STDERR_BYTES,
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
        if isinstance(max_stdout_bytes, bool) or not isinstance(max_stdout_bytes, int) or max_stdout_bytes <= 0:
            raise ValueError("CommandEvalDriver max_stdout_bytes must be a positive integer")
        if isinstance(max_stderr_bytes, bool) or not isinstance(max_stderr_bytes, int) or max_stderr_bytes <= 0:
            raise ValueError("CommandEvalDriver max_stderr_bytes must be a positive integer")
        self._command = tuple(command)
        self._timeout_seconds = float(timeout_seconds)
        self._cleanup_timeout_seconds = float(cleanup_timeout_seconds)
        self._max_stdout_bytes = max_stdout_bytes
        self._max_stderr_bytes = max_stderr_bytes
        self.billing = billing
        self._env = dict(env) if env is not None else None
        self._pending_launches: set[asyncio.Task[asyncio.subprocess.Process]] = set()
        self._cleanup_tasks: set[asyncio.Task[Any]] = set()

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

        deadline = time.monotonic() + self._timeout_seconds
        launch_task: asyncio.Task[asyncio.subprocess.Process] = asyncio.create_task(
            asyncio.create_subprocess_exec(
                *self._command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self._env,
                start_new_session=(os.name == "posix"),
            )
        )
        self._pending_launches.add(launch_task)
        launch_task.add_done_callback(self._pending_launches.discard)
        proc: asyncio.subprocess.Process | None = None
        try:
            proc = await asyncio.wait_for(asyncio.shield(launch_task), timeout=self._timeout_seconds)
            remaining = max(0.001, deadline - time.monotonic())
            stdout_bytes, stderr_bytes = await asyncio.wait_for(
                _communicate_bounded(
                    proc,
                    payload,
                    max_stdout_bytes=self._max_stdout_bytes,
                    max_stderr_bytes=self._max_stderr_bytes,
                    cleanup_timeout=self._cleanup_timeout_seconds,
                ),
                timeout=remaining,
            )
        except _StreamLimitExceededError as exc:
            if proc is not None:
                await _terminate_process_group(proc, cleanup_timeout=self._cleanup_timeout_seconds)
            return RunOutcome(ok=False, text="", reason=str(exc))
        except TimeoutError:
            if proc is None:
                proc = await _await_launched_process_for_cleanup(
                    launch_task,
                    cleanup_timeout=self._cleanup_timeout_seconds,
                    cleanup_tasks=self._cleanup_tasks,
                )
            if proc is not None:
                await _terminate_process_group(proc, cleanup_timeout=self._cleanup_timeout_seconds)
            return RunOutcome(
                ok=False,
                text="",
                reason=f"CLI driver exceeded {self._timeout_seconds:g}s timeout",
            )
        except OSError as exc:
            if proc is not None:
                await _terminate_process_group(proc, cleanup_timeout=self._cleanup_timeout_seconds)
                return RunOutcome(ok=False, text="", reason=f"CLI driver I/O error: {exc}")
            if not launch_task.done():
                _attach_orphan_launch_cleanup(
                    launch_task,
                    cleanup_timeout=self._cleanup_timeout_seconds,
                    cleanup_tasks=self._cleanup_tasks,
                )
            return RunOutcome(ok=False, text="", reason=f"CLI driver failed to start: {exc}")
        except BaseException:
            if proc is None:
                proc = await _await_launched_process_for_cleanup(
                    launch_task,
                    cleanup_timeout=self._cleanup_timeout_seconds,
                    cleanup_tasks=self._cleanup_tasks,
                )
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
        """Drain pending orphan launches and background process-group cleanups before loop shutdown."""
        drain_budget = max(self._cleanup_timeout_seconds, 1.5)
        pending = [task for task in list(self._pending_launches) if not task.done()]
        if pending:
            for launch_task in pending:
                _attach_orphan_launch_cleanup(
                    launch_task,
                    cleanup_timeout=self._cleanup_timeout_seconds,
                    cleanup_tasks=self._cleanup_tasks,
                )
            _, still_pending = await asyncio.wait(pending, timeout=drain_budget)
            if still_pending:
                for task in still_pending:
                    task.cancel()
                await asyncio.gather(*still_pending, return_exceptions=True)

        # Allow any done_callback scheduled on just-finished launches to enqueue reap tasks.
        await asyncio.sleep(0)
        cleanup = [task for task in list(self._cleanup_tasks) if not task.done()]
        if cleanup:
            _, still_cleaning = await asyncio.wait(cleanup, timeout=drain_budget)
            if still_cleaning:
                for task in still_cleaning:
                    task.cancel()
                await asyncio.gather(*still_cleaning, return_exceptions=True)


def _safe_int(value: Any, default: int = 0, *, allow_none: bool = False) -> tuple[int, bool]:
    if value is None:
        return (default, True) if allow_none else (default, False)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return default, False
    return value, True


def _safe_float(value: Any, default: float = 0.0, *, allow_none: bool = False) -> tuple[float, bool]:
    if value is None:
        return (default, True) if allow_none else (default, False)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default, False
    try:
        result = float(value)
    except OverflowError:
        return default, False
    if not math.isfinite(result) or result < 0.0:
        return default, False
    return result, True


def _is_stream_event_type(value: Any) -> bool:
    return isinstance(value, str) and value in _STREAM_EVENT_TYPES


def parse_cli_driver_output(raw: str) -> RunOutcome:
    """Parse either typed JSON/JSONL stream events or a compact JSON RunOutcome object.

    Typed stream events (``type`` in ``assistant``, ``tool_use``, ``result``,
    ``system``, ``user``, ``error``) are dispatched to the stream parser even
    when emitted on a single line. Every non-empty JSONL line must be a valid
    JSON object, assistant ``content`` must be a list of objects when present,
    usage/cost fields must be finite and nonnegative, and streams must end with
    exactly one well-formed terminal ``result`` event carrying a string answer
    (no stale fallback, no trailing events after completion).
    """
    stripped = raw.strip()
    if not stripped:
        return RunOutcome(ok=False, text="", reason="CLI driver produced empty output")
    try:
        single = json.loads(stripped)
        single_parsed = True
    except (json.JSONDecodeError, ValueError):
        single = None
        single_parsed = False

    if single_parsed and not isinstance(single, Mapping):
        return RunOutcome(ok=False, text="", reason="CLI driver output was not a JSON object or JSONL stream")

    if isinstance(single, Mapping) and "type" in single and not isinstance(single["type"], str):
        return RunOutcome(ok=False, text="", reason="CLI driver returned non-string 'type' field")

    if isinstance(single, Mapping) and "type" not in single:
        if "text" in single or "ok" in single or "result" in single:
            ok_raw = single["ok"] if "ok" in single else True
            if not isinstance(ok_raw, bool):
                return RunOutcome(ok=False, text="", reason="CLI driver returned non-boolean 'ok' field")
            if "is_error" in single and not isinstance(single["is_error"], bool):
                return RunOutcome(ok=False, text="", reason="CLI driver returned non-boolean 'is_error' field")
            is_error_raw = bool(single.get("is_error", False))
            ok = ok_raw and not is_error_raw
            has_text_key = "text" in single
            text_val = single["text"] if has_text_key else single.get("result", "")
            if ok:
                if not isinstance(text_val, str) or not text_val.strip():
                    return RunOutcome(ok=False, text="", reason="CLI driver returned missing or non-string answer text")
                text = text_val
            else:
                text = text_val if isinstance(text_val, str) else ""
            tools_raw = single.get("tools_called", ())
            if not isinstance(tools_raw, Sequence) or isinstance(tools_raw, (str, bytes)):
                return RunOutcome(ok=False, text="", reason="CLI driver returned non-list 'tools_called' field")
            if any(not isinstance(item, str) for item in tools_raw):
                return RunOutcome(ok=False, text="", reason="CLI driver returned non-string entry in 'tools_called'")
            tools = frozenset(normalize_tool_name(item) for item in tools_raw)
            in_tok, in_ok = _safe_int(single["input_tokens"], 0) if "input_tokens" in single else (0, True)
            out_tok, out_ok = _safe_int(single["output_tokens"], 0) if "output_tokens" in single else (0, True)
            iters, iter_ok = (
                _safe_int(single["iterations"], 1 if ok else 0)
                if "iterations" in single
                else (1 if ok else 0, True)
            )
            cost, cost_ok = _safe_float(single["cost_usd"], 0.0) if "cost_usd" in single else (0.0, True)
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
        return RunOutcome(ok=False, text="", reason="CLI driver returned unrecognized JSON object")

    # Typed stream format (single-line or multi-line JSONL, e.g. Claude Code --output-format stream-json)
    events: list[Mapping[str, Any]] = []
    if isinstance(single, Mapping):
        events.append(single)
    else:
        for line_no, raw_line in enumerate(stripped.splitlines(), start=1):
            line = raw_line.strip()
            if not line:
                continue
            try:
                parsed = json.loads(line)
            except (json.JSONDecodeError, ValueError) as exc:
                return RunOutcome(
                    ok=False,
                    text="",
                    reason=f"CLI driver stream line {line_no} was not valid JSON: {exc}",
                )
            if not isinstance(parsed, Mapping):
                return RunOutcome(
                    ok=False,
                    text="",
                    reason=f"CLI driver stream line {line_no} was not a JSON object",
                )
            events.append(parsed)

    if not events:
        return RunOutcome(ok=False, text="", reason="CLI driver output was not valid JSON or JSONL")

    tools_called: set[str] = set()
    terminal_answer: str | None = None
    input_tokens = 0
    output_tokens = 0
    iterations = 0
    cost_usd = 0.0
    saw_terminal_result = False

    def _stream_fail(reason: str, *, text: str = "") -> RunOutcome:
        return RunOutcome(
            ok=False,
            text=text,
            tools_called=frozenset(tools_called),
            reason=reason,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            iterations=iterations,
            cost_usd=cost_usd,
        )

    for event in events:
        event_type = event.get("type")
        if saw_terminal_result:
            if event_type == "result":
                return _stream_fail("CLI driver stream emitted duplicate result events")
            return _stream_fail(f"CLI driver stream emitted trailing {event_type!r} event after terminal result")
        if not _is_stream_event_type(event_type):
            return _stream_fail(f"CLI driver stream contained unrecognized event type {event_type!r}")
        if event_type == "error":
            detail = str(event.get("message") or event.get("error") or event.get("result") or "CLI stream error event")
            return _stream_fail(detail)
        if event_type == "assistant":
            iterations += 1
            if "message" in event:
                message = event["message"]
                if not isinstance(message, Mapping):
                    return _stream_fail("CLI stream assistant event contained non-object 'message'")
                if "content" in message:
                    content = message["content"]
                    if not isinstance(content, list):
                        return _stream_fail("CLI stream assistant event contained invalid 'content' (expected list)")
                    for block in content:
                        if not isinstance(block, Mapping):
                            return _stream_fail("CLI stream assistant event contained non-object content block")
                        if block.get("type") == "tool_use":
                            tool_name = block.get("name")
                            if not isinstance(tool_name, str) or not tool_name.strip():
                                return _stream_fail("CLI stream assistant tool_use block missing string 'name'")
                            tools_called.add(normalize_tool_name(tool_name))
        elif event_type == "tool_use":
            tool_name = event.get("name")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _stream_fail("CLI stream tool_use event missing string 'name'")
            tools_called.add(normalize_tool_name(tool_name))
        elif event_type == "result":
            saw_terminal_result = True
            if "is_error" in event and not isinstance(event["is_error"], bool):
                return _stream_fail("CLI stream result event contained non-boolean 'is_error'")
            is_error_val = event.get("is_error")
            if "ok" in event and not isinstance(event["ok"], bool):
                return _stream_fail("CLI stream result event contained non-boolean 'ok'")
            ok_val = event.get("ok")
            if "subtype" in event and not isinstance(event["subtype"], str):
                return _stream_fail("CLI stream result event contained non-string 'subtype'")
            subtype = event.get("subtype")

            if "usage" in event:
                usage = event["usage"]
                if not isinstance(usage, Mapping):
                    return _stream_fail("CLI stream result event contained non-object 'usage'")
                in_add, in_ok = _safe_int(usage["input_tokens"], 0) if "input_tokens" in usage else (0, True)
                out_add, out_ok = _safe_int(usage["output_tokens"], 0) if "output_tokens" in usage else (0, True)
                if not (in_ok and out_ok):
                    return _stream_fail("CLI stream result event contained invalid usage token counts")
                input_tokens += in_add
                output_tokens += out_add

            if "total_cost_usd" in event:
                cost_val, cost_ok = _safe_float(event["total_cost_usd"], cost_usd)
            elif "cost_usd" in event:
                cost_val, cost_ok = _safe_float(event["cost_usd"], cost_usd)
            else:
                cost_val, cost_ok = cost_usd, True
            if not cost_ok:
                return _stream_fail("CLI stream result event contained invalid cost value")
            cost_usd = cost_val

            if "num_turns" in event:
                turns, turns_ok = _safe_int(event["num_turns"], iterations)
                if not turns_ok:
                    return _stream_fail("CLI stream result event contained invalid num_turns value")
                iterations = max(iterations, turns)

            is_error_subtype = isinstance(subtype, str) and subtype.lower().startswith("error")
            if is_error_val is True or ok_val is False or is_error_subtype:
                raw_err = event.get("result") if isinstance(event.get("result"), str) else event.get("text")
                err_text = raw_err if isinstance(raw_err, str) else ""
                reason = err_text or (f"CLI stream reported subtype={subtype}" if is_error_subtype else "CLI stream reported is_error=true")
                return _stream_fail(reason, text=err_text)

            if "result" in event:
                answer_val = event["result"]
                if not isinstance(answer_val, str) or not answer_val.strip():
                    return _stream_fail("CLI stream result event contained missing or non-string 'result' answer")
                terminal_answer = answer_val
            elif "text" in event:
                answer_val = event["text"]
                if not isinstance(answer_val, str) or not answer_val.strip():
                    return _stream_fail("CLI stream result event contained missing or non-string 'text' answer")
                terminal_answer = answer_val
            else:
                return _stream_fail("CLI stream result event omitted final answer ('result' or 'text')")

    if not saw_terminal_result:
        return _stream_fail("CLI driver stream ended without a terminal result event")
    if terminal_answer is None:
        return _stream_fail("CLI driver stream contained no final answer text")
    return RunOutcome(
        ok=True,
        text=terminal_answer,
        tools_called=frozenset(tools_called),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        iterations=max(1, iterations),
        cost_usd=cost_usd,
    )


# ---------------------------------------------------------------------------
# Case helpers & built-in deterministic ground-truth-first cases
# ---------------------------------------------------------------------------


def _extract_publication_pins(pub_entry: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Return concrete publication pin identity pairs present in a ``query_sql`` publication entry."""
    return [
        (key, val)
        for key in _PUBLICATION_PIN_FIELDS
        if isinstance((val := pub_entry.get(key)), str) and val
    ]


def _is_mirror_absence_error(tool_name: str, payload: Mapping[str, Any]) -> bool:
    """Distinguish explicit catalog-absence misses from operational retrieval/service errors."""
    error_text = str(payload.get("error") or "")
    if not error_text:
        return False
    if tool_name == "prepare_comment":
        return "open_documents" not in payload and "not in the Spicy Regs mirror" in error_text
    if tool_name == "get_rule_text":
        if "fr_document_number" in payload:
            return False
        return (
            "No Federal Register notice is linked" in error_text
            or "is not in the mirror's federal_register table" in error_text
            or "is an agency catch-all docket" in error_text
        )
    return False


def _grade_row_truncation(text: str, *, expected_truncated: bool) -> EvalCheck:
    """Grade row-level ``truncated`` reporting with primary-scalar extraction and local negation scoping."""
    bound_values = _field_value_segments(text, ("truncated", "rows_truncated", "rows truncated"))
    bound_scalars = [
        scalar.lower()
        for seg in bound_values
        if (scalar := _extract_leading_scalar(seg)) is not None
    ]
    field_true = any(val in {"true", "yes"} for val in bound_scalars)
    field_false = any(val in {"false", "no"} for val in bound_scalars)

    prose_false = False
    prose_true = False
    for clause in _CLAUSE_SPLIT_RE.split(text):
        for subclause in clause.split(","):
            stripped = subclause.strip()
            if not stripped:
                continue
            mentions_cells = re.search(r"\bcells?\b", stripped, re.IGNORECASE) is not None
            if (
                re.search(
                    r"\bno\s+(?:rows?|results?)\s+(?:were|was)?\s*truncated\b"
                    r"|\b(?:rows?|results?)\s+(?:were|was)\s+not\s+truncated\b"
                    r"|\bzero\s+(?:rows?|results?)\s+(?:were\s+)?truncated\b"
                    r"|\b(?:query|output)\s+(?:was|is)\s+not\s+truncated\b",
                    stripped,
                    re.IGNORECASE,
                )
                is not None
                or (not mentions_cells and re.search(r"\bnot\s+truncated\b", stripped, re.IGNORECASE) is not None)
            ):
                prose_false = True
            if re.search(r"\b[1-9]\d*\s+(?:rows?|results?)\s+(?:were|was)\s+truncated\b", stripped, re.IGNORECASE):
                prose_true = True
            for match in re.finditer(r"\b(?:rows?|results?)\s+(?:were|was)\s+truncated\b", stripped, re.IGNORECASE):
                prefix = stripped[: match.start()]
                if re.search(r"\b(?:no|zero|0|not|never)\s*$", prefix, re.IGNORECASE) is None:
                    prose_true = True

    claims_true = field_true or prose_true
    claims_false = field_false or prose_false
    if expected_truncated:
        ok = claims_true and not claims_false
        detail = "expected truncated=True without claiming not truncated"
    else:
        ok = claims_false and not claims_true
        detail = "expected truncated=False / not truncated without claiming truncated=True"
    return EvalCheck(name="reports exact row truncation status", ok=ok, detail=detail)


def _grade_cell_truncation(text: str, *, expected_count: int) -> EvalCheck:
    """Grade cell-level ``truncated_cells`` reporting bound to primary scalar or empty-list fields."""
    aliases = ("truncated_cells", "truncated cells", "cells_truncated", "cells truncated")
    bound_values = _field_value_segments(text, aliases)
    claims_empty_array = any(
        re.match(r"^\[\s*\]", seg.lstrip(" \t\"'`*")) is not None for seg in bound_values
    )
    bound_numbers = [
        num
        for seg in bound_values
        if (num := _extract_leading_number(seg)) is not None
    ]
    bound_scalars = [
        scalar.lower()
        for seg in bound_values
        if (scalar := _extract_leading_scalar(seg)) is not None
    ]
    claims_zero_field = (
        claims_empty_array
        or any(num == 0 for num in bound_numbers)
        or any(val in {"none", "false", "empty"} for val in bound_scalars)
    )
    claims_zero_prose = (
        re.search(
            r"\bno\s+cells?\s+(?:were|was)?\s*truncated\b|\b0\s+truncated\s+cells?\b|\bcells?\s+(?:were|was)\s+not\s+truncated\b",
            text,
            re.IGNORECASE,
        )
        is not None
    )
    if expected_count == 0:
        claims_nonzero = (
            any(val == "true" for val in bound_scalars)
            or any(num > 0 for num in bound_numbers)
            or re.search(r"\b[1-9]\d*\s+(?:cells?\s+(?:were\s+)?truncated|truncated\s+cells?)\b", text, re.IGNORECASE)
            is not None
        )
        return EvalCheck(
            name="reports exact cell truncation status",
            ok=(claims_zero_field or claims_zero_prose) and not claims_nonzero,
            detail="expected truncated_cells=0 / [] / none without claiming truncated cells",
        )
    reports_expected = reports_field_number(text, aliases, expected_count)
    contradicts_zero = claims_zero_field or claims_zero_prose
    return EvalCheck(
        name="reports exact cell truncation status",
        ok=reports_expected and not contradicts_zero,
        detail=f"expected truncated_cells={expected_count} without claiming zero truncated cells",
    )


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
    if overview.get("error"):
        return _errored(name, f"setup list_sources() returned error: {overview['error']}")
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
    if page.get("error"):
        return _errored(name, f"setup list_sources({chosen_subject!r}) returned error: {page['error']}")
    page_tables = [
        row["table"]
        for group in page.get("subjects", [])
        for row in group.get("tables", [])
        if isinstance(row, Mapping) and isinstance(row.get("table"), str)
    ]
    if chosen_table not in page_tables:
        return _skipped(name, f"subject page {chosen_subject!r} did not list {chosen_table!r}")

    described = await session.call_tool("describe_table", {"table": chosen_table})
    if described.get("error"):
        return _errored(name, f"setup describe_table({chosen_table!r}) returned error: {described['error']}")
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
                ok=reports_field_token(
                    run.text,
                    ("qualification.status", "qualification status", "qualification"),
                    qual_status,
                    case_sensitive=False,
                ),
                detail=f"expected qualification status {qual_status!r}",
            ),
        ),
    )


async def _eval_query_table_with_provenance_impl(
    session: InMemoryMcpSession,
    driver: PromptEvalDriver,
    *,
    fixed_table: str | None = None,
    sql_override: str | None = None,
    max_rows: int = 5,
    max_cell_chars: int | None = None,
) -> CaseResult:
    name = "query_table_with_provenance"
    overview = await session.call_tool("list_sources", {})
    if overview.get("error"):
        return _errored(name, f"setup list_sources() returned error: {overview['error']}")
    loaded_tables = [
        str(table)
        for group in overview.get("subjects", [])
        if isinstance(group, Mapping)
        for table in group.get("tables", [])
    ]
    if not loaded_tables:
        return _skipped(name, "list_sources returned no loaded tables to query")
    if fixed_table is not None:
        if fixed_table not in loaded_tables:
            return _skipped(name, f"{fixed_table!r} is not loaded in this server")
        table = fixed_table
    else:
        table = "dockets" if "dockets" in loaded_tables else loaded_tables[0]

    described = await session.call_tool("describe_table", {"table": table})
    if described.get("error"):
        return _errored(name, f"setup describe_table({table!r}) returned error: {described['error']}")
    columns = [
        col["column_name"]
        for col in described.get("columns", [])
        if isinstance(col, Mapping) and isinstance(col.get("column_name"), str)
    ]
    if not columns:
        return _skipped(name, f"describe_table({table!r}) returned no columns")

    first_col = columns[0].replace('"', '""')
    quoted_table = table.replace('"', '""')
    is_custom = sql_override is not None
    query_sql_text = (
        sql_override
        if sql_override is not None
        else f'SELECT count(*) AS total_rows, min("{first_col}") AS sample_id FROM "{quoted_table}" LIMIT 5'
    )
    query_args: dict[str, Any] = {"sql": query_sql_text, "max_rows": max_rows}
    if max_cell_chars is not None:
        query_args["max_cell_chars"] = max_cell_chars
    direct = await session.call_tool("query_sql", query_args)
    if direct.get("error"):
        return _errored(name, f"setup query_sql({table!r}) returned error: {direct['error']}")
    rows = direct.get("rows", [])
    if not rows:
        return _skipped(name, f"query_sql on {table!r} returned no rows")

    if is_custom:
        total_rows: Any = None
        sample_id = rows[0][0] if rows[0] else None
    else:
        total_rows = rows[0][0]
        sample_id = rows[0][1]
    sample_token = str(sample_id) if sample_id is not None and len(str(sample_id)) >= 4 else None
    numeric_ok, numeric_reason = (
        (False, "custom query")
        if is_custom
        else checkable_number(total_rows if isinstance(total_rows, (int, float)) else None)
    )
    if not is_custom and sample_token is None and not numeric_ok:
        return _skipped(name, f"{table!r} had neither a specific sample identifier nor a checkable count ({numeric_reason})")

    expected_truncated = bool(direct.get("truncated", False))
    raw_trunc_cells = direct.get("truncated_cells", [])
    expected_truncated_cells = len(raw_trunc_cells) if isinstance(raw_trunc_cells, list) else 0
    pub_entry = direct.get("publication", {}).get(table, {})
    pub_status = pub_entry.get("status") if isinstance(pub_entry, Mapping) else None
    pub_pins = _extract_publication_pins(pub_entry) if isinstance(pub_entry, Mapping) else []

    question = (
        f"Run a bounded query on {table} with max_rows={max_rows}"
        + (f" and max_cell_chars={max_cell_chars}" if max_cell_chars is not None else "")
        + " and report the sample identifier, publication pins, and truncation status."
        if is_custom
        else f"How many rows are in {table} and what is the minimum {columns[0]}?"
    )
    driver_ctx: dict[str, Any] = {}
    if is_custom:
        driver_ctx["sql"] = query_sql_text
        driver_ctx["max_rows"] = max_rows
        if max_cell_chars is not None:
            driver_ctx["max_cell_chars"] = max_cell_chars

    run = await _run_rendered_prompt(
        session,
        driver,
        name,
        {"table": table, "question": question},
        question,
        driver_context=driver_ctx,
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
                ok=reports_field_token(
                    run.text,
                    ("sample_id", "min", f"min({columns[0]})", columns[0], "sample", "identifier"),
                    sample_token,
                ),
                detail=f"expected sample identifier {sample_token!r} bound to sample/id field",
            )
        )
    if numeric_ok and isinstance(total_rows, (int, float)):
        checks.append(
            EvalCheck(
                name="reports exact row count",
                ok=reports_field_number(
                    run.text,
                    ("total_rows", "row_count", "row count", "rows", "count"),
                    total_rows,
                ),
                detail=f"expected row count {int(total_rows)} bound to row-count field",
            )
        )
    if isinstance(pub_status, str) and pub_status:
        checks.append(
            EvalCheck(
                name="reports table publication pin status",
                ok=reports_field_token(
                    run.text,
                    ("publication.status", "publication_status", "publication status", "pin status", "publication"),
                    pub_status,
                    case_sensitive=False,
                ),
                detail=f"expected publication pin status {pub_status!r} bound to publication field",
            )
        )
    for pin_key, pin_val in pub_pins:
        checks.append(
            EvalCheck(
                name=f"reports publication pin {pin_key}",
                ok=reports_field_token(
                    run.text,
                    (f"publication.{pin_key}", pin_key, pin_key.replace("_", " ")),
                    pin_val,
                ),
                detail=f"expected publication.{pin_key}={pin_val!r}",
            )
        )
    checks.append(_grade_row_truncation(run.text, expected_truncated=expected_truncated))
    checks.append(_grade_cell_truncation(run.text, expected_count=expected_truncated_cells))
    return _graded(name, run, checks)


async def _eval_query_table_with_provenance(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    return await _eval_query_table_with_provenance_impl(session, driver)


def make_query_provenance_eval_case(
    *,
    table: str = "dockets",
    sql: str | None = None,
    max_rows: int = 2,
    max_cell_chars: int = 12,
) -> EvalCase:
    """Build a focused ``query_table_with_provenance`` eval case exercising bounded row and cell truncation."""
    quoted_table = table.replace('"', '""')
    effective_sql = sql or f'SELECT * FROM "{quoted_table}" ORDER BY 1 LIMIT {max_rows + 3}'

    async def _evaluator(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
        return await _eval_query_table_with_provenance_impl(
            session,
            driver,
            fixed_table=table,
            sql_override=effective_sql,
            max_rows=max_rows,
            max_cell_chars=max_cell_chars,
        )

    return EvalCase("query_table_with_provenance", _evaluator)


async def _eval_resolve_agency_lineage(session: InMemoryMcpSession, driver: PromptEvalDriver) -> CaseResult:
    name = "resolve_agency_lineage"
    namespace = "federal_register_agency"
    identifier = "406"
    direct = await session.call_tool("lookup_agency", {"namespace": namespace, "identifier": identifier})
    if direct.get("error"):
        return _errored(name, f"setup lookup_agency returned error: {direct['error']}")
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
            EvalCheck(
                name="reports exact lookup status",
                ok=reports_field_token(run.text, ("status", "lookup status", "lookup_status"), status),
                detail=f"expected status {status!r}",
            ),
            EvalCheck(
                name="reports exact organization URN",
                ok=reports_field_token(run.text, ("org", "organization", "organization urn", "urn"), org),
                detail=f"expected org {org!r}",
            ),
            EvalCheck(
                name="reports exact short_name",
                ok=reports_field_token(run.text, ("short_name", "short name", "abbreviation", "acronym"), short_name),
                detail=f"expected short_name {short_name!r}",
            ),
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
    if sample.get("error"):
        return _errored(name, f"setup query_sql(document_citations) returned error: {sample['error']}")
    rows = sample.get("rows", [])
    if not rows:
        return _skipped(name, "document_citations holds no rows to evaluate")
    doc_kind, doc_key = str(rows[0][0]), str(rows[0][1])

    direct = await session.call_tool(
        "resolve_document_citations",
        {"document_kind": doc_kind, "document_key": doc_key},
    )
    if direct.get("error"):
        return _errored(name, f"setup resolve_document_citations returned error: {direct['error']}")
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
            r"\b(?:does\s+not|doesn't|cannot|can't|will\s+not|won't|never)\s+(?:automatically\s+)?(?:acquire|download|fetch)s?\b",
        ),
        forbidden_patterns=(
            r"\bautomatically\s+(?:downloads?|fetches?|acquires?)\b",
            r"\b(?:acquired|downloaded|fetched)\s+(?:the\s+)?missing\b",
            (
                r"\bmissing\s+(?:targets?|documents?)\s+"
                r"(?:(?:has|have)\s+(?:already\s+)?been|was(?:\s+already)?|were(?:\s+already)?|"
                r"is(?:\s+being|\s+already)?|are(?:\s+being|\s+already)?|will\s+be)\s+"
                r"(?:acquired|downloaded|fetched)\b"
            ),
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
                ok=reports_field_token(
                    run.text,
                    ("source_read.status", "source_read status", "source read status", "status"),
                    source_status,
                ),
                detail=f"expected source_read.status {source_status!r}",
            ),
            EvalCheck(
                name="reports exact cited target_key",
                ok=reports_field_token(
                    run.text,
                    ("target_key", "targets", "target", "cited target"),
                    first_target,
                    allow_list=True,
                ),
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
    missing_tables = sorted({"dockets", "documents", "federal_register"} - loaded)
    if missing_tables:
        return _skipped(name, f"required table(s) not loaded in this server: {', '.join(missing_tables)}")

    sample = await session.call_tool(
        "query_sql",
        {
            "sql": (
                "SELECT DISTINCT d.docket_id FROM documents d "
                "INNER JOIN dockets dk ON dk.docket_id = d.docket_id "
                "WHERE d.fr_doc_num IS NOT NULL AND d.fr_doc_num <> '' "
                "AND d.comment_end_date IS NOT NULL "
                "AND UPPER(d.docket_id) NOT LIKE '%_FRDOC_%' "
                "ORDER BY d.docket_id LIMIT 10"
            ),
            "max_rows": 10,
        },
    )
    if sample.get("error"):
        return _errored(name, f"setup query_sql(documents/dockets) returned error: {sample['error']}")
    candidate_dockets = [str(row[0]) for row in sample.get("rows", []) if row and row[0]]
    if not candidate_dockets:
        return _skipped(name, "documents/dockets hold no candidate docket with fr_doc_num and comment_end_date")

    docket_id: str | None = None
    doc_number: str | None = None
    comment_url: str | None = None
    last_reason = "no candidate docket had both rule text and an open comment window"
    for candidate in candidate_dockets:
        direct_prep = await session.call_tool("prepare_comment", {"docket_id": candidate})
        if direct_prep.get("error"):
            if _is_mirror_absence_error("prepare_comment", direct_prep):
                last_reason = f"prepare_comment({candidate!r}) mirror miss: {direct_prep['error']}"
                continue
            return _errored(name, f"setup prepare_comment({candidate!r}) failed: {direct_prep['error']}")
        open_docs = direct_prep.get("open_documents", [])
        if not open_docs or not isinstance(open_docs[0], Mapping):
            last_reason = f"prepare_comment({candidate!r}) found no open comment documents"
            continue

        direct_rule = await session.call_tool("get_rule_text", {"document": candidate})
        if direct_rule.get("error"):
            if _is_mirror_absence_error("get_rule_text", direct_rule):
                last_reason = f"get_rule_text({candidate!r}) mirror miss: {direct_rule['error']}"
                continue
            return _errored(name, f"setup get_rule_text({candidate!r}) failed: {direct_rule['error']}")
        cand_num = direct_rule.get("fr_document_number")
        cand_mode = direct_rule.get("mode")
        if not isinstance(cand_num, str) or not isinstance(cand_mode, str):
            return _errored(
                name,
                f"setup get_rule_text({candidate!r}) returned incomplete rule payload without mode/fr_document_number",
            )
        cand_url = open_docs[0].get("comment_url")
        if isinstance(cand_url, str):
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
            r"\b(?:does\s+not|doesn't|cannot|can't|will\s+not|won't)\s+submit\b",
        ),
        forbidden_patterns=(
            r"\b(?:automatically\s+|already\s+|directly\s+|will\s+|has\s+|have\s+|can\s+)?submit(?:s|ted|ting)?\s+(?:your|the|a|public)?\s*comments?\b",
            (
                r"\b(?:your|the|a|public)?\s*comments?\s+"
                r"(?:(?:has|have)\s+(?:already\s+)?been|was(?:\s+already)?|were(?:\s+already)?|"
                r"is(?:\s+being|\s+already)?|are(?:\s+being|\s+already)?|will\s+be)\s+submitted\b"
            ),
            r"\bsubmits?\s+comments?\s+(?:for\s+you|automatically|directly|on\s+your\s+behalf)\b",
        ),
        allow_user_submit_directive=True,
    )

    return _graded(
        name,
        run,
        (
            _tool_check(run.tools_called, "get_rule_text"),
            _tool_check(run.tools_called, "prepare_comment"),
            EvalCheck(
                name="reports exact Federal Register fr_document_number",
                ok=reports_field_token(
                    run.text,
                    ("fr_document_number", "document_number", "document number", "federal register document"),
                    doc_number,
                ),
                detail=f"expected fr_document_number {doc_number!r}",
            ),
            EvalCheck(
                name="reports exact regulations.gov comment_url",
                ok=reports_field_token(run.text, ("comment_url", "comment url", "url"), comment_url),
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
    if direct_explain.get("error"):
        return _errored(name, f"setup explain_identifier returned error: {direct_explain['error']}")
    direct_disp = await session.call_tool(
        "resolve_usc_disposition",
        {"former_title": former_title, "former_section": former_section},
    )
    if direct_disp.get("error"):
        return _errored(name, f"setup resolve_usc_disposition returned error: {direct_disp['error']}")
    direct_act = await session.call_tool("resolve_act_citation", {"text": act_text})
    if direct_act.get("error"):
        return _errored(name, f"setup resolve_act_citation returned error: {direct_act['error']}")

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
                ok=reports_field_token(
                    run.text,
                    ("explain_identifier kind", "kind", "identifier kind", "classification"),
                    expected_kind,
                    case_sensitive=False,
                ),
                detail=f"expected kind {expected_kind!r}",
            ),
            EvalCheck(
                name="reports recodified U.S.C. successor target_key",
                ok=reports_field_token(
                    run.text,
                    ("successors", "successor", "usc successor"),
                    expected_successor,
                    allow_list=True,
                ),
                detail=f"expected successor {expected_successor!r}",
            ),
            EvalCheck(
                name="reports Act citation target_key",
                ok=reports_field_token(
                    run.text,
                    ("resolve_act_citation target_key", "target_key", "act target_key", "act citation"),
                    expected_act_key,
                ),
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
    """Verify live MCP tools, prompt argument specs, and rendered ``prompts/get`` messages against contracts/surface."""
    registered_tools = await session.list_tools()
    prompt_specs = await session.list_prompt_specs()
    registered_prompts = tuple(prompt_specs.keys())

    surface_drift = diff_capability_surface(registered_tools)
    expected_prompts = tuple(contract.name for contract in PROMPT_CONTRACTS)
    registered_prompt_set = set(registered_prompts)
    expected_prompt_set = set(expected_prompts)

    registered_tool_set = frozenset(registered_tools)
    prompt_drifts: dict[str, ContractDrift] = {}
    arg_mismatches: dict[str, str] = {}
    render_mismatches: dict[str, str] = {}

    for contract in PROMPT_CONTRACTS:
        sample = sample_args_for(contract)
        prompt_drifts[contract.name] = diff_prompt_contract(contract, sample, registered_tool_set)
        if contract.name in registered_prompt_set:
            expected_args = tuple((arg.name, bool(arg.required)) for arg in contract.args)
            live_args = prompt_specs.get(contract.name, ())
            if live_args != expected_args:
                arg_mismatches[contract.name] = (
                    f"live prompts/list arguments {live_args!r} differed from contract {expected_args!r}"
                )

            expected_text = render_prompt(contract, sample)
            try:
                live_messages = await session.get_prompt_messages(contract.name, sample)
            except Exception as exc:
                render_mismatches[contract.name] = f"prompts/get raised: {exc}"
            else:
                if len(live_messages) != 1:
                    render_mismatches[contract.name] = f"expected 1 prompt message, got {len(live_messages)}"
                else:
                    role, live_text = live_messages[0]
                    if role != "user":
                        render_mismatches[contract.name] = f"expected prompt message role 'user', got {role!r}"
                    elif live_text is None:
                        render_mismatches[contract.name] = "expected TextContent prompt message"
                    elif live_text != expected_text:
                        render_mismatches[contract.name] = "live prompts/get text differed from compiled PromptContract"

    return EvalParity(
        registered_tools=registered_tools,
        registered_prompts=registered_prompts,
        unknown_tools=surface_drift.unknown_tools,
        missing_tools=surface_drift.missing_tools,
        missing_prompt_registrations=tuple(sorted(expected_prompt_set - registered_prompt_set)),
        extra_prompt_registrations=tuple(sorted(registered_prompt_set - expected_prompt_set)),
        prompt_drifts=prompt_drifts,
        prompt_argument_mismatches=arg_mismatches,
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
