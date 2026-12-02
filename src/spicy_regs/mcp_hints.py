"""Self-correcting nearest-match hints and structured parameter errors for MCP tools.

Combines token-overlap scoring (adapted from MIT finbot-snap-demo's
``nearestNames``) with typo-tolerant character similarity so callers receive
actionable structured suggestions on invalid tool names, misspelled argument
names, and invalid enum/closed-set values without silent fallback.

Runtime boundary: stdlib plus ``mcp.server.mcpserver.exceptions.ToolError`` —
zero ETL or source-reader imports.
"""

from __future__ import annotations

import difflib
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from mcp.server.mcpserver.exceptions import ToolError

_TOKEN_RE = re.compile(r"[a-z0-9]+")
# Generic domain/punctuation tokens that should not create spurious cross-namespace matches alone.
_STOP_TOKENS = frozenset({"gov", "org", "com", "net", "edu", "us", "id", "by", "of", "the", "and", "for"})
_MIN_SEQ_RATIO = 0.72
_MIN_TOKEN_FUZZY_RATIO = 0.78
MAX_ECHO_CHARS = 128


def _tokens(text: str) -> list[str]:
    return _TOKEN_RE.findall(text.lower())


def nearest_names(needle: str, haystack: Iterable[str], *, limit: int = 5) -> list[str]:
    """Return up to ``limit`` closest candidate names from ``haystack`` for ``needle``.

    Uses both token-overlap scoring (for reordered/partial compound identifiers
    like ``filing_fcc`` -> ``fcc_filings`` or ``named_laws`` -> ``named_law``)
    and whole-string / token-level edit similarity (for typos like ``offest`` ->
    ``offset`` or ``rulemakng`` -> ``rulemaking``). Returns an empty list when no
    candidate is plausibly close, avoiding noisy false suggestions.
    """
    cleaned = needle.strip().lower()
    if not cleaned or limit <= 0:
        return []
    needle_tokens = _tokens(cleaned)
    significant_needle = [tok for tok in needle_tokens if len(tok) >= 3 and tok not in _STOP_TOKENS]
    needle_token_set = set(significant_needle)

    scored: list[tuple[float, str]] = []
    seen: set[str] = set()
    for raw_candidate in haystack:
        if raw_candidate in seen:
            continue
        seen.add(raw_candidate)
        cand_lower = raw_candidate.strip().lower()
        if not cand_lower:
            continue
        if cand_lower == cleaned:
            scored.append((10.0, raw_candidate))
            continue

        cand_tokens = _tokens(cand_lower)
        significant_cand = [tok for tok in cand_tokens if len(tok) >= 3 and tok not in _STOP_TOKENS]
        token_score = 0.0
        if significant_needle and significant_cand:
            raw_overlap = 0.0
            for ctok in significant_cand:
                if ctok in needle_token_set:
                    raw_overlap += 2.0
                elif any(
                    (len(ntok) >= 4 and (ctok.startswith(ntok) or ntok.startswith(ctok)))
                    or (len(ntok) >= 4 and len(ctok) >= 4 and (ntok in ctok or ctok in ntok))
                    for ntok in significant_needle
                ):
                    raw_overlap += 1.25
                else:
                    best_tok_ratio = max(
                        (
                            difflib.SequenceMatcher(None, ntok, ctok).ratio()
                            for ntok in significant_needle
                            if len(ntok) >= 4 and len(ctok) >= 4
                        ),
                        default=0.0,
                    )
                    if best_tok_ratio >= _MIN_TOKEN_FUZZY_RATIO:
                        raw_overlap += best_tok_ratio
            if raw_overlap > 0.0:
                token_score = raw_overlap / math.sqrt(len(significant_cand))

        seq_ratio = difflib.SequenceMatcher(None, cleaned, cand_lower).ratio()
        edit_score = seq_ratio * 2.0 if seq_ratio >= _MIN_SEQ_RATIO else 0.0

        combined = token_score + edit_score
        if combined > 0.0:
            scored.append((combined, raw_candidate))

    scored.sort(key=lambda item: (-item[0], item[1]))
    if not scored:
        return []
    floor = scored[0][0] * 0.4
    return [name for score, name in scored if score >= floor][:limit]


def schema_enum_values(prop_schema: Mapping[str, Any] | None) -> tuple[str, ...]:
    """Extract string enum choices from a JSON-schema property (flat ``enum`` or ``anyOf`` union)."""
    if not isinstance(prop_schema, Mapping):
        return ()
    values: list[str] = []
    direct = prop_schema.get("enum")
    if isinstance(direct, Sequence) and not isinstance(direct, (str, bytes)):
        values.extend(str(item) for item in direct if isinstance(item, str))
    if isinstance(prop_schema.get("const"), str):
        values.append(prop_schema["const"])
    any_of = prop_schema.get("anyOf")
    if isinstance(any_of, Sequence) and not isinstance(any_of, (str, bytes)):
        for branch in any_of:
            if isinstance(branch, Mapping):
                values.extend(schema_enum_values(branch))
    return tuple(dict.fromkeys(values))


@dataclass(frozen=True)
class ParameterHint:
    """One structured self-correcting refusal hint for a tool parameter or tool name."""

    kind: str
    parameter: str
    invalid_value: str | None = None
    suggestions: tuple[str, ...] = ()
    allowed_values: tuple[str, ...] = ()
    hint: str = ""

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "kind": self.kind,
            "parameter": self.parameter,
        }
        if self.invalid_value is not None:
            echoed = self.invalid_value
            if len(echoed) > MAX_ECHO_CHARS:
                echoed = echoed[: MAX_ECHO_CHARS - 1] + "…"
            payload["invalid_value"] = echoed
        if self.suggestions:
            payload["suggestions"] = list(self.suggestions)
        if self.allowed_values:
            payload["allowed_values"] = list(self.allowed_values)
        if self.hint:
            payload["hint"] = self.hint
        return payload


class StructuredToolError(ToolError):
    """A ``ToolError`` carrying a structured, machine-readable refusal payload alongside plain text."""

    def __init__(self, message: str, *, payload: Mapping[str, Any]) -> None:
        super().__init__(message)
        self.payload: dict[str, Any] = dict(payload)


def build_parameter_error(
    tool_name: str,
    message: str,
    *,
    hints: Sequence[ParameterHint],
    accepted_arguments: Sequence[str] = (),
    retry_hint: str = "",
) -> StructuredToolError:
    """Build a ``StructuredToolError`` carrying consistent structured self-correction fields."""
    payload: dict[str, Any] = {
        "error": message,
        "tool": tool_name,
        "hints": [hint.to_dict() for hint in hints],
    }
    if accepted_arguments:
        payload["accepted_arguments"] = list(accepted_arguments)
    if retry_hint:
        payload["retry_hint"] = retry_hint
    return StructuredToolError(message, payload=payload)


def format_closest_matches(hints: Sequence[ParameterHint]) -> str:
    """Format a concise `` Closest matches: ...`` suffix only when at least one hint has suggestions."""
    parts: list[str] = []
    for item in hints:
        if not item.suggestions:
            continue
        if item.kind == "unknown_argument":
            joined = ", ".join(item.suggestions)
            parts.append(f"{item.parameter} -> {joined}")
        else:
            joined = ", ".join(repr(val) for val in item.suggestions)
            parts.append(f"{item.parameter} -> {joined}")
    if not parts:
        return ""
    return f" Closest matches: {'; '.join(parts)}."
