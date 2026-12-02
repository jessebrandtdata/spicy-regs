"""Compiled MCP prompt contracts and cache-preserving post-prefix context helpers.

Prompts name tools in prose, where a tool rename would normally drift silently
while tests stay green. Each :class:`PromptContract` therefore declares the
exact tools it uses and builds its text through :func:`tool_ref`, which refuses
any undeclared tool name at render time. :func:`diff_prompt_contract` checks
every contract against :data:`spicy_regs.mcp_surface.TOOL_NAMES` in all
directions:

* ``unknown_tools`` — declared tools the server does not register
* ``unused_tools`` — declared tools the rendered prompt never referenced
* ``undeclared_mentions`` — registered tool names written in prose without
  declaring them

The post-prefix context helpers (:func:`attach_post_prefix_context`,
:func:`extract_user_text`, :func:`detect_mentioned_tables`,
:func:`build_table_prefetch_block`) are caller-side prompt assembly utilities
for MCP clients and chat loops consuming Spicy Regs: they append dynamic
per-request context *after* a static prompt prefix so LLM prompt/KV caches stay
byte-identical across turns and requests.

Runtime boundary: stdlib plus ``spicy_regs.mcp_surface``, ``spicy_regs.mcp_hints``,
and MCP prompt types (imported lazily at registration) — zero DuckDB, ETL, or
source-reader imports.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass
from typing import Any

from spicy_regs.mcp_hints import (
    MAX_ECHO_CHARS,
    MAX_UNKNOWN_KEYS_LISTED,
    bound_text,
    nearest_names,
    select_unknown_keys,
)
from spicy_regs.mcp_surface import TOOL_NAMES

ToolRef = Callable[[str], str]


def tool_ref(declared: Sequence[str], *, used: set[str] | None = None) -> ToolRef:
    """Return a tool-name reference helper that refuses any tool not in ``declared``."""
    declared_set = frozenset(declared)

    def _ref(name: str) -> str:
        if name not in declared_set:
            close = nearest_names(name, declared, limit=3)
            hint = f" Closest declared: {', '.join(close)}." if close else ""
            raise ValueError(f'prompt text names the tool "{name}", which the prompt does not declare.{hint}')
        if used is not None:
            used.add(name)
        return name

    return _ref


#: CamelCase compatibility alias matching the MIT axiom-mcp ``toolRef`` helper.
toolRef = tool_ref


@dataclass(frozen=True)
class PromptArg:
    """One argument declared by a :class:`PromptContract`."""

    name: str
    description: str
    required: bool = True
    default: str | None = None


@dataclass(frozen=True)
class PromptContract:
    """A compiled MCP prompt whose tool names are declared data, not unchecked prose."""

    name: str
    title: str
    description: str
    args: tuple[PromptArg, ...]
    tools: tuple[str, ...]
    text: Callable[[Mapping[str, str], ToolRef], str]


@dataclass(frozen=True)
class ContractDrift:
    """Drift detected between a :class:`PromptContract`, its rendered text, and registered tools."""

    unknown_tools: tuple[str, ...]
    unused_tools: tuple[str, ...]
    undeclared_mentions: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return not (self.unknown_tools or self.unused_tools or self.undeclared_mentions)


def sample_args_for(contract: PromptContract) -> dict[str, str]:
    """Build deterministic non-empty sample values for every argument of ``contract``."""
    return {arg.name: f"sample-{arg.name}" for arg in contract.args}


class PromptArgumentError(ValueError):
    """Structured argument validation error raised by :func:`render_prompt`."""

    def __init__(self, message: str, *, data: Mapping[str, Any]) -> None:
        super().__init__(message)
        self.data: dict[str, Any] = dict(data)


def render_prompt(
    contract: PromptContract,
    args: Mapping[str, str] | None = None,
    *,
    registered: AbstractSet[str] | None = None,
    _used: set[str] | None = None,
) -> str:
    """Validate ``args`` (and optionally ``registered`` tools) and render ``contract``."""
    if registered is not None:
        unknown_tools = [tool for tool in contract.tools if tool not in registered]
        if unknown_tools:
            raise ValueError(
                f"Prompt {contract.name!r} declares unregistered tool(s): {', '.join(unknown_tools)}."
            )
    supplied: Mapping[str, str] = args if args is not None else {}
    declared_args = {arg.name: arg for arg in contract.args}
    accepted = sorted(declared_args)
    shown_unknown, omitted_unknown = select_unknown_keys(
        supplied,
        declared_args.keys(),
        limit=MAX_UNKNOWN_KEYS_LISTED,
    )
    if shown_unknown or omitted_unknown:
        details = []
        suggestions_map: dict[str, list[str]] = {}
        for bad in shown_unknown:
            shown_bad = bound_text(bad, MAX_ECHO_CHARS)
            close = nearest_names(bad, declared_args, limit=2)
            if close:
                suggestions_map[shown_bad] = close
            suggestion = f" (did you mean {', '.join(close)}?)" if close else ""
            details.append(f"{shown_bad}{suggestion}")
        if omitted_unknown:
            details.append(f"and {omitted_unknown} more")
        accepted_text = ", ".join(accepted) or "no arguments"
        message = (
            f"Prompt {contract.name!r} received unknown argument(s): {', '.join(details)}. "
            f"{contract.name} takes {accepted_text}."
        )
        raise PromptArgumentError(
            message,
            data={
                "prompt": contract.name,
                "unknown_arguments": [bound_text(bad, MAX_ECHO_CHARS) for bad in shown_unknown],
                **({"omitted_unknown_arguments": omitted_unknown} if omitted_unknown else {}),
                **({"suggestions": suggestions_map} if suggestions_map else {}),
                "accepted_arguments": accepted,
            },
        )

    resolved: dict[str, str] = {}
    for arg in contract.args:
        raw = supplied.get(arg.name)
        if raw is None:
            if arg.required:
                raise PromptArgumentError(
                    f"Prompt {contract.name!r} requires argument {arg.name!r}.",
                    data={
                        "prompt": contract.name,
                        "missing_arguments": [arg.name],
                        "accepted_arguments": accepted,
                    },
                )
            resolved[arg.name] = "" if arg.default is None else arg.default
        else:
            value = str(raw).strip()
            if arg.required and not value:
                raise PromptArgumentError(
                    f"Prompt {contract.name!r} requires non-empty argument {arg.name!r}.",
                    data={
                        "prompt": contract.name,
                        "empty_arguments": [arg.name],
                        "accepted_arguments": accepted,
                    },
                )
            resolved[arg.name] = value

    return contract.text(resolved, tool_ref(contract.tools, used=_used))


def diff_prompt_contract(
    contract: PromptContract,
    sample_args: Mapping[str, str],
    registered: AbstractSet[str] = TOOL_NAMES,
) -> ContractDrift:
    """Compare one prompt contract against ``registered`` tools and its own rendered output."""
    used: set[str] = set()
    rendered = render_prompt(contract, sample_args, _used=used)
    declared_set = frozenset(contract.tools)
    unknown_tools = tuple(tool for tool in contract.tools if tool not in registered)
    unused_tools = tuple(
        tool
        for tool in contract.tools
        if tool not in used or not re.search(rf"\b{re.escape(tool)}\b", rendered)
    )
    undeclared_mentions = tuple(
        sorted(
            tool
            for tool in registered
            if tool not in declared_set and re.search(rf"\b{re.escape(tool)}\b", rendered)
        )
    )
    return ContractDrift(
        unknown_tools=unknown_tools,
        unused_tools=unused_tools,
        undeclared_mentions=undeclared_mentions,
    )


#: Compiled contract for ``mcp_server.INSTRUCTIONS``, keeping server-level prose drift-free.
SERVER_INSTRUCTIONS_CONTRACT = PromptContract(
    name="server_instructions",
    title="Spicy Regs MCP server instructions",
    description="Server-level operating instructions sent during MCP initialize.",
    args=(),
    tools=(
        "list_sources",
        "describe_table",
        "query_sql",
        "resolve_document_citations",
        "get_rule_text",
        "prepare_comment",
    ),
    text=lambda _args, tool: (
        "Query Spicy Regs public datasets across government and attributed third-party sources. "
        f"With no subject, {tool('list_sources')} shows default table lists and an unavailable preview. "
        "Both omit a designated set of intentionally empty tables. "
        f"Use {tool('list_sources')}(subject) for all loaded tables in a subject, with labels, coverage and row counts. "
        f"Use {tool('list_sources')}('views') for the full unavailable list. Use {tool('describe_table')} for actual "
        f"schemas, field meanings, identifiers and coverage caveats, and {tool('query_sql')} for "
        "read-only queries and joins. A declared output or coverage measurement does "
        "not establish publication or freshness. qualification reports the output "
        "ledger's audit disposition for its own pin beside the live pin; it is not a "
        "verification flag for the live generation. Always LIMIT exploratory results. "
        "Cite source identifiers, evidence locators and dates from returned rows. "
        "When reporting scorecard ratings or preferred actions, name the publisher, edition and metric, "
        "preserve the literal value, and distinguish publisher observations from official congressional records. "
        f"Use the native keys in {tool('describe_table')}'s canonical joins. Before joining scorecard analysis to source rows, "
        "verify the analysis generation's source parent matches the selected scorecards generation. "
        "If compatibility is unavailable or differs, do not present those links as current. "
        "Derived relationship views retain source occurrences separately from distinct pairs. "
        f"Use {tool('resolve_document_citations')} for bounded target lookups; a normalized citation key alone does not prove existence. "
        f"To read what a proposed or final rule actually says, use {tool('get_rule_text')}: call it once with no section for an outline, "
        f"then request a section such as '60.4'. When someone wants to comment on a rule, use {tool('prepare_comment')} to find open "
        "documents, deadlines, comment_url, and check a draft; it never submits—help them write in their own words."
    ),
)


#: Compiled MCP prompt contracts registered on ``build_server()``.
PROMPT_CONTRACTS: tuple[PromptContract, ...] = (
    PromptContract(
        name="explore_subject_tables",
        title="Explore subject tables and schema provenance",
        description=(
            "Guide an agent to inspect loaded tables in one subject and describe a target table's actual schema, "
            "coverage caveats, canonical joins, and audit qualification."
        ),
        args=(
            PromptArg("subject", "Discovery subject name from list_sources (for example 'rulemaking' or 'congress')."),
            PromptArg("table", "Table or view name inside that subject to describe (for example 'dockets' or 'laws')."),
        ),
        tools=("list_sources", "describe_table"),
        text=lambda a, tool: (
            f"Call {tool('list_sources')} with subject={a['subject']!r} to inspect the loaded tables, labels, "
            f"coverage kinds, and pinned row counts in that subject. Then call {tool('describe_table')} for "
            f"table={a['table']!r}. Report the actual columns, coverage kind, canonical joins, publication pins, "
            "and qualification status. Remember that qualification records the output ledger's audit disposition for "
            "its audited pin beside the live pin; it is not a blanket verification flag for the live generation."
        ),
    ),
    PromptContract(
        name="query_table_with_provenance",
        title="Run a bounded SQL query with provenance",
        description=(
            "Guide an agent to inspect a table's schema before running a read-only SQL query and citing returned "
            "identifiers, truncation flags, and publication pins."
        ),
        args=(
            PromptArg("table", "Table or view name to inspect and query (for example 'dockets' or 'laws')."),
            PromptArg("question", "Analytical question to answer from the table using read-only SQL."),
        ),
        tools=("describe_table", "query_sql"),
        text=lambda a, tool: (
            f"Call {tool('describe_table')} on {a['table']!r} first to verify actual column names, data types, "
            f"and coverage caveats before writing SQL. Then call {tool('query_sql')} with a read-only SELECT "
            f"statement and an explicit LIMIT to answer: {a['question']}. Cite exact returned values and "
            "identifiers from the rows, report the publication pins for the queried table, and state clearly if "
            "`truncated` or `truncated_cells` indicates omitted output."
        ),
    ),
    PromptContract(
        name="resolve_agency_lineage",
        title="Resolve agency identity and dated lineage",
        description=(
            "Guide an agent to resolve an agency identifier or reviewed name through RefSpec Agency Registry View 1.5 "
            "with explicit provenance and dated-succession rules."
        ),
        args=(
            PromptArg(
                "namespace",
                "Closed lookup namespace: 'regulations.gov:agency', 'federal_register_agency', or 'name'.",
            ),
            PromptArg("identifier", "Agency code, Federal Register agency ID, or agency name to resolve."),
            PromptArg(
                "as_of",
                "Optional YYYY-MM-DD date for dated succession lineage (never combine with legacy on_date).",
                required=False,
                default="",
            ),
        ),
        tools=("lookup_agency",),
        text=lambda a, tool: (
            f"Call {tool('lookup_agency')} with namespace={a['namespace']!r} and identifier={a['identifier']!r}"
            + (f" and as_of={a['as_of']!r}" if a["as_of"] else "")
            + ". Never combine `as_of` with legacy `on_date`. Report the exact `status`, matched organization URN "
            "and `parent_labels`, and cite the registry evidence reasoning. Distinguish undated roster mappings from "
            "dated succession (`lineage_as_of`), and if `name_discovery` offers candidates on a name miss, ask the "
            "user to select a candidate rather than guessing."
        ),
    ),
    PromptContract(
        name="trace_document_citations",
        title="Resolve held citations for one document",
        description=(
            "Guide an agent to resolve a document's held citations against selected targets and interpret "
            "source_read status, target_status_meaning, and the read-only acquisition queue."
        ),
        args=(
            PromptArg("document_kind", "Held document kind (for example 'govinfo_package' or 'comment_inline')."),
            PromptArg("document_key", "Exact, case-sensitive document key for that kind."),
        ),
        tools=("resolve_document_citations", "describe_table"),
        text=lambda a, tool: (
            f"Call {tool('resolve_document_citations')} with document_kind={a['document_kind']!r} and "
            f"document_key={a['document_key']!r}. Report `source_read.status`, `coverage.cite_kind_counts`, "
            "the resolved occurrences using `target_status_meaning`, and any planned `acquisition_queue` items "
            "(noting that the queue plans missing targets without acquiring them). Before concluding that a "
            "`missing` citation target does not exist, check the target table's coverage with "
            f"{tool('describe_table')}."
        ),
    ),
    PromptContract(
        name="prepare_public_comment",
        title="Read a rule and prepare a public comment",
        description=(
            "Guide an agent to read the Federal Register text of a rule and check open comment deadlines and draft "
            "limits without submitting."
        ),
        args=(
            PromptArg("docket_id", "Regulations.gov docket ID (for example 'USBC-2026-0628')."),
            PromptArg(
                "section",
                "Optional CFR section or part to read (for example '60.4' or 'part 60'); empty reads the outline.",
                required=False,
                default="",
            ),
        ),
        tools=("get_rule_text", "prepare_comment"),
        text=lambda a, tool: (
            f"Call {tool('get_rule_text')} for document={a['docket_id']!r}"
            + (f" with section={a['section']!r}" if a["section"] else " with no section first to read the outline")
            + f", then call {tool('prepare_comment')} for docket_id={a['docket_id']!r}. Report open comment "
            "documents (Proposed Rule first), deadlines, `days_left`, `comment_url`, and draft box-limit checks "
            "(5,000 characters/UTF-8 bytes). State clearly that the tool is read-only and never submits comments; "
            "the person submits in their own words at `comment_url`."
        ),
    ),
    PromptContract(
        name="resolve_statutory_reference",
        title="Classify and resolve statutory or regulatory references",
        description=(
            "Guide an agent to explain a statutory/regulatory identifier and resolve recodified U.S.C. dispositions "
            "or Act-relative citations via pinned OLRC tables."
        ),
        args=(
            PromptArg(
                "identifier",
                "Citation, former U.S.C. reference, or named-Act phrase (for example '42 CFR 483.35' or 'section 107(a) of CERCLA').",
            ),
        ),
        tools=("explain_identifier", "resolve_usc_disposition", "resolve_act_citation"),
        text=lambda a, tool: (
            f"Classify {a['identifier']!r} with {tool('explain_identifier')} to inspect its citation structure and "
            f"inventory provenance. When tracing a historical recodified U.S.C. title/section, call "
            f"{tool('resolve_usc_disposition')}. When resolving an Act-relative reference (such as 'section 107(a) "
            f"of CERCLA'), call {tool('resolve_act_citation')}. Report exact `target_key` values and table "
            "provenance when unique, or the explicit refusal / `unresolved_reason` without guessing."
        ),
    ),
)

PROMPT_CONTRACTS_BY_NAME: Mapping[str, PromptContract] = {
    contract.name: contract for contract in PROMPT_CONTRACTS
}


def register_prompt_contracts(
    server: Any,
    contracts: Sequence[PromptContract] = PROMPT_CONTRACTS,
) -> None:
    """Register every compiled :class:`PromptContract` on an ``MCPServer`` instance.

    Translates argument validation failures (missing required, empty required,
    or unknown/misspelled prompt arguments) into MCP ``INVALID_PARAMS`` (-32602)
    errors carrying nearest-match details over ``prompts/get``.
    """
    from mcp.server.mcpserver.prompts import Prompt
    from mcp.server.mcpserver.prompts.base import PromptArgument, UserMessage
    from mcp.shared.exceptions import MCPError
    from mcp.types import INVALID_PARAMS

    for contract in contracts:
        def _make_prompt(bound: PromptContract) -> Prompt:
            async def _render_bound(**kwargs: Any) -> str:
                str_args = {key: str(val) for key, val in kwargs.items() if val is not None}
                return render_prompt(bound, str_args, registered=TOOL_NAMES)

            _render_bound.__name__ = bound.name

            class _ContractPrompt(Prompt):
                async def render(self, arguments: dict[str, Any] | None, context: Any) -> Any:
                    del context
                    raw = {
                        str(key): "" if val is None else str(val)
                        for key, val in (arguments or {}).items()
                        if val is not None
                    }
                    try:
                        text = render_prompt(bound, raw, registered=TOOL_NAMES)
                    except PromptArgumentError as exc:
                        raise MCPError(INVALID_PARAMS, str(exc), data=exc.data) from exc
                    return [UserMessage(text)]

            return _ContractPrompt(
                name=bound.name,
                title=bound.title,
                description=bound.description,
                arguments=[
                    PromptArgument(
                        name=arg.name,
                        description=arg.description,
                        required=arg.required,
                    )
                    for arg in bound.args
                ],
                fn=_render_bound,
            )

        server.add_prompt(_make_prompt(contract))


# ---------------------------------------------------------------------------
# Cache-preserving post-prefix dynamic context attachment
# (Adapted from MIT finbot-snap-demo/src/app/api/chat/route.ts:27-42 & prefetch.ts)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DynamicContextBlock:
    """One dynamic per-request context block appended strictly after a static prompt prefix."""

    heading: str
    body: str
    source: str | None = None


@dataclass(frozen=True)
class AssembledPrompt:
    """Result of attaching dynamic context after a byte-identical cacheable prefix."""

    prefix: str
    dynamic_suffix: str
    text: str
    prefix_sha256: str
    prefix_bytes: int
    attached_sources: tuple[str, ...]
    truncated: bool = False


def attach_post_prefix_context(
    static_prefix: str,
    context: str | DynamicContextBlock | Sequence[str | DynamicContextBlock] | None = None,
    *,
    separator: str = "\n\n",
    max_context_chars: int | None = None,
) -> AssembledPrompt:
    """Caller-side helper to append dynamic context *after* ``static_prefix`` while keeping the prefix byte-identical.

    Empty or whitespace-only context leaves ``static_prefix`` untouched with no
    trailing separator. When ``max_context_chars`` is set, only the dynamic
    suffix is bounded — ``static_prefix`` is never modified or truncated — and
    ``attached_sources`` lists only sources whose content survived the cutoff.
    """
    prefix_raw = static_prefix.encode("utf-8")
    prefix_sha = "sha256:" + hashlib.sha256(prefix_raw).hexdigest()
    prefix_bytes = len(prefix_raw)

    if max_context_chars is not None and max_context_chars < 1:
        raise ValueError("max_context_chars must be a positive integer when set")

    items: list[str | DynamicContextBlock]
    if context is None:
        items = []
    elif isinstance(context, (str, DynamicContextBlock)):
        items = [context]
    else:
        items = list(context)

    rendered_blocks: list[tuple[str, int, str]] = []
    for item in items:
        if isinstance(item, DynamicContextBlock):
            body = item.body.strip()
            heading = item.heading.strip()
            if not body:
                continue
            source = item.source or heading or "dynamic_context"
            if heading:
                heading_prefix = f"### {heading}\n"
                rendered_blocks.append((f"{heading_prefix}{body}", len(heading_prefix), source))
            else:
                rendered_blocks.append((body, 0, source))
        else:
            cleaned = item.strip()
            if not cleaned:
                continue
            rendered_blocks.append((cleaned, 0, "dynamic_context"))

    if not rendered_blocks:
        return AssembledPrompt(
            prefix=static_prefix,
            dynamic_suffix="",
            text=static_prefix,
            prefix_sha256=prefix_sha,
            prefix_bytes=prefix_bytes,
            attached_sources=(),
            truncated=False,
        )

    body_starts: list[tuple[int, str]] = []
    offset = 0
    for idx, (block_text, body_offset, source) in enumerate(rendered_blocks):
        if idx > 0:
            offset += 2  # "\n\n" separator between blocks
        body_starts.append((offset + body_offset, source))
        offset += len(block_text)

    suffix = "\n\n".join(block_text for block_text, _, _ in rendered_blocks)
    truncated = False
    surviving_sources = tuple(source for _, _, source in rendered_blocks)
    if max_context_chars is not None and len(suffix) > max_context_chars:
        notice = "… [dynamic context truncated]"
        if max_context_chars <= len(notice):
            kept_len = max_context_chars
            suffix = suffix[:max_context_chars]
        else:
            kept_body = suffix[: max_context_chars - len(notice)].rstrip()
            kept_len = len(kept_body)
            suffix = kept_body + notice
        surviving_sources = tuple(source for body_start, source in body_starts if body_start < kept_len)
        truncated = True

    return AssembledPrompt(
        prefix=static_prefix,
        dynamic_suffix=suffix,
        text=f"{static_prefix}{separator}{suffix}",
        prefix_sha256=prefix_sha,
        prefix_bytes=prefix_bytes,
        attached_sources=surviving_sources,
        truncated=truncated,
    )


def extract_user_text(messages: Sequence[Mapping[str, Any]]) -> str:
    """Concatenate every user message's text so post-prefix detection stays stable across turns."""
    parts: list[str] = []
    for message in messages:
        if not isinstance(message, Mapping) or message.get("role") != "user":
            continue
        content = message.get("content")
        if isinstance(content, str):
            if content.strip():
                parts.append(content)
        elif isinstance(content, Sequence):
            chunk = " ".join(
                str(block["text"])
                for block in content
                if isinstance(block, Mapping) and isinstance(block.get("text"), str)
            ).strip()
            if chunk:
                parts.append(chunk)
    return "\n".join(parts)


def detect_mentioned_tables(
    messages_or_text: str | Sequence[Mapping[str, Any]],
    known_tables: Iterable[str],
    *,
    limit: int = 2,
) -> tuple[str, ...]:
    """Conservatively detect exact word-boundary mentions of ``known_tables`` across user messages."""
    if limit <= 0:
        return ()
    text = messages_or_text if isinstance(messages_or_text, str) else extract_user_text(messages_or_text)
    if not text.strip():
        return ()

    hits: list[tuple[int, str]] = []
    seen: set[str] = set()
    for table in known_tables:
        if not table or table in seen:
            continue
        seen.add(table)
        match = re.search(rf"(?<![A-Za-z0-9_]){re.escape(table)}(?![A-Za-z0-9_])", text, re.IGNORECASE)
        if match is not None:
            hits.append((match.start(), table))

    hits.sort(key=lambda item: (item[0], item[1]))
    return tuple(table for _, table in hits[:limit])


def build_table_prefetch_block(
    tables: Sequence[str],
    describe_fn: Callable[[str], Mapping[str, Any]],
    *,
    max_chars: int | None = None,
) -> DynamicContextBlock | None:
    """Build a post-prefix ``DynamicContextBlock`` carrying complete compact ``describe_table`` payloads."""
    if max_chars is not None and max_chars < 1:
        raise ValueError("max_chars must be a positive integer when set")
    header = (
        "Pre-fetched table metadata appended after the static prefix (heuristic mention detection). "
        "Verify the table name and live generation pins before relying on it; call describe_table directly "
        "if your target table is absent or needs detail=true."
    )
    sections: list[str] = []
    used_chars = len(header)
    for table in dict.fromkeys(tables):
        payload = describe_fn(table)
        compact = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
        section = f"#### {table}\n{compact}"
        addition = 2 + len(section)
        if max_chars is not None and used_chars + addition > max_chars:
            continue
        sections.append(section)
        used_chars += addition
    if not sections:
        return None
    body = f"{header}\n\n" + "\n\n".join(sections)
    return DynamicContextBlock(
        heading="PRE-FETCHED TABLE SURFACE",
        body=body,
        source="table_prefetch",
    )
