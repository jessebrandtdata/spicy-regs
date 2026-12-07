"""Shared Lane B search-hygiene helpers, boilerplate collapse, and citation role partitioning.

Builds directly on :mod:`spicy_regs.transforms.html_text` and
:mod:`spicy_regs.transforms.native_publication_fields` without duplicating HTML
stripping or native source locator/date registries. Raw archival Parquet tables
stay untouched; hygiene runs strictly inside search/citation projections.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any

from spicy_regs.transforms.html_text import html_text, strip_html_xml
from spicy_regs.transforms.native_publication_fields import (
    FIELD_DATES,
    SOURCE_DATES,
    SOURCE_LOCATOR_COLUMNS,
)

#: Minimum raw UTF-8 byte size before mass-mail paragraph deduplication activates.
BOILERPLATE_DEDUP_MIN_TEXT_BYTES = 64 * 1024
#: Minimum normalized paragraph length (chars) hashed for within-comment deduplication.
BOILERPLATE_MIN_PARAGRAPH_CHARS = 80
#: Hard per-comment safety ceiling on emitted unique attachment passages.
MAX_UNIQUE_ATTACHMENT_PASSAGES_PER_COMMENT = 2_000

#: Audit §1.3 narrative fields distinct from Regulations.gov public comments.
NON_PUBLIC_COMMENT_TEXT_FIELDS: frozenset[tuple[str, str]] = frozenset({
    ("document_attributes", "comment"),
    ("gao_recommendations", "comments"),
    ("sam_exclusion_observations", "additional_comments_raw"),
})

#: Four canonical SpicyEngine citation role tiers (matching ``spicyengine.prepared_fields.CITATION_ROLE_TIERS``).
CITATION_ROLE_TIERS: tuple[str, ...] = ("defining", "value", "amending", "guard")
CITATION_ROLE_COLUMNS: dict[str, str] = {
    "defining": "cited_defining",
    "value": "cited_value",
    "amending": "cited_amending",
    "guard": "cited_guard",
}

_DEFINING_ROLES: frozenset[str] = frozenset({"defining", "primary", "module_source", "enacting", "codifying"})
_VALUE_ROLES: frozenset[str] = frozenset({
    "parameter",
    "parameter_table",
    "table_cell",
    "amount",
    "effective_period",
    "unit",
    "default",
    "value",
})
_AMENDING_ROLES: frozenset[str] = frozenset({
    "amending",
    "formula",
    "modifying",
    "repealing",
    "superseding",
    "implementing",
})
_RANK_TO_TIER: dict[int, str] = {
    0: "defining",
    1: "value",
    2: "amending",
    3: "guard",
}

_PARAGRAPH_SPLIT_RE = re.compile(r"(?:\r?\n[ \t]*){2,}")


@dataclass(frozen=True, slots=True)
class ParagraphCollapseResult:
    """Result of within-document duplicate paragraph collapse with raw-text provenance."""

    text: str
    raw_text_sha256: str
    raw_text_bytes: int
    collapsed_duplicate_blocks: int
    unique_blocks: int


def collapse_duplicate_paragraphs(
    text: str,
    *,
    min_text_bytes: int = BOILERPLATE_DEDUP_MIN_TEXT_BYTES,
    min_paragraph_chars: int = BOILERPLATE_MIN_PARAGRAPH_CHARS,
    force: bool = False,
) -> ParagraphCollapseResult:
    """Collapse repeated boilerplate paragraphs inside a single oversized attachment body.

    Preserves the first occurrence of every unique paragraph verbatim (never mutating
    kept text), computes ``raw_text_sha256`` and ``raw_text_bytes`` over the original
    UTF-8 payload, and counts skipped duplicate blocks >= ``min_paragraph_chars``.
    Short attachments (``<= min_text_bytes`` unless ``force=True``) pass through
    untouched with zero splitting overhead.
    """
    raw_bytes = text.encode("utf-8")
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()
    raw_len = len(raw_bytes)
    if not force and raw_len <= min_text_bytes:
        return ParagraphCollapseResult(
            text=text,
            raw_text_sha256=raw_sha,
            raw_text_bytes=raw_len,
            collapsed_duplicate_blocks=0,
            unique_blocks=1 if text.strip() else 0,
        )

    # Fast byte-level paragraph splitting: single-byte SIMD check for CR, then split on b"\n\n".
    # Exact repeated mass-mail blocks collapse on UTF-8 bytes without allocating/decoding thousands
    # of duplicate str objects; surviving blocks with space/tab blank lines are sub-split cleanly.
    raw_blocks = re.split(rb"(?:\r?\n){2,}", raw_bytes) if b"\r" in raw_bytes else raw_bytes.split(b"\n\n")
    seen_raw_digests: set[bytes] = set()
    seen_norm_digests: set[bytes] = set()
    recent_dup_bytes: set[bytes] = set()
    kept: list[str] = []
    collapsed = 0

    for raw_block in raw_blocks:
        if not raw_block:
            continue
        if raw_block in recent_dup_bytes:
            collapsed += 1
            continue

        decoded_block = raw_block.decode("utf-8")
        sub_paras = (
            _PARAGRAPH_SPLIT_RE.split(decoded_block)
            if ("\n " in decoded_block or "\n\t" in decoded_block)
            else (decoded_block,)
        )
        whole_block_eligible = len(sub_paras) == 1
        for para in sub_paras:
            if not para:
                continue
            para_bytes = raw_block if whole_block_eligible else para.encode("utf-8")
            raw_para_digest = hashlib.sha256(para_bytes).digest()
            if raw_para_digest in seen_raw_digests:
                if whole_block_eligible and len(recent_dup_bytes) < 16 and len(raw_block) <= 16_384:
                    recent_dup_bytes.add(raw_block)
                collapsed += 1
                continue

            normalized = " ".join(para.split())
            if len(normalized) < min_paragraph_chars:
                kept.append(para)
                continue

            norm_digest = hashlib.sha256(normalized.encode("utf-8")).digest()
            if norm_digest in seen_norm_digests:
                seen_raw_digests.add(raw_para_digest)
                if whole_block_eligible and len(recent_dup_bytes) < 16 and len(raw_block) <= 16_384:
                    recent_dup_bytes.add(raw_block)
                collapsed += 1
                continue

            seen_norm_digests.add(norm_digest)
            seen_raw_digests.add(raw_para_digest)
            if whole_block_eligible and len(recent_dup_bytes) < 16 and len(raw_block) <= 16_384:
                recent_dup_bytes.add(raw_block)
            kept.append(para)

    return ParagraphCollapseResult(
        text="\n\n".join(kept),
        raw_text_sha256=raw_sha,
        raw_text_bytes=raw_len,
        collapsed_duplicate_blocks=collapsed,
        unique_blocks=len(kept),
    )


def extract_ofac_primary_names(primary_names_json: str | None) -> tuple[str, ...]:
    """Extract clean string names from ``ofac_entity_observations.primary_names_json``.

    Strictly ignores raw XML-to-JSON AST blobs (such as ``names_json`` or ``programs_json``,
    whose elements are element-node dictionaries rather than scalar strings).
    """
    if not primary_names_json or not primary_names_json.strip():
        return ()
    try:
        parsed = json.loads(primary_names_json)
    except ValueError:
        return ()
    if not isinstance(parsed, list):
        return ()
    names: list[str] = []
    seen: set[str] = set()
    for item in parsed:
        if not isinstance(item, str):
            continue
        cleaned = " ".join(item.replace("\x00", "").split())
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            names.append(cleaned)
    return tuple(names)


def clean_unified_agenda_abstract(value: str | None) -> str | None:
    """Strip full HTML document markup and entities from ``unified_agenda.abstract``."""
    return strip_html_xml(value)


def clean_bill_summary_html(value: str | None) -> str | None:
    """Strip HTML tags and decode entities from ``bill_publisher_summaries.summary_html``."""
    return strip_html_xml(value)


def clean_court_cluster_html(value: str | None) -> str | None:
    """Strip HTML and Harvard Caselaw XML tags from ``court_opinion_clusters`` narrative columns."""
    return strip_html_xml(value)


def clean_court_opinion_markdown(value: str | None) -> str | None:
    """Decode HTML entities (``&#32;``, ``&apos;``) and literal ``\\n`` in ``court_opinion_texts.markdown``."""
    return strip_html_xml(value, unescape_literal_newlines=True)


def clean_congress_constitutional_authority(value: str | None) -> str | None:
    """Strip ``<pre>`` markup and entities from ``congress_bills.constitutional_authority_statement_text``."""
    return strip_html_xml(value)


def clean_entity_prose(value: str | None) -> str | None:
    """Decode HTML entities and strip incidental markup in ``grants_opportunity_observations`` and ``gao_reports``."""
    return strip_html_xml(value)


def clean_comment_body(comment_text: str | None, comment_html: str | None = None) -> str | None:
    """Return decoded plain-text comment body, falling back to ``html_text(comment_html)`` when NULL."""
    if comment_text is not None:
        cleaned = comment_text.replace("\x00", "").strip()
        return cleaned if cleaned else None
    if comment_html is not None:
        decoded = html_text(comment_html.replace("\x00", ""))
        return decoded if decoded else None
    return None


#: Canonical per-(table, field) Lane B hygiene normalizers built on ``html_text.strip_html_xml``.
TABLE_FIELD_CLEANERS: dict[tuple[str, str], Callable[[str | None], str | None]] = {
    ("unified_agenda", "abstract"): clean_unified_agenda_abstract,
    ("bill_publisher_summaries", "summary_html"): clean_bill_summary_html,
    ("court_opinion_clusters", "syllabus"): clean_court_cluster_html,
    ("court_opinion_clusters", "headnotes"): clean_court_cluster_html,
    ("court_opinion_clusters", "summary"): clean_court_cluster_html,
    ("court_opinion_clusters", "headmatter"): clean_court_cluster_html,
    ("court_opinion_texts", "markdown"): clean_court_opinion_markdown,
    ("congress_bills", "constitutional_authority_statement_text"): clean_congress_constitutional_authority,
    ("grants_opportunity_observations", "description"): clean_entity_prose,
    ("grants_opportunity_observations", "eligibility_text"): clean_entity_prose,
    ("grants_opportunity_observations", "close_date_explanation"): clean_entity_prose,
    ("gao_reports", "abstract"): clean_entity_prose,
}


def clean_table_field(table: str, field: str, value: str | None) -> str | None:
    """Apply the registered Lane B hygiene cleaner for ``(table, field)`` when present."""
    cleaner = TABLE_FIELD_CLEANERS.get((table, field))
    if cleaner is None:
        return value
    return cleaner(value)


def table_date_columns(table: str, field: str | None = None) -> tuple[str, ...]:
    """Return canonical publisher date columns from ``native_publication_fields``."""
    if field is not None and (table, field) in FIELD_DATES:
        return FIELD_DATES[(table, field)]
    return SOURCE_DATES.get(table, ())


def table_locator_columns(table: str) -> tuple[str, ...]:
    """Return native locator columns for tables without a metadata primary key."""
    raw = SOURCE_LOCATOR_COLUMNS.get(table, "")
    return tuple(raw.split()) if raw else ()


def classify_occurrence_tier(occurrence: Mapping[str, Any], *, default_tier: str = "guard") -> str:
    """Classify one citation occurrence into a canonical 4-tier SpicyEngine citation role."""
    if default_tier not in CITATION_ROLE_TIERS:
        raise ValueError(f"Unsupported default citation tier: {default_tier!r}")
    if occurrence.get("is_module_source") is True:
        return "defining"

    roles: set[str] = set()
    role = occurrence.get("citation_role")
    if isinstance(role, str) and role.strip():
        roles.add(role.strip())
    atom_kinds = occurrence.get("atom_kinds")
    if isinstance(atom_kinds, Sequence) and not isinstance(atom_kinds, (str, bytes)):
        for kind in atom_kinds:
            if isinstance(kind, str) and kind.strip():
                roles.add(kind.strip())

    if roles & _DEFINING_ROLES:
        return "defining"
    if roles & _VALUE_ROLES:
        return "value"
    if roles & _AMENDING_ROLES:
        return "amending"

    explicit_rank = occurrence.get("citation_rank")
    if type(explicit_rank) is int and explicit_rank in _RANK_TO_TIER:
        return _RANK_TO_TIER[explicit_rank]
    return default_tier


def partition_citation_roles(
    cited_references: Sequence[str],
    occurrences: Sequence[Mapping[str, Any]],
    *,
    default_tier: str = "guard",
) -> dict[str, list[str]]:
    """Partition ``cited_references`` into the 4 SpicyEngine tier columns (``cited_defining``..``cited_guard``)."""
    if default_tier not in CITATION_ROLE_TIERS:
        raise ValueError(f"Unsupported default citation tier: {default_tier!r}")
    by_tier: dict[str, set[str]] = {tier: set() for tier in CITATION_ROLE_TIERS}
    seen_any: set[str] = set()
    for occ in occurrences:
        ref = occ.get("cited_reference")
        if not isinstance(ref, str) or not ref:
            continue
        tier = classify_occurrence_tier(occ, default_tier=default_tier)
        by_tier[tier].add(ref)
        seen_any.add(ref)
        aliases = occ.get("cited_reference_aliases")
        if isinstance(aliases, Sequence) and not isinstance(aliases, (str, bytes)):
            for alias in aliases:
                if isinstance(alias, str) and alias:
                    by_tier[tier].add(alias)
                    seen_any.add(alias)

    for ref in cited_references:
        if ref not in seen_any:
            by_tier[default_tier].add(ref)

    return {
        CITATION_ROLE_COLUMNS[tier]: [ref for ref in cited_references if ref in by_tier[tier]]
        for tier in CITATION_ROLE_TIERS
    }
