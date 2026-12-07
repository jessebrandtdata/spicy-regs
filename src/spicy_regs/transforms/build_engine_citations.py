"""Build SpicyEngine-compatible document and passage Parquet shards with bulk-text citation evidence.

Wires SpicyRegs' bulk-text corpora through ``spicy_docs_citations.engine_evidence``
(``extract_document_citation_evidence``, ``project_passage_citations``, ``ExtractionPolicy``,
``policy_digest``) without duplicating citation regex grammars:

- Federal Register full text (``federal_register_document_bodies.parquet``, optionally enriched
  from ``federal_register.parquet``) and Federal Register abstracts (``federal_register.parquet``)
- Regulations.gov dockets (``dockets.parquet``), rules/docket documents (``documents.parquet``),
  and public comments + derived attachment text (``comments.parquet`` or partitioned directory)
- GAO reports & major-rule records (``gao_reports.parquet``, keyed with
  ``spicy_regs.gao_citation_keys.citation_product_id``) and GAO legal decisions
  (``gao_decisions.parquet``)
- CRS reports & full PDF/HTML text (``crs_report_files.parquet`` joined with ``crs_reports.parquet``)
- Congressional hearing transcripts (``hearing_transcripts.parquet``) and committee reports
  (``committee_reports.parquet`` + ``report_sections.parquet``)

Use ``--selected-input-dir`` or repeat ``--selected-table TABLE=PATH`` for
native publication tables. Each approved cell has its own searchable text row,
with its parent key and exact indexed field path in the citation evidence.

Emits:
- ``documents.parquet``: SpicyEngine document rows with ``cited_reference`` (``VARCHAR[]``),
  ``citation_occurrences`` (``VARCHAR`` JSON), and ``citation_versions`` (``VARCHAR[]`` stamped
  with ``policy_digest``).
- ``passages.parquet``: SpicyEngine passage rows with passage-local ``cited_reference``
  (guaranteed subset of the parent document's ``cited_reference``) plus ``passage_fields``
  filter/date columns.
- ``dataset.json``: Strict SpicyEngine dataset manifest declaring ``cited_reference_coverage``
  (``"<kind>:*"`` for every scanned kind), ``fields.citation_occurrences``, and
  ``fields.citation_versions``.
- ``build_metadata.json``: Provenance, ``policy_digest``, rigor settings, and per-corpus counts.
- Optional ``--citation-triage-report <path>`` JSON: Opt-in structured miss-triage ledger
  (``record_misses=False`` with zero miss-collection overhead when omitted).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from bisect import bisect_right
from collections import deque
from collections import Counter
from collections.abc import Callable, Container, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from functools import lru_cache
from itertools import chain
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlencode

import pyarrow as pa
import pyarrow.parquet as pq
from spicy_docs_citations import BULK_CITATION_KINDS, find_public_law_citations
from spicy_docs_citations.bill_context import BillTitleIndex, bill_spans, listed_bill_occurrences
from spicy_docs_citations.bills import printed_hearing_congress
from spicy_docs_citations.source_segments import source_quote, validated_segments
from spicy_docs_citations.engine_evidence import (
    MAX_REFERENCES,
    MAX_ROW_BYTES,
    CitationMiss,
    DocumentCitationEvidence,
    ExtractionPolicy,
    compare_rigor_tiers,
    extract_document_citation_evidence,
    policy_digest,
    project_passage_citations,
)
from spicy_docs_citations.grammars.congressional import find_gao_decision_citations
from spicy_docs_citations.legislation import code_text_section_occurrences, senate_vote_nomination_occurrences

from spicy_regs.gao_citation_keys import citation_product_id
from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.ontology.agencies import (
    AGENCY_PROJECTION_SHA256,
    AGENCY_PROJECTION_UNRESOLVED_SHA256,
    projection_rows,
    unresolved_rows,
)
from spicy_regs.transforms._citation_workers import (
    DEFAULT_HALO_CHARS,
    LARGE_FIELD_CHUNK_THRESHOLD,
    WorkerActNames,
    extract_doc_batch_worker,
    extract_field_chunk_worker,
    init_citation_worker,
    plan_field_chunks,
)
from spicy_regs.transforms.citation_parent_dates import PARENT_DATES as ENACTED_PARENT_DATES
from spicy_regs.transforms.html_text import contiguous_html_quote_ranges, strip_html_xml
from spicy_regs.transforms.native_citation_cells import ROLES, CitationCell, iter_cells, record_id, selected_inputs
from spicy_regs.transforms.native_publication_fields import field_columns, field_values
from spicy_regs.transforms.search_hygiene import (
    CITATION_ROLE_COLUMNS,
    clean_bill_summary_html,
    clean_comment_body,
    clean_court_cluster_html,
    clean_court_opinion_markdown,
    clean_entity_prose,
    clean_unified_agenda_abstract,
    partition_citation_roles,
)
from spicy_regs.transforms.search_views import (
    DEFAULT_LONG_BODY_TEXT_STORAGE,
    VALID_TEXT_STORAGES,
    validate_text_storage,
)

if TYPE_CHECKING:
    from spicy_docs_citations.enacted_names import EnactedNameIndex

_DEFAULT_EXTRACT_DOCUMENT_CITATION_EVIDENCE = extract_document_citation_evidence

#: Supported CLI rigor tiers (diagnostic miss capture is enabled via ``--citation-triage-report``).
CLI_RIGOR_TIERS: tuple[str, ...] = ("strict", "balanced", "permissive")
DEFAULT_RIGOR = "balanced"

#: Environment variable overriding the default parallel worker count when ``workers`` is omitted.
WORKERS_ENV_VAR = "SPICY_REGS_CITATION_WORKERS"
#: Default upper bound for auto-selected worker processes to keep RSS tightly bounded.
DEFAULT_MAX_WORKERS = 4
#: Hard cap protecting against ``ProcessPoolExecutor`` worker-count explosion.
MAX_WORKERS = 16
#: Minimum total text characters before spawning worker processes for multi-doc small batches.
MIN_PARALLEL_BYTES = 128 * 1024
_MICROBATCH_SMALL_DOC_MAX_CHARS = 16_000
_MICROBATCH_TARGET_CHARS = 64_000
_MICROBATCH_MAX_DOCS = 32

#: SpicyEngine passage bounds mirrored from ``spicyengine.indexing.passages``.
PASSAGE_MAX_CHARS_LIMIT = 16_000
PASSAGE_MAX_EXCERPT_CHARS = 2_000
DEFAULT_PASSAGE_MAX_CHARS = 2_400
DEFAULT_PASSAGE_OVERLAP = 200
DEFAULT_EXCERPT_CHARS = 400
DEFAULT_TRIAGE_SAMPLE_LIMIT = 10

#: Maximum list length and element length enforced by ``spicyengine.indexing.dataset.validate_rows``.
MAX_FILTER_VALUES = 4_096
MAX_FILTER_VALUE_CHARS = 1_000
MAX_MEMBER_KEY_CHARS = 1_000

#: Parquet key-value metadata key stamping build provenance and ``policy_digest``.
ENGINE_CITATIONS_METADATA_KEY = "spicy_regs.engine_citations.v1"
#: Parquet footer metadata key tracking non-schema inputs that invalidate selective reuse.
ENGINE_CITATIONS_REUSE_METADATA_KEY = "spicy_regs.engine_citations.reuse.v1"
_MAX_TRACKED_EXTRA_OCCURRENCE_IDENTITIES = 1_000

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SOURCE_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_ISO_DATE_PREFIX_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")
_COURT_CITATION_SOURCES = frozenset(
    {"court_opinion_texts", "court_opinion_clusters", "court_parentheticals", "court_opinions"}
)
_REGULATORY_DOCKET = re.compile(
    r"(?P<agency>[A-Z][A-Z0-9]*)(?:[-_][A-Z][A-Z0-9]*)*"
    r"[-_](?:19|20)\d{2}(?:[-_][A-Z][A-Z0-9]*)*[-_]\d{4,}(?:[-_][A-Z]{1,3})?"
)
_REGULATIONS_GOV_DOCKET_URL = re.compile(
    r"https?://(?:www\.)?regulations\.gov/docket/\Z", re.IGNORECASE
)


@lru_cache(maxsize=1)
def _regulatory_docket_agencies() -> frozenset[str]:
    # Unresolved rows still identify publisher agency codes. Their uncertainty
    # concerns the crosswalk to other registries.
    return frozenset(
        str(row["source_value"])
        for row in (*projection_rows(), *unresolved_rows())
        if row["source_value_kind"] == "regulationsGovAgencyId"
    )


def _court_regulatory_docket(occurrence: Mapping[str, Any], text: str) -> bool:
    docket = occurrence["cited_reference"].removeprefix("docket_number:")
    start = occurrence["span_start"]
    printed_link = _REGULATIONS_GOV_DOCKET_URL.search(text, max(0, start - 48), start)
    published_form = _REGULATORY_DOCKET.fullmatch(docket)
    return (
        printed_link is not None
        or "_FRDOC_" in docket
        or (published_form is not None and published_form["agency"] in _regulatory_docket_agencies())
    )

# A state rule can cite either its governor's order or a presidential order.
_FEDERAL_ORDER_PREFIX = re.compile(
    r"(?:\b(?:federal|presidential|United States|U\.S\.)|"
    r"\bPresident(?: [A-Z][A-Za-z.’'-]*){0,4}[’']s)\s+$", re.IGNORECASE,
)
_FEDERAL_ORDER_SUFFIX = re.compile(
    r"\s*[,(/]?\s*(?:(?:issued|signed) by |of )(?:(?:the )?President of the United States|"
    r"President [A-Z][a-z]+)\b", re.IGNORECASE,
)


def _state_record_federal_order(occurrence: Mapping[str, Any], text: str) -> bool:
    start, end = occurrence["span_start"], occurrence["span_end"]
    return bool(_FEDERAL_ORDER_PREFIX.search(text[max(0, start - 96):start])
                or _FEDERAL_ORDER_SUFFIX.match(text, end))


#: Canonical SpicyRegs bulk-text corpora supported by this builder.
CORPORA: tuple[str, ...] = (
    "federal_register_bodies",
    "federal_register",
    "regulations_dockets",
    "regulations_documents",
    "regulations_comments",
    "gao_reports",
    "gao_decisions",
    "crs_reports",
    "hearing_transcripts",
    "committee_reports",
)
#: Lane B hygiene projection corpora added in Wave 2D.
LANE_B_CORPORA: tuple[str, ...] = (
    "unified_agenda",
    "bill_publisher_summaries",
    "uscode_sections",
    "court_opinions",
    "grants_opportunities",
)
#: Full set of corpora accepted by ``iter_selected_corpora`` and CLI ``--corpus``.
ALL_CORPORA: tuple[str, ...] = (*CORPORA, *LANE_B_CORPORA)
#: Default bounded Parquet row-group size (8 MiB uncompressed) for engine outputs.
DEFAULT_MAX_ROW_GROUP_BYTES = 8 * 1024 * 1024
#: Explicit column allowlist for ``uscode_edition_sections`` (never reads ``source_observation_json``).
USCODE_SECTION_READ_COLUMNS: tuple[str, ...] = (
    "observation_id",
    "edition_id",
    "source_kind",
    "native_identifier",
    "source_context",
    "body_text",
)

#: Exact Arrow schema for emitted SpicyEngine document Parquet shards.
DOCUMENT_SCHEMA = pa.schema(
    [
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("member_key", pa.string(), nullable=False),
        pa.field("title", pa.string(), nullable=True),
        pa.field("source_url", pa.string(), nullable=True),
        pa.field("identifiers", pa.list_(pa.string()), nullable=False),
        pa.field("summary", pa.string(), nullable=True),
        pa.field("body", pa.string(), nullable=True),
        pa.field("summary_sha256", pa.string(), nullable=True),
        pa.field("body_sha256", pa.string(), nullable=True),
        pa.field("page_offsets", pa.list_(pa.int32()), nullable=True),
        pa.field("agency_code", pa.list_(pa.string()), nullable=False),
        pa.field("document_type", pa.list_(pa.string()), nullable=False),
        pa.field("docket_id", pa.list_(pa.string()), nullable=False),
        pa.field("rin", pa.list_(pa.string()), nullable=False),
        pa.field("corpus", pa.list_(pa.string()), nullable=False),
        pa.field("document_date", pa.date32(), nullable=True),
        pa.field("cited_reference", pa.list_(pa.string()), nullable=False),
        pa.field("cited_defining", pa.list_(pa.string()), nullable=False),
        pa.field("cited_value", pa.list_(pa.string()), nullable=False),
        pa.field("cited_amending", pa.list_(pa.string()), nullable=False),
        pa.field("cited_guard", pa.list_(pa.string()), nullable=False),
        pa.field("citation_occurrences", pa.string(), nullable=False),
        pa.field("citation_versions", pa.list_(pa.string()), nullable=False),
        pa.field("source_table", pa.string()),
        pa.field("source_record_id", pa.string()),
        pa.field("source_field_path", pa.string()),
        pa.field("source_role", pa.string()),
    ]
)

#: Exact Arrow schema for emitted SpicyEngine passage Parquet shards (pre-embedding / keyword+filter layout).
PASSAGE_SCHEMA = pa.schema(
    [
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("member_key", pa.string(), nullable=False),
        pa.field("source_field", pa.string(), nullable=False),
        pa.field("char_start", pa.int32(), nullable=False),
        pa.field("char_end", pa.int32(), nullable=False),
        pa.field("excerpt", pa.string(), nullable=False),
        pa.field("page", pa.int32(), nullable=True),
        pa.field("page_at", pa.int32(), nullable=True),
        pa.field("text", pa.string(), nullable=False),
        pa.field("cited_reference", pa.list_(pa.string()), nullable=False),
        pa.field("agency_code", pa.list_(pa.string()), nullable=False),
        pa.field("corpus", pa.list_(pa.string()), nullable=False),
        pa.field("document_date", pa.date32(), nullable=True),
    ]
)

#: Passage filter/date declarations matching SpicyEngine ``passage_fields`` for ``PASSAGE_SCHEMA``.
PASSAGE_FIELDS_DECLARATION: dict[str, list[str]] = {
    "filters": ["cited_reference", "agency_code", "corpus"],
    "dates": ["document_date"],
}


@dataclass(frozen=True, slots=True)
class SourceDocument:
    """Normalized bulk-text document ready for ``engine_evidence`` extraction and passage chunking."""

    source_id: str
    member_key: str
    title: str | None = None
    source_url: str | None = None
    identifiers: tuple[str, ...] = ()
    summary: str | None = None
    body: str | None = None
    page_offsets: tuple[int, ...] | None = None
    agency_code: tuple[str, ...] = ()
    document_type: tuple[str, ...] = ()
    docket_id: tuple[str, ...] = ()
    rin: tuple[str, ...] = ()
    corpus: tuple[str, ...] = ()
    document_date: date | None = None
    document_congress: int | None = None
    extra_occurrences: tuple[Mapping[str, Any], ...] = ()
    native_cell: CitationCell | None = None
    source_table: str | None = None
    source_record_id: str | None = None
    source_field_path: str | None = None
    source_role: str | None = None
    field_provenance: Mapping[str, Mapping[str, str]] | None = None


@dataclass(frozen=True, slots=True)
class EngineBuildResult:
    """Paths and summary statistics returned by :func:`build_engine_citations`."""

    documents_path: Path
    passages_path: Path | None
    dataset_manifest_path: Path
    metadata_path: Path
    triage_report_path: Path | None
    policy_digest: str
    cited_reference_coverage: tuple[str, ...]
    document_count: int
    passage_count: int
    cited_document_count: int
    reused_document_count: int
    truncated_document_count: int
    total_occurrences: int
    total_misses: int
    by_corpus: dict[str, dict[str, int]]


_COMMITTEE_SYSTEM_CODE_RE = re.compile(r"^[HSJ][A-Z]{2,3}\d{2}$")


def _source_document_context(doc: SourceDocument) -> Any | None:
    """Build a fail-closed DocumentContext from SourceDocument metadata (date, agencies, committees, dockets, RINs)."""
    from spicy_docs_citations import DocumentContext

    committees: list[str] = []
    agencies: list[str] = []
    for raw in doc.agency_code:
        tok = raw.strip().upper()
        if not tok:
            continue
        if _COMMITTEE_SYSTEM_CODE_RE.fullmatch(tok):
            committees.append(tok)
        elif tok not in {"GAO", "CRS"}:
            agencies.append(tok)
    if (
        doc.document_date is None
        and not committees
        and not agencies
        and not doc.docket_id
        and not doc.rin
    ):
        return None
    try:
        return DocumentContext(
            document_date=doc.document_date,
            committee_keys=tuple(committees),
            agency_codes=tuple(agencies),
            known_dockets=tuple(doc.docket_id),
            known_rins=tuple(doc.rin),
        )
    except (TypeError, ValueError):
        return None


def _compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    if "\x00" in text:
        text = text.replace("\x00", "")
    return text if text.strip() else None


def _clean_short(value: Any, *, max_len: int = MAX_FILTER_VALUE_CHARS) -> str | None:
    if value is None:
        return None
    text = str(value).replace("\x00", "").strip()
    if not text:
        return None
    if len(text) > max_len:
        text = text[:max_len].strip()
    return text or None


def _clean_keywords(values: Iterable[Any]) -> tuple[str, ...]:
    cleaned: set[str] = set()
    for value in values:
        if value is None:
            continue
        if isinstance(value, (list, tuple, set, frozenset)):
            for nested in value:
                item = _clean_short(nested)
                if item is not None:
                    cleaned.add(item)
            continue
        item = _clean_short(value)
        if item is not None:
            cleaned.add(item)
    ordered = sorted(cleaned)
    if len(ordered) > MAX_FILTER_VALUES:
        ordered = ordered[:MAX_FILTER_VALUES]
    return tuple(ordered)


def _parse_date(value: Any) -> date | None:
    if value is None:
        return None
    if type(value) is date:
        return value
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, str):
        match = _ISO_DATE_PREFIX_RE.match(value.strip())
        if match is not None:
            try:
                return date.fromisoformat(match.group(1))
            except ValueError:
                return None
    return None


def _parse_congress(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if 1 <= value <= 200 else None
    text = str(value).strip()
    if text.isdigit():
        num = int(text)
        return num if 1 <= num <= 200 else None
    return None


def resolve_workers(workers: int | None = None) -> int:
    """Resolve and validate bounded worker count from explicit arg, env override, or CPU count."""
    if workers is not None:
        if type(workers) is not int or workers < 1:
            raise ValueError(f"workers must be a positive integer, got {workers!r}")
        return min(workers, MAX_WORKERS)
    raw_env = os.environ.get(WORKERS_ENV_VAR)
    if raw_env is not None and raw_env.strip():
        try:
            parsed = int(raw_env.strip())
        except ValueError as exc:
            raise ValueError(f"{WORKERS_ENV_VAR} must be a positive integer, got {raw_env!r}") from exc
        if parsed < 1:
            raise ValueError(f"{WORKERS_ENV_VAR} must be a positive integer, got {raw_env!r}")
        return min(parsed, MAX_WORKERS)
    return min(DEFAULT_MAX_WORKERS, max(1, os.cpu_count() or 1))


def _truncate_utf8_with_len(text: str, max_bytes: int) -> tuple[str, int, bool]:
    """Truncate ``text`` cleanly on a Unicode boundary and return ``(text, utf8_bytes, did_cut)``."""
    if max_bytes <= 0:
        return "", 0, bool(text)
    if text.isascii():
        n = len(text)
        if n <= max_bytes:
            return text, n, False
        return text[:max_bytes], max_bytes, True
    encoded = text.encode("utf-8")
    enc_len = len(encoded)
    if enc_len <= max_bytes:
        return text, enc_len, False
    cut = max_bytes
    if cut < enc_len and (encoded[cut] & 0xC0) == 0x80:
        while cut > 0 and (encoded[cut - 1] & 0xC0) == 0x80:
            cut -= 1
        if cut > 0:
            cut -= 1
    return encoded[:cut].decode("utf-8"), cut, True


def _truncate_utf8(text: str, max_bytes: int) -> tuple[str, bool]:
    """Truncate ``text`` cleanly on a Unicode character boundary to at most ``max_bytes`` UTF-8 bytes."""
    truncated, _utf8_len, did_cut = _truncate_utf8_with_len(text, max_bytes)
    return truncated, did_cut


def _sha256_text(text: str | None) -> str | None:
    if text is None:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@lru_cache(maxsize=4)
def _load_refspec_act_names_cached(
    parquet_path_str: str,
    mtime_ns: int,
    size: int,
    expected_pin: str,
    reviewed_aliases: tuple[tuple[str, str], ...],
) -> tuple[frozenset[str], str]:
    del mtime_ns, size  # Cache invalidation keys from os.stat.
    from spicy_regs.ontology.act_resolution import ActIndex, normalize_popular_name

    raw_bytes = Path(parquet_path_str).read_bytes()
    actual_pin = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
    if actual_pin != expected_pin:
        raise ValueError(
            f"Pinned usc-popular-names.parquet drifted: expected={expected_pin}, observed={actual_pin}"
        )
    table = pq.read_table(
        pa.BufferReader(raw_bytes),
        columns=["name_key", "see_also_key", "content_type", "table3_key"],
    )
    table3_keys: dict[str, str | None] = {}
    alias_names: set[str] = set()
    for name_key, see_also_key, content_type, table3_key in zip(
        table["name_key"].to_pylist(),
        table["see_also_key"].to_pylist(),
        table["content_type"].to_pylist(),
        table["table3_key"].to_pylist(),
        strict=True,
    ):
        name = normalize_popular_name(name_key)
        if see_also_key:
            alias_names.add(name)
        if content_type == "cite" and table3_key:
            if table3_keys.setdefault(name, table3_key) != table3_key:
                table3_keys[name] = None
    reviewed = {alias for alias, target in reviewed_aliases if target in table3_keys}
    # Match the existing act resolver's trailing-year rule. An annual series
    # with multiple matching acts cannot supply a year to an undated title.
    index = ActIndex(table3_key_by_name=table3_keys)
    unique_year_stems = {stem for stem, candidates in index.acts_supplying_year.items() if len(candidates) == 1}
    indexed_title_variants = set(index.indexed_title_variants)
    names = frozenset(table3_keys.keys() | alias_names | reviewed | unique_year_stems | indexed_title_variants)
    if not names:
        raise ValueError(f"Pinned usc-popular-names.parquet contained no usable act names: {parquet_path_str}")
    digest_payload = {
        "popular_names_pin": expected_pin,
        "reviewed_aliases": [[alias, target] for alias, target in reviewed_aliases],
        "unique_year_stems": sorted(unique_year_stems),
        "indexed_title_variants": sorted(indexed_title_variants),
        "count": len(names),
    }
    digest = "sha256:" + hashlib.sha256(_compact_json(digest_payload).encode("utf-8")).hexdigest()
    return names, digest


def load_refspec_act_names() -> tuple[frozenset[str] | None, str | None]:
    """Load RefSpec popular act names and a deterministic content digest when available.

    Returns ``(None, None)`` only when the RefSpec ontology module or vendored Parquet file
    is absent. Raises fail-closed if the SHA-256 pin is missing, drifted, or the Parquet is
    corrupt/empty so silent ``vocab -> prose`` downgrades never occur.
    """
    try:
        from spicy_regs.ontology import act_resolution
    except ImportError:
        return None, None

    parquet_path = Path(act_resolution.VENDORED_ACT_INDEX_DIR) / "usc-popular-names.parquet"
    try:
        stat = parquet_path.stat()
    except FileNotFoundError:
        return None, None

    pins = act_resolution.act_resolution_pins()
    expected_pin = pins.get("usc-popular-names.parquet")
    if not isinstance(expected_pin, str) or not expected_pin:
        raise ValueError("Missing SHA-256 pin for usc-popular-names.parquet in act_resolution_pins()")
    reviewed_aliases = tuple(sorted(act_resolution.REVIEWED_ACT_ALIASES.items()))
    return _load_refspec_act_names_cached(
        str(parquet_path),
        stat.st_mtime_ns,
        stat.st_size,
        expected_pin,
        reviewed_aliases,
    )


def cited_reference_coverage_for_kinds(kinds: Sequence[str] = BULK_CITATION_KINDS) -> tuple[str, ...]:
    """Return canonical SpicyEngine kind-level wildcard coverage targets (``'<kind>:*'``)."""
    return tuple(f"{kind}:*" for kind in dict.fromkeys(kinds))


def build_dataset_manifest(
    documents_parquet: Path | str,
    *,
    release_id: str,
    kinds: Sequence[str] = BULK_CITATION_KINDS,
    label: str = "SpicyRegs Bulk Text",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
) -> dict[str, Any]:
    """Build a strict SpicyEngine dataset manifest matching ``spicyengine.indexing.dataset.manifest``."""
    storage = validate_text_storage(text_storage)
    parquet_str = str(Path(documents_parquet).resolve())
    return {
        "input": {"parquet": parquet_str},
        "label": label,
        "release_id": release_id,
        "text_storage": storage,
        "fields": {
            "title": "title",
            "url": "source_url",
            "identifiers": "identifiers",
            "text": ["summary", "body"],
            "source_digests": {"summary": "summary_sha256", "body": "body_sha256"},
            "page_offsets": {"body": "page_offsets"},
            "date_default": "document_date",
            "citation_occurrences": "citation_occurrences",
            "citation_versions": "citation_versions",
            "citation_roles": dict(CITATION_ROLE_COLUMNS),
            "labels": {
                "cited_reference": "Cited references",
                "agency_code": "Agency",
                "document_type": "Document type",
                "docket_id": "Docket",
                "rin": "RIN",
                "corpus": "Corpus",
                "document_date": "Document date",
            },
        },
        "cited_reference_coverage": list(cited_reference_coverage_for_kinds(kinds)),
    }


def _iter_parquet_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    if path.is_dir():
        return sorted(p for p in path.rglob("*.parquet") if p.is_file() and not p.name.startswith("."))
    return []


def _iter_parquet_rows(path: Path, *, columns: Sequence[str] | None = None, batch_size: int = 1024) -> Iterator[dict[str, Any]]:
    for parquet_path in _iter_parquet_files(path):
        pf = pq.ParquetFile(parquet_path)
        available = set(pf.schema_arrow.names)
        selected = [col for col in columns if col in available] if columns is not None else None
        for batch in pf.iter_batches(batch_size=batch_size, columns=selected):
            yield from batch.to_pylist()


def _safe_member_key(raw: str, seen: set[str], fallback_suffix: str = "") -> str:
    cleaned = raw.replace("\x00", "").strip()
    if not cleaned:
        cleaned = "row"
    if len(cleaned) > MAX_MEMBER_KEY_CHARS:
        digest = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:16]
        cleaned = f"{cleaned[: MAX_MEMBER_KEY_CHARS - 17]}:{digest}"
    candidate = cleaned
    if candidate in seen and fallback_suffix:
        suffix = fallback_suffix.replace("\x00", "").strip()
        if suffix:
            combined = f"{cleaned}@{suffix}"
            if len(combined) > MAX_MEMBER_KEY_CHARS:
                digest = hashlib.sha256(combined.encode("utf-8")).hexdigest()[:16]
                combined = f"{cleaned[: MAX_MEMBER_KEY_CHARS - 17]}:{digest}"
            candidate = combined
    counter = 2
    while candidate in seen:
        suffix = f"#{counter}"
        candidate = f"{cleaned[: MAX_MEMBER_KEY_CHARS - len(suffix)]}{suffix}"
        counter += 1
    seen.add(candidate)
    return candidate


# --------------------------------------------------------------------------- #
# Per-corpus readers -> normalized SourceDocument iterators
# --------------------------------------------------------------------------- #


@dataclass
class LegacyCitationCoverage:
    """Match a legacy scan to the same native record, path and searchable text."""

    tables: frozenset[str]
    cells: set[bytes] = field(default_factory=set)

    @staticmethod
    def key(table: str, identity: str, source_field: str, text: str) -> bytes:
        return hashlib.sha256(_compact_json((table, identity, source_field, _sha256_text(text))).encode()).digest()

    def admit(self, table: str, row: Mapping, fields: Mapping[str, str | None]) -> str | None:
        if table not in self.tables:
            return None
        try:
            identity = record_id(table, row)
        except ValueError:
            # An older legacy row can still be read under its ordinary key.
            return None
        for source_field, searchable in fields.items():
            if searchable is not None and searchable == row.get(source_field):
                self.cells.add(self.key(table, identity, source_field, searchable))
        return identity

    def contains(self, cell: CitationCell) -> bool:
        return self.key(cell.table, cell.record_id, cell.field_path, cell.text) in self.cells


def iter_federal_register_bodies(
    bodies_path: Path,
    *,
    federal_register_path: Path | None = None,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``federal_register_document_bodies.parquet``, optionally joining metadata from ``federal_register.parquet``."""
    fr_meta: dict[tuple[str, date | None], dict[str, Any]] = {}
    if federal_register_path is not None and federal_register_path.exists():
        fr_cols = (
            "document_number",
            "publication_date",
            "abstract",
            "agency_slugs",
            "docket_ids",
            "regulation_id_numbers",
            "html_url",
            "pdf_url",
        )
        for row in _iter_parquet_rows(federal_register_path, columns=fr_cols):
            doc_num = _clean_short(row.get("document_number"))
            if doc_num is None:
                continue
            fr_meta[(doc_num, _parse_date(row.get("publication_date")))] = row

    seen: set[str] = set()
    emitted = 0
    cols = (
        "document_number",
        "publication_date",
        "document_type",
        "title",
        "source_record_id",
        "body_status",
        "body_url",
        "body_text",
        "page_offsets",
    )
    for row in _iter_parquet_rows(bodies_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        doc_num = _clean_short(row.get("document_number"))
        pub_date = _parse_date(row.get("publication_date"))
        raw_key = _clean_short(row.get("source_record_id")) or (
            f"{doc_num}@{pub_date.isoformat()}" if doc_num and pub_date else (doc_num or "")
        )
        if not raw_key:
            continue
        meta = fr_meta.get((doc_num, pub_date), {}) if doc_num else {}
        title = _clean_text(row.get("title"))
        summary = _clean_text(meta.get("abstract"))
        body = _clean_text(row.get("body_text")) if row.get("body_status") in (None, "acquired") else None
        title_fallback = body is None and summary is None
        if title_fallback:
            summary = title
        if coverage is not None:
            coverage.admit("federal_register_document_bodies", row, {
                "body_text": body, "title": summary if title_fallback else None,
            })
            if summary is not None and not title_fallback:
                coverage.admit("federal_register", meta, {"abstract": summary})
        raw_offsets = row.get("page_offsets")
        page_offsets = tuple(int(x) for x in raw_offsets) if isinstance(raw_offsets, list) and raw_offsets else None
        docket_ids = _clean_keywords(meta.get("docket_ids") or ())
        rins = _clean_keywords(meta.get("regulation_id_numbers") or ())
        agencies = _clean_keywords(meta.get("agency_slugs") or ())
        identifiers = _clean_keywords((doc_num, *docket_ids, *rins))
        source_url = _clean_short(meta.get("html_url")) or _clean_short(row.get("body_url")) or _clean_short(meta.get("pdf_url"))
        yield SourceDocument(
            source_id="federal_register_bodies",
            member_key=_safe_member_key(raw_key, seen),
            title=title,
            source_url=source_url,
            identifiers=identifiers,
            summary=summary,
            body=body,
            page_offsets=page_offsets,
            agency_code=agencies,
            document_type=_clean_keywords((row.get("document_type"),)),
            docket_id=docket_ids,
            rin=rins,
            corpus=("federal_register_bodies",),
            document_date=pub_date,
        )
        emitted += 1


def iter_federal_register(
    fr_path: Path, *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``federal_register.parquet`` metadata/abstract rows into ``SourceDocument`` items."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "document_number",
        "publication_date",
        "document_type",
        "title",
        "abstract",
        "action",
        "disposition_notes",
        "executive_order_notes",
        "agency_slugs",
        "docket_ids",
        "regulation_id_numbers",
        "rin",
        "html_url",
        "body_html_url",
        "pdf_url",
    )
    for row in _iter_parquet_rows(fr_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        doc_num = _clean_short(row.get("document_number"))
        if not doc_num:
            continue
        pub_date = _parse_date(row.get("publication_date"))
        raw_key = f"{doc_num}@{pub_date.isoformat()}" if pub_date else doc_num
        title = _clean_text(row.get("title"))
        summary = _clean_text(row.get("abstract"))
        notes = [p for p in (_clean_text(row.get("action")), _clean_text(row.get("disposition_notes")), _clean_text(row.get("executive_order_notes"))) if p]
        body = "\n\n".join(notes) if notes else None
        if coverage is not None:
            coverage.admit("federal_register", row, {
                "abstract": summary,
                "action": _clean_text(row.get("action")),
                "disposition_notes": _clean_text(row.get("disposition_notes")),
                "executive_order_notes": _clean_text(row.get("executive_order_notes")),
                "title": title if summary is None and body is None else None,
            })
        if summary is None and body is None and title is not None:
            summary = title
        docket_ids = _clean_keywords(row.get("docket_ids") or ())
        rins = _clean_keywords((row.get("rin"), *(row.get("regulation_id_numbers") or ())))
        agencies = _clean_keywords(row.get("agency_slugs") or ())
        identifiers = _clean_keywords((doc_num, *docket_ids, *rins))
        source_url = _clean_short(row.get("html_url")) or _clean_short(row.get("body_html_url")) or _clean_short(row.get("pdf_url"))
        yield SourceDocument(
            source_id="federal_register",
            member_key=_safe_member_key(raw_key, seen),
            title=title,
            source_url=source_url,
            identifiers=identifiers,
            summary=summary,
            body=body,
            agency_code=agencies,
            document_type=_clean_keywords((row.get("document_type"),)),
            docket_id=docket_ids,
            rin=rins,
            corpus=("federal_register",),
            document_date=pub_date,
        )
        emitted += 1


def iter_regulations_dockets(
    dockets_path: Path, *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read Regulations.gov ``dockets.parquet`` rows."""
    seen: set[str] = set()
    emitted = 0
    cols = ("docket_id", "agency_code", "title", "docket_type", "modify_date", "abstract", "rin")
    for row in _iter_parquet_rows(dockets_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        docket_id = _clean_short(row.get("docket_id"))
        if not docket_id:
            continue
        title = _clean_text(row.get("title"))
        abstract = _clean_text(row.get("abstract"))
        summary = abstract or title
        if coverage is not None:
            coverage.admit("dockets", row, {"abstract": abstract, "title": title if abstract is None else None})
        rins = _clean_keywords((row.get("rin"),))
        yield SourceDocument(
            source_id="regulations_dockets",
            member_key=_safe_member_key(docket_id, seen),
            title=title,
            source_url=f"https://www.regulations.gov/docket/{docket_id}",
            identifiers=_clean_keywords((docket_id, *rins)),
            summary=summary,
            body=None,
            agency_code=_clean_keywords((row.get("agency_code"),)),
            document_type=_clean_keywords((row.get("docket_type"),)),
            docket_id=(docket_id,),
            rin=rins,
            corpus=("regulations_dockets",),
            document_date=_parse_date(row.get("modify_date")),
        )
        emitted += 1


def iter_regulations_documents(
    documents_path: Path, *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read Regulations.gov ``documents.parquet`` (rules, proposed rules, supporting docket documents)."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "document_id",
        "docket_id",
        "agency_code",
        "title",
        "document_type",
        "posted_date",
        "modify_date",
        "fr_doc_num",
        "additional_rins",
        "text_content",
        "file_url",
    )
    for row in _iter_parquet_rows(documents_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        doc_id = _clean_short(row.get("document_id"))
        if not doc_id:
            continue
        title = _clean_text(row.get("title"))
        body = _clean_text(row.get("text_content"))
        summary = title if body is None else None
        if coverage is not None:
            coverage.admit("documents", row, {"text_content": body, "title": summary})
        docket_id = _clean_short(row.get("docket_id"))
        fr_doc = _clean_short(row.get("fr_doc_num"))
        rins = _clean_keywords(row.get("additional_rins") or ())
        yield SourceDocument(
            source_id="regulations_documents",
            member_key=_safe_member_key(doc_id, seen),
            title=title,
            source_url=f"https://www.regulations.gov/document/{doc_id}",
            identifiers=_clean_keywords((doc_id, docket_id, fr_doc, *rins)),
            summary=summary,
            body=body,
            agency_code=_clean_keywords((row.get("agency_code"),)),
            document_type=_clean_keywords((row.get("document_type"),)),
            docket_id=(docket_id,) if docket_id else (),
            rin=rins,
            corpus=("regulations_documents",),
            document_date=_parse_date(row.get("posted_date")) or _parse_date(row.get("modify_date")),
        )
        emitted += 1


def iter_regulations_comments(comments_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
    """Read Regulations.gov ``comments.parquet`` (or partitioned directory) inline & derived attachment text."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "comment_id",
        "docket_id",
        "comment_on_document_id",
        "agency_code",
        "title",
        "comment",
        "comment_text",
        "text_content",
        "document_type",
        "subtype",
        "posted_date",
        "receive_date",
        "modify_date",
    )
    for row in _iter_parquet_rows(comments_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        comment_id = _clean_short(row.get("comment_id"))
        if not comment_id:
            continue
        title = _clean_text(row.get("title"))
        summary = clean_comment_body(row.get("comment_text"), row.get("comment"))
        body = _clean_text(row.get("text_content"))
        if summary is None and body is None and title is not None:
            summary = title
        docket_id = _clean_short(row.get("docket_id"))
        target_doc = _clean_short(row.get("comment_on_document_id"))
        doc_date = (
            _parse_date(row.get("posted_date"))
            or _parse_date(row.get("receive_date"))
            or _parse_date(row.get("modify_date"))
        )
        yield SourceDocument(
            source_id="regulations_comments",
            member_key=_safe_member_key(comment_id, seen),
            title=title,
            source_url=f"https://www.regulations.gov/comment/{comment_id}",
            identifiers=_clean_keywords((comment_id, docket_id, target_doc)),
            summary=summary,
            body=body,
            agency_code=_clean_keywords((row.get("agency_code"),)),
            document_type=_clean_keywords((row.get("document_type"), row.get("subtype"))),
            docket_id=(docket_id,) if docket_id else (),
            rin=(),
            corpus=("regulations_comments",),
            document_date=doc_date,
        )
        emitted += 1


def _gao_report_identifiers(row: Mapping[str, Any]) -> tuple[str, ...]:
    product = row.get("citation_product_id")
    if product is None:
        product = citation_product_id(row)
    return _clean_keywords((product, row.get("report_number"), row.get("report_id")))


def iter_gao_reports(
    gao_reports_path: Path, *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``gao_reports.parquet`` using ``gao_citation_keys.citation_product_id`` for GAO identifier alignment."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "report_id",
        "report_number",
        "citation_product_id",
        "title",
        "abstract",
        "body_text",
        "text_content",
        "report_type",
        "product_type",
        "published_date",
        "agencies",
        "url",
        "major_rule_agency",
        "major_rule_rins",
    )
    for row in _iter_parquet_rows(gao_reports_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        report_id = _clean_short(row.get("report_id"))
        if not report_id:
            continue
        title = _clean_text(row.get("title"))
        summary = clean_entity_prose(_clean_text(row.get("abstract"))) or None
        body = _clean_text(row.get("body_text")) or _clean_text(row.get("text_content"))
        if coverage is not None:
            body_field = "body_text" if _clean_text(row.get("body_text")) is not None else "text_content"
            coverage.admit("gao_reports", row, {
                "abstract": summary, body_field: body, "title": title if summary is None and body is None else None,
            })
        if summary is None and body is None and title is not None:
            summary = title
        rins = _clean_keywords(row.get("major_rule_rins") or ())
        identifiers = _clean_keywords((*_gao_report_identifiers(row), *rins))
        agencies = _clean_keywords((*(row.get("agencies") or ()), row.get("major_rule_agency")))
        yield SourceDocument(
            source_id="gao_reports",
            member_key=_safe_member_key(report_id, seen),
            title=title,
            source_url=_clean_short(row.get("url")),
            identifiers=identifiers,
            summary=summary,
            body=body,
            agency_code=agencies,
            document_type=_clean_keywords((row.get("report_type"), row.get("product_type"))),
            docket_id=(),
            rin=rins,
            corpus=("gao_reports",),
            document_date=_parse_date(row.get("published_date")),
        )
        emitted += 1


def iter_gao_decisions(
    gao_decisions_path: Path, *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``gao_decisions.parquet`` rows."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "decision_number",
        "b_numbers",
        "decision_type",
        "title",
        "url",
        "released_date",
        "decided_date",
        "body_text",
        "text_content",
    )
    for row in _iter_parquet_rows(gao_decisions_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        decision_number = _clean_short(row.get("decision_number"))
        if not decision_number:
            continue
        title = _clean_text(row.get("title"))
        body = _clean_text(row.get("body_text")) or _clean_text(row.get("text_content"))
        summary = title if body is None else None
        if coverage is not None:
            body_field = "body_text" if _clean_text(row.get("body_text")) is not None else "text_content"
            coverage.admit("gao_decisions", row, {body_field: body, "title": summary})
        identifiers = _clean_keywords((decision_number, *(row.get("b_numbers") or ())))
        yield SourceDocument(
            source_id="gao_decisions",
            member_key=_safe_member_key(decision_number, seen),
            title=title,
            source_url=_clean_short(row.get("url")),
            identifiers=identifiers,
            summary=summary,
            body=body,
            agency_code=("GAO",),
            document_type=_clean_keywords((row.get("decision_type"),)),
            docket_id=(),
            rin=(),
            corpus=("gao_decisions",),
            document_date=_parse_date(row.get("decided_date")) or _parse_date(row.get("released_date")),
        )
        emitted += 1


def iter_crs_reports(
    *,
    crs_reports_path: Path | None = None,
    crs_report_files_path: Path | None = None,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read CRS report full text (``crs_report_files.parquet``) and/or metadata (``crs_reports.parquet``)."""
    # Keep latest revision metadata per report_id from crs_reports.parquet when available.
    meta_by_id: dict[str, dict[str, Any]] = {}
    if crs_reports_path is not None and crs_reports_path.exists():
        meta_cols = ("report_id", "title", "report_type", "status", "published_date", "update_date", "summary", "url")
        for row in _iter_parquet_rows(crs_reports_path, columns=meta_cols):
            report_id = _clean_short(row.get("report_id"))
            if not report_id:
                continue
            prev = meta_by_id.get(report_id)
            curr_upd = str(row.get("update_date") or "")
            prev_upd = str(prev.get("update_date") or "") if prev is not None else ""
            if prev is None or curr_upd >= prev_upd:
                meta_by_id[report_id] = row

    seen: set[str] = set()
    emitted = 0
    seen_reports_from_files: set[str] = set()
    if crs_report_files_path is not None and crs_report_files_path.exists():
        file_cols = (
            "report_id",
            "metadata_update_date",
            "rendition",
            "publisher_version",
            "source_url",
            "resolved_url",
            "text_content",
            "text_state",
            "association_receipt_sha256",
        )
        for row in _iter_parquet_rows(crs_report_files_path, columns=file_cols):
            if limit is not None and emitted >= limit:
                break
            report_id = _clean_short(row.get("report_id"))
            if not report_id:
                continue
            meta = meta_by_id.get(report_id, {})
            title = _clean_text(meta.get("title")) or report_id
            summary = _clean_text(meta.get("summary"))
            body = _clean_text(row.get("text_content"))
            if coverage is not None:
                coverage.admit("crs_report_files", row, {"text_content": body})
                coverage.admit("crs_reports", meta, {"summary": summary, "title": title if summary is None and body is None else None})
            if summary is None and body is None:
                summary = title
            rendition = _clean_short(row.get("rendition")) or "file"
            version_tag = _clean_short(row.get("publisher_version")) or _clean_short(row.get("metadata_update_date")) or ""
            raw_key = f"{report_id}:{rendition}" + (f":{version_tag}" if version_tag else "")
            source_url = (
                _clean_short(row.get("resolved_url"))
                or _clean_short(row.get("source_url"))
                or _clean_short(meta.get("url"))
            )
            doc_date = (
                _parse_date(meta.get("published_date"))
                or _parse_date(meta.get("update_date"))
                or _parse_date(row.get("metadata_update_date"))
            )
            seen_reports_from_files.add(report_id)
            yield SourceDocument(
                source_id="crs_reports",
                member_key=_safe_member_key(raw_key, seen),
                title=title,
                source_url=source_url,
                identifiers=_clean_keywords((report_id,)),
                summary=summary,
                body=body,
                agency_code=("CRS",),
                document_type=_clean_keywords((meta.get("report_type"), rendition)),
                docket_id=(),
                rin=(),
                corpus=("crs_reports",),
                document_date=doc_date,
            )
            emitted += 1

    # Emit metadata-only CRS reports that did not already have a full-text file row.
    for report_id, meta in sorted(meta_by_id.items()):
        if limit is not None and emitted >= limit:
            break
        if report_id in seen_reports_from_files:
            continue
        title = _clean_text(meta.get("title")) or report_id
        abstract = _clean_text(meta.get("summary"))
        summary = abstract or title
        if coverage is not None:
            coverage.admit("crs_reports", meta, {"summary": abstract, "title": title if abstract is None else None})
        doc_date = _parse_date(meta.get("published_date")) or _parse_date(meta.get("update_date"))
        yield SourceDocument(
            source_id="crs_reports",
            member_key=_safe_member_key(report_id, seen),
            title=title,
            source_url=_clean_short(meta.get("url")),
            identifiers=_clean_keywords((report_id,)),
            summary=summary,
            body=None,
            agency_code=("CRS",),
            document_type=_clean_keywords((meta.get("report_type"),)),
            docket_id=(),
            rin=(),
            corpus=("crs_reports",),
            document_date=doc_date,
        )
        emitted += 1


def iter_hearing_transcripts(
    hearings_path: Path, *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``hearing_transcripts.parquet`` rows."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "package_id",
        "congress",
        "hearing_type",
        "chamber",
        "title",
        "date_issued",
        "held_date",
        "last_modified",
        "body_version_id",
        "event_id",
        "mods_event_id",
        "committee_system_codes",
        "body_text",
        "page_offsets",
    )
    for row in _iter_parquet_rows(hearings_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        package_id = _clean_short(row.get("package_id"))
        if not package_id:
            continue
        title = _clean_text(row.get("title"))
        body = _clean_text(row.get("body_text"))
        summary = title if body is None else None
        raw_offsets = row.get("page_offsets")
        page_offsets = tuple(int(x) for x in raw_offsets) if isinstance(raw_offsets, list) and raw_offsets else None
        last_mod = _clean_short(row.get("last_modified")) or ""
        member_key = _safe_member_key(package_id, seen, fallback_suffix=last_mod)
        cell = None
        if coverage is not None:
            path, text = ("body_text", body) if body is not None else ("title", summary)
            identity = coverage.admit("hearing_transcripts", row, {path: text})
            if identity is not None and text is not None and row.get(path) == text:
                cell = CitationCell("hearing_transcripts", identity, path, ROLES["hearing_transcripts", path], True, text, row)
        yield SourceDocument(
            source_id="hearing_transcripts",
            member_key=member_key,
            title=title,
            source_url=f"https://www.govinfo.gov/app/details/{package_id}",
            identifiers=_clean_keywords((package_id, row.get("event_id"), row.get("mods_event_id"))),
            summary=summary,
            body=body,
            page_offsets=page_offsets,
            agency_code=_clean_keywords(row.get("committee_system_codes") or ()),
            document_type=_clean_keywords((row.get("hearing_type"), row.get("chamber"))),
            docket_id=(),
            rin=(),
            corpus=("hearing_transcripts",),
            document_date=_parse_date(row.get("held_date")) or _parse_date(row.get("date_issued")),
            document_congress=_parse_congress(row.get("congress")),
            native_cell=cell,
        )
        emitted += 1


def iter_committee_reports(
    *,
    committee_reports_path: Path | None = None,
    report_sections_path: Path | None = None,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read committee reports and reconstruct the latest held body per report part."""
    sections_by_key: dict[tuple[str, str], tuple[str, list[tuple[int, str | None, str, dict[str, Any] | None]]]] = {}
    if report_sections_path is not None and report_sections_path.exists():
        sec_cols = ("package_id", "part_id", "last_modified", "seq", "heading", "body")
        for row in _iter_parquet_rows(report_sections_path, columns=sec_cols):
            pkg = _clean_short(row.get("package_id"))
            body_part = _clean_text(row.get("body"))
            if not pkg or not body_part:
                continue
            part = _clean_short(row.get("part_id")) or ""
            key = (pkg, part)
            revision = _clean_short(row.get("last_modified")) or ""
            selected = sections_by_key.get(key)
            if selected is None or revision > selected[0]:
                selected = (revision, [])
                sections_by_key[key] = selected
            if revision != selected[0]:
                continue
            seq = int(row["seq"]) if isinstance(row.get("seq"), int) else 0
            origin = row if coverage is not None and "report_sections" in coverage.tables else None
            selected[1].append((seq, _clean_text(row.get("heading")), body_part, origin))

    meta_by_key: dict[tuple[str, str], tuple[tuple[bool, str], dict[str, Any]]] = {}
    if committee_reports_path is not None and committee_reports_path.exists():
        cr_cols = ("package_id", "part_id", "last_modified", "congress", "report_type", "chamber", "title", "date_issued", "bill_id")
        for row in _iter_parquet_rows(committee_reports_path, columns=cr_cols):
            pkg = _clean_short(row.get("package_id"))
            if not pkg:
                continue
            part = _clean_short(row.get("part_id")) or ""
            key = (pkg, part)
            revision = _clean_short(row.get("last_modified")) or ""
            body_revision = sections_by_key[key][0] if key in sections_by_key else None
            # Prefer the metadata published with the body, then the latest available metadata.
            rank = (bool(revision) and revision == body_revision, revision)
            if key not in meta_by_key or rank >= meta_by_key[key][0]:
                meta_by_key[key] = (rank, row)

    all_keys = sorted(set(meta_by_key) | set(sections_by_key))
    seen: set[str] = set()
    emitted = 0
    for pkg, part in all_keys:
        if limit is not None and emitted >= limit:
            break
        meta = meta_by_key[(pkg, part)][1] if (pkg, part) in meta_by_key else {}
        _, sections = sections_by_key.get((pkg, part), ("", []))
        sections.sort(key=lambda item: item[0])
        chunks: list[str] = []
        for _seq, heading, body_part, _origin in sections:
            if heading:
                chunks.append(f"{heading}\n{body_part}")
            else:
                chunks.append(body_part)
        body = "\n\n".join(chunks) if chunks else None
        title = _clean_text(meta.get("title")) or pkg
        summary = title if body is None else None
        if coverage is not None:
            coverage.admit("committee_reports", meta, {"title": summary})
            # Leave independently bounded cells available if the joined body
            # would reach the legacy writer's total row text limit.
            if body is not None and len(body.encode()) + len(title.encode()) <= MAX_ROW_BYTES:
                for _seq, heading, body_part, origin in sections:
                    if origin is not None:
                        coverage.admit("report_sections", origin, {"heading": heading, "body": body_part})
        raw_key = f"{pkg}:{part}" if part else pkg
        yield SourceDocument(
            source_id="committee_reports",
            member_key=_safe_member_key(raw_key, seen),
            title=title,
            source_url=f"https://www.govinfo.gov/app/details/{pkg}",
            identifiers=_clean_keywords((pkg, meta.get("bill_id"))),
            summary=summary,
            body=body,
            agency_code=(),
            document_type=_clean_keywords((meta.get("report_type"), meta.get("chamber"))),
            docket_id=(),
            rin=(),
            corpus=("committee_reports",),
            document_date=_parse_date(meta.get("date_issued")),
            document_congress=_parse_congress(meta.get("congress")),
        )
        emitted += 1


def _parse_edition_month_date(value: Any) -> date | None:
    if value is None:
        return None
    text = str(value).strip()
    if re.fullmatch(r"\d{6}", text):
        try:
            return date(int(text[:4]), int(text[4:6]), 1)
        except ValueError:
            return None
    if re.fullmatch(r"\d{4}", text):
        try:
            return date(int(text), 1, 1)
        except ValueError:
            return None
    return _parse_date(text)


def iter_unified_agenda(
    unified_agenda_path: Path,
    *,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``unified_agenda.parquet`` stripping HTML document markup from ``abstract`` before citation offsets."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "rin",
        "agenda_edition",
        "agency_code",
        "agency_name",
        "title",
        "abstract",
        "rin_status",
        "rule_stage",
        "priority_category",
        "first_action_date",
        "next_action_date",
        "url",
    )
    for row in _iter_parquet_rows(unified_agenda_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        rin = _clean_short(row.get("rin"))
        edition = _clean_short(row.get("agenda_edition"))
        if not rin and not edition:
            continue
        raw_title = _clean_text(row.get("title"))
        raw_abstract = _clean_text(row.get("abstract"))
        title = (clean_unified_agenda_abstract(raw_title) or None) if raw_title is not None else None
        abstract = (clean_unified_agenda_abstract(raw_abstract) or None) if raw_abstract is not None else None
        summary = abstract or title
        if coverage is not None:
            coverage.admit(
                "unified_agenda",
                row,
                {"abstract": abstract, "title": title if abstract is None else None},
            )
        raw_key = f"{rin}@{edition}" if (rin and edition) else (rin or edition or "")
        record_json = _compact_json({"agenda_edition": edition, "rin": rin})
        field_path = "abstract" if abstract is not None else "title"
        role = "rendered_html" if (abstract is not None and abstract != raw_abstract) else "publication_text"
        doc_date = (
            _parse_date(row.get("first_action_date"))
            or _parse_date(row.get("next_action_date"))
            or _parse_edition_month_date(edition)
        )
        yield SourceDocument(
            source_id="unified_agenda",
            member_key=_safe_member_key(raw_key, seen),
            title=title,
            source_url=_clean_short(row.get("url")),
            identifiers=_clean_keywords((rin, edition)),
            summary=summary,
            body=None,
            agency_code=_clean_keywords((row.get("agency_code"),)),
            document_type=_clean_keywords((row.get("rule_stage"), row.get("rin_status"), row.get("priority_category"))),
            docket_id=(),
            rin=(rin,) if rin else (),
            corpus=("unified_agenda",),
            document_date=doc_date,
            source_table="unified_agenda",
            source_record_id=record_json,
            source_field_path=field_path,
            source_role=role,
        )
        emitted += 1


def iter_bill_publisher_summaries(
    summaries_path: Path,
    *,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``bill_publisher_summaries.parquet`` stripping ``summary_html`` markup before citation extraction."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "bill_id",
        "summary_version_code",
        "action_date",
        "action_desc",
        "update_date",
        "summary_html",
    )
    for row in _iter_parquet_rows(summaries_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        bill_id = _clean_short(row.get("bill_id"))
        if not bill_id:
            continue
        version_code = _clean_short(row.get("summary_version_code")) or ""
        action_date_str = _clean_short(row.get("action_date")) or ""
        update_date_str = _clean_short(row.get("update_date")) or ""
        raw_html = _clean_text(row.get("summary_html"))
        cleaned_summary = (clean_bill_summary_html(raw_html) or None) if raw_html is not None else None
        action_desc = _clean_text(row.get("action_desc"))
        title = action_desc or bill_id
        summary = cleaned_summary or title
        if coverage is not None:
            coverage.admit(
                "bill_publisher_summaries",
                row,
                {"summary_html": cleaned_summary, "action_desc": action_desc if cleaned_summary is None else None},
            )
        raw_key = ":".join(part for part in (bill_id, version_code, action_date_str) if part) or bill_id
        congress = _parse_congress(bill_id.partition("-")[0])
        record_json = _compact_json(
            {
                "action_date": row.get("action_date"),
                "bill_id": bill_id,
                "summary_version_code": row.get("summary_version_code"),
                "update_date": row.get("update_date"),
            }
        )
        yield SourceDocument(
            source_id="bill_publisher_summaries",
            member_key=_safe_member_key(raw_key, seen, fallback_suffix=update_date_str),
            title=title,
            source_url=None,
            identifiers=_clean_keywords((bill_id, version_code or None)),
            summary=summary,
            body=None,
            agency_code=(),
            document_type=_clean_keywords((action_desc, version_code or None)),
            docket_id=(),
            rin=(),
            corpus=("bill_publisher_summaries",),
            document_date=_parse_date(row.get("action_date")) or _parse_date(row.get("update_date")),
            document_congress=congress,
            source_table="bill_publisher_summaries",
            source_record_id=record_json,
            source_field_path="summary_html" if cleaned_summary is not None else "action_desc",
            source_role="rendered_html" if cleaned_summary is not None else "publication_text",
        )
        emitted += 1


def iter_uscode_sections(
    sections_path: Path,
    *,
    editions_path: Path | None = None,
    structure_path: Path | None = None,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``uscode_edition_sections.parquet`` without ``source_observation_json``, enriched with edition/heading."""
    editions_by_id: dict[str, dict[str, Any]] = {}
    if editions_path is not None and editions_path.exists():
        ed_cols = ("edition_id", "requested_year", "release_point", "title", "native_publication_year")
        for row in _iter_parquet_rows(editions_path, columns=ed_cols):
            ed_id = _clean_short(row.get("edition_id"))
            if ed_id:
                editions_by_id[ed_id] = row

    headings_by_key: dict[tuple[str, str], str] = {}
    if structure_path is not None and structure_path.exists():
        # Never read source_observation_json from uscode_edition_structure either.
        st_cols = ("edition_id", "native_identifier", "native_label", "observation_kind")
        for row in _iter_parquet_rows(structure_path, columns=st_cols):
            ed_id = _clean_short(row.get("edition_id"))
            ident = _clean_short(row.get("native_identifier"))
            label = _clean_text(row.get("native_label"))
            if ed_id and ident and label and (ed_id, ident) not in headings_by_key:
                headings_by_key[(ed_id, ident)] = label

    seen: set[str] = set()
    emitted = 0
    for row in _iter_parquet_rows(sections_path, columns=USCODE_SECTION_READ_COLUMNS):
        if limit is not None and emitted >= limit:
            break
        obs_id = _clean_short(row.get("observation_id"))
        if not obs_id:
            continue
        ed_id = _clean_short(row.get("edition_id")) or ""
        native_id = _clean_short(row.get("native_identifier"))
        ed_meta = editions_by_id.get(ed_id, {})
        heading = headings_by_key.get((ed_id, native_id)) if (ed_id and native_id) else None
        ed_title = _clean_short(ed_meta.get("title"))
        requested_year = _clean_short(ed_meta.get("requested_year"))
        pub_year = _clean_short(ed_meta.get("native_publication_year"))
        release_point = _clean_short(ed_meta.get("release_point"))

        title = heading or (
            f"Title {ed_title} {native_id}" if (ed_title and native_id) else (native_id or _clean_text(row.get("source_context")))
        )
        body = _clean_text(row.get("body_text"))
        summary = title if body is None else None
        if coverage is not None:
            coverage.admit("uscode_edition_sections", row, {"body_text": body})
        doc_date = _parse_edition_month_date(pub_year or requested_year)
        record_json = _compact_json({"edition_id": ed_id, "observation_id": obs_id})
        yield SourceDocument(
            source_id="uscode_sections",
            member_key=_safe_member_key(obs_id, seen),
            title=title,
            source_url=None,
            identifiers=_clean_keywords((obs_id, ed_id or None, native_id, release_point, pub_year, requested_year)),
            summary=summary,
            body=body,
            agency_code=(),
            document_type=_clean_keywords(
                (row.get("source_kind"), release_point, f"title-{ed_title}" if ed_title else None)
            ),
            docket_id=(),
            rin=(),
            corpus=("uscode_sections",),
            document_date=doc_date,
            source_table="uscode_edition_sections",
            source_record_id=record_json,
            source_field_path="body_text",
            source_role="uscode_statutory_text",
        )
        emitted += 1


def _courtlistener_url(raw_url: Any, cluster_id: str | None) -> str | None:
    cleaned = _clean_short(raw_url, max_len=2048)
    if cleaned:
        if cleaned.startswith("/"):
            return f"https://www.courtlistener.com{cleaned}"
        return cleaned
    if cluster_id:
        return f"https://www.courtlistener.com/opinion/{cluster_id}/"
    return None


def iter_court_opinions(
    *,
    opinion_texts_path: Path | None = None,
    opinion_clusters_path: Path | None = None,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read joined ``court_opinion_texts`` + ``court_opinion_clusters`` with HTML/XML and entity hygiene."""
    del coverage  # Lane B flat projection transforms HTML/XML + markdown entities prior to extraction.
    has_texts = opinion_texts_path is not None and opinion_texts_path.exists()
    has_clusters = opinion_clusters_path is not None and opinion_clusters_path.exists()
    if not has_texts and not has_clusters:
        return

    seen: set[str] = set()
    emitted = 0

    def _cluster_summary_from_row(row: Mapping[str, Any]) -> tuple[str | None, str | None]:
        parts: list[str] = []
        used_fields: list[str] = []
        for field_name in ("syllabus", "headnotes", "summary", "headmatter"):
            cleaned = clean_court_cluster_html(_clean_text(row.get(field_name))) or None
            if cleaned:
                parts.append(cleaned)
                used_fields.append(field_name)
        if not parts:
            return None, None
        field_label = used_fields[0] if len(used_fields) == 1 else "summary"
        return "\n\n".join(parts), field_label

    if has_texts and opinion_texts_path is not None:
        text_files = _iter_parquet_files(opinion_texts_path)
        cluster_files = _iter_parquet_files(opinion_clusters_path) if (has_clusters and opinion_clusters_path) else []
        if not text_files:
            return
        if cluster_files:
            t_avail = set(pq.read_schema(text_files[0]).names)
            c_avail = set(pq.read_schema(cluster_files[0]).names)
            if "cluster_id" in t_avail and "cluster_id" in c_avail:
                import duckdb

                def t_col(name: str) -> str:
                    return f't."{name}" AS "{name}"' if name in t_avail else f'NULL::VARCHAR AS "{name}"'

                def c_col(name: str) -> str:
                    return f'c."{name}" AS "{name}"' if name in c_avail else f'NULL::VARCHAR AS "{name}"'

                t_paths = ", ".join("'" + str(p).replace("'", "''") + "'" for p in text_files)
                c_paths = ", ".join("'" + str(p).replace("'", "''") + "'" for p in cluster_files)
                select_cols = ", ".join(
                    [
                        t_col("opinion_id"),
                        t_col("cluster_id"),
                        t_col("markdown"),
                        t_col("date_modified"),
                        c_col("case_name"),
                        c_col("case_name_full"),
                        c_col("court_id"),
                        c_col("court_jurisdiction"),
                        c_col("date_filed"),
                        c_col("precedential_status"),
                        c_col("cl_docket_id"),
                        c_col("absolute_url"),
                        c_col("syllabus"),
                        c_col("headnotes"),
                        c_col("summary"),
                        c_col("headmatter"),
                    ]
                )
                join_sql = (
                    f"SELECT {select_cols} "
                    f"FROM read_parquet([{t_paths}]) t "
                    f"LEFT JOIN read_parquet([{c_paths}]) c "
                    'ON CAST(t."cluster_id" AS VARCHAR) = CAST(c."cluster_id" AS VARCHAR)'
                )
                with TemporaryDirectory(prefix="court-opinions-duckdb-") as tmp_dir, duckdb.connect() as con:
                    con.execute("SET threads = 1")
                    escaped_tmp = tmp_dir.replace("'", "''")
                    con.execute(f"SET temp_directory = '{escaped_tmp}'")
                    reader = con.execute(join_sql).to_arrow_reader(batch_size=1024)
                    try:
                        for batch in reader:
                            for row in batch.to_pylist():
                                if limit is not None and emitted >= limit:
                                    return
                                opinion_id = _clean_short(row.get("opinion_id"))
                                if not opinion_id:
                                    continue
                                cluster_id = _clean_short(row.get("cluster_id"))
                                title = _clean_text(row.get("case_name")) or _clean_text(row.get("case_name_full"))
                                summary, cluster_field = _cluster_summary_from_row(row)
                                raw_md = _clean_text(row.get("markdown"))
                                body = (clean_court_opinion_markdown(raw_md) or None) if raw_md is not None else None
                                summary_from_title = False
                                if summary is None and body is None and title is not None:
                                    summary = title
                                    summary_from_title = True
                                text_record_json = _compact_json({"cluster_id": cluster_id, "opinion_id": opinion_id})
                                field_prov: dict[str, dict[str, str]] = {}
                                if body is not None:
                                    field_prov["body"] = {
                                        "source_table": "court_opinion_texts",
                                        "source_record_id": text_record_json,
                                        "source_field_path": "markdown",
                                        "source_role": "opinion_rendition",
                                    }
                                if summary is not None and cluster_id is not None:
                                    field_prov["summary"] = {
                                        "source_table": "court_opinion_clusters",
                                        "source_record_id": _compact_json({"cluster_id": cluster_id}),
                                        "source_field_path": (
                                            "case_name" if summary_from_title else (cluster_field or "summary")
                                        ),
                                        "source_role": "publication_text" if summary_from_title else "rendered_html",
                                    }
                                doc_prov = field_prov.get("body") or field_prov.get("summary") or {
                                    "source_table": "court_opinion_texts",
                                    "source_record_id": text_record_json,
                                    "source_field_path": "markdown",
                                    "source_role": "opinion_rendition",
                                }
                                yield SourceDocument(
                                    source_id="court_opinions",
                                    member_key=_safe_member_key(opinion_id, seen),
                                    title=title,
                                    source_url=_courtlistener_url(row.get("absolute_url"), cluster_id),
                                    identifiers=_clean_keywords((opinion_id, cluster_id, row.get("cl_docket_id"))),
                                    summary=summary,
                                    body=body,
                                    agency_code=_clean_keywords((row.get("court_id"),)),
                                    document_type=_clean_keywords(
                                        (row.get("precedential_status"), row.get("court_jurisdiction"))
                                    ),
                                    docket_id=_clean_keywords((row.get("cl_docket_id"),)),
                                    rin=(),
                                    corpus=("court_opinions",),
                                    document_date=_parse_date(row.get("date_filed"))
                                    or _parse_date(row.get("date_modified")),
                                    source_table=doc_prov["source_table"],
                                    source_record_id=doc_prov["source_record_id"],
                                    source_field_path=doc_prov["source_field_path"],
                                    source_role=doc_prov["source_role"],
                                    field_provenance=field_prov or None,
                                )
                                emitted += 1
                    finally:
                        reader.close()
                return

        # Texts-only fallback when clusters file is omitted or lacks cluster_id join key.
        t_cols = ("opinion_id", "cluster_id", "markdown", "date_modified")
        for row in _iter_parquet_rows(opinion_texts_path, columns=t_cols):
            if limit is not None and emitted >= limit:
                break
            opinion_id = _clean_short(row.get("opinion_id"))
            if not opinion_id:
                continue
            cluster_id = _clean_short(row.get("cluster_id"))
            raw_md = _clean_text(row.get("markdown"))
            body = (clean_court_opinion_markdown(raw_md) or None) if raw_md is not None else None
            record_json = _compact_json({"cluster_id": cluster_id, "opinion_id": opinion_id})
            yield SourceDocument(
                source_id="court_opinions",
                member_key=_safe_member_key(opinion_id, seen),
                title=None,
                source_url=_courtlistener_url(None, cluster_id),
                identifiers=_clean_keywords((opinion_id, cluster_id)),
                summary=None,
                body=body,
                agency_code=(),
                document_type=(),
                docket_id=(),
                rin=(),
                corpus=("court_opinions",),
                document_date=_parse_date(row.get("date_modified")),
                source_table="court_opinion_texts",
                source_record_id=record_json,
                source_field_path="markdown",
                source_role="opinion_rendition",
            )
            emitted += 1
        return

    # Clusters-only mode when opinion_texts_path is omitted.
    assert opinion_clusters_path is not None
    c_cols = (
        "cluster_id",
        "cl_docket_id",
        "court_id",
        "court_jurisdiction",
        "case_name",
        "case_name_full",
        "date_filed",
        "precedential_status",
        "absolute_url",
        "syllabus",
        "headnotes",
        "summary",
        "headmatter",
    )
    for row in _iter_parquet_rows(opinion_clusters_path, columns=c_cols):
        if limit is not None and emitted >= limit:
            break
        cluster_id = _clean_short(row.get("cluster_id"))
        if not cluster_id:
            continue
        title = _clean_text(row.get("case_name")) or _clean_text(row.get("case_name_full"))
        cluster_summary, cluster_field = _cluster_summary_from_row(row)
        summary = cluster_summary or title
        record_json = _compact_json({"cluster_id": cluster_id})
        yield SourceDocument(
            source_id="court_opinions",
            member_key=_safe_member_key(f"cluster:{cluster_id}", seen),
            title=title,
            source_url=_courtlistener_url(row.get("absolute_url"), cluster_id),
            identifiers=_clean_keywords((cluster_id, row.get("cl_docket_id"))),
            summary=summary,
            body=None,
            agency_code=_clean_keywords((row.get("court_id"),)),
            document_type=_clean_keywords((row.get("precedential_status"), row.get("court_jurisdiction"))),
            docket_id=_clean_keywords((row.get("cl_docket_id"),)),
            rin=(),
            corpus=("court_opinions",),
            document_date=_parse_date(row.get("date_filed")),
            source_table="court_opinion_clusters",
            source_record_id=record_json,
            source_field_path=cluster_field if cluster_summary is not None else "case_name",
            source_role="rendered_html" if cluster_summary is not None else "publication_text",
        )
        emitted += 1


def iter_grants_opportunities(
    grants_path: Path,
    *,
    limit: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Read ``grants_opportunity_observations.parquet`` with HTML entity hygiene on prose columns."""
    seen: set[str] = set()
    emitted = 0
    cols = (
        "opportunity_id",
        "opportunity_number",
        "version",
        "title",
        "agency_code",
        "agency_name",
        "opportunity_category",
        "notice_type",
        "description",
        "eligibility_text",
        "close_date_explanation",
        "post_date",
        "last_updated_date",
        "source_record_id",
        "source_release_digest",
        "source_ordinal",
    )
    for row in _iter_parquet_rows(grants_path, columns=cols):
        if limit is not None and emitted >= limit:
            break
        opp_id = _clean_short(row.get("opportunity_id")) or _clean_short(row.get("opportunity_number"))
        if not opp_id:
            continue
        title = clean_entity_prose(_clean_text(row.get("title"))) or None
        description = clean_entity_prose(_clean_text(row.get("description"))) or None
        eligibility = clean_entity_prose(_clean_text(row.get("eligibility_text"))) or None
        close_expl = clean_entity_prose(_clean_text(row.get("close_date_explanation"))) or None
        body_parts = [part for part in (eligibility, close_expl) if part]
        body = "\n\n".join(body_parts) if body_parts else None
        summary = description or title
        if coverage is not None:
            coverage.admit(
                "grants_opportunity_observations",
                row,
                {"description": description, "eligibility_text": eligibility, "title": title},
            )
        version = _clean_short(row.get("version")) or ""
        record_json = _compact_json(
            {
                "opportunity_id": opp_id,
                "source_ordinal": row.get("source_ordinal"),
                "source_release_digest": row.get("source_release_digest"),
            }
        )
        summary_field = "description" if description is not None else "title"
        body_field = "eligibility_text" if eligibility is not None else "close_date_explanation"
        grants_field_prov: dict[str, dict[str, str]] = {}
        if summary is not None:
            grants_field_prov["summary"] = {
                "source_table": "grants_opportunity_observations",
                "source_record_id": record_json,
                "source_field_path": summary_field,
                "source_role": "publication_text",
            }
        if body is not None:
            grants_field_prov["body"] = {
                "source_table": "grants_opportunity_observations",
                "source_record_id": record_json,
                "source_field_path": body_field,
                "source_role": "publication_text",
            }
        yield SourceDocument(
            source_id="grants_opportunities",
            member_key=_safe_member_key(opp_id, seen, fallback_suffix=version),
            title=title,
            source_url=None,
            identifiers=_clean_keywords((opp_id, row.get("opportunity_number"))),
            summary=summary,
            body=body,
            agency_code=_clean_keywords((row.get("agency_code"),)),
            document_type=_clean_keywords((row.get("opportunity_category"), row.get("notice_type"))),
            docket_id=(),
            rin=(),
            corpus=("grants_opportunities",),
            document_date=_parse_date(row.get("post_date")) or _parse_date(row.get("last_updated_date")),
            source_table="grants_opportunity_observations",
            source_record_id=record_json,
            source_field_path=summary_field if summary is not None else body_field,
            source_role="publication_text",
            field_provenance=grants_field_prov or None,
        )
        emitted += 1


# --------------------------------------------------------------------------- #
# Passage chunking & projection
# --------------------------------------------------------------------------- #


def _native_source_href(
    cell: CitationCell,
    occurrence: Mapping | None = None,
    *,
    original_span: tuple[int, int] | None = None,
    original_segments: tuple[tuple[int, int], ...] | None = None,
    original_sha256: str | None = None,
) -> str | None:
    if cell.catalog == "civictechdc":
        # Civic reader passage URLs bind the stored text. SpicyGov explorer URLs identify a different catalog.
        return None
    key = json.loads(cell.record_id)
    if not all(isinstance(value, (int, str)) and value != "" for value in key.values()):
        return None
    params = {"table": cell.table, "detail": "1"}
    if cell.table == "oira_reviews":
        params.update({"memberSha256": key["member_sha256"], "row": str(key["row_ordinal"])})
    else:
        # The section observation already identifies the edition. Its additional
        # provenance field is retained in record_id, outside the drawer's lookup.
        if cell.table == "uscode_edition_sections":
            key = {"observation_id": key["observation_id"]}
        params["where"] = _compact_json([{"column": field, "value": str(value)} for field, value in key.items()])
    if occurrence is not None:
        if not cell.exact_native_text and original_span is None:
            return None
        start, end = original_span or (occurrence["span_start"], occurrence["span_end"])
        if "source_segments" in occurrence:
            if original_span is not None and not original_segments:
                return None
            ranges = original_segments or validated_segments(occurrence["source_segments"], start, end)
            raw = cell.row[cell.field_path] if original_span is not None else cell.text
            segments = [{"start": a, "end": b} for a, b in ranges]
            if source_quote(raw, start, end, segments) != occurrence["matched_text"]:
                return None
            params["markSegments"] = ",".join(f"{a}-{b}" for a, b in ranges)
        params.update({
            "mark": f"{start}-{end}",
            "mt": occurrence["matched_text"],
            "markField": cell.field_path,
            "markSha256": original_sha256 or occurrence["text_sha256"],
        })
    href = "https://spicygov.ai/?" + urlencode(params)
    return href if len(href) <= 4000 else None


_NATIVE_BILL_ACTION = re.compile(
    r"(?:providing for consideration of the (?:bill|(?:joint |concurrent )?resolution)\s*\(\s*"
    r"|in (?:the )?engrossment of\s+)$", re.IGNORECASE,
)


def _selected_bill_titles(path: Path) -> BillTitleIndex:
    members = _iter_parquet_files(path)
    if not members:
        raise ValueError(f"No selected bill catalog members at {path}")

    def rows():
        for member in members:
            with pq.ParquetFile(member) as parquet:
                if "bill_id" not in parquet.schema_arrow.names:
                    raise ValueError(f"Bill catalog lacks bill_id: {member}")
                fields = field_columns(parquet.schema_arrow, ("title", "short_title", "title_history[].title"))
                columns = list(dict.fromkeys(["bill_id", *(path[0] for path in fields.values())]))
                counters: Counter = Counter()
                for batch in parquet.iter_batches(columns=columns, batch_size=2048):
                    for record in batch.to_pylist():
                        # A bill can be enacted under a different title. The same
                        # selected-field reader handles native and serialized aliases.
                        names = dict.fromkeys(name for root, *steps in fields.values()
                                              for _, name, _ in field_values(record, root, tuple(steps), counters))
                        for title in names or (None,):
                            yield record["bill_id"], title
                if counters["unsupported_values"]:
                    raise ValueError(f"Bill catalog contains malformed title values: {member}")

    return BillTitleIndex.from_rows(rows())


def _meeting_list_proofs(cell: CitationCell) -> tuple[Mapping[str, Any], ...]:
    if cell.role != "meeting_video_title" or "," not in cell.text:
        return ()
    congress = _parse_congress(cell.row.get("congress"))
    if not congress:
        return ()
    # Accept only bill prints attached to this meeting's official record.
    path = f"{congress}/meeting/{cell.row.get('chamber')}/{cell.row.get('event_id')}/documents/"
    pattern = re.compile(r"https://(?:www\.)?congress\.gov/" + re.escape(path) + rf"BILLS-{congress}"
                         + r"(hconres|sconres|hjres|sjres|hres|sres|hr|s)([1-9]\d{0,4})[a-z]+\.pdf", re.ASCII | re.I)
    column = "meeting_documents" if "meeting_documents" in cell.row else "meeting_documents_json"
    packet = set()
    for _, url, _ in field_values(cell.row, column, ("[]", "url"), Counter()):
        if match := pattern.fullmatch(url):
            packet.add(f"{congress}-{match[1].lower()}-{match[2]}")
    return listed_bill_occurrences(cell.text, congress, packet)


_ATTACHED_PARENTHETICAL = re.compile(r"\s*\(\s*([^()]{1,80}?)\s*\)")
_CLOSING_PARENTHESIS = re.compile(r"\s*\)")
_BILL_LAW_SLASH = re.compile(r"[ \t]*/[ \t]*")
_BILL_RECORD_PAGE = re.compile(r"[ \t]+at[ \t]+[HS][0-9]{1,6}[ \t]*\)", re.IGNORECASE)
_LAW_QUOTE_ATTRIBUTION = re.compile(
    r",[ \t]*(?:[A-Z][A-Za-z]+(?:[ \t]+[A-Za-z]+){0,5})[ \t]+(?:was|is)[ \t]+"
    r"(?:authorized|directed|required)[ \t]+to[ \t]+[A-Za-z ,-]{1,110}"
    r'["“][^"”!?;\n]{4,160}["”],?[ \t]*\([ \t]*\Z',
)



def _attached_law_number(text: str, start: int, end: int) -> str | None:
    """Read an enacted law that the source directly associates with this bill mention."""
    slash = _BILL_LAW_SLASH.match(text, end)
    if slash:
        after = text[slash.end():slash.end() + 96]
        laws = find_public_law_citations(after)
        if laws and laws[0].start == 0 and not _BILL_LAW_SLASH.match(after, laws[0].end):
            return laws[0].citation.public_law
    if _BILL_RECORD_PAGE.match(text, end):
        # A quotation followed by a Congressional Record page can explicitly
        # attribute the preceding authorization to the enacted floor measure.
        before = text[max(0, start - 480):start]
        for law in reversed(find_public_law_citations(before)):
            if _LAW_QUOTE_ATTRIBUTION.fullmatch(before, law.end):
                return law.citation.public_law
    attached = _ATTACHED_PARENTHETICAL.match(text, end)
    if attached:
        label = attached[1]
        laws = find_public_law_citations(label)
        if len(laws) == 1 and laws[0].text == label:
            return laws[0].citation.public_law
    if not _CLOSING_PARENTHESIS.match(text, end):
        return None
    before = text[max(0, start - 96):start].rstrip()
    if not before.endswith("("):
        return None
    label = before[:-1].rstrip()
    return next((law.citation.public_law for law in find_public_law_citations(label)
                 if law.end == len(label)), None)


def _selected_enactments(path: Path, *, required: bool) -> dict[str, str | None]:
    """Map a public-law number to its unique enacted bill in the selected reference table."""
    result: dict[str, str | None] = {}
    columns = ("bill_id", "law_type", "public_law_number")
    members = _iter_parquet_files(path)
    if required and not members:
        raise ValueError(f"No selected enactment catalog members at {path}")
    for member in members:
        with pq.ParquetFile(member) as parquet:
            if not set(columns).issubset(parquet.schema_arrow.names):
                if required:
                    raise ValueError(f"Enactment catalog lacks bill_id, law_type or public_law_number: {member}")
                continue
            for batch in parquet.iter_batches(columns=list(columns)):
                for bid, law_type, law in zip(*(col.to_pylist() for col in batch.columns), strict=True):
                    if law_type != "Public Law" or not isinstance(law, str) or not isinstance(bid, str):
                        continue
                    if re.fullmatch(r"[1-9]\d{0,2}-[1-9]\d{0,4}", law) and bid.partition("-")[0] == law.partition("-")[0]:
                        if result.setdefault(law, bid) != bid:
                            result[law] = None
    return result


def _bill_proofs(
    cell: CitationCell, index: BillTitleIndex, enactments: Mapping[str, str | None] | None = None,
) -> tuple[Mapping[str, Any], ...]:
    trusted: dict[tuple[int, int], str] = {}
    own_id = cell.row.get("bill_id") if cell.table == "congress_bills" else None
    if own_id and cell.field_path in {"latest_action_text", "title"}:
        congress = _parse_congress(cell.row.get("congress"))
        if congress and str(own_id).startswith(f"{congress}-"):
            for start, end, kind, number in bill_spans(cell.text):
                # These are actions on a bill in this Congress. Other prose,
                # including historical discussion, needs independent title proof.
                before = cell.text[max(0, start - 96):start]
                complete_action = (
                    cell.field_path == "latest_action_text"
                    and cell.text[:start].strip().casefold() in {
                        "see", "similar provisions included in", "provisions of measure incorporated into",
                    }
                    and cell.text[end:].strip() in {"", "."}
                )
                if complete_action or _NATIVE_BILL_ACTION.search(before):
                    target = f"{congress}-{kind}-{number}"
                    if target in index:
                        trusted[start, end] = target
    if enactments and ("(" in cell.text or "/" in cell.text):
        for start, end, kind, number in bill_spans(cell.text):
            law = _attached_law_number(cell.text, start, end)
            target = enactments.get(law) if law else None
            if target and law and target == f"{law.partition('-')[0]}-{kind}-{number}":
                trusted[start, end] = target
    return tuple(occ for occ in index.occurrences(cell.text, corroborated_ids=trusted)
                 if occ["cited_reference"] != f"bill_number:{own_id}")


# Prose fields whose sibling record `title` column genuinely titles that field
# (excludes numeric code titles like cfr_sections.title, proposed/state bills,
# and nested child/related-document arrays).
_ENACTED_CONTEXT_TITLE_FIELDS: frozenset[tuple[str, str]] = frozenset({
    ("federal_register", "abstract"),
    ("federal_register", "action"),
    ("federal_register_document_bodies", "body_text"),
    ("dockets", "abstract"),
    ("unified_agenda", "abstract"),
    ("gao_reports", "abstract"),
    ("gao_reports", "body_text"),
    ("crs_reports", "summary"),
    ("oira_meetings", "summary"),
    ("grants_opportunity_observations", "description"),
    ("press_releases", "description"),
    ("press_releases", "description_text"),
    ("white_house_action_versions", "body_text"),
    ("executive_order_observations", "body_text"),
})
_ENACTED_CONTEXT_TITLE_TABLES: frozenset[str] = frozenset(t for t, _ in _ENACTED_CONTEXT_TITLE_FIELDS)


def _act_source_dates(table: str) -> tuple[tuple[str, ...], dict[str, tuple[str, ...]]]:
    """Use the source publisher's date conventions shared with native publication transforms."""
    from spicy_regs.transforms.native_publication_fields import FIELD_DATES, SOURCE_DATES

    dates = SOURCE_DATES.get(table, ())
    if table == "lobbying_filings":
        dates = ("filing_year",)
    elif table == "congress_bills":
        dates = ("introduced_date", "latest_action_date")
    elif table == "unified_agenda":
        dates = ("agenda_edition",)
    elif table == "cfr_sections":
        dates = ("edition_year",)
    return dates, {field: names for (owner, field), names in FIELD_DATES.items() if owner == table}


def _act_as_of(cell: CitationCell, fields: tuple[str, ...]) -> str | None:
    for date_field in fields:
        value = cell.row.get(date_field)
        if value is None:
            continue
        text = str(value)
        if date_field == "agenda_edition" and re.fullmatch(r"[0-9]{6}", text):
            return text[:4] + "-" + text[4:]
        if day := _parse_date(value):
            # When legacy congress_bills lacks introduced_date, cap the fallback
            # date to Congress opening day (Jan 3) so a bill's own title or an
            # unenacted same-Congress companion cannot link to a same-Congress PL.
            if cell.table == "congress_bills" and date_field == "latest_action_date":
                congress = _parse_congress(cell.row.get("congress"))
                if congress is not None:
                    opening = f"{1787 + 2 * congress}-01-03"
                    return min(day.isoformat(), opening)
            return day.isoformat()
        if re.fullmatch(r"[0-9]{4}(?:-[0-9]{2})?", text):
            return text
    return None


def iter_native_publication(
    inputs: Mapping[str, Path], *, limit: int | None = None, coverage: LegacyCitationCoverage | None = None,
    bill_titles: BillTitleIndex | None = None,
    bill_enactments: Mapping[str, str | None] | None = None,
    enacted_names: EnactedNameIndex | None = None, date_parents: Mapping[str, Path] | None = None,
    catalog: str = "spicygov", oira_provenance: Path | None = None,
) -> Iterator[SourceDocument]:
    """Read approved fields as separately searchable exact source values."""
    if bill_titles is None and "congress_bills" in inputs:
        bill_titles = _selected_bill_titles(inputs["congress_bills"])
    if bill_enactments is None and "congress_bills" in inputs:
        bill_enactments = _selected_enactments(inputs["congress_bills"], required=False)
    if bill_enactments and bill_titles is None:
        bill_titles = BillTitleIndex()
    for table, path in inputs.items():
        dates, field_dates = _act_source_dates(table) if enacted_names is not None else ((), {})
        date_columns = tuple(dict.fromkeys((*dates, *(name for fields in field_dates.values() for name in fields))))
        context_columns = (
            (*date_columns, "title")
            if enacted_names is not None and table in _ENACTED_CONTEXT_TITLE_TABLES and "title" not in date_columns
            else date_columns
        )
        parent = ENACTED_PARENT_DATES.get(table) if enacted_names is not None and catalog == "spicygov" else None
        date_parent = (date_parents or {}).get(parent[0], inputs.get(parent[0])) if parent else None
        for cell in iter_cells(table, path, limit=limit, catalog=catalog, oira_provenance=oira_provenance,
                               context_columns=context_columns, date_parent=date_parent):
            if coverage is not None and coverage.contains(cell):
                continue
            row = cell.row
            leaf = cell.field_path.rsplit(".", 1)[-1]
            is_label = leaf in {"title", "name", "heading"} or leaf.endswith(("_title", "_heading"))
            title = cell.text if is_label else None
            hearing_body = cell.role == "printed_transcript"
            congress = _parse_congress(row.get("congress"))
            hearing = printed_hearing_congress(cell.text, congress) if hearing_body and congress else None
            offsets = row.get("page_offsets") if hearing_body else None
            identity_values = json.loads(cell.record_id)
            if hearing_body:
                title = f"GovInfo transcript {identity_values['package_id']}"
            identity = _compact_json([identity_values, cell.field_path])
            # Only the printed decision number identifies GAO self-references.
            if table == "gao_decisions":
                identifier_values = (identity_values.get("decision_number"),)
            elif table == "gao_reports":
                identifier_values = (*identity_values.values(), *_gao_report_identifiers(row))
            elif table == "oira_reviews":
                identifier_values = (row.get("received_date"), row.get("rin"), row.get("source_sha256"))
            else:
                identifier_values = identity_values.values()
            identifiers = _clean_keywords(identifier_values)
            extras = _meeting_list_proofs(cell)
            if bill_titles is not None:
                extras += _bill_proofs(cell, bill_titles, bill_enactments)
            if enacted_names is not None:
                field = re.sub(r"\[\d+\]", "[]", cell.field_path)
                as_of = _act_as_of(cell, field_dates.get(field, dates)) or cell.parent_date
                raw_title = row.get("title") if (table, field) in _ENACTED_CONTEXT_TITLE_FIELDS else None
                context_title = raw_title if isinstance(raw_title, str) and raw_title.strip() else None
                enacted_kwargs = {"source_field": "body", "as_of": as_of}
                if context_title is not None:
                    enacted_kwargs["context_title"] = context_title
                extras += tuple(dict(occ, enacted_name_proof=True) for occ in enacted_names.occurrences(
                    cell.text, **enacted_kwargs
                ))
            if cell.role == "uscode_statutory_text":
                extras += tuple(code_text_section_occurrences(cell.text, source_field="body"))
            yield SourceDocument(
                source_id=table,
                member_key="cell:" + hashlib.sha256(identity.encode()).hexdigest(),
                title=title,
                source_url=_native_source_href(cell) or _clean_short(row.get("source_url") or row.get("url")),
                body=cell.text,
                page_offsets=tuple(offsets) if offsets else None,
                identifiers=identifiers,
                corpus=(table,),
                document_date=(
                    _parse_date(row.get("meeting_date"))
                    or _parse_date(row.get("held_date"))
                    or _parse_date(row.get("date_issued"))
                ),
                # A recognized printed hearing uses the native Congress only
                # with local source evidence for the individual bill.
                document_congress=(
                    congress if table in {"administration_policy_statements", "committee_meetings"}
                    or (hearing and hearing[0] == congress) else None
                ),
                extra_occurrences=extras,
                native_cell=cell,
            )


def _chunk_field_text(
    text: str,
    *,
    source_field: str,
    page_offsets: Sequence[int] | None = None,
    max_chars: int = DEFAULT_PASSAGE_MAX_CHARS,
    overlap: int = DEFAULT_PASSAGE_OVERLAP,
) -> list[dict[str, Any]]:
    """Deterministically split ``text`` into SpicyEngine-valid passage spans with O(N) page tracking."""
    if not text or not text.strip():
        return []
    if not 1 <= max_chars <= PASSAGE_MAX_CHARS_LIMIT:
        raise ValueError(f"passage_max_chars must be between 1 and {PASSAGE_MAX_CHARS_LIMIT}, got {max_chars}")
    if not 0 <= overlap < max_chars:
        raise ValueError(f"passage_overlap must be in [0, {max_chars}), got {overlap}")

    n = len(text)
    spans: list[tuple[int, int, str, str]] = []
    start = 0
    while start < n:
        end = min(start + max_chars, n)
        if end < n:
            min_break = start + max(1, max_chars // 2)
            # Prefer paragraph boundary, then line break, then whitespace boundary.
            split_at = text.rfind("\n\n", min_break, end)
            if split_at != -1:
                end = split_at + 2
            else:
                split_at = text.rfind("\n", min_break, end)
                if split_at != -1:
                    end = split_at + 1
                else:
                    split_at = text.rfind(" ", min_break, end)
                    if split_at != -1:
                        end = split_at + 1
        if end <= start:
            end = min(start + max_chars, n)
        segment = text[start:end]
        stripped = segment.strip()
        if stripped:
            spans.append((start, end, segment, stripped))
        if end >= n:
            break
        next_start = max(end - overlap, start + 1)
        if next_start < n and next_start > start:
            # Align overlap start cleanly to the next whitespace boundary when close.
            ws = text.find(" ", next_start, min(end, next_start + 40))
            if ws != -1 and ws + 1 < end:
                next_start = ws + 1
        start = next_start

    # Compute exact UTF-8 byte starts in a single forward pass when paginated.
    has_pages = bool(page_offsets)
    is_ascii = text.isascii() if has_pages else False
    excerpt_cap = min(DEFAULT_EXCERPT_CHARS, PASSAGE_MAX_EXCERPT_CHARS)
    passages: list[dict[str, Any]] = []
    prev_char = 0
    prev_byte = 0
    for char_start, char_end, segment, stripped in spans:
        excerpt_src = stripped if stripped in segment else segment
        excerpt = excerpt_src[:excerpt_cap] if len(excerpt_src) > excerpt_cap else excerpt_src
        if not excerpt:
            excerpt = segment[:1]
        page: int | None = None
        page_at: int | None = None
        if has_pages and page_offsets is not None:
            if is_ascii:
                prev_byte = char_start
            elif char_start >= prev_char:
                prev_byte += len(text[prev_char:char_start].encode("utf-8"))
            else:
                prev_byte = len(text[:char_start].encode("utf-8"))
            prev_char = char_start
            page_idx = max(0, bisect_right(page_offsets, prev_byte) - 1)
            page = page_idx + 1
            page_at = prev_byte - page_offsets[page_idx]
        passages.append(
            {
                "source_field": source_field,
                "char_start": char_start,
                "char_end": char_end,
                "excerpt": excerpt,
                "page": page,
                "page_at": page_at,
                "text": segment,
            }
        )
    return passages


def attach_passage_citations(
    doc_evidence: DocumentCitationEvidence | str | Mapping[str, Any],
    passages: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Project passage-local ``cited_reference`` onto existing passage dicts using ``engine_evidence``."""
    projected = project_passage_citations(doc_evidence, passages)
    return [
        {**dict(passage), "cited_reference": refs}
        for passage, refs in zip(passages, projected, strict=True)
    ]


# --------------------------------------------------------------------------- #
# Miss-triage aggregator (opt-in only; zero work when omitted)
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class _MissBucket:
    kind: str
    reason: str
    knob: str | None
    admitted_at_rigor: str | None
    count: int = 0
    samples: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "reason": self.reason,
            "knob": self.knob,
            "admitted_at_rigor": self.admitted_at_rigor,
            "count": self.count,
            "samples": list(self.samples),
        }


class _MissTriageCollector:
    """Bounded streaming accumulator for ``--citation-triage-report``."""

    def __init__(self, *, sample_limit: int = DEFAULT_TRIAGE_SAMPLE_LIMIT) -> None:
        self.sample_limit = sample_limit
        self.total_misses = 0
        self._buckets: dict[tuple[str, str, str | None], _MissBucket] = {}

    def record(self, source_id: str, member_key: str, misses: Sequence[CitationMiss]) -> None:
        for miss in misses:
            self.total_misses += 1
            key = (miss.kind, miss.reason, miss.knob)
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = _MissBucket(
                    kind=miss.kind,
                    reason=miss.reason,
                    knob=miss.knob,
                    admitted_at_rigor=miss.admitted_at_rigor,
                )
                self._buckets[key] = bucket
            bucket.count += 1
            if len(bucket.samples) < self.sample_limit:
                bucket.samples.append(
                    {
                        "source_id": source_id,
                        "member_key": member_key,
                        "source_field": miss.source_field,
                        "span_start": miss.span_start,
                        "span_end": miss.span_end,
                        "matched_text": miss.matched_text[:160],
                        "candidate_selector": miss.candidate_selector,
                    }
                )

    def summary(self) -> list[dict[str, Any]]:
        ordered = sorted(
            self._buckets.values(),
            key=lambda item: (-item.count, item.kind, item.reason, item.knob or ""),
        )
        return [item.to_dict() for item in ordered]


# --------------------------------------------------------------------------- #
# Prior-document loader for selective recomputation
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class _PriorDocState:
    summary_sha256: str | None
    body_sha256: str | None
    page_offsets: tuple[int, ...] | None
    cited_reference: list[str]
    citation_occurrences: str
    citation_versions: list[str]
    gao_identifiers: tuple[str, ...] | None


@dataclass(frozen=True, slots=True)
class _PriorDocumentsIndex:
    docs: dict[tuple[str, str], _PriorDocState]
    file_policy_digest: str | None = None
    extra_occurrences_identities: frozenset[tuple[str, str]] = frozenset()
    all_rows_unreusable_for_extra: bool = False


def _load_prior_documents(prior_path: Path | None) -> _PriorDocumentsIndex:
    if prior_path is None or not prior_path.exists():
        return _PriorDocumentsIndex(docs={})

    file_policy_digest: str | None = None
    extra_identities: set[tuple[str, str]] = set()
    all_unreusable_for_extra = False
    raw_file_meta = pq.read_metadata(prior_path).metadata or {}

    header_raw = raw_file_meta.get(ENGINE_CITATIONS_METADATA_KEY.encode("utf-8"))
    if header_raw is not None:
        try:
            header_obj = json.loads(header_raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            header_obj = None
        if isinstance(header_obj, dict) and isinstance(header_obj.get("policy_digest"), str):
            file_policy_digest = header_obj["policy_digest"]

    reuse_raw = raw_file_meta.get(ENGINE_CITATIONS_REUSE_METADATA_KEY.encode("utf-8"))
    if reuse_raw is not None:
        try:
            reuse_obj = json.loads(reuse_raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            reuse_obj = None
        if isinstance(reuse_obj, dict):
            extra_count = reuse_obj.get("extra_occurrences_documents", 0)
            if isinstance(extra_count, int) and extra_count > 0:
                raw_ids = reuse_obj.get("extra_occurrences_identities")
                if isinstance(raw_ids, list):
                    for pair in raw_ids:
                        if (
                            isinstance(pair, list)
                            and len(pair) == 2
                            and isinstance(pair[0], str)
                            and isinstance(pair[1], str)
                        ):
                            extra_identities.add((pair[0], pair[1]))
                    if len(extra_identities) < extra_count:
                        all_unreusable_for_extra = True
                else:
                    all_unreusable_for_extra = True

    cols = (
        "source_id",
        "member_key",
        "identifiers",
        "summary",
        "body",
        "page_offsets",
        "cited_reference",
        "citation_occurrences",
        "citation_versions",
    )
    loaded: dict[tuple[str, str], _PriorDocState] = {}
    for row in _iter_parquet_rows(prior_path, columns=cols):
        src = row.get("source_id")
        key = row.get("member_key")
        if not isinstance(src, str) or not isinstance(key, str):
            continue
        raw_offsets = row.get("page_offsets")
        offsets = tuple(int(x) for x in raw_offsets) if isinstance(raw_offsets, list) and raw_offsets else None
        cited = list(row.get("cited_reference") or [])
        raw_occ = row.get("citation_occurrences")
        occ: str = raw_occ if isinstance(raw_occ, str) else "[]"
        versions = [str(v) for v in (row.get("citation_versions") or []) if isinstance(v, str) and v]
        loaded[(src, key)] = _PriorDocState(
            summary_sha256=_sha256_text(row.get("summary")),
            body_sha256=_sha256_text(row.get("body")),
            page_offsets=offsets,
            cited_reference=cited,
            citation_occurrences=occ,
            citation_versions=versions,
            gao_identifiers=tuple(row.get("identifiers") or ()) if src in {"gao_reports", "gao_decisions"} else None,
        )
    return _PriorDocumentsIndex(
        docs=loaded,
        file_policy_digest=file_policy_digest,
        extra_occurrences_identities=frozenset(extra_identities),
        all_rows_unreusable_for_extra=all_unreusable_for_extra,
    )


def _resolve_prior_config_versions(values: Sequence[str]) -> tuple[str, ...]:
    cleaned: list[str] = []
    for raw in values:
        val = raw.strip().lower()
        if not _HEX64_RE.fullmatch(val):
            raise ValueError(f"prior_config_versions entries must be 64-char lowercase hex digests, got {raw!r}")
        if val not in cleaned:
            cleaned.append(val)
    return tuple(cleaned)


def _merge_citation_versions(
    current_policy_digest: str,
    *,
    prior_versions: Sequence[str] = (),
    extra_config_versions: Sequence[str] = (),
) -> list[str]:
    merged: list[str] = [current_policy_digest]
    for item in (*prior_versions, *extra_config_versions):
        if isinstance(item, str) and 0 < len(item) <= MAX_FILTER_VALUE_CHARS and "\x00" not in item and item not in merged:
            merged.append(item)
    return merged[:MAX_FILTER_VALUES]


# --------------------------------------------------------------------------- #
# Core builder
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class _PreparedDoc:
    doc: SourceDocument
    title: str | None
    summary: str | None
    body: str | None
    page_offsets: tuple[int, ...] | None
    fields_map: dict[str, str | None]
    page_offsets_map: dict[str, tuple[int, ...]] | None
    row_text_truncated: bool
    prior: _PriorDocState | None
    text_unchanged: bool
    can_reuse_prior: bool
    doc_chars: int


@dataclass(slots=True)
class _PendingSlot:
    prep: _PreparedDoc
    mode: Literal["reused", "batch", "chunked"]
    est_bytes: int
    batch_future: Future[list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]]] | None = None
    batch_holder: list[list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]] | None] | None = None
    batch_index: int = 0
    batch_size: int = 0
    chunk_futures: list[Future[tuple[list[dict[str, Any]], list[CitationMiss], bool]]] | None = None


def _coerce_picklable_act_names(act_names: Container[str] | None) -> tuple[WorkerActNames, bool]:
    if act_names is None:
        return None, True
    if isinstance(act_names, Mapping):
        coerced: dict[str, str] = {}
        for key, value in act_names.items():
            if not isinstance(key, str) or not isinstance(value, str):
                return None, False
            coerced[key] = value
        return coerced, True
    if isinstance(act_names, frozenset):
        if not all(isinstance(item, str) for item in act_names):
            return None, False
        return cast(frozenset[str], act_names), True
    if isinstance(act_names, (set, list, tuple)):
        if not all(isinstance(item, str) for item in act_names):
            return None, False
        return frozenset(cast(Iterable[str], act_names)), True
    return None, False


def build_engine_citations(
    documents: Iterable[SourceDocument],
    output_dir: Path,
    *,
    release_id: str | None = None,
    citation_rigor: str = DEFAULT_RIGOR,
    policy: ExtractionPolicy | None = None,
    kinds: Sequence[str] = BULK_CITATION_KINDS,
    act_names: Container[str] | None = None,
    act_names_digest: str | None = None,
    use_refspec_act_names: bool = True,
    citation_triage_report: Path | None = None,
    triage_sample_limit: int = DEFAULT_TRIAGE_SAMPLE_LIMIT,
    emit_passages: bool = True,
    passage_max_chars: int = DEFAULT_PASSAGE_MAX_CHARS,
    passage_overlap: int = DEFAULT_PASSAGE_OVERLAP,
    prior_documents_path: Path | None = None,
    prior_config_versions: Sequence[str] = (),
    bill_catalog_digest: str | None = None,
    enacted_index_digest: str | None = None,
    enacted_names: Any | None = None,
    allow_document_fallback: bool = False,
    max_row_bytes: int = MAX_ROW_BYTES,
    max_references: int = MAX_REFERENCES,
    max_row_group_bytes: int = DEFAULT_MAX_ROW_GROUP_BYTES,
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    label: str = "SpicyRegs Bulk Text",
    workers: int | None = None,
) -> EngineBuildResult:
    """Extract SpicyEngine bulk-text citation evidence and passage tables from normalized documents."""
    validate_text_storage(text_storage)
    requested_workers = resolve_workers(workers)
    if policy is not None:
        if policy.rigor not in CLI_RIGOR_TIERS and policy.rigor != "diagnostic":
            raise ValueError(f"Unsupported policy rigor: {policy.rigor!r}")
        base_policy = policy
    else:
        if citation_rigor not in CLI_RIGOR_TIERS:
            raise ValueError(f"Unsupported --citation-rigor {citation_rigor!r}; expected one of {CLI_RIGOR_TIERS}")
        base_policy = ExtractionPolicy(rigor=citation_rigor)

    want_triage = citation_triage_report is not None
    # Keep emission policy deterministic and independent of opt-in triage reporting so the
    # produced Parquet rows and policy_digest never churn when triage reporting is toggled.
    emission_policy = base_policy.with_overrides(record_misses=False) if base_policy.record_misses else base_policy
    scan_policy = base_policy.with_overrides(record_misses=True) if want_triage else emission_policy

    resolved_kinds = tuple(dict.fromkeys(kinds))
    if not resolved_kinds:
        raise ValueError("At least one citation kind must be selected")
    coverage = cited_reference_coverage_for_kinds(resolved_kinds)

    resolved_act_names: Container[str] | None = act_names
    resolved_act_digest: str | None = act_names_digest
    if resolved_act_names is None and use_refspec_act_names:
        resolved_act_names, resolved_act_digest = load_refspec_act_names()
    act_mode = "vocab" if resolved_act_names is not None else "prose"
    role_policy = {}
    if enacted_names is not None and enacted_index_digest is None:
        enacted_index_digest = getattr(enacted_names, "digest", None)
    if enacted_index_digest is not None and set(resolved_kinds).intersection(("public_law", "statutes_at_large", "usc_section", "act_relative")):
        role_policy["enacted_name_proof"] = enacted_index_digest
    if bill_catalog_digest is not None and "bill_number" in resolved_kinds:
        role_policy["bill_title_proof"] = bill_catalog_digest
    if "gao_decision" in resolved_kinds:
        role_policy["gao_decision_source_identifiers"] = "publisher_metadata"
    if "gao_product_id" in resolved_kinds:
        role_policy["gao_report_source_identifiers"] = "publisher_metadata"
    if "nomination_id" in resolved_kinds:
        role_policy["senate_vote_nomination"] = "native_vote_document"
    if "docket_number" in resolved_kinds:
        role_policy["court_docket_agencies"] = f"1:{AGENCY_PROJECTION_SHA256}:{AGENCY_PROJECTION_UNRESOLVED_SHA256}"

    emission_digest = policy_digest(
        kinds=resolved_kinds,
        policy=emission_policy,
        max_row_bytes=max_row_bytes,
        max_references=max_references,
        include_pinpoints=True,
        allow_document_fallback=allow_document_fallback,
        act_names_mode=act_mode,
        act_names_digest=resolved_act_digest,
        options=role_policy or None,
    )
    # Workers and the diagnostic ledger describe the text scan. The producer
    # applies record identity after that scan, when it writes outgoing citations.
    scan_digest = (
        policy_digest(
            kinds=resolved_kinds,
            policy=scan_policy,
            max_row_bytes=max_row_bytes,
            max_references=max_references,
            include_pinpoints=True,
            allow_document_fallback=allow_document_fallback,
            act_names_mode=act_mode,
            act_names_digest=resolved_act_digest,
        )
        if want_triage or role_policy
        else emission_digest
    )

    extra_cfg_versions = _resolve_prior_config_versions(prior_config_versions)
    prior_index = _load_prior_documents(prior_documents_path)

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    resolved_release_id = release_id or f"spicy-regs-citations-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"

    documents_path = output_dir / "documents.parquet"
    passages_path: Path | None = (output_dir / "passages.parquet") if emit_passages else None
    dataset_manifest_path = output_dir / "dataset.json"
    metadata_path = output_dir / "build_metadata.json"

    header_metadata: dict[str, Any] = {
        "schema_version": "spicy-regs-engine-citations/1",
        "release_id": resolved_release_id,
        "rigor": emission_policy.rigor,
        "policy": emission_policy.to_policy_dict(),
        "policy_digest": emission_digest,
        "kinds": list(resolved_kinds),
        "cited_reference_coverage": list(coverage),
        "act_names_mode": act_mode,
        "act_names_digest": resolved_act_digest,
        "passage_fields": PASSAGE_FIELDS_DECLARATION if emit_passages else None,
    }
    kv_meta = {ENGINE_CITATIONS_METADATA_KEY: _compact_json(header_metadata)}
    doc_schema = DOCUMENT_SCHEMA.with_metadata(kv_meta)
    passage_schema = PASSAGE_SCHEMA.with_metadata(kv_meta)

    doc_tmp = output_dir / ".documents.parquet.tmp"
    passage_tmp = output_dir / ".passages.parquet.tmp"
    doc_batch: list[dict[str, Any]] = []
    passage_batch: list[dict[str, Any]] = []
    doc_batch_size = 512
    passage_batch_size = 1024

    seen_identities: set[tuple[str, str]] = set()
    triage = _MissTriageCollector(sample_limit=triage_sample_limit) if want_triage else None

    by_corpus: dict[str, dict[str, int]] = {}
    document_count = 0
    passage_count = 0
    cited_docs = 0
    reused_docs = 0
    truncated_docs = 0
    total_occurrences = 0
    total_selectors = 0
    extra_occ_doc_count = 0
    extra_occ_identities: list[list[str]] = []

    check_congress_subheading = "bill_number" in resolved_kinds
    worker_act_names, can_pickle_act_names = _coerce_picklable_act_names(resolved_act_names)
    custom_extractor = extract_document_citation_evidence is not _DEFAULT_EXTRACT_DOCUMENT_CITATION_EVIDENCE
    parallel_eligible = requested_workers > 1 and can_pickle_act_names and not custom_extractor

    def _flush_batch(writer: pq.ParquetWriter, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if rows:
            writer.write_table(pa.Table.from_pylist(rows, schema=schema))
            rows.clear()

    def _prepare_doc(doc: SourceDocument) -> _PreparedDoc:
        nonlocal extra_occ_doc_count
        if not _SOURCE_ID_RE.fullmatch(doc.source_id):
            raise ValueError(f"Invalid SpicyEngine source_id: {doc.source_id!r}")
        if not 0 < len(doc.member_key) <= MAX_MEMBER_KEY_CHARS or "\x00" in doc.member_key:
            raise ValueError(f"Invalid SpicyEngine member_key: {doc.member_key!r}")
        identity = (doc.source_id, doc.member_key)
        if identity in seen_identities:
            raise ValueError(f"Duplicate document identity: {identity!r}")
        seen_identities.add(identity)

        # Enforce SpicyEngine's total per-row text UTF-8 byte bound (title + summary + body <= max_row_bytes).
        title = _clean_text(doc.title)
        summary = _clean_text(doc.summary)
        # The native publication already supplies text. Keep embedded code points
        # intact so its offsets and digest verify against the source record.
        body = doc.body if doc.native_cell is not None else _clean_text(doc.body)
        page_offsets = tuple(doc.page_offsets) if doc.page_offsets else None
        row_text_truncated = False

        remaining_bytes = max_row_bytes
        if title is not None:
            title, title_bytes, did_cut = _truncate_utf8_with_len(title, min(remaining_bytes, 64 * 1024))
            row_text_truncated = row_text_truncated or did_cut
            remaining_bytes -= title_bytes
        if summary is not None:
            summary, summary_bytes, did_cut = _truncate_utf8_with_len(summary, remaining_bytes)
            row_text_truncated = row_text_truncated or did_cut
            remaining_bytes -= summary_bytes
            if not summary:
                summary = None
        if body is not None:
            body, body_bytes, did_cut = _truncate_utf8_with_len(body, remaining_bytes)
            row_text_truncated = row_text_truncated or did_cut
            if did_cut and page_offsets is not None:
                page_offsets = tuple(offset for offset in page_offsets if offset <= body_bytes) or None
            if not body:
                body = None
        if body is None:
            page_offsets = None

        fields_map: dict[str, str | None] = {"summary": summary, "body": body}
        page_offsets_map = {"body": page_offsets} if (body is not None and page_offsets) else None

        cell = doc.native_cell
        if doc.extra_occurrences:
            doc = replace(doc, extra_occurrences=tuple(
                occurrence for occurrence in doc.extra_occurrences
                if not (occurrence.get("bill_identity_proof") or occurrence.get("enacted_name_proof"))
                or (occurrence["cited_reference"].partition(":")[0] in resolved_kinds and body is not None
                    and occurrence["span_end"] <= len(body))
            ))
        if ("nomination_id" in resolved_kinds and cell is not None and body == cell.text
                and (cell.table, cell.field_path) == ("roll_call_votes", "vote_question_text")):
            vote_occurrences = senate_vote_nomination_occurrences(cell.text, cell.row)
            if vote_occurrences:
                doc = replace(doc, extra_occurrences=(*doc.extra_occurrences, *vote_occurrences))

        prior = prior_index.docs.get(identity) if prior_index.docs else None
        if prior is not None:
            summary_sha = _sha256_text(summary)
            body_sha = _sha256_text(body)
            text_unchanged = (
                prior.summary_sha256 == summary_sha
                and prior.body_sha256 == body_sha
                and prior.page_offsets == page_offsets
                and (doc.source_id not in {"gao_reports", "gao_decisions"} or prior.gao_identifiers == doc.identifiers)
            )
        else:
            text_unchanged = False

        if enacted_names is not None and doc.native_cell is None and set(resolved_kinds).intersection(
            ("public_law", "statutes_at_large", "usc_section", "act_relative")
        ):
            as_of_str = doc.document_date.isoformat() if doc.document_date is not None else None
            enacted_extras: list[Mapping[str, Any]] = []
            for fname, ftext in fields_map.items():
                if not ftext:
                    continue
                for occ in enacted_names.occurrences(ftext, source_field=fname, as_of=as_of_str):
                    if occ["cited_reference"].partition(":")[0] in resolved_kinds:
                        enacted_extras.append(dict(occ, enacted_name_proof=True))
            if enacted_extras:
                doc = replace(doc, extra_occurrences=(*doc.extra_occurrences, *enacted_extras))
        has_extra_occurrences = bool(doc.extra_occurrences)
        if has_extra_occurrences:
            extra_occ_doc_count += 1
            if extra_occ_doc_count <= _MAX_TRACKED_EXTRA_OCCURRENCE_IDENTITIES:
                extra_occ_identities.append([doc.source_id, doc.member_key])
        prior_had_extra = (
            prior_index.all_rows_unreusable_for_extra or identity in prior_index.extra_occurrences_identities
        )
        prior_matches_policy = (
            prior is not None
            and bool(prior.citation_versions)
            and prior.citation_versions[0] == emission_digest
            and (prior_index.file_policy_digest is None or prior_index.file_policy_digest == emission_digest)
        )
        can_reuse_prior = (
            text_unchanged
            and prior_matches_policy
            and not want_triage
            and not has_extra_occurrences
            and not prior_had_extra
            and not allow_document_fallback
        )
        doc_chars = (len(summary) if summary is not None else 0) + (len(body) if body is not None else 0)
        return _PreparedDoc(
            doc=doc,
            title=title,
            summary=summary,
            body=body,
            page_offsets=page_offsets,
            fields_map=fields_map,
            page_offsets_map=page_offsets_map,
            row_text_truncated=row_text_truncated,
            prior=prior,
            text_unchanged=text_unchanged,
            can_reuse_prior=can_reuse_prior,
            doc_chars=doc_chars,
        )

    def _emit_doc(
        prep: _PreparedDoc,
        *,
        cited_refs: list[str],
        occ_json: str,
        occ_count: int,
        ev_truncated: bool,
        misses: Sequence[CitationMiss],
        occ_for_projection: DocumentCitationEvidence | str,
        reused: bool,
    ) -> None:
        nonlocal document_count, passage_count, cited_docs, reused_docs, truncated_docs
        nonlocal total_occurrences, total_selectors

        doc = prep.doc
        if doc.source_id in _COURT_CITATION_SOURCES:
            context_kind, permits = "docket_number:", _court_regulatory_docket
        elif doc.native_cell and doc.source_id in {"state_actions", "state_stages"}:
            context_kind, permits = "executive_order:", _state_record_federal_order
        else:
            context_kind, permits = "", None
        if permits and any(ref.startswith(context_kind) for ref in cited_refs):
            outgoing = [
                occ for occ in json.loads(occ_json)
                if not occ["cited_reference"].startswith(context_kind)
                or permits(occ, prep.fields_map[occ["source_field"]] or "")
            ]
            if len(outgoing) != occ_count:
                surviving = {
                    ref for occ in outgoing for ref in (occ["cited_reference"], *occ.get("cited_reference_aliases", ()))
                }
                cited_refs = [ref for ref in cited_refs if ref in surviving]
                occ_count = len(outgoing)
                occ_json = _compact_json(outgoing)
                occ_for_projection = occ_json
        # GAO file and product numbers identify the publisher's own record.
        # Keep them searchable as identifiers and publish links to other records.
        if doc.source_id == "gao_reports" and "gao_product_id" in resolved_kinds:
            own = {f"gao_product_id:{identifier.upper()}" for identifier in doc.identifiers}
        elif doc.source_id == "gao_decisions" and "gao_decision" in resolved_kinds:
            own = {
                f"gao_decision:{match.citation.decision_id}"
                for identifier in doc.identifiers
                for match in find_gao_decision_citations(identifier)
            }
        else:
            own = None
        if own and not own.isdisjoint(cited_refs):
            cited_refs = [ref for ref in cited_refs if ref not in own]
            outgoing = [occ for occ in json.loads(occ_json) if occ["cited_reference"] not in own]
            occ_count = len(outgoing)
            occ_json = _compact_json(outgoing)
            occ_for_projection = occ_json
        prior = prep.prior
        if reused and prior is not None:
            citation_versions = _merge_citation_versions(
                emission_digest,
                prior_versions=prior.citation_versions,
                extra_config_versions=extra_cfg_versions,
            )
            reused_docs += 1
        else:
            prior_compatible = prior.citation_versions if (prep.text_unchanged and prior is not None) else ()
            citation_versions = _merge_citation_versions(
                emission_digest,
                prior_versions=prior_compatible,
                extra_config_versions=extra_cfg_versions,
            )

        cell = doc.native_cell
        if cell is not None:
            provenance: dict[str, Any] = {
                "source_table": cell.table,
                "source_record_id": cell.record_id,
                "source_field_path": cell.field_path,
                "source_role": cell.role,
            }
        elif doc.source_table is not None:
            provenance = {
                "source_table": doc.source_table,
                "source_record_id": doc.source_record_id,
                "source_field_path": doc.source_field_path,
                "source_role": doc.source_role,
            }
        else:
            provenance = {
                "source_table": None,
                "source_record_id": None,
                "source_field_path": None,
                "source_role": None,
            }
        anchored: list[dict[str, Any]] = json.loads(occ_json) if occ_count else []
        if cell is not None and anchored:
            original_ranges = {}
            original_sha = None
            if cell.role == "rendered_html" and not cell.exact_native_text and prep.body == cell.text:
                original = cell.row[cell.field_path]
                rendered_ranges = []
                for occ in anchored:
                    bounds = (occ["span_start"], occ["span_end"])
                    if "source_segments" in occ:
                        rendered_ranges.extend(validated_segments(occ["source_segments"], *bounds))
                    else:
                        rendered_ranges.append(bounds)
                original_ranges = contiguous_html_quote_ranges(
                    original, cell.text, rendered_ranges, render=strip_html_xml
                )
                if original_ranges:
                    original_sha = _sha256_text(original)
            for occurrence in anchored:
                occurrence.update(provenance)
                occurrence.pop("source_record_href", None)
                if prep.fields_map.get(occurrence["source_field"]) != cell.text:
                    continue
                rendered_span = occurrence["span_start"], occurrence["span_end"]
                original_span = original_ranges.get(rendered_span)
                original_segments = None
                if original_ranges and "source_segments" in occurrence:
                    segments = validated_segments(occurrence["source_segments"], *rendered_span)
                    if all(segment in original_ranges for segment in segments):
                        original_segments = tuple(original_ranges[segment] for segment in segments)
                        original_span = (original_segments[0][0], original_segments[-1][1])
                href = _native_source_href(
                    cell, occurrence, original_span=original_span,
                    original_segments=original_segments, original_sha256=original_sha,
                )
                if href is not None:
                    occurrence["source_record_href"] = href
        elif anchored and (
            doc.field_provenance
            or (provenance["source_table"] and provenance["source_record_id"] and provenance["source_field_path"])
        ):
            default_prov = (
                {k: v for k, v in provenance.items() if v is not None}
                if (provenance["source_table"] and provenance["source_record_id"] and provenance["source_field_path"])
                else None
            )
            for occurrence in anchored:
                occ_field = occurrence.get("source_field")
                field_prov = (
                    doc.field_provenance.get(occ_field)
                    if (doc.field_provenance and isinstance(occ_field, str))
                    else None
                )
                if field_prov:
                    occurrence.update(field_prov)
                elif default_prov and not doc.field_provenance:
                    occurrence.update(default_prov)
        if anchored:
            for occurrence in anchored:
                if "citation_role" not in occurrence and "citation_rank" not in occurrence:
                    occurrence["citation_role"] = "guard"
            occ_json = _compact_json(anchored)
        role_cols = partition_citation_roles(cited_refs, anchored, default_tier="guard")
        summary_sha256 = _sha256_text(prep.summary)
        body_sha256 = _sha256_text(prep.body)

        row_truncated = prep.row_text_truncated or ev_truncated
        row_miss_count = 0
        if not reused and triage is not None and misses:
            triage.record(doc.source_id, doc.member_key, misses)
            row_miss_count = len(misses)

        corpus_values = list(doc.corpus) if doc.corpus else [doc.source_id]
        agency_values = list(doc.agency_code)
        doc_batch.append(
            {
                "source_id": doc.source_id,
                "member_key": doc.member_key,
                "title": prep.title,
                "source_url": _clean_short(doc.source_url, max_len=2048),
                "identifiers": list(doc.identifiers),
                "summary": prep.summary,
                "body": prep.body,
                "summary_sha256": summary_sha256,
                "body_sha256": body_sha256,
                "page_offsets": list(prep.page_offsets) if prep.page_offsets else None,
                "agency_code": agency_values,
                "document_type": list(doc.document_type),
                "docket_id": list(doc.docket_id),
                "rin": list(doc.rin),
                "corpus": corpus_values,
                "document_date": doc.document_date,
                "cited_reference": cited_refs,
                "cited_defining": role_cols["cited_defining"],
                "cited_value": role_cols["cited_value"],
                "cited_amending": role_cols["cited_amending"],
                "cited_guard": role_cols["cited_guard"],
                "citation_occurrences": occ_json,
                "citation_versions": citation_versions,
                **provenance,
            }
        )
        document_count += 1
        if len(doc_batch) >= doc_batch_size:
            _flush_batch(doc_writer, doc_batch, doc_schema)

        if cited_refs:
            cited_docs += 1
        if row_truncated:
            truncated_docs += 1
        total_occurrences += occ_count
        total_selectors += len(cited_refs)

        c_stats = by_corpus.setdefault(
            doc.source_id,
            {
                "documents": 0,
                "cited_documents": 0,
                "passages": 0,
                "cited_passages": 0,
                "occurrences": 0,
                "misses": 0,
                "truncated_documents": 0,
            },
        )
        c_stats["documents"] += 1
        if cited_refs:
            c_stats["cited_documents"] += 1
        c_stats["occurrences"] += occ_count
        c_stats["misses"] += row_miss_count
        if row_truncated:
            c_stats["truncated_documents"] += 1

        if passage_writer is not None:
            doc_passages: list[dict[str, Any]] = []
            if prep.summary is not None:
                doc_passages.extend(
                    _chunk_field_text(
                        prep.summary,
                        source_field="summary",
                        page_offsets=None,
                        max_chars=passage_max_chars,
                        overlap=passage_overlap,
                    )
                )
            if prep.body is not None:
                doc_passages.extend(
                    _chunk_field_text(
                        prep.body,
                        source_field="body",
                        page_offsets=prep.page_offsets,
                        max_chars=passage_max_chars,
                        overlap=passage_overlap,
                    )
                )
            if doc_passages:
                projected = project_passage_citations(occ_for_projection, doc_passages)
                for span_row, p_refs in zip(doc_passages, projected, strict=True):
                    passage_batch.append(
                        {
                            "source_id": doc.source_id,
                            "member_key": doc.member_key,
                            "source_field": span_row["source_field"],
                            "char_start": span_row["char_start"],
                            "char_end": span_row["char_end"],
                            "excerpt": span_row["excerpt"],
                            "page": span_row["page"],
                            "page_at": span_row["page_at"],
                            "text": span_row["text"],
                            "cited_reference": p_refs,
                            "agency_code": agency_values,
                            "corpus": corpus_values,
                            "document_date": doc.document_date,
                        }
                    )
                    passage_count += 1
                    c_stats["passages"] += 1
                    if p_refs:
                        c_stats["cited_passages"] += 1
                if len(passage_batch) >= passage_batch_size:
                    _flush_batch(passage_writer, passage_batch, passage_schema)

    def _emit_reused(prep: _PreparedDoc) -> None:
        prior = prep.prior
        assert prior is not None
        occ_json = prior.citation_occurrences
        occ_count = len(json.loads(occ_json)) if occ_json != "[]" else 0
        _emit_doc(
            prep,
            cited_refs=list(prior.cited_reference),
            occ_json=occ_json,
            occ_count=occ_count,
            ev_truncated=False,
            misses=(),
            occ_for_projection=occ_json,
            reused=True,
        )

    def _process_inline(prep: _PreparedDoc) -> None:
        if prep.can_reuse_prior and prep.prior is not None:
            _emit_reused(prep)
            return
        doc_ctx = None if custom_extractor else _source_document_context(prep.doc)
        extra_kwargs: dict[str, Any] = {}
        if doc_ctx is not None:
            extra_kwargs["document_context"] = doc_ctx
        evidence = extract_document_citation_evidence(
            prep.fields_map,
            kinds=resolved_kinds,
            page_offsets=prep.page_offsets_map,
            extra_occurrences=prep.doc.extra_occurrences,
            max_row_bytes=max_row_bytes,
            max_references=max_references,
            policy=scan_policy,
            document_congress=prep.doc.document_congress,
            allow_document_fallback=allow_document_fallback,
            act_names=resolved_act_names,
            act_names_digest=resolved_act_digest,
            include_pinpoints=True,
            **extra_kwargs,
        )
        engine_cols = evidence.to_engine_columns()
        _emit_doc(
            prep,
            cited_refs=list(engine_cols["cited_reference"]),
            occ_json=str(engine_cols["citation_occurrences"]),
            occ_count=len(evidence.occurrences),
            ev_truncated=evidence.truncated,
            misses=evidence.misses,
            occ_for_projection=evidence,
            reused=False,
        )

    def _plan_doc_chunks(
        prep: _PreparedDoc,
        *,
        num_chunks: int,
    ) -> list[tuple[str, str, int, int, int, int | None]] | None:
        summary_chunks = (
            plan_field_chunks(
                prep.summary,
                num_chunks=num_chunks,
                min_field_chars=LARGE_FIELD_CHUNK_THRESHOLD,
                halo_chars=DEFAULT_HALO_CHARS,
                check_congress_subheading=check_congress_subheading,
            )
            if prep.summary is not None
            else None
        )
        body_chunks = (
            plan_field_chunks(
                prep.body,
                num_chunks=num_chunks,
                min_field_chars=LARGE_FIELD_CHUNK_THRESHOLD,
                halo_chars=DEFAULT_HALO_CHARS,
                check_congress_subheading=check_congress_subheading,
            )
            if prep.body is not None
            else None
        )
        if summary_chunks is None and body_chunks is None:
            return None
        tasks: list[tuple[Any, ...]] = []
        doc_ctx = _source_document_context(prep.doc)
        if prep.summary is not None:
            if summary_chunks is not None:
                tasks.extend(
                    ("summary", prep.summary[hs:he], hs, cs, ce, prep.doc.document_congress, doc_ctx)
                    for hs, he, cs, ce in summary_chunks
                )
            else:
                tasks.append(("summary", prep.summary, 0, 0, len(prep.summary), prep.doc.document_congress, doc_ctx))
        if prep.body is not None:
            if body_chunks is not None:
                tasks.extend(
                    ("body", prep.body[hs:he], hs, cs, ce, prep.doc.document_congress, doc_ctx)
                    for hs, he, cs, ce in body_chunks
                )
            else:
                tasks.append(("body", prep.body, 0, 0, len(prep.body), prep.doc.document_congress, doc_ctx))
        return tasks

    doc_writer = ParquetWriter(doc_tmp, doc_schema, compression="zstd", max_bytes=max_row_group_bytes)
    passage_writer = (
        ParquetWriter(passage_tmp, passage_schema, compression="zstd", max_bytes=max_row_group_bytes)
        if emit_passages
        else None
    )
    try:
        doc_iter = iter(documents)
        if not parallel_eligible:
            for doc in doc_iter:
                _process_inline(_prepare_doc(doc))
        else:
            # Probe initial bounded window before spawning processes so tiny/empty/fully-reused
            # batches stay in-process with zero spawn overhead.
            probe_max_docs = max(32, 4 * requested_workers)
            probe_max_chars = max(MIN_PARALLEL_BYTES * 2, 4 * 1024 * 1024)
            probe_docs: list[_PreparedDoc] = []
            probe_chars = 0
            stream_exhausted = False
            while len(probe_docs) < probe_max_docs and probe_chars < probe_max_chars:
                try:
                    raw_doc = next(doc_iter)
                except StopIteration:
                    stream_exhausted = True
                    break
                prep = _prepare_doc(raw_doc)
                probe_docs.append(prep)
                probe_chars += prep.doc_chars

            peek_doc: _PreparedDoc | None = None
            if not stream_exhausted:
                try:
                    peek_doc = _prepare_doc(next(doc_iter))
                except StopIteration:
                    stream_exhausted = True

            need_extract_docs = 0
            need_extract_chars = 0
            has_chunkable_doc = False
            for prep in probe_docs:
                if prep.can_reuse_prior:
                    continue
                need_extract_docs += 1
                need_extract_chars += prep.doc_chars
                if not has_chunkable_doc:
                    chunk_target = requested_workers * 2
                    if (
                        prep.summary is not None
                        and plan_field_chunks(
                            prep.summary,
                            num_chunks=chunk_target,
                            min_field_chars=LARGE_FIELD_CHUNK_THRESHOLD,
                            halo_chars=DEFAULT_HALO_CHARS,
                            check_congress_subheading=check_congress_subheading,
                        )
                        is not None
                    ) or (
                        prep.body is not None
                        and plan_field_chunks(
                            prep.body,
                            num_chunks=chunk_target,
                            min_field_chars=LARGE_FIELD_CHUNK_THRESHOLD,
                            halo_chars=DEFAULT_HALO_CHARS,
                            check_congress_subheading=check_congress_subheading,
                        )
                        is not None
                    ):
                        has_chunkable_doc = True

            should_parallelize = (
                not stream_exhausted
                or has_chunkable_doc
                or (need_extract_docs >= 2 and need_extract_chars >= MIN_PARALLEL_BYTES)
            )

            if not should_parallelize:
                for prep in probe_docs:
                    _process_inline(prep)
            else:
                effective_workers = (
                    requested_workers
                    if (not stream_exhausted or has_chunkable_doc)
                    else max(1, min(requested_workers, need_extract_docs))
                )
                pool: ProcessPoolExecutor | None = None
                pending_slots: deque[_PendingSlot] = deque()
                in_flight_bytes = 0
                in_flight_tasks = 0
                max_in_flight_tasks = max(8, 3 * effective_workers)
                max_in_flight_docs = max(128, max_in_flight_tasks * _MICROBATCH_MAX_DOCS)
                max_in_flight_bytes = max(8 * 1024 * 1024, 4 * 1024 * 1024 * effective_workers)
                small_batch_preps: list[_PreparedDoc] = []
                small_batch_chars = 0
                scan_policy_dict = scan_policy.to_policy_dict()

                def _ensure_pool() -> ProcessPoolExecutor:
                    nonlocal pool
                    if pool is None:
                        pool = ProcessPoolExecutor(
                            max_workers=effective_workers,
                            mp_context=get_context("spawn"),
                            initializer=init_citation_worker,
                            initargs=(
                                resolved_kinds,
                                scan_policy_dict,
                                worker_act_names,
                                resolved_act_digest,
                                max_row_bytes,
                                max_references,
                                allow_document_fallback,
                                scan_digest,
                            ),
                        )
                    return pool

                def _serialize_extra_occurrences(
                    raw_extras: tuple[Mapping[str, Any], ...],
                ) -> tuple[Any, ...]:
                    if not raw_extras:
                        return ()
                    return tuple(dict(item) if isinstance(item, Mapping) else item for item in raw_extras)

                def _resolve_oldest_slot() -> None:
                    nonlocal in_flight_bytes, in_flight_tasks
                    slot = pending_slots.popleft()
                    in_flight_bytes = max(0, in_flight_bytes - slot.est_bytes)
                    prep = slot.prep
                    if slot.mode == "reused":
                        _emit_reused(prep)
                        return
                    if slot.mode == "batch":
                        assert slot.batch_future is not None and slot.batch_holder is not None
                        batch_results = slot.batch_holder[0]
                        if batch_results is None:
                            batch_results = slot.batch_future.result()
                            slot.batch_holder[0] = batch_results
                        cited_refs, occ_json, occ_count, ev_truncated, misses = batch_results[slot.batch_index]
                        if slot.batch_index + 1 >= slot.batch_size:
                            slot.batch_holder[0] = None
                            in_flight_tasks = max(0, in_flight_tasks - 1)
                        _emit_doc(
                            prep,
                            cited_refs=cited_refs,
                            occ_json=occ_json,
                            occ_count=occ_count,
                            ev_truncated=ev_truncated,
                            misses=misses,
                            occ_for_projection=occ_json,
                            reused=False,
                        )
                        return
                    assert slot.chunk_futures is not None
                    in_flight_tasks = max(0, in_flight_tasks - len(slot.chunk_futures))
                    combined_occs: list[Mapping[str, Any]] = []
                    combined_misses: list[CitationMiss] = []
                    any_chunk_truncated = False
                    for fut in slot.chunk_futures:
                        chunk_occs, chunk_misses, chunk_truncated = fut.result()
                        if chunk_truncated:
                            any_chunk_truncated = True
                        elif not any_chunk_truncated:
                            combined_occs.extend(chunk_occs)
                            if want_triage and chunk_misses:
                                combined_misses.extend(chunk_misses)
                    if any_chunk_truncated:
                        # Fail-closed fallback: rescan whole document single-pass so global
                        # max_references / max_row_bytes caps match workers=1 identically.
                        _process_inline(prep)
                        return
                    if prep.doc.extra_occurrences:
                        combined_occs.extend(prep.doc.extra_occurrences)
                    final_ev = extract_document_citation_evidence(
                        prep.fields_map,
                        kinds=(),
                        page_offsets=prep.page_offsets_map,
                        extra_occurrences=combined_occs,
                        max_row_bytes=max_row_bytes,
                        max_references=max_references,
                        policy=scan_policy,
                        document_congress=prep.doc.document_congress,
                        allow_document_fallback=allow_document_fallback,
                        act_names=resolved_act_names,
                        act_names_digest=resolved_act_digest,
                        include_pinpoints=True,
                    )
                    if want_triage and final_ev.misses:
                        combined_misses.extend(final_ev.misses)
                    if want_triage and combined_misses:
                        combined_misses.sort(
                            key=lambda m: (m.source_field, m.span_start, m.span_end, m.kind, m.reason)
                        )
                    engine_cols = final_ev.to_engine_columns()
                    _emit_doc(
                        prep,
                        cited_refs=list(engine_cols["cited_reference"]),
                        occ_json=str(engine_cols["citation_occurrences"]),
                        occ_count=len(final_ev.occurrences),
                        ev_truncated=final_ev.truncated,
                        misses=combined_misses,
                        occ_for_projection=final_ev,
                        reused=False,
                    )

                def _flush_small_batch() -> None:
                    nonlocal in_flight_bytes, in_flight_tasks, small_batch_chars
                    if not small_batch_preps:
                        return
                    payloads = [
                        (
                            item.fields_map,
                            item.page_offsets_map,
                            _serialize_extra_occurrences(item.doc.extra_occurrences),
                            item.doc.document_congress,
                            _source_document_context(item.doc),
                        )
                        for item in small_batch_preps
                    ]
                    fut = _ensure_pool().submit(extract_doc_batch_worker, payloads)
                    holder: list[list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]] | None] = [None]
                    batch_len = len(small_batch_preps)
                    in_flight_tasks += 1
                    for idx, item in enumerate(small_batch_preps):
                        est = max(1, item.doc_chars)
                        pending_slots.append(
                            _PendingSlot(
                                prep=item,
                                mode="batch",
                                est_bytes=est,
                                batch_future=fut,
                                batch_holder=holder,
                                batch_index=idx,
                                batch_size=batch_len,
                            )
                        )
                        in_flight_bytes += est
                    small_batch_preps.clear()
                    small_batch_chars = 0

                def _submit_prepared(prep: _PreparedDoc) -> None:
                    nonlocal in_flight_bytes, in_flight_tasks, small_batch_chars
                    if prep.can_reuse_prior and prep.prior is not None:
                        _flush_small_batch()
                        if not pending_slots:
                            _emit_reused(prep)
                        else:
                            est = max(1, prep.doc_chars)
                            pending_slots.append(_PendingSlot(prep=prep, mode="reused", est_bytes=est))
                            in_flight_bytes += est
                    else:
                        chunk_tasks = _plan_doc_chunks(prep, num_chunks=effective_workers * 2)
                        if chunk_tasks is not None:
                            _flush_small_batch()
                            active_pool = _ensure_pool()
                            chunk_futs = [active_pool.submit(extract_field_chunk_worker, task) for task in chunk_tasks]
                            est = max(1, prep.doc_chars)
                            in_flight_tasks += len(chunk_futs)
                            pending_slots.append(
                                _PendingSlot(
                                    prep=prep,
                                    mode="chunked",
                                    est_bytes=est,
                                    chunk_futures=chunk_futs,
                                )
                            )
                            in_flight_bytes += est
                        elif prep.doc_chars >= _MICROBATCH_SMALL_DOC_MAX_CHARS:
                            _flush_small_batch()
                            payload = [
                                (
                                    prep.fields_map,
                                    prep.page_offsets_map,
                                    _serialize_extra_occurrences(prep.doc.extra_occurrences),
                                    prep.doc.document_congress,
                                    _source_document_context(prep.doc),
                                )
                            ]
                            fut = _ensure_pool().submit(extract_doc_batch_worker, payload)
                            holder: list[list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]] | None] = [
                                None
                            ]
                            est = max(1, prep.doc_chars)
                            in_flight_tasks += 1
                            pending_slots.append(
                                _PendingSlot(
                                    prep=prep,
                                    mode="batch",
                                    est_bytes=est,
                                    batch_future=fut,
                                    batch_holder=holder,
                                    batch_index=0,
                                    batch_size=1,
                                )
                            )
                            in_flight_bytes += est
                        else:
                            small_batch_preps.append(prep)
                            small_batch_chars += prep.doc_chars
                            if (
                                small_batch_chars >= _MICROBATCH_TARGET_CHARS
                                or len(small_batch_preps) >= _MICROBATCH_MAX_DOCS
                            ):
                                _flush_small_batch()

                    while pending_slots and (
                        in_flight_tasks >= max_in_flight_tasks
                        or len(pending_slots) >= max_in_flight_docs
                        or in_flight_bytes >= max_in_flight_bytes
                    ):
                        _resolve_oldest_slot()

                try:
                    for prep in probe_docs:
                        _submit_prepared(prep)
                    if peek_doc is not None:
                        _submit_prepared(peek_doc)
                    for raw_doc in doc_iter:
                        _submit_prepared(_prepare_doc(raw_doc))
                    _flush_small_batch()
                    while pending_slots:
                        _resolve_oldest_slot()
                except BaseException:
                    if pool is not None:
                        pool.shutdown(wait=True, cancel_futures=True)
                    raise
                else:
                    if pool is not None:
                        pool.shutdown(wait=True)

        _flush_batch(doc_writer, doc_batch, doc_schema)
        if document_count == 0:
            doc_writer.write_table(pa.Table.from_pylist([], schema=doc_schema))
        if passage_writer is not None:
            _flush_batch(passage_writer, passage_batch, passage_schema)
            if passage_count == 0:
                passage_writer.write_table(pa.Table.from_pylist([], schema=passage_schema))
    except BaseException:
        doc_writer.close()
        if passage_writer is not None:
            passage_writer.close()
        doc_tmp.unlink(missing_ok=True)
        passage_tmp.unlink(missing_ok=True)
        raise
    else:
        reuse_meta = {
            "extra_occurrences_documents": extra_occ_doc_count,
            "extra_occurrences_identities": (
                extra_occ_identities
                if extra_occ_doc_count <= _MAX_TRACKED_EXTRA_OCCURRENCE_IDENTITIES
                else None
            ),
        }
        doc_writer.add_key_value_metadata({ENGINE_CITATIONS_REUSE_METADATA_KEY: _compact_json(reuse_meta)})
        doc_writer.close()
        if passage_writer is not None:
            passage_writer.close()
        doc_tmp.replace(documents_path)
        if passages_path is not None:
            passage_tmp.replace(passages_path)

    metadata_payload: dict[str, Any] = {
        **header_metadata,
        "documents": document_count,
        "passages": passage_count,
        "cited_documents": cited_docs,
        "reused_documents": reused_docs,
        "truncated_documents": truncated_docs,
        "total_occurrences": total_occurrences,
        "total_selectors": total_selectors,
        "by_corpus": by_corpus,
    }

    dataset_manifest = build_dataset_manifest(
        documents_path,
        release_id=resolved_release_id,
        kinds=resolved_kinds,
        label=label,
        text_storage=text_storage,
    )
    dataset_manifest_path.write_text(
        json.dumps(dataset_manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    metadata_path.write_text(json.dumps(metadata_payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    triage_path: Path | None = None
    total_misses = 0
    if triage is not None and citation_triage_report is not None:
        triage_path = Path(citation_triage_report)
        triage_path.parent.mkdir(parents=True, exist_ok=True)
        total_misses = triage.total_misses
        triage_payload = {
            "schema_version": "spicy-regs-citation-triage/1",
            "release_id": resolved_release_id,
            "rigor": emission_policy.rigor,
            "policy": emission_policy.to_policy_dict(),
            "policy_digest": emission_digest,
            "diagnostic_policy_digest": scan_digest,
            "kinds": list(resolved_kinds),
            "act_names_mode": act_mode,
            "act_names_digest": resolved_act_digest,
            "documents_scanned": document_count,
            "documents_with_citations": cited_docs,
            "documents_truncated": truncated_docs,
            "total_selectors": total_selectors,
            "total_occurrences": total_occurrences,
            "total_misses": total_misses,
            "by_corpus": by_corpus,
            "miss_summary": triage.summary(),
        }
        triage_path.write_text(json.dumps(triage_payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    return EngineBuildResult(
        documents_path=documents_path,
        passages_path=passages_path,
        dataset_manifest_path=dataset_manifest_path,
        metadata_path=metadata_path,
        triage_report_path=triage_path,
        policy_digest=emission_digest,
        cited_reference_coverage=coverage,
        document_count=document_count,
        passage_count=passage_count,
        cited_document_count=cited_docs,
        reused_document_count=reused_docs,
        truncated_document_count=truncated_docs,
        total_occurrences=total_occurrences,
        total_misses=total_misses,
        by_corpus=by_corpus,
    )


def compare_document_rigor_tiers(
    doc: SourceDocument,
    *,
    tiers: Sequence[str] = CLI_RIGOR_TIERS,
    kinds: Sequence[str] = BULK_CITATION_KINDS,
    act_names: Container[str] | None = None,
    act_names_digest: str | None = None,
    use_refspec_act_names: bool = True,
    sample_limit: int = 5,
) -> dict[str, Any]:
    """Compare extraction across rigor tiers on one ``SourceDocument`` via ``engine_evidence.compare_rigor_tiers``."""
    resolved_act_names, resolved_act_digest = act_names, act_names_digest
    if resolved_act_names is None and use_refspec_act_names:
        resolved_act_names, resolved_act_digest = load_refspec_act_names()
    doc_ctx = _source_document_context(doc)
    extra_kwargs: dict[str, Any] = {}
    if doc_ctx is not None:
        extra_kwargs["document_context"] = doc_ctx
    return compare_rigor_tiers(
        {"summary": _clean_text(doc.summary), "body": _clean_text(doc.body)},
        tiers=tiers,
        kinds=kinds,
        page_offsets={"body": doc.page_offsets} if (doc.body and doc.page_offsets) else None,
        extra_occurrences=doc.extra_occurrences,
        document_congress=doc.document_congress,
        act_names=resolved_act_names,
        act_names_digest=resolved_act_digest,
        sample_limit=sample_limit,
        **extra_kwargs,
    )


# --------------------------------------------------------------------------- #
# Directory / multi-corpus orchestration & CLI
# --------------------------------------------------------------------------- #


def _existing(explicit: Path | None, input_dir: Path | None, *relative_candidates: str) -> Path | None:
    if explicit is not None:
        return explicit if explicit.exists() else None
    if input_dir is None:
        return None
    for rel in relative_candidates:
        candidate = input_dir / rel
        if candidate.exists():
            return candidate
    return None


def iter_selected_corpora(
    *,
    corpora: Sequence[str] = ALL_CORPORA,
    input_dir: Path | None = None,
    fr_bodies_path: Path | None = None,
    federal_register_path: Path | None = None,
    dockets_path: Path | None = None,
    documents_path: Path | None = None,
    comments_path: Path | None = None,
    gao_reports_path: Path | None = None,
    gao_decisions_path: Path | None = None,
    crs_reports_path: Path | None = None,
    crs_report_files_path: Path | None = None,
    hearing_transcripts_path: Path | None = None,
    committee_reports_path: Path | None = None,
    report_sections_path: Path | None = None,
    unified_agenda_path: Path | None = None,
    bill_publisher_summaries_path: Path | None = None,
    uscode_sections_path: Path | None = None,
    uscode_editions_path: Path | None = None,
    uscode_structure_path: Path | None = None,
    court_opinion_texts_path: Path | None = None,
    court_opinion_clusters_path: Path | None = None,
    grants_opportunities_path: Path | None = None,
    max_rows_per_corpus: int | None = None,
    coverage: LegacyCitationCoverage | None = None,
) -> Iterator[SourceDocument]:
    """Yield ``SourceDocument`` rows across all selected corpora whose input Parquet files exist."""
    unknown = [c for c in corpora if c not in ALL_CORPORA]
    if unknown:
        raise ValueError(f"Unsupported corpus name(s): {', '.join(unknown)}; expected subset of {ALL_CORPORA}")

    fr_meta_p = _existing(federal_register_path, input_dir, "federal_register.parquet")
    builders: dict[str, Callable[[], Iterator[SourceDocument]]] = {}

    fr_bodies_p = _existing(fr_bodies_path, input_dir, "federal_register_document_bodies.parquet")
    if fr_bodies_p is not None:
        builders["federal_register_bodies"] = lambda p=fr_bodies_p: iter_federal_register_bodies(
            p, federal_register_path=fr_meta_p, limit=max_rows_per_corpus, coverage=coverage
        )
    if fr_meta_p is not None:
        builders["federal_register"] = lambda p=fr_meta_p: iter_federal_register(p, limit=max_rows_per_corpus, coverage=coverage)

    dockets_p = _existing(dockets_path, input_dir, "dockets.parquet")
    if dockets_p is not None:
        builders["regulations_dockets"] = lambda p=dockets_p: iter_regulations_dockets(p, limit=max_rows_per_corpus, coverage=coverage)

    docs_p = _existing(documents_path, input_dir, "documents.parquet")
    if docs_p is not None:
        builders["regulations_documents"] = lambda p=docs_p: iter_regulations_documents(p, limit=max_rows_per_corpus, coverage=coverage)

    comments_p = _existing(comments_path, input_dir, "comments.parquet", "comments")
    if comments_p is not None:
        builders["regulations_comments"] = lambda p=comments_p: iter_regulations_comments(p, limit=max_rows_per_corpus)

    gao_rep_p = _existing(gao_reports_path, input_dir, "gao_reports.parquet")
    if gao_rep_p is not None:
        builders["gao_reports"] = lambda p=gao_rep_p: iter_gao_reports(p, limit=max_rows_per_corpus, coverage=coverage)

    gao_dec_p = _existing(gao_decisions_path, input_dir, "gao_decisions.parquet")
    if gao_dec_p is not None:
        builders["gao_decisions"] = lambda p=gao_dec_p: iter_gao_decisions(p, limit=max_rows_per_corpus, coverage=coverage)

    crs_rep_p = _existing(crs_reports_path, input_dir, "crs_reports.parquet")
    crs_files_p = _existing(crs_report_files_path, input_dir, "crs_report_files.parquet")
    if crs_rep_p is not None or crs_files_p is not None:
        builders["crs_reports"] = lambda rp=crs_rep_p, fp=crs_files_p: iter_crs_reports(
            crs_reports_path=rp, crs_report_files_path=fp, limit=max_rows_per_corpus, coverage=coverage
        )

    hearings_p = _existing(hearing_transcripts_path, input_dir, "hearing_transcripts.parquet")
    if hearings_p is not None:
        builders["hearing_transcripts"] = lambda p=hearings_p: iter_hearing_transcripts(p, limit=max_rows_per_corpus, coverage=coverage)

    cr_p = _existing(committee_reports_path, input_dir, "committee_reports.parquet")
    rs_p = _existing(report_sections_path, input_dir, "report_sections.parquet")
    if cr_p is not None or rs_p is not None:
        builders["committee_reports"] = lambda cp=cr_p, sp=rs_p: iter_committee_reports(
            committee_reports_path=cp, report_sections_path=sp, limit=max_rows_per_corpus, coverage=coverage
        )

    ua_p = _existing(unified_agenda_path, input_dir, "unified_agenda.parquet")
    if ua_p is not None:
        builders["unified_agenda"] = lambda p=ua_p: iter_unified_agenda(
            p, limit=max_rows_per_corpus, coverage=coverage
        )

    bps_p = _existing(bill_publisher_summaries_path, input_dir, "bill_publisher_summaries.parquet")
    if bps_p is not None:
        builders["bill_publisher_summaries"] = lambda p=bps_p: iter_bill_publisher_summaries(
            p, limit=max_rows_per_corpus, coverage=coverage
        )

    usc_sec_p = _existing(uscode_sections_path, input_dir, "uscode_edition_sections.parquet", "uscode_edition_sections")
    usc_ed_p = _existing(uscode_editions_path, input_dir, "uscode_editions.parquet")
    usc_st_p = _existing(uscode_structure_path, input_dir, "uscode_edition_structure.parquet", "uscode_edition_structure")
    if usc_sec_p is not None:
        builders["uscode_sections"] = lambda sp=usc_sec_p, ep=usc_ed_p, stp=usc_st_p: iter_uscode_sections(
            sp, editions_path=ep, structure_path=stp, limit=max_rows_per_corpus, coverage=coverage
        )

    cot_p = _existing(court_opinion_texts_path, input_dir, "court_opinion_texts.parquet", "court_opinion_texts")
    coc_p = _existing(court_opinion_clusters_path, input_dir, "court_opinion_clusters.parquet", "court_opinion_clusters")
    if cot_p is not None or coc_p is not None:
        builders["court_opinions"] = lambda tp=cot_p, cp=coc_p: iter_court_opinions(
            opinion_texts_path=tp, opinion_clusters_path=cp, limit=max_rows_per_corpus, coverage=coverage
        )

    grants_p = _existing(grants_opportunities_path, input_dir, "grants_opportunity_observations.parquet")
    if grants_p is not None:
        builders["grants_opportunities"] = lambda p=grants_p: iter_grants_opportunities(
            p, limit=max_rows_per_corpus, coverage=coverage
        )

    for corpus in dict.fromkeys(corpora):
        loader = builders.get(corpus)
        if loader is not None:
            yield from loader()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="build-engine-citations",
        description="Build SpicyEngine bulk-text citation and passage Parquet tables from SpicyRegs corpora.",
    )
    parser.add_argument("--input-dir", type=Path, default=None, help="Directory holding SpicyRegs Parquet inputs")
    parser.add_argument("--citation-date-parent-dir", type=Path, help="Optional selected native parent tables used only for dated references")
    parser.add_argument("--citation-enacted-index", type=Path, help="Pinned popular-name and legislative enactment catalog manifest for exact named public laws")
    parser.add_argument("--bill-enactments", type=Path, help="Selected bill_id, law_type and public_law_number table for directly attached enactment references")
    parser.add_argument("--bill-purpose-index", type=Path, help="Verified BILLSTATUS title and CRS summary manifest for paired bill purposes")
    parser.add_argument("--bill-catalog", type=Path, help="Selected bill catalog with bill_id and title to corroborate printed bill references")
    parser.add_argument(
        "--selected-input-dir", type=Path, help="Directory holding approved native publication Parquet tables",
    )
    parser.add_argument("--civic-oira-provenance", type=Path, help="Verified XML receipt for a legacy Civic OIRA member.")
    parser.add_argument("--selected-catalog", choices=("spicygov", "civictechdc"), default="spicygov",
                        help="Use the native field paths and record identities of this publication.")
    parser.add_argument(
        "--selected-table", action="append", default=[], metavar="TABLE=PATH",
        help="Approved native publication Parquet file or directory (repeatable)",
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory for Engine Parquet & manifests")
    parser.add_argument("--release-id", type=str, default=None, help="SpicyEngine publisher release identifier")
    parser.add_argument(
        "--corpus",
        action="append",
        choices=("all", *ALL_CORPORA),
        default=None,
        help="Corpus to include (repeatable; default: all discovered corpora)",
    )
    parser.add_argument("--fr-bodies", type=Path, default=None, help="Path to federal_register_document_bodies.parquet")
    parser.add_argument("--federal-register", type=Path, default=None, help="Path to federal_register.parquet")
    parser.add_argument("--dockets", type=Path, default=None, help="Path to dockets.parquet")
    parser.add_argument("--documents", type=Path, default=None, help="Path to documents.parquet")
    parser.add_argument("--comments", type=Path, default=None, help="Path to comments.parquet or comments directory")
    parser.add_argument("--gao-reports", type=Path, default=None, help="Path to gao_reports.parquet")
    parser.add_argument("--gao-decisions", type=Path, default=None, help="Path to gao_decisions.parquet")
    parser.add_argument("--crs-reports", type=Path, default=None, help="Path to crs_reports.parquet")
    parser.add_argument("--crs-report-files", type=Path, default=None, help="Path to crs_report_files.parquet")
    parser.add_argument("--hearing-transcripts", type=Path, default=None, help="Path to hearing_transcripts.parquet")
    parser.add_argument("--committee-reports", type=Path, default=None, help="Path to committee_reports.parquet")
    parser.add_argument("--report-sections", type=Path, default=None, help="Path to report_sections.parquet")
    parser.add_argument("--unified-agenda", type=Path, default=None, help="Path to unified_agenda.parquet")
    parser.add_argument(
        "--bill-publisher-summaries", type=Path, default=None, help="Path to bill_publisher_summaries.parquet"
    )
    parser.add_argument(
        "--uscode-sections", type=Path, default=None, help="Path to uscode_edition_sections.parquet or directory"
    )
    parser.add_argument("--uscode-editions", type=Path, default=None, help="Path to uscode_editions.parquet")
    parser.add_argument(
        "--uscode-structure", type=Path, default=None, help="Path to uscode_edition_structure.parquet or directory"
    )
    parser.add_argument(
        "--court-opinion-texts", type=Path, default=None, help="Path to court_opinion_texts.parquet or directory"
    )
    parser.add_argument(
        "--court-opinion-clusters", type=Path, default=None, help="Path to court_opinion_clusters.parquet or directory"
    )
    parser.add_argument(
        "--grants-opportunities", type=Path, default=None, help="Path to grants_opportunity_observations.parquet"
    )
    parser.add_argument(
        "--text-storage",
        choices=VALID_TEXT_STORAGES,
        default=DEFAULT_LONG_BODY_TEXT_STORAGE,
        help=f"SpicyEngine dataset.json text_storage setting (default: {DEFAULT_LONG_BODY_TEXT_STORAGE})",
    )
    parser.add_argument(
        "--citation-rigor",
        choices=CLI_RIGOR_TIERS,
        default=DEFAULT_RIGOR,
        help=f"Citation extraction rigor tier (default: {DEFAULT_RIGOR})",
    )
    parser.add_argument(
        "--citation-triage-report",
        type=Path,
        default=None,
        help="Optional JSON path for structured CitationMiss triage report (zero overhead when omitted)",
    )
    parser.add_argument(
        "--include-fiscal-year",
        action="store_true",
        help="Include opt-in fiscal_year selectors alongside BULK_CITATION_KINDS",
    )
    parser.add_argument(
        "--no-refspec-act-names",
        action="store_true",
        help="Disable RefSpec popular act-name vocabulary (fall back to prose-only act_relative matching)",
    )
    parser.add_argument(
        "--prior-documents",
        type=Path,
        default=None,
        help="Optional prior documents.parquet for policy_digest-gated selective recomputation",
    )
    parser.add_argument(
        "--prior-config-version",
        action="append",
        default=[],
        help="Optional 64-hex prior SpicyEngine config version to carry in citation_versions",
    )
    parser.add_argument(
        "--max-rows-per-corpus",
        type=int,
        default=None,
        help="Optional cap on rows processed per corpus (useful for bounded canaries)",
    )
    parser.add_argument(
        "--passage-max-chars",
        type=int,
        default=DEFAULT_PASSAGE_MAX_CHARS,
        help=f"Max characters per passage chunk (default: {DEFAULT_PASSAGE_MAX_CHARS}, max: {PASSAGE_MAX_CHARS_LIMIT})",
    )
    parser.add_argument(
        "--passage-overlap",
        type=int,
        default=DEFAULT_PASSAGE_OVERLAP,
        help=f"Character overlap between consecutive passage chunks (default: {DEFAULT_PASSAGE_OVERLAP})",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help=(
            f"Worker process count for bulk citation extraction "
            f"(default: {WORKERS_ENV_VAR} env var or bounded auto up to {DEFAULT_MAX_WORKERS}; "
            f"capped at {MAX_WORKERS}; pass 1 for single-process)"
        ),
    )
    parser.add_argument("--no-passages", action="store_true", help="Skip emitting passages.parquet")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.max_rows_per_corpus is not None and args.max_rows_per_corpus < 1:
        raise SystemExit("--max-rows-per-corpus must be a positive integer")
    try:
        resolved_workers = resolve_workers(args.workers)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    selected_corpora = (
        ALL_CORPORA
        if (not args.corpus or "all" in args.corpus)
        else tuple(dict.fromkeys(args.corpus))
    )
    kinds = (*BULK_CITATION_KINDS, "fiscal_year") if args.include_fiscal_year else BULK_CITATION_KINDS
    use_selected = args.selected_input_dir is not None or bool(args.selected_table)
    legacy_paths = (
        args.input_dir, args.corpus, args.fr_bodies, args.federal_register, args.dockets, args.documents,
        args.comments, args.gao_reports, args.gao_decisions, args.crs_reports, args.crs_report_files,
        args.hearing_transcripts, args.committee_reports, args.report_sections,
        args.unified_agenda, args.bill_publisher_summaries, args.uscode_sections, args.uscode_editions,
        args.uscode_structure, args.court_opinion_texts, args.court_opinion_clusters, args.grants_opportunities,
    )
    use_legacy = not use_selected or any(legacy_paths)
    inputs = {}
    if use_selected:
        try:
            inputs = selected_inputs(args.selected_input_dir, args.selected_table, catalog=args.selected_catalog)
        except ValueError as exc:
            parser.error(str(exc))
    if args.selected_catalog == "civictechdc" and use_legacy:
        parser.error("Civic publication requires selected native inputs without legacy SpicyGov routes")
    if args.civic_oira_provenance and (args.selected_catalog != "civictechdc" or "oira_reviews" not in inputs):
        parser.error("--civic-oira-provenance requires a selected Civic oira_reviews member")
    coverage = LegacyCitationCoverage(frozenset(inputs)) if use_selected and use_legacy else None
    legacy_docs = iter_selected_corpora(
        corpora=selected_corpora,
        input_dir=args.input_dir,
        fr_bodies_path=args.fr_bodies,
        federal_register_path=args.federal_register,
        dockets_path=args.dockets,
        documents_path=args.documents,
        comments_path=args.comments,
        gao_reports_path=args.gao_reports,
        gao_decisions_path=args.gao_decisions,
        crs_reports_path=args.crs_reports,
        crs_report_files_path=args.crs_report_files,
        hearing_transcripts_path=args.hearing_transcripts,
        committee_reports_path=args.committee_reports,
        report_sections_path=args.report_sections,
        unified_agenda_path=args.unified_agenda,
        bill_publisher_summaries_path=args.bill_publisher_summaries,
        uscode_sections_path=args.uscode_sections,
        uscode_editions_path=args.uscode_editions,
        uscode_structure_path=args.uscode_structure,
        court_opinion_texts_path=args.court_opinion_texts,
        court_opinion_clusters_path=args.court_opinion_clusters,
        grants_opportunities_path=args.grants_opportunities,
        max_rows_per_corpus=args.max_rows_per_corpus,
        coverage=coverage,
    )
    catalog_path = args.bill_catalog or inputs.get("congress_bills")
    if args.bill_enactments and not use_selected:
        parser.error("--bill-enactments requires selected publication inputs")
    law_path = args.bill_enactments or catalog_path
    enactments = _selected_enactments(law_path, required=bool(args.bill_enactments)) if law_path else {}
    if args.bill_catalog and not use_selected:
        parser.error("--bill-catalog requires selected publication inputs")
    bill_titles = _selected_bill_titles(catalog_path) if catalog_path else None
    if args.bill_purpose_index:
        if not use_selected or bill_titles is None:
            parser.error("--bill-purpose-index requires selected publication inputs and a bill catalog")
        from spicy_docs_citations.bill_registry import BillRegistryIndex

        bill_titles.with_registry(BillRegistryIndex.from_manifest(args.bill_purpose_index, parquet_file=pq.ParquetFile))
    bill_digest = bill_titles.digest if bill_titles else None
    if enactments:
        proof_inputs = [bill_digest, sorted(enactments.items())]
        bill_digest = "sha256:" + hashlib.sha256(_compact_json(proof_inputs).encode()).hexdigest()
    enacted_names = None
    date_parents = {}
    if args.citation_date_parent_dir:
        if not args.citation_enacted_index:
            parser.error("--citation-date-parent-dir requires --citation-enacted-index")
        date_parents = selected_inputs(args.citation_date_parent_dir, (), catalog=args.selected_catalog)
    if args.citation_enacted_index:
        if not use_selected:
            parser.error("--citation-enacted-index requires selected publication inputs")
        from spicy_docs_citations.enacted_names import EnactedNameIndex

        enacted_names = EnactedNameIndex.from_manifest(args.citation_enacted_index, parquet_file=pq.ParquetFile)
    native_docs = iter_native_publication(
        inputs, limit=args.max_rows_per_corpus, coverage=coverage,
        catalog=args.selected_catalog, bill_titles=bill_titles, bill_enactments=enactments, enacted_names=enacted_names, date_parents=date_parents, oira_provenance=args.civic_oira_provenance,
    )
    if coverage is not None:
        # The legacy CLI has always refused an inferred Congress on this
        # output. Keep the fallback limited to the selected publication reader.
        legacy_docs = (replace(doc, document_congress=None) if doc.document_congress is not None else doc
                       for doc in legacy_docs)
    docs = chain(legacy_docs, native_docs) if use_legacy else native_docs
    result = build_engine_citations(
        docs,
        args.output_dir,
        release_id=args.release_id,
        citation_rigor=args.citation_rigor,
        kinds=kinds,
        use_refspec_act_names=not args.no_refspec_act_names,
        citation_triage_report=args.citation_triage_report,
        emit_passages=not args.no_passages,
        passage_max_chars=args.passage_max_chars,
        passage_overlap=args.passage_overlap,
        prior_documents_path=args.prior_documents,
        prior_config_versions=args.prior_config_version,
        bill_catalog_digest=bill_digest,
        enacted_index_digest=enacted_names.digest if enacted_names is not None else None,
        enacted_names=enacted_names,
        workers=resolved_workers,
        text_storage=args.text_storage,
        label=("Civic Tech DC Selected Publication Text" if args.selected_catalog == "civictechdc"
               else "SpicyRegs Selected Publication Text" if use_selected else "SpicyRegs Bulk Text"),
        allow_document_fallback=use_selected,
    )
    summary = {
        "documents": result.document_count,
        "passages": result.passage_count,
        "cited_documents": result.cited_document_count,
        "reused_documents": result.reused_document_count,
        "truncated_documents": result.truncated_document_count,
        "total_occurrences": result.total_occurrences,
        "total_misses": result.total_misses,
        "policy_digest": result.policy_digest,
        "documents_path": str(result.documents_path),
        "passages_path": str(result.passages_path) if result.passages_path else None,
        "dataset_manifest_path": str(result.dataset_manifest_path),
        "triage_report_path": str(result.triage_report_path) if result.triage_report_path else None,
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
