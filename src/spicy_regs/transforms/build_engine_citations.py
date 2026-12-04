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
from bisect import bisect_right
from collections import deque
from collections.abc import Callable, Container, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from functools import lru_cache
import hashlib
import json
from multiprocessing import get_context
import os
from pathlib import Path
import re
from typing import Any, Literal, cast

import pyarrow as pa
import pyarrow.parquet as pq
from spicy_docs_citations import BULK_CITATION_KINDS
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

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.gao_citation_keys import citation_product_id
from spicy_regs.transforms._citation_workers import (
    DEFAULT_HALO_CHARS,
    LARGE_FIELD_CHUNK_THRESHOLD,
    WorkerActNames,
    extract_doc_batch_worker,
    extract_field_chunk_worker,
    init_citation_worker,
    plan_field_chunks,
)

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
        pa.field("page_offsets", pa.list_(pa.int32()), nullable=True),
        pa.field("agency_code", pa.list_(pa.string()), nullable=False),
        pa.field("document_type", pa.list_(pa.string()), nullable=False),
        pa.field("docket_id", pa.list_(pa.string()), nullable=False),
        pa.field("rin", pa.list_(pa.string()), nullable=False),
        pa.field("corpus", pa.list_(pa.string()), nullable=False),
        pa.field("document_date", pa.date32(), nullable=True),
        pa.field("cited_reference", pa.list_(pa.string()), nullable=False),
        pa.field("citation_occurrences", pa.string(), nullable=False),
        pa.field("citation_versions", pa.list_(pa.string()), nullable=False),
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
    from spicy_regs.ontology.act_resolution import normalize_popular_name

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
    table3_names: set[str] = set()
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
            table3_names.add(name)
    reviewed = {alias for alias, target in reviewed_aliases if target in table3_names}
    names = frozenset(table3_names | alias_names | reviewed)
    if not names:
        raise ValueError(f"Pinned usc-popular-names.parquet contained no usable act names: {parquet_path_str}")
    digest_payload = {
        "popular_names_pin": expected_pin,
        "reviewed_aliases": [[alias, target] for alias, target in reviewed_aliases],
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
) -> dict[str, Any]:
    """Build a strict SpicyEngine dataset manifest matching ``spicyengine.indexing.dataset.manifest``."""
    parquet_str = str(Path(documents_parquet).resolve())
    return {
        "input": {"parquet": parquet_str},
        "label": label,
        "release_id": release_id,
        "fields": {
            "title": "title",
            "url": "source_url",
            "identifiers": "identifiers",
            "text": ["summary", "body"],
            "page_offsets": {"body": "page_offsets"},
            "date_default": "document_date",
            "citation_occurrences": "citation_occurrences",
            "citation_versions": "citation_versions",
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


def iter_federal_register_bodies(
    bodies_path: Path,
    *,
    federal_register_path: Path | None = None,
    limit: int | None = None,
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
        if body is None and summary is None and title is not None:
            summary = title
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


def iter_federal_register(fr_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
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


def iter_regulations_dockets(dockets_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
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
        summary = _clean_text(row.get("abstract")) or title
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


def iter_regulations_documents(documents_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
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
        summary = _clean_text(row.get("comment_text")) or _clean_text(row.get("comment"))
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


def iter_gao_reports(gao_reports_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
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
        summary = _clean_text(row.get("abstract"))
        body = _clean_text(row.get("body_text")) or _clean_text(row.get("text_content"))
        if summary is None and body is None and title is not None:
            summary = title
        computed_product = row.get("citation_product_id")
        if computed_product is None:
            computed_product = citation_product_id(
                {"report_number": row.get("report_number"), "report_id": row.get("report_id")}
            )
        rins = _clean_keywords(row.get("major_rule_rins") or ())
        identifiers = _clean_keywords((computed_product, row.get("report_number"), report_id, *rins))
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


def iter_gao_decisions(gao_decisions_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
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
        summary = _clean_text(meta.get("summary")) or title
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


def iter_hearing_transcripts(hearings_path: Path, *, limit: int | None = None) -> Iterator[SourceDocument]:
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
        )
        emitted += 1


def iter_committee_reports(
    *,
    committee_reports_path: Path | None = None,
    report_sections_path: Path | None = None,
    limit: int | None = None,
) -> Iterator[SourceDocument]:
    """Read committee reports and reconstruct body text from ``report_sections.parquet`` when present."""
    sections_by_key: dict[tuple[str, str], list[tuple[int, str | None, str]]] = {}
    if report_sections_path is not None and report_sections_path.exists():
        sec_cols = ("package_id", "part_id", "seq", "heading", "body")
        for row in _iter_parquet_rows(report_sections_path, columns=sec_cols):
            pkg = _clean_short(row.get("package_id"))
            body_part = _clean_text(row.get("body"))
            if not pkg or not body_part:
                continue
            part = _clean_short(row.get("part_id")) or ""
            seq = int(row["seq"]) if isinstance(row.get("seq"), int) else 0
            sections_by_key.setdefault((pkg, part), []).append((seq, _clean_text(row.get("heading")), body_part))

    meta_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    if committee_reports_path is not None and committee_reports_path.exists():
        cr_cols = ("package_id", "part_id", "congress", "report_type", "chamber", "title", "date_issued", "bill_id")
        for row in _iter_parquet_rows(committee_reports_path, columns=cr_cols):
            pkg = _clean_short(row.get("package_id"))
            if not pkg:
                continue
            part = _clean_short(row.get("part_id")) or ""
            meta_by_key[(pkg, part)] = row

    all_keys = sorted(set(meta_by_key) | set(sections_by_key))
    seen: set[str] = set()
    emitted = 0
    for pkg, part in all_keys:
        if limit is not None and emitted >= limit:
            break
        meta = meta_by_key.get((pkg, part), {})
        sections = sections_by_key.get((pkg, part), [])
        sections.sort(key=lambda item: item[0])
        chunks: list[str] = []
        for _seq, heading, body_part in sections:
            if heading:
                chunks.append(f"{heading}\n{body_part}")
            else:
                chunks.append(body_part)
        body = "\n\n".join(chunks) if chunks else None
        title = _clean_text(meta.get("title")) or pkg
        summary = title if body is None else None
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


# --------------------------------------------------------------------------- #
# Passage chunking & projection
# --------------------------------------------------------------------------- #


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
    allow_document_fallback: bool = False,
    max_row_bytes: int = MAX_ROW_BYTES,
    max_references: int = MAX_REFERENCES,
    label: str = "SpicyRegs Bulk Text",
    workers: int | None = None,
) -> EngineBuildResult:
    """Extract SpicyEngine bulk-text citation evidence and passage tables from normalized documents."""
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

    emission_digest = policy_digest(
        kinds=resolved_kinds,
        policy=emission_policy,
        max_row_bytes=max_row_bytes,
        max_references=max_references,
        include_pinpoints=True,
        allow_document_fallback=allow_document_fallback,
        act_names_mode=act_mode,
        act_names_digest=resolved_act_digest,
    )
    diagnostic_digest = (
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
        if want_triage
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
        body = _clean_text(doc.body)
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

        prior = prior_index.docs.get(identity) if prior_index.docs else None
        if prior is not None:
            summary_sha = _sha256_text(summary)
            body_sha = _sha256_text(body)
            text_unchanged = (
                prior.summary_sha256 == summary_sha
                and prior.body_sha256 == body_sha
                and prior.page_offsets == page_offsets
            )
        else:
            text_unchanged = False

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
                "page_offsets": list(prep.page_offsets) if prep.page_offsets else None,
                "agency_code": agency_values,
                "document_type": list(doc.document_type),
                "docket_id": list(doc.docket_id),
                "rin": list(doc.rin),
                "corpus": corpus_values,
                "document_date": doc.document_date,
                "cited_reference": cited_refs,
                "citation_occurrences": occ_json,
                "citation_versions": citation_versions,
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
        tasks: list[tuple[str, str, int, int, int, int | None]] = []
        if prep.summary is not None:
            if summary_chunks is not None:
                tasks.extend(
                    ("summary", prep.summary[hs:he], hs, cs, ce, prep.doc.document_congress)
                    for hs, he, cs, ce in summary_chunks
                )
            else:
                tasks.append(("summary", prep.summary, 0, 0, len(prep.summary), prep.doc.document_congress))
        if prep.body is not None:
            if body_chunks is not None:
                tasks.extend(
                    ("body", prep.body[hs:he], hs, cs, ce, prep.doc.document_congress)
                    for hs, he, cs, ce in body_chunks
                )
            else:
                tasks.append(("body", prep.body, 0, 0, len(prep.body), prep.doc.document_congress))
        return tasks

    doc_writer = ParquetWriter(doc_tmp, doc_schema, compression="zstd")
    passage_writer = ParquetWriter(passage_tmp, passage_schema, compression="zstd") if emit_passages else None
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
                                diagnostic_digest,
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
                                )
                            ]
                            fut = _ensure_pool().submit(extract_doc_batch_worker, payload)
                            holder: list[
                                list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]] | None
                            ] = [None]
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
    )
    dataset_manifest_path.write_text(json.dumps(dataset_manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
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
            "diagnostic_policy_digest": diagnostic_digest,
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
    corpora: Sequence[str] = CORPORA,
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
    max_rows_per_corpus: int | None = None,
) -> Iterator[SourceDocument]:
    """Yield ``SourceDocument`` rows across all selected corpora whose input Parquet files exist."""
    unknown = [c for c in corpora if c not in CORPORA]
    if unknown:
        raise ValueError(f"Unsupported corpus name(s): {', '.join(unknown)}; expected subset of {CORPORA}")

    fr_meta_p = _existing(federal_register_path, input_dir, "federal_register.parquet")
    builders: dict[str, Callable[[], Iterator[SourceDocument]]] = {}

    fr_bodies_p = _existing(fr_bodies_path, input_dir, "federal_register_document_bodies.parquet")
    if fr_bodies_p is not None:
        builders["federal_register_bodies"] = lambda p=fr_bodies_p: iter_federal_register_bodies(
            p, federal_register_path=fr_meta_p, limit=max_rows_per_corpus
        )
    if fr_meta_p is not None:
        builders["federal_register"] = lambda p=fr_meta_p: iter_federal_register(p, limit=max_rows_per_corpus)

    dockets_p = _existing(dockets_path, input_dir, "dockets.parquet")
    if dockets_p is not None:
        builders["regulations_dockets"] = lambda p=dockets_p: iter_regulations_dockets(p, limit=max_rows_per_corpus)

    docs_p = _existing(documents_path, input_dir, "documents.parquet")
    if docs_p is not None:
        builders["regulations_documents"] = lambda p=docs_p: iter_regulations_documents(p, limit=max_rows_per_corpus)

    comments_p = _existing(comments_path, input_dir, "comments.parquet", "comments")
    if comments_p is not None:
        builders["regulations_comments"] = lambda p=comments_p: iter_regulations_comments(p, limit=max_rows_per_corpus)

    gao_rep_p = _existing(gao_reports_path, input_dir, "gao_reports.parquet")
    if gao_rep_p is not None:
        builders["gao_reports"] = lambda p=gao_rep_p: iter_gao_reports(p, limit=max_rows_per_corpus)

    gao_dec_p = _existing(gao_decisions_path, input_dir, "gao_decisions.parquet")
    if gao_dec_p is not None:
        builders["gao_decisions"] = lambda p=gao_dec_p: iter_gao_decisions(p, limit=max_rows_per_corpus)

    crs_rep_p = _existing(crs_reports_path, input_dir, "crs_reports.parquet")
    crs_files_p = _existing(crs_report_files_path, input_dir, "crs_report_files.parquet")
    if crs_rep_p is not None or crs_files_p is not None:
        builders["crs_reports"] = lambda rp=crs_rep_p, fp=crs_files_p: iter_crs_reports(
            crs_reports_path=rp, crs_report_files_path=fp, limit=max_rows_per_corpus
        )

    hearings_p = _existing(hearing_transcripts_path, input_dir, "hearing_transcripts.parquet")
    if hearings_p is not None:
        builders["hearing_transcripts"] = lambda p=hearings_p: iter_hearing_transcripts(p, limit=max_rows_per_corpus)

    cr_p = _existing(committee_reports_path, input_dir, "committee_reports.parquet")
    rs_p = _existing(report_sections_path, input_dir, "report_sections.parquet")
    if cr_p is not None or rs_p is not None:
        builders["committee_reports"] = lambda cp=cr_p, sp=rs_p: iter_committee_reports(
            committee_reports_path=cp, report_sections_path=sp, limit=max_rows_per_corpus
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
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory for Engine Parquet & manifests")
    parser.add_argument("--release-id", type=str, default=None, help="SpicyEngine publisher release identifier")
    parser.add_argument(
        "--corpus",
        action="append",
        choices=("all", *CORPORA),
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
    args = build_parser().parse_args(argv)
    if args.max_rows_per_corpus is not None and args.max_rows_per_corpus < 1:
        raise SystemExit("--max-rows-per-corpus must be a positive integer")
    try:
        resolved_workers = resolve_workers(args.workers)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    selected_corpora = (
        CORPORA
        if (not args.corpus or "all" in args.corpus)
        else tuple(dict.fromkeys(args.corpus))
    )
    kinds = (*BULK_CITATION_KINDS, "fiscal_year") if args.include_fiscal_year else BULK_CITATION_KINDS
    docs = iter_selected_corpora(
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
        max_rows_per_corpus=args.max_rows_per_corpus,
    )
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
        workers=resolved_workers,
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
