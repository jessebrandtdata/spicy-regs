"""Build chunked immutable per-agency ``comment_attachment_passages`` shards with citations.

Reads only federal comments with non-empty extracted attachment text (``text_content``),
optionally joins sidecar ``comment_attachments.parquet`` on ``(comment_id, modify_date)``,
collapses repeated mass-mail boilerplate blocks before citation extraction, chunks into
deterministic ``<= 2,400``-character self-contained SpicyEngine documents, extracts
``spicy_docs_citations`` evidence with 4-tier ``citation_roles``, ``source_text_sha256``
digests, and Wave 1E provenance columns, and writes immutable content-addressed agency
shards for SereneDB delta ``REINDEX`` under ``NO_VALIDATION``.
"""

from __future__ import annotations

import argparse
from collections.abc import Container, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
from multiprocessing import get_context
from pathlib import Path
import re
from shutil import rmtree
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from spicy_docs_citations import BULK_CITATION_KINDS
from spicy_docs_citations.engine_evidence import (
    MAX_REFERENCES,
    MAX_ROW_BYTES,
    ExtractionPolicy,
    extract_document_citation_evidence,
    policy_digest,
)

from spicy_regs.comment_attachment_release import (  # noqa: F401
    ATTACHMENT_HOST,
    ATTACHMENT_PREFIX,
    ATTACHMENT_RELEASE,
    ATTACHMENT_TABLES,
)
from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.transforms._citation_workers import extract_doc_batch_worker, init_citation_worker
from spicy_regs.transforms.build_comments_search import (
    IMMUTABLE_CACHE_CONTROL,
    ShardSwapPlan,
    _AGENCY_DIR_RE,
    _is_hive_agency_dir,
    _sql_path,
    _validate_agency_code,
    _validate_relative_shard_path,
    apply_shard_swap_to_r2,
    download_prior_manifest_from_r2,
    load_prior_shard_manifest,
    plan_and_commit_immutable_shards,
)
from spicy_regs.transforms.build_engine_citations import (
    CLI_RIGOR_TIERS,
    DEFAULT_PASSAGE_MAX_CHARS,
    DEFAULT_PASSAGE_OVERLAP,
    DEFAULT_RIGOR,
    MIN_PARALLEL_BYTES,
    _chunk_field_text,
    _coerce_picklable_act_names,
    load_refspec_act_names,
    resolve_workers,
)
from spicy_regs.transforms.comment_partitions import HIVE_NULL
from spicy_regs.transforms.search_hygiene import (
    BOILERPLATE_DEDUP_MIN_TEXT_BYTES,
    BOILERPLATE_MIN_PARAGRAPH_CHARS,
    MAX_UNIQUE_ATTACHMENT_PASSAGES_PER_COMMENT,
    collapse_duplicate_paragraphs,
    partition_citation_roles,
)
from spicy_regs.transforms.search_views import (
    DEFAULT_LONG_BODY_TEXT_STORAGE,
    DEFAULT_R2_BUCKET,
    VALID_TEXT_STORAGES,
    build_comment_attachment_passages_manifest,
    validate_text_storage,
)

#: Canonical R2 key prefix for immutable ``comment_attachment_passages`` shards.
DEFAULT_REMOTE_PREFIX = "search-shards/comment_attachment_passages"
#: Row-group row and byte bounds for ``comment_attachment_passages`` shards.
PASSAGES_ROW_GROUP_SIZE = 16_384
PASSAGES_MAX_ROW_GROUP_BYTES = 8 * 1024 * 1024
#: Parquet footer metadata key recording policy digest and chunking bounds for selective reuse.
COMMENT_ATTACHMENT_PASSAGES_METADATA_KEY = "spicy_regs.comment_attachment_passages.v1"
#: Schema version stamped into Parquet footer metadata for strict selective reuse validation.
PASSAGES_SCHEMA_VERSION = "spicy-regs-comment-attachment-passages/1"

_MAX_FILTER_VALUE_CHARS = 1_000
_MAX_MEMBER_KEY_CHARS = 1_000
_ISO_DATE_PREFIX_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")
_WORKER_BATCH_SIZE = 64

#: Exact Arrow schema for chunked ``comment_attachment_passages`` shards (Spec 2D §2.2).
COMMENT_ATTACHMENT_PASSAGES_SCHEMA = pa.schema([
    pa.field("source_id", pa.string(), nullable=False),
    pa.field("member_key", pa.string(), nullable=False),
    pa.field("comment_id", pa.string(), nullable=False),
    pa.field("passage_index", pa.int32(), nullable=False),
    pa.field("char_start", pa.int32(), nullable=False),
    pa.field("char_end", pa.int32(), nullable=False),
    pa.field("title", pa.string(), nullable=True),
    pa.field("source_url", pa.string(), nullable=False),
    pa.field("identifiers", pa.list_(pa.string()), nullable=False),
    pa.field("text", pa.string(), nullable=False),
    pa.field("excerpt", pa.string(), nullable=False),
    pa.field("source_text_sha256", pa.string(), nullable=False),
    pa.field("raw_text_sha256", pa.string(), nullable=False),
    pa.field("collapsed_duplicate_blocks", pa.int32(), nullable=False),
    pa.field("passages_truncated", pa.bool_(), nullable=False),
    pa.field("agency_code", pa.list_(pa.string()), nullable=False),
    pa.field("docket_id", pa.list_(pa.string()), nullable=False),
    pa.field("attachment_formats", pa.list_(pa.string()), nullable=False),
    pa.field("extraction_status", pa.list_(pa.string()), nullable=False),
    pa.field("document_date", pa.date32(), nullable=True),
    pa.field("cited_reference", pa.list_(pa.string()), nullable=False),
    pa.field("cited_defining", pa.list_(pa.string()), nullable=False),
    pa.field("cited_value", pa.list_(pa.string()), nullable=False),
    pa.field("cited_amending", pa.list_(pa.string()), nullable=False),
    pa.field("cited_guard", pa.list_(pa.string()), nullable=False),
    pa.field("citation_occurrences", pa.string(), nullable=False),
    pa.field("citation_versions", pa.list_(pa.string()), nullable=False),
    pa.field("source_table", pa.string(), nullable=False),
    pa.field("source_record_id", pa.string(), nullable=False),
    pa.field("source_field_path", pa.string(), nullable=False),
    pa.field("source_role", pa.string(), nullable=False),
])


@dataclass(frozen=True, slots=True)
class CommentAttachmentPassagesBuildResult:
    """Summary returned by :func:`build_comment_attachment_passages`."""

    output_dir: Path
    manifest_path: Path
    dataset_manifest_path: Path
    policy_digest: str
    comment_count: int
    passage_count: int
    reused_comment_count: int
    reused_passage_count: int
    collapsed_duplicate_blocks: int
    truncated_comment_count: int
    agency_count: int
    agencies: dict[str, dict[str, Any]]
    swap_plan: ShardSwapPlan


def _compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _clean_short(value: Any, *, max_len: int = _MAX_FILTER_VALUE_CHARS) -> str | None:
    if value is None:
        return None
    text = str(value).replace("\x00", "").strip()
    if not text:
        return None
    if len(text) > max_len:
        text = text[:max_len].strip()
    return text or None


def _clean_ordered_list(values: Sequence[Any], *, lower: bool = False) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        item = _clean_short(value)
        if item is None:
            continue
        if lower:
            item = item.lower()
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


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


def _extract_inline_attachment_meta(row: Mapping[str, Any]) -> tuple[list[str], list[str], list[str], bool]:
    """Extract fallback attachment titles/formats/urls/restricted flag from inline ``comments.attachments``."""
    raw_attachments = row.get("attachments")
    if raw_attachments is None and isinstance(row.get("attachments_json"), str):
        try:
            raw_attachments = json.loads(row["attachments_json"])
        except ValueError:
            raw_attachments = None
    if not isinstance(raw_attachments, list):
        return [], [], [], False

    titles: list[str] = []
    formats: list[str] = []
    urls: list[str] = []
    restricted = False
    for att in raw_attachments:
        if not isinstance(att, Mapping):
            continue
        title = _clean_short(att.get("title"))
        if title and title not in titles:
            titles.append(title)
        if _clean_short(att.get("restrict_reason")) or _clean_short(att.get("restrict_reason_type")):
            restricted = True
        att_formats = att.get("formats")
        if isinstance(att_formats, list):
            for fmt in att_formats:
                if not isinstance(fmt, Mapping):
                    continue
                fmt_name = _clean_short(fmt.get("format"))
                if fmt_name:
                    fmt_lower = fmt_name.lower()
                    if fmt_lower not in formats:
                        formats.append(fmt_lower)
                url = _clean_short(fmt.get("url"), max_len=2048)
                if url and url not in urls:
                    urls.append(url)
    return titles, formats, urls, restricted


def _member_key_for_passage(comment_id: str, passage_index: int) -> str:
    suffix = f"#p{passage_index:05d}"
    max_prefix = _MAX_MEMBER_KEY_CHARS - len(suffix)
    if len(comment_id) > max_prefix:
        digest = hashlib.sha256(comment_id.encode("utf-8")).hexdigest()[:16]
        prefix = f"{comment_id[: max_prefix - 17]}:{digest}"
    else:
        prefix = comment_id
    return f"{prefix}{suffix}"


def _enrich_passage_occurrences(
    occ_json: str,
    *,
    comment_id: str,
    passage_text: str,
    source_text_sha256: str,
) -> tuple[list[dict[str, Any]], str]:
    """Attach Wave 1E provenance and default ``guard`` role metadata while verifying exact spans/digests."""
    if occ_json == "[]":
        return [], "[]"
    raw_items = json.loads(occ_json)
    enriched: list[dict[str, Any]] = []
    text_len = len(passage_text)
    for item in raw_items:
        occ = dict(item)
        start = occ["span_start"]
        end = occ["span_end"]
        if not (0 <= start < end <= text_len):
            raise RuntimeError(
                f"Passage occurrence span [{start}, {end}) out of bounds for len={text_len} on comment {comment_id}"
            )
        if occ.get("text_sha256") != source_text_sha256:
            raise RuntimeError(f"Passage occurrence text_sha256 mismatch on comment {comment_id}")
        occ["source_table"] = "comments"
        occ["source_record_id"] = comment_id
        occ["source_field_path"] = "text_content"
        occ["source_role"] = "guard"
        if "citation_role" not in occ and "citation_rank" not in occ:
            occ["citation_role"] = "guard"
        enriched.append(occ)
    return enriched, _compact_json(enriched)


def _load_prior_agency_passages(
    shard_path: Path,
    *,
    expected_policy_digest: str,
    passage_max_chars: int,
    passage_overlap: int,
    max_passages_per_comment: int,
    boilerplate_min_bytes: int,
    boilerplate_min_paragraph_chars: int,
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Load reusable passage rows keyed by ``(comment_id, raw_text_sha256)`` when policy, schema & dedup knobs match."""
    if not shard_path.is_file():
        return {}
    try:
        meta = pq.read_metadata(shard_path).metadata or {}
        raw_hdr = meta.get(COMMENT_ATTACHMENT_PASSAGES_METADATA_KEY.encode("utf-8"))
        if raw_hdr is None:
            return {}
        hdr = json.loads(raw_hdr.decode("utf-8"))
        if (
            hdr.get("schema_version") != PASSAGES_SCHEMA_VERSION
            or hdr.get("policy_digest") != expected_policy_digest
            or hdr.get("passage_max_chars") != passage_max_chars
            or hdr.get("passage_overlap") != passage_overlap
            or hdr.get("max_passages_per_comment") != max_passages_per_comment
            or hdr.get("boilerplate_min_bytes") != boilerplate_min_bytes
            or hdr.get("boilerplate_min_paragraph_chars") != boilerplate_min_paragraph_chars
        ):
            return {}
    except (OSError, ValueError, KeyError, pa.ArrowException):
        return {}

    reusable: dict[tuple[str, str], list[dict[str, Any]]] = {}
    pf = pq.ParquetFile(shard_path)
    if pf.schema_arrow.names != COMMENT_ATTACHMENT_PASSAGES_SCHEMA.names:
        return {}
    for batch in pf.iter_batches(batch_size=2_048):
        for row in batch.to_pylist():
            versions = row.get("citation_versions") or []
            if not versions or versions[0] != expected_policy_digest:
                continue
            key = (str(row["comment_id"]), str(row["raw_text_sha256"]))
            reusable.setdefault(key, []).append(row)
    for rows in reusable.values():
        rows.sort(key=lambda item: int(item["passage_index"]))
    return reusable


def _prior_matches_metadata(
    prior_rows: Sequence[Mapping[str, Any]],
    *,
    title: str | None,
    identifiers: list[str],
    docket_list: list[str],
    attachment_formats: list[str],
    extraction_status: list[str],
    document_date: date | None,
    collapsed_duplicate_blocks: int,
) -> bool:
    if not prior_rows:
        return False
    first = prior_rows[0]
    raw_collapsed = first.get("collapsed_duplicate_blocks")
    prior_collapsed = int(raw_collapsed) if raw_collapsed is not None else -1
    return (
        first.get("title") == title
        and list(first.get("identifiers") or ()) == identifiers
        and list(first.get("docket_id") or ()) == docket_list
        and list(first.get("attachment_formats") or ()) == attachment_formats
        and list(first.get("extraction_status") or ()) == extraction_status
        and first.get("document_date") == document_date
        and prior_collapsed == collapsed_duplicate_blocks
    )


def _attachment_select_sql(available: set[str], *, agency_literal: str | None = None) -> str:
    def opt(col: str, cast_type: str = "VARCHAR") -> str:
        return f'"{col}"' if col in available else f"NULL::{cast_type}"

    if agency_literal is not None:
        escaped_agency = agency_literal.replace("'", "''")
        agency_expr = f"'{escaped_agency}'::VARCHAR AS agency_code"
    else:
        agency_expr = '"agency_code"'

    cols = [
        agency_expr,
        f'{opt("comment_id")} AS comment_id',
        f'{opt("docket_id")} AS docket_id',
        f'{opt("comment_on_document_id")} AS comment_on_document_id',
        f'{opt("title")} AS title',
        '"text_content" AS text_content',
        f'{opt("text_extraction_status")} AS text_extraction_status',
        f'{opt("posted_date")} AS posted_date',
        f'{opt("receive_date")} AS receive_date',
        f'{opt("modify_date")} AS modify_date',
    ]
    if "attachments" in available:
        cols.append('"attachments" AS attachments')
    elif "attachments_json" in available:
        cols.append('"attachments_json" AS attachments_json')
    return ", ".join(cols)


def _load_sidecar_for_comments(
    sidecar_files: Sequence[Path],
    keys: Sequence[tuple[str, str | None]],
    *,
    con: duckdb.DuckDBPyConnection | None = None,
    available: set[str] | None = None,
) -> dict[tuple[str, str | None], tuple[list[str], list[str], list[str], bool]]:
    """Bounded DuckDB join against ``comment_attachments.parquet`` for one agency's attachment comments."""
    if not sidecar_files or not keys:
        return {}
    key_table = pa.table(
        {
            "comment_id": pa.array([str(cid) for cid, _ in keys], type=pa.string()),
            "modify_date": pa.array([str(mod) if mod is not None else None for _, mod in keys], type=pa.string()),
        }
    )
    paths_sql = ", ".join(_sql_path(p) for p in sidecar_files)
    col_names = available if available is not None else set(pq.read_schema(sidecar_files[0]).names)
    has_modify = "modify_date" in col_names
    has_title = "title" in col_names
    has_formats = "formats" in col_names
    has_restrict = "restrict_reason" in col_names
    has_restrict_type = "restrict_reason_type" in col_names
    has_idx = "attachment_index" in col_names

    join_cond = (
        "k.comment_id = s.comment_id AND CAST(k.modify_date AS VARCHAR) IS NOT DISTINCT FROM CAST(s.modify_date AS VARCHAR)"
        if has_modify
        else "k.comment_id = s.comment_id"
    )
    order_col = "s.attachment_index NULLS LAST" if has_idx else "1"
    select_parts = [
        "k.comment_id",
        "k.modify_date",
        "s.title" if has_title else "NULL::VARCHAR AS title",
        "s.formats" if has_formats else "NULL AS formats",
        "s.restrict_reason" if has_restrict else "NULL::VARCHAR AS restrict_reason",
        "s.restrict_reason_type" if has_restrict_type else "NULL::VARCHAR AS restrict_reason_type",
    ]
    out: dict[tuple[str, str | None], tuple[list[str], list[str], list[str], bool]] = {}

    def _run(active_con: duckdb.DuckDBPyConnection) -> None:
        active_con.register("_comment_keys", key_table)
        sql = (
            f"SELECT {', '.join(select_parts)} "
            f"FROM _comment_keys k "
            f"JOIN read_parquet([{paths_sql}]) s ON {join_cond} "
            f"ORDER BY k.comment_id, {order_col}"
        )
        reader = active_con.execute(sql).to_arrow_reader(batch_size=4_096)
        try:
            for batch in reader:
                for row in batch.to_pylist():
                    mod_out = row.get("modify_date")
                    key = (str(row["comment_id"]), str(mod_out) if mod_out is not None else None)
                    titles, formats, urls, restricted = out.setdefault(key, ([], [], [], False))
                    t = _clean_short(row.get("title"))
                    if t and t not in titles:
                        titles.append(t)
                    if _clean_short(row.get("restrict_reason")) or _clean_short(row.get("restrict_reason_type")):
                        restricted = True
                    fmts = row.get("formats")
                    if isinstance(fmts, list):
                        for fmt in fmts:
                            if not isinstance(fmt, Mapping):
                                continue
                            fname = _clean_short(fmt.get("format"))
                            if fname:
                                fl = fname.lower()
                                if fl not in formats:
                                    formats.append(fl)
                            furl = _clean_short(fmt.get("url"), max_len=2048)
                            if furl and furl not in urls:
                                urls.append(furl)
                    out[key] = (titles, formats, urls, restricted)
        finally:
            reader.close()
            active_con.unregister("_comment_keys")

    if con is not None:
        _run(con)
    else:
        with duckdb.connect() as local_con:
            local_con.execute("SET threads = 1")
            _run(local_con)
    return out


def _resolve_parquet_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    if path.is_dir():
        return sorted(p for p in path.rglob("*.parquet") if p.is_file() and not p.name.startswith("."))
    return []


def build_comment_attachment_passages(
    source_path: Path,
    output_dir: Path,
    *,
    comment_attachments_path: Path | None = None,
    prior_manifest_path: Path | None = None,
    prior_shards_dir: Path | None = None,
    r2_bucket: str = DEFAULT_R2_BUCKET,
    remote_prefix: str = DEFAULT_REMOTE_PREFIX,
    dataset_input_uri: str | None = None,
    release_id: str | None = None,
    citation_rigor: str = DEFAULT_RIGOR,
    policy: ExtractionPolicy | None = None,
    kinds: Sequence[str] = BULK_CITATION_KINDS,
    act_names: Container[str] | None = None,
    act_names_digest: str | None = None,
    use_refspec_act_names: bool = True,
    passage_max_chars: int = DEFAULT_PASSAGE_MAX_CHARS,
    passage_overlap: int = DEFAULT_PASSAGE_OVERLAP,
    max_passages_per_comment: int = MAX_UNIQUE_ATTACHMENT_PASSAGES_PER_COMMENT,
    boilerplate_min_bytes: int = BOILERPLATE_DEDUP_MIN_TEXT_BYTES,
    boilerplate_min_paragraph_chars: int = BOILERPLATE_MIN_PARAGRAPH_CHARS,
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    row_group_size: int = PASSAGES_ROW_GROUP_SIZE,
    max_row_group_bytes: int = PASSAGES_MAX_ROW_GROUP_BYTES,
    workers: int | None = 1,
) -> CommentAttachmentPassagesBuildResult:
    """Build chunked immutable per-agency ``comment_attachment_passages`` shards with citation evidence."""
    validate_text_storage(text_storage)
    requested_workers = resolve_workers(workers)
    if policy is not None:
        base_policy = policy
    else:
        if citation_rigor not in CLI_RIGOR_TIERS:
            raise ValueError(f"Unsupported --citation-rigor {citation_rigor!r}; expected one of {CLI_RIGOR_TIERS}")
        base_policy = ExtractionPolicy(rigor=citation_rigor)
    emission_policy = base_policy.with_overrides(record_misses=False) if base_policy.record_misses else base_policy
    resolved_kinds = tuple(dict.fromkeys(kinds))
    if not resolved_kinds:
        raise ValueError("At least one citation kind must be selected")

    prefix = remote_prefix.strip("/")
    resolved_uri = (
        dataset_input_uri
        or (f"r2://{r2_bucket}/{prefix}/agency_code=*/part-*.parquet" if prefix else f"r2://{r2_bucket}/agency_code=*/part-*.parquet")
    )
    dataset_manifest = build_comment_attachment_passages_manifest(
        resolved_uri,
        release_id=release_id,
        kinds=resolved_kinds,
        text_storage=text_storage,
    )

    resolved_act_names = act_names
    resolved_act_digest = act_names_digest
    if resolved_act_names is None and use_refspec_act_names:
        resolved_act_names, resolved_act_digest = load_refspec_act_names()
    act_mode = "vocab" if resolved_act_names is not None else "prose"
    emission_digest = policy_digest(
        kinds=resolved_kinds,
        policy=emission_policy,
        max_row_bytes=MAX_ROW_BYTES,
        max_references=MAX_REFERENCES,
        include_pinpoints=True,
        allow_document_fallback=False,
        act_names_mode=act_mode,
        act_names_digest=resolved_act_digest,
    )

    source_path = Path(source_path)
    if not source_path.exists():
        raise FileNotFoundError(f"Comments source path does not exist: {source_path}")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    resolved_prior_manifest = (
        Path(prior_manifest_path) if prior_manifest_path is not None else (output_dir / "manifest.json")
    )
    prior_agencies = load_prior_shard_manifest(resolved_prior_manifest)
    resolved_prior_dir = (
        Path(prior_shards_dir) if prior_shards_dir is not None else resolved_prior_manifest.parent
    )

    sidecar_files = _resolve_parquet_files(Path(comment_attachments_path)) if comment_attachments_path else []
    sidecar_available: set[str] | None = set(pq.read_schema(sidecar_files[0]).names) if sidecar_files else None
    sidecar_con: duckdb.DuckDBPyConnection | None = None
    worker_act_names, can_pickle_act_names = _coerce_picklable_act_names(resolved_act_names)
    can_parallel = requested_workers > 1 and can_pickle_act_names

    shard_kv_meta = {
        COMMENT_ATTACHMENT_PASSAGES_METADATA_KEY: _compact_json(
            {
                "schema_version": PASSAGES_SCHEMA_VERSION,
                "policy_digest": emission_digest,
                "rigor": emission_policy.rigor,
                "kinds": list(resolved_kinds),
                "passage_max_chars": passage_max_chars,
                "passage_overlap": passage_overlap,
                "max_passages_per_comment": max_passages_per_comment,
                "boilerplate_min_bytes": boilerplate_min_bytes,
                "boilerplate_min_paragraph_chars": boilerplate_min_paragraph_chars,
            }
        )
    }
    shard_schema = COMMENT_ATTACHMENT_PASSAGES_SCHEMA.with_metadata(shard_kv_meta)

    pool: ProcessPoolExecutor | None = None

    def _get_pool() -> ProcessPoolExecutor:
        nonlocal pool
        if pool is None:
            pool = ProcessPoolExecutor(
                max_workers=requested_workers,
                mp_context=get_context("spawn"),
                initializer=init_citation_worker,
                initargs=(
                    resolved_kinds,
                    emission_policy.to_policy_dict(),
                    worker_act_names,
                    resolved_act_digest,
                    MAX_ROW_BYTES,
                    MAX_REFERENCES,
                    False,
                    emission_digest,
                ),
            )
        return pool

    def _extract_passages_citations(
        passage_texts: Sequence[str],
    ) -> list[tuple[list[str], str]]:
        if not passage_texts:
            return []
        total_chars = sum(len(text) for text in passage_texts)
        if not can_parallel or len(passage_texts) < 4 or total_chars < MIN_PARALLEL_BYTES:
            results: list[tuple[list[str], str]] = []
            for ptext in passage_texts:
                ev = extract_document_citation_evidence(
                    {"text": ptext},
                    kinds=resolved_kinds,
                    max_row_bytes=MAX_ROW_BYTES,
                    max_references=MAX_REFERENCES,
                    policy=emission_policy,
                    allow_document_fallback=False,
                    act_names=resolved_act_names,
                    act_names_digest=resolved_act_digest,
                    include_pinpoints=True,
                )
                results.append((list(ev.cited_references), ev.citation_occurrences_json))
            return results

        active_pool = _get_pool()
        futures = []
        for idx in range(0, len(passage_texts), _WORKER_BATCH_SIZE):
            chunk = passage_texts[idx : idx + _WORKER_BATCH_SIZE]
            payload: list[
                tuple[dict[str, str | None], dict[str, tuple[int, ...]] | None, tuple[Any, ...], int | None]
            ] = [({"text": ptext}, None, (), None) for ptext in chunk]
            futures.append(active_pool.submit(extract_doc_batch_worker, payload))
        out: list[tuple[list[str], str]] = []
        for fut in futures:
            for cited_refs, occ_json, _occ_cnt, _trunc, _misses in fut.result():
                out.append((cited_refs, occ_json))
        return out

    total_comments = 0
    total_passages = 0
    reused_comments = 0
    reused_passages = 0
    total_collapsed_blocks = 0
    truncated_comments = 0
    staged_shards: dict[str, tuple[Path, int, str | None]] = {}

    def _process_agency(
        agency: str,
        con: duckdb.DuckDBPyConnection,
        relation_sql: str,
        tmp_shard: Path,
    ) -> tuple[int, str | None]:
        nonlocal total_comments, total_passages, reused_comments, reused_passages
        nonlocal total_collapsed_blocks, truncated_comments

        prior_entry = prior_agencies.get(agency)
        raw_prior_rel = prior_entry.get("relative_path") if isinstance(prior_entry, Mapping) else None
        prior_by_comment: dict[tuple[str, str], list[dict[str, Any]]] = {}
        if raw_prior_rel is not None and raw_prior_rel != "":
            validated_prior_rel = _validate_relative_shard_path(raw_prior_rel, agency)
            prior_by_comment = _load_prior_agency_passages(
                resolved_prior_dir / validated_prior_rel,
                expected_policy_digest=emission_digest,
                passage_max_chars=passage_max_chars,
                passage_overlap=passage_overlap,
                max_passages_per_comment=max_passages_per_comment,
                boilerplate_min_bytes=boilerplate_min_bytes,
                boilerplate_min_paragraph_chars=boilerplate_min_paragraph_chars,
            )

        ordered_sql = (
            f"SELECT * FROM ({relation_sql}) "
            "ORDER BY docket_id NULLS LAST, "
            "coalesce(CAST(posted_date AS VARCHAR), CAST(receive_date AS VARCHAR), CAST(modify_date AS VARCHAR)) NULLS LAST, "
            "comment_id ASC"
        )
        agency_passages = 0
        max_modify_date: str | None = None
        seen_comment_ids: set[str] = set()
        write_buffer: list[dict[str, Any]] = []

        with BufferedParquetWriter(
            tmp_shard,
            shard_schema,
            compression="zstd",
            compression_level=3,
            max_bytes=max_row_group_bytes,
        ) as writer:
            reader = con.execute(ordered_sql).to_arrow_reader(batch_size=64)
            try:
                for batch in reader:
                    raw_rows = batch.to_pylist()
                    del batch
                    if not raw_rows:
                        continue
                    sidecar_map = (
                        _load_sidecar_for_comments(
                            sidecar_files,
                            [
                                (
                                    str(r["comment_id"]),
                                    str(r["modify_date"]) if r.get("modify_date") is not None else None,
                                )
                                for r in raw_rows
                                if r.get("comment_id")
                            ],
                            con=sidecar_con,
                            available=sidecar_available,
                        )
                        if sidecar_files
                        else {}
                    )
                    raw_rows.reverse()
                    while raw_rows:
                        raw = raw_rows.pop()
                        comment_id = _clean_short(raw.get("comment_id"), max_len=_MAX_MEMBER_KEY_CHARS)
                        raw_text = raw.get("text_content")
                        if comment_id is None or not isinstance(raw_text, str) or not raw_text.strip():
                            continue
                        if comment_id in seen_comment_ids:
                            raise ValueError(f"Duplicate comment_id {comment_id!r} inside agency {agency!r}")
                        seen_comment_ids.add(comment_id)

                        mod_val = raw.get("modify_date")
                        mod_key = str(mod_val) if mod_val is not None else None
                        mod_str = mod_key.strip() if mod_key is not None else None
                        if mod_str and (max_modify_date is None or mod_str > max_modify_date):
                            max_modify_date = mod_str

                        docket_id = _clean_short(raw.get("docket_id"))
                        target_doc = _clean_short(raw.get("comment_on_document_id"))
                        identifiers = _clean_ordered_list((comment_id, docket_id, target_doc))
                        docket_list = [docket_id] if docket_id is not None else []
                        doc_date = (
                            _parse_date(raw.get("posted_date"))
                            or _parse_date(raw.get("receive_date"))
                            or _parse_date(raw.get("modify_date"))
                        )
                        status_val = _clean_short(raw.get("text_extraction_status"))
                        extraction_status = [status_val] if status_val is not None else []

                        sidecar_meta = sidecar_map.get((comment_id, mod_key))
                        inline_titles, inline_formats, _inline_urls, _inline_restricted = _extract_inline_attachment_meta(
                            raw
                        )
                        if sidecar_meta is not None:
                            sc_titles, sc_formats, _sc_urls, _sc_restricted = sidecar_meta
                            att_titles = sc_titles or inline_titles
                            att_formats = sc_formats or inline_formats
                        else:
                            att_titles = inline_titles
                            att_formats = inline_formats

                        comment_title = _clean_short(raw.get("title"), max_len=2048)
                        title = comment_title or (att_titles[0] if att_titles else None)

                        collapse = collapse_duplicate_paragraphs(
                            raw_text,
                            min_text_bytes=boilerplate_min_bytes,
                            min_paragraph_chars=boilerplate_min_paragraph_chars,
                        )
                        del raw_text, raw
                        total_comments += 1
                        total_collapsed_blocks += collapse.collapsed_duplicate_blocks

                        prior_rows = prior_by_comment.get((comment_id, collapse.raw_text_sha256))
                        if prior_rows and _prior_matches_metadata(
                            prior_rows,
                            title=title,
                            identifiers=identifiers,
                            docket_list=docket_list,
                            attachment_formats=att_formats,
                            extraction_status=extraction_status,
                            document_date=doc_date,
                            collapsed_duplicate_blocks=int(collapse.collapsed_duplicate_blocks),
                        ):
                            reused_comments += 1
                            reused_passages += len(prior_rows)
                            if prior_rows[0].get("passages_truncated"):
                                truncated_comments += 1
                            write_buffer.extend(prior_rows)
                            agency_passages += len(prior_rows)
                            total_passages += len(prior_rows)
                            if len(write_buffer) >= 2_048:
                                writer.write_table(
                                    pa.Table.from_pylist(write_buffer, schema=shard_schema),
                                    row_group_size=row_group_size,
                                )
                                write_buffer.clear()
                            continue

                        dedup_clean = collapse.text.replace("\x00", "")
                        chunks = _chunk_field_text(
                            dedup_clean,
                            source_field="text",
                            max_chars=passage_max_chars,
                            overlap=passage_overlap,
                        )
                        del dedup_clean
                        if not chunks:
                            continue
                        is_truncated = len(chunks) > max_passages_per_comment
                        if is_truncated:
                            chunks = chunks[:max_passages_per_comment]
                            truncated_comments += 1

                        passage_texts = [str(ch["text"]) for ch in chunks]
                        extracted = _extract_passages_citations(passage_texts)

                        for p_idx, (chunk, (cited_refs, raw_occ_json)) in enumerate(
                            zip(chunks, extracted, strict=True)
                        ):
                            ptext = str(chunk["text"])
                            source_text_sha256 = hashlib.sha256(ptext.encode("utf-8")).hexdigest()
                            enriched_occs, occ_json = _enrich_passage_occurrences(
                                raw_occ_json,
                                comment_id=comment_id,
                                passage_text=ptext,
                                source_text_sha256=source_text_sha256,
                            )
                            role_cols = partition_citation_roles(cited_refs, enriched_occs, default_tier="guard")
                            write_buffer.append(
                                {
                                    "source_id": "comment_attachment_passages",
                                    "member_key": _member_key_for_passage(comment_id, p_idx),
                                    "comment_id": comment_id,
                                    "passage_index": p_idx,
                                    "char_start": int(chunk["char_start"]),
                                    "char_end": int(chunk["char_end"]),
                                    "title": title,
                                    "source_url": f"https://www.regulations.gov/comment/{comment_id}",
                                    "identifiers": identifiers,
                                    "text": ptext,
                                    "excerpt": str(chunk["excerpt"]),
                                    "source_text_sha256": source_text_sha256,
                                    "raw_text_sha256": collapse.raw_text_sha256,
                                    "collapsed_duplicate_blocks": int(collapse.collapsed_duplicate_blocks),
                                    "passages_truncated": is_truncated,
                                    "agency_code": [agency],
                                    "docket_id": docket_list,
                                    "attachment_formats": att_formats,
                                    "extraction_status": extraction_status,
                                    "document_date": doc_date,
                                    "cited_reference": cited_refs,
                                    "cited_defining": role_cols["cited_defining"],
                                    "cited_value": role_cols["cited_value"],
                                    "cited_amending": role_cols["cited_amending"],
                                    "cited_guard": role_cols["cited_guard"],
                                    "citation_occurrences": occ_json,
                                    "citation_versions": [emission_digest],
                                    "source_table": "comments",
                                    "source_record_id": comment_id,
                                    "source_field_path": "text_content",
                                    "source_role": "guard",
                                }
                            )
                            agency_passages += 1
                            total_passages += 1
                            if len(write_buffer) >= 2_048:
                                writer.write_table(
                                    pa.Table.from_pylist(write_buffer, schema=shard_schema),
                                    row_group_size=row_group_size,
                                )
                                write_buffer.clear()
                        del chunks, passage_texts, extracted, collapse
            finally:
                reader.close()

            if write_buffer:
                writer.write_table(
                    pa.Table.from_pylist(write_buffer, schema=shard_schema),
                    row_group_size=row_group_size,
                )
                write_buffer.clear()
            if agency_passages == 0:
                writer.write_table(
                    pa.Table.from_pylist([], schema=shard_schema),
                    row_group_size=row_group_size,
                )

        return agency_passages, max_modify_date

    try:
        if sidecar_files:
            sidecar_con = duckdb.connect()
            sidecar_con.execute("SET threads = 1")
        with TemporaryDirectory(prefix=".comment-attachments-work-", dir=output_dir) as work_str:
            work_dir = Path(work_str)
            shard_tmp_dir = work_dir / "shards"
            shard_tmp_dir.mkdir()

            if _is_hive_agency_dir(source_path):
                agency_dirs = sorted(
                    (p for p in source_path.iterdir() if p.is_dir() and p.name.startswith("agency_code=")),
                    key=lambda p: p.name,
                )
                for agency_dir in agency_dirs:
                    match = _AGENCY_DIR_RE.fullmatch(agency_dir.name)
                    if match is None:
                        raise ValueError(f"Unsafe Hive agency directory name: {agency_dir.name!r}")
                    agency = _validate_agency_code(match.group(1))
                    parquet_files = sorted(p for p in agency_dir.glob("*.parquet") if p.is_file())
                    if not parquet_files:
                        continue
                    available = set(pq.read_schema(parquet_files[0]).names)
                    if "text_content" not in available:
                        continue
                    projection = _attachment_select_sql(available, agency_literal=agency)
                    paths_sql = ", ".join(_sql_path(p) for p in parquet_files)
                    tmp_shard = shard_tmp_dir / f"{agency}.parquet"
                    with duckdb.connect() as con:
                        con.execute("SET threads = 1")
                        relation_sql = (
                            f"SELECT {projection} FROM read_parquet([{paths_sql}], hive_partitioning=false) "
                            'WHERE "text_content" IS NOT NULL '
                            'AND (strlen("text_content") > 64 OR length(trim("text_content")) > 0)'
                        )
                        p_count, max_mod = _process_agency(agency, con, relation_sql, tmp_shard)
                    if p_count > 0:
                        staged_shards[agency] = (tmp_shard, p_count, max_mod)
                    else:
                        tmp_shard.unlink(missing_ok=True)
            else:
                input_files = _resolve_parquet_files(source_path)
                if not input_files:
                    raise ValueError(f"No Parquet files found under comments source: {source_path}")
                available = set(pq.read_schema(input_files[0]).names)
                if "agency_code" not in available:
                    raise ValueError(f"Comments source lacks required agency_code column: {source_path}")
                if "comment_id" not in available:
                    raise ValueError(f"Comments source lacks required comment_id column: {source_path}")

                if "text_content" in available:
                    paths_sql = ", ".join(_sql_path(p) for p in input_files)
                    projection = _attachment_select_sql(available)
                    # Short-circuit >64-byte payloads past trim() so DuckDB never copies multi-MiB
                    # monster strings just to test non-emptiness; Python still skips all-whitespace rows.
                    non_empty_pred = (
                        '"text_content" IS NOT NULL '
                        'AND (strlen("text_content") > 64 OR length(trim("text_content")) > 0)'
                    )

                    with duckdb.connect() as con:
                        con.execute("SET threads = 1")
                        summary_row = con.execute(
                            f"""
                            SELECT
                              coalesce(sum(CASE WHEN (
                                agency_code IS NULL
                                OR trim(agency_code) = ''
                                OR agency_code = '{HIVE_NULL}'
                                OR NOT regexp_full_match(agency_code, '[A-Za-z0-9_-]+')
                                OR comment_id IS NULL
                                OR trim(comment_id) = ''
                              ) THEN 1 ELSE 0 END), 0) AS bad_rows,
                              list(DISTINCT agency_code ORDER BY agency_code) FILTER (
                                WHERE agency_code IS NOT NULL AND trim(agency_code) != ''
                              ) AS agencies
                            FROM read_parquet([{paths_sql}])
                            WHERE {non_empty_pred}
                            """
                        ).fetchone()
                        assert summary_row is not None
                        bad_count = int(summary_row[0] or 0)
                        if bad_count:
                            raise ValueError(
                                f"Refusing comment_attachment_passages build: {bad_count:,} attachment rows have invalid coordinates"
                            )
                        agencies_present = [_validate_agency_code(code) for code in (summary_row[1] or ())]

                        if 0 < len(agencies_present) <= 4:
                            # Small agency count: stream each agency directly without staging/re-compressing
                            # oversized text_content blobs to temporary scratch Parquet files.
                            for agency in agencies_present:
                                tmp_shard = shard_tmp_dir / f"{agency}.parquet"
                                escaped_agency = agency.replace("'", "''")
                                relation_sql = (
                                    f"SELECT {projection} FROM read_parquet([{paths_sql}]) "
                                    f"WHERE \"agency_code\" = '{escaped_agency}' AND {non_empty_pred}"
                                )
                                p_count, max_mod = _process_agency(agency, con, relation_sql, tmp_shard)
                                if p_count > 0:
                                    staged_shards[agency] = (tmp_shard, p_count, max_mod)
                                else:
                                    tmp_shard.unlink(missing_ok=True)
                        elif agencies_present:
                            staging_dir = work_dir / "staged"
                            staging_dir.mkdir()
                            stage_sql = (
                                f"SELECT {projection} FROM read_parquet([{paths_sql}]) WHERE {non_empty_pred}"
                            )
                            con.sql(stage_sql).to_parquet(
                                str(staging_dir),
                                partition_by=["agency_code"],
                                compression="snappy",
                            )
                            for agency_dir in sorted(staging_dir.glob("agency_code=*"), key=lambda p: p.name):
                                match = _AGENCY_DIR_RE.fullmatch(agency_dir.name)
                                if match is None:
                                    raise ValueError(f"Unexpected staged agency directory name: {agency_dir.name}")
                                agency = _validate_agency_code(match.group(1))
                                staged_files = sorted(agency_dir.glob("*.parquet"))
                                if not staged_files:
                                    continue
                                tmp_shard = shard_tmp_dir / f"{agency}.parquet"
                                staged_paths_sql = ", ".join(_sql_path(p) for p in staged_files)
                                with duckdb.connect() as agency_con:
                                    agency_con.execute("SET threads = 1")
                                    relation_sql = (
                                        f"SELECT * FROM read_parquet([{staged_paths_sql}], hive_partitioning=false)"
                                    )
                                    p_count, max_mod = _process_agency(agency, agency_con, relation_sql, tmp_shard)
                                rmtree(agency_dir)
                                if p_count > 0:
                                    staged_shards[agency] = (tmp_shard, p_count, max_mod)
                                else:
                                    tmp_shard.unlink(missing_ok=True)

            agencies_manifest, swap_plan, manifest_path, _total_rows = plan_and_commit_immutable_shards(
                collection="comment_attachment_passages",
                output_dir=output_dir,
                remote_prefix=remote_prefix,
                staged_shards=staged_shards,
                prior_agencies=prior_agencies,
                extra_manifest_fields={
                    "schema_version": PASSAGES_SCHEMA_VERSION,
                    "policy_digest": emission_digest,
                    "passage_max_chars": passage_max_chars,
                    "passage_overlap": passage_overlap,
                    "max_passages_per_comment": max_passages_per_comment,
                    "boilerplate_min_bytes": boilerplate_min_bytes,
                    "boilerplate_min_paragraph_chars": boilerplate_min_paragraph_chars,
                },
                dataset_manifest=dataset_manifest,
            )
    finally:
        if sidecar_con is not None:
            sidecar_con.close()
        if pool is not None:
            pool.shutdown(wait=True)

    dataset_manifest_path = output_dir / "dataset.json"

    return CommentAttachmentPassagesBuildResult(
        output_dir=output_dir,
        manifest_path=manifest_path,
        dataset_manifest_path=dataset_manifest_path,
        policy_digest=emission_digest,
        comment_count=total_comments,
        passage_count=total_passages,
        reused_comment_count=reused_comments,
        reused_passage_count=reused_passages,
        collapsed_duplicate_blocks=total_collapsed_blocks,
        truncated_comment_count=truncated_comments,
        agency_count=len(agencies_manifest),
        agencies=agencies_manifest,
        swap_plan=swap_plan,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="build-comment-attachment-passages",
        description="Build chunked immutable per-agency comment_attachment_passages Parquet shards with citations.",
    )
    parser.add_argument("--source", type=Path, required=True, help="Path to comments.parquet or comments/agency dir")
    parser.add_argument(
        "--comment-attachments",
        type=Path,
        default=None,
        help="Optional path to sidecar comment_attachments.parquet for (comment_id, modify_date) enrichment",
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="Local output directory for immutable shards")
    parser.add_argument(
        "--prior-manifest",
        type=Path,
        default=None,
        help="Optional prior manifest.json for unchanged-agency skip and selective passage reuse",
    )
    parser.add_argument(
        "--prior-shards-dir",
        type=Path,
        default=None,
        help="Optional directory holding prior agency shards (defaults to --prior-manifest parent directory)",
    )
    parser.add_argument("--r2-bucket", type=str, default=DEFAULT_R2_BUCKET, help="Target R2 bucket name")
    parser.add_argument("--remote-prefix", type=str, default=DEFAULT_REMOTE_PREFIX, help="Target R2 prefix")
    parser.add_argument("--dataset-input-uri", type=str, default=None, help="Explicit dataset.json parquet glob URI")
    parser.add_argument("--release-id", type=str, default=None, help="Optional release_id for dataset.json")
    parser.add_argument(
        "--citation-rigor",
        choices=CLI_RIGOR_TIERS,
        default=DEFAULT_RIGOR,
        help=f"Citation extraction rigor tier (default: {DEFAULT_RIGOR})",
    )
    parser.add_argument(
        "--no-refspec-act-names",
        action="store_true",
        help="Disable RefSpec popular act-name vocabulary",
    )
    parser.add_argument(
        "--passage-max-chars",
        type=int,
        default=DEFAULT_PASSAGE_MAX_CHARS,
        help=f"Max characters per attachment passage (default: {DEFAULT_PASSAGE_MAX_CHARS})",
    )
    parser.add_argument(
        "--passage-overlap",
        type=int,
        default=DEFAULT_PASSAGE_OVERLAP,
        help=f"Overlap characters between consecutive passages (default: {DEFAULT_PASSAGE_OVERLAP})",
    )
    parser.add_argument(
        "--max-passages-per-comment",
        type=int,
        default=MAX_UNIQUE_ATTACHMENT_PASSAGES_PER_COMMENT,
        help=f"Hard cap on unique passages emitted per comment (default: {MAX_UNIQUE_ATTACHMENT_PASSAGES_PER_COMMENT})",
    )
    parser.add_argument(
        "--text-storage",
        choices=VALID_TEXT_STORAGES,
        default=DEFAULT_LONG_BODY_TEXT_STORAGE,
        help=f"SpicyEngine dataset.json text_storage setting (default: {DEFAULT_LONG_BODY_TEXT_STORAGE})",
    )
    parser.add_argument("--workers", type=int, default=1, help="Parallel citation worker processes (default: 1)")
    parser.add_argument(
        "--fetch-prior-from-r2",
        action="store_true",
        help="Download <remote-prefix>/manifest.json from R2 S3 before planning delta swaps (404 starts fresh)",
    )
    parser.add_argument(
        "--upload-r2",
        action="store_true",
        help="Upload changed shards, manifest.json, and dataset.json to R2 and delete superseded shard keys",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.fetch_prior_from_r2 and args.prior_manifest is not None:
        parser.error("Specify either --prior-manifest or --fetch-prior-from-r2, not both")

    client: Any = None
    if args.fetch_prior_from_r2 or args.upload_r2:
        from spicy_regs.sources import r2

        r2.require_credentials("Immutable comment_attachment_passages shard sync")
        client = r2.get_r2_client()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".prior-manifest-", dir=args.output_dir) as prior_tmp:
        prior_manifest_path = args.prior_manifest
        if args.fetch_prior_from_r2:
            fetched_path = Path(prior_tmp) / "manifest.json"
            prior_manifest_path = download_prior_manifest_from_r2(
                client,
                bucket=args.r2_bucket,
                remote_prefix=args.remote_prefix,
                dest_path=fetched_path,
            )
            if prior_manifest_path is None:
                fetched_path.write_text('{"agencies": {}}\n', encoding="utf-8")
                prior_manifest_path = fetched_path
        result = build_comment_attachment_passages(
            args.source,
            args.output_dir,
            comment_attachments_path=args.comment_attachments,
            prior_manifest_path=prior_manifest_path,
            prior_shards_dir=args.prior_shards_dir,
            r2_bucket=args.r2_bucket,
            remote_prefix=args.remote_prefix,
            dataset_input_uri=args.dataset_input_uri,
            release_id=args.release_id,
            citation_rigor=args.citation_rigor,
            use_refspec_act_names=not args.no_refspec_act_names,
            passage_max_chars=args.passage_max_chars,
            passage_overlap=args.passage_overlap,
            max_passages_per_comment=args.max_passages_per_comment,
            text_storage=args.text_storage,
            workers=args.workers,
        )

    r2_swap: dict[str, int] | None = None
    if args.upload_r2:
        r2_swap = apply_shard_swap_to_r2(
            result.swap_plan,
            client=client,
            bucket=args.r2_bucket,
            manifest_path=result.manifest_path,
            dataset_manifest_path=result.dataset_manifest_path,
            remote_prefix=args.remote_prefix,
        )

    summary: dict[str, Any] = {
        "output_dir": str(result.output_dir),
        "manifest_path": str(result.manifest_path),
        "dataset_manifest_path": str(result.dataset_manifest_path),
        "policy_digest": result.policy_digest,
        "comments": result.comment_count,
        "passages": result.passage_count,
        "reused_comments": result.reused_comment_count,
        "reused_passages": result.reused_passage_count,
        "collapsed_duplicate_blocks": result.collapsed_duplicate_blocks,
        "truncated_comments": result.truncated_comment_count,
        "agency_count": result.agency_count,
        "uploads": len(result.swap_plan.uploads),
        "deletes": len(result.swap_plan.deletes),
        "unchanged_agencies": len(result.swap_plan.unchanged_agencies),
        "cache_control": IMMUTABLE_CACHE_CONTROL,
    }
    if r2_swap is not None:
        summary["r2_swap"] = r2_swap
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
