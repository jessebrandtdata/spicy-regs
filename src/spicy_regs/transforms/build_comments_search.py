"""Build immutable per-agency ``comments_search`` Parquet shards for SereneDB delta REINDEX.

Strictly additive producer — leaves ``comments.parquet``, ``comments_index.parquet``,
and ``comments/agency/`` untouched.

Emits content-addressed shards:
- ``agency_code=<CODE>/part-<sha12>.parquet`` (ZSTD, sorted by ``(docket_id, posted_date, comment_id)``,
  ``row_group_size=32_768``, ``max_bytes=8 MiB``, physical ``agency_code`` column inside every shard)
- ``manifest.json`` (per-agency ``key``, ``sha256``, ``rows``, ``bytes``, ``max_modify_date``)
- ``dataset.json`` (SpicyEngine manifest pointing at ``agency_code=*/part-*.parquet`` with
  ``text_storage="source"`` by default)

Unchanged agencies (matching full 64-hex SHA-256 against the prior manifest) produce zero
uploads and zero deletes so ``serenedb_reindex`` skips untouched shards (``files_rescanned=0``)
while remaining 100% cache-safe under ``validate_external_file_cache='NO_VALIDATION'``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import re
from shutil import rmtree
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.transforms.comment_partitions import HIVE_NULL
from spicy_regs.transforms.html_text import register_html_text
from spicy_regs.transforms.search_hygiene import clean_comment_body
from spicy_regs.transforms.search_views import (
    DEFAULT_LONG_BODY_TEXT_STORAGE,
    DEFAULT_R2_BUCKET,
    VALID_TEXT_STORAGES,
    build_comments_search_manifest,
    validate_text_storage,
)

#: Canonical R2 key prefix for immutable ``comments_search`` shards.
DEFAULT_REMOTE_PREFIX = "search-shards/comments_search"
#: Manifest format identifier shared across immutable search-shard producers.
MANIFEST_FORMAT = "spicy-regs-immutable-search-shards/1"
#: Immutable Cache-Control header required for ``NO_VALIDATION`` cache safety.
IMMUTABLE_CACHE_CONTROL = "public, max-age=31536000, immutable"
#: Control-file Cache-Control header for ``manifest.json`` and ``dataset.json``.
CONTROL_CACHE_CONTROL = "public, no-cache, must-revalidate"

#: Row-group row and byte bounds for ``comments_search`` shards.
COMMENTS_SEARCH_ROW_GROUP_SIZE = 32_768
COMMENTS_SEARCH_MAX_ROW_GROUP_BYTES = 8 * 1024 * 1024
MAX_ROW_TEXT_BYTES = 16 * 1024 * 1024
MAX_FILTER_VALUE_CHARS = 1_000
MAX_MEMBER_KEY_CHARS = 1_000
_INT32_MIN = -(1 << 31)
_INT32_MAX = (1 << 31) - 1

_SAFE_AGENCY_RE = re.compile(r"\A[A-Za-z0-9_-]+\Z")
_ISO_DATE_PREFIX_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")
_AGENCY_DIR_RE = re.compile(r"\Aagency_code=([A-Za-z0-9_-]+)\Z")

#: Lean BM25-ready Arrow schema omitting raw HTML ``comment``, ``text_content``, ``attachments``, and PDF JSON.
COMMENTS_SEARCH_SCHEMA = pa.schema([
    pa.field("source_id", pa.string(), nullable=False),
    pa.field("member_key", pa.string(), nullable=False),
    pa.field("comment_id", pa.string(), nullable=False),
    pa.field("title", pa.string(), nullable=True),
    pa.field("source_url", pa.string(), nullable=False),
    pa.field("identifiers", pa.list_(pa.string()), nullable=False),
    pa.field("comment_text", pa.string(), nullable=True),
    pa.field("organization", pa.string(), nullable=True),
    pa.field("agency_code", pa.list_(pa.string()), nullable=False),
    pa.field("docket_id", pa.list_(pa.string()), nullable=False),
    pa.field("document_type", pa.list_(pa.string()), nullable=False),
    pa.field("has_attachments", pa.list_(pa.string()), nullable=False),
    pa.field("posted_date", pa.date32(), nullable=True),
    pa.field("duplicate_comments", pa.int32(), nullable=True),
])


@dataclass(frozen=True, slots=True)
class ShardUpload:
    """One immutable content-addressed agency shard scheduled for upload."""

    agency_code: str
    local_path: Path
    remote_key: str
    relative_path: str
    sha256: str
    rows: int
    byte_size: int
    cache_control: str = IMMUTABLE_CACHE_CONTROL


@dataclass(frozen=True, slots=True)
class ShardSwapPlan:
    """Delta upload/delete plan preserving untouched agencies for zero-rescan REINDEX."""

    uploads: tuple[ShardUpload, ...]
    deletes: tuple[str, ...]
    unchanged_agencies: tuple[str, ...]
    changed_agencies: tuple[str, ...]
    removed_agencies: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CommentsSearchBuildResult:
    """Summary returned by :func:`build_comments_search`."""

    output_dir: Path
    manifest_path: Path
    dataset_manifest_path: Path
    total_rows: int
    agency_count: int
    agencies: dict[str, dict[str, Any]]
    swap_plan: ShardSwapPlan


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _clean_short(value: Any, *, max_len: int = MAX_FILTER_VALUE_CHARS) -> str | None:
    if value is None:
        return None
    text = str(value).replace("\x00", "").strip()
    if not text:
        return None
    if len(text) > max_len:
        text = text[:max_len].strip()
    return text or None


def _clean_ordered_list(values: Sequence[Any]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        item = _clean_short(value)
        if item is not None and item not in seen:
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


def _parse_int32(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if _INT32_MIN <= value <= _INT32_MAX else None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = int(text)
    except ValueError:
        return None
    return parsed if _INT32_MIN <= parsed <= _INT32_MAX else None


def _truncate_utf8(text: str, max_bytes: int) -> tuple[str, int]:
    if max_bytes <= 0:
        return "", 0
    if text.isascii():
        if len(text) <= max_bytes:
            return text, len(text)
        return text[:max_bytes], max_bytes
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text, len(encoded)
    cut = max_bytes
    if cut < len(encoded) and (encoded[cut] & 0xC0) == 0x80:
        while cut > 0 and (encoded[cut - 1] & 0xC0) == 0x80:
            cut -= 1
        if cut > 0:
            cut -= 1
    return encoded[:cut].decode("utf-8"), cut


def _validate_agency_code(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError(f"Missing or non-string agency_code in comments input: {value!r}")
    cleaned = value.strip()
    if not cleaned or cleaned == HIVE_NULL or not _SAFE_AGENCY_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid agency_code for comments_search sharding: {value!r}")
    return cleaned


def _validate_relative_shard_path(rel: Any, agency: str) -> str:
    checked_agency = _validate_agency_code(agency)
    if not isinstance(rel, str):
        raise ValueError(f"Invalid relative shard path for agency {checked_agency!r}: {rel!r}")
    pattern = rf"\Aagency_code={re.escape(checked_agency)}/part-[0-9a-f]{{12,64}}\.parquet\Z"
    if not re.fullmatch(pattern, rel):
        raise ValueError(
            f"Refusing unsafe or cross-agency relative shard path for {checked_agency!r}: {rel!r}"
        )
    return rel


def _remote_key_matches_agency_prefix(remote_key: Any, agency: str, prefix: str) -> bool:
    if not isinstance(remote_key, str):
        return False
    expected_prefix = f"{prefix}/agency_code={agency}/part-" if prefix else f"agency_code={agency}/part-"
    return bool(re.fullmatch(rf"\A{re.escape(expected_prefix)}[0-9a-f]{{12,64}}\.parquet\Z", remote_key))


def _row_has_attachments(row: Mapping[str, Any]) -> bool:
    attachments = row.get("attachments")
    if isinstance(attachments, (list, tuple)) and len(attachments) > 0:
        return True
    raw_json = row.get("attachments_json")
    if isinstance(raw_json, str) and raw_json.strip():
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, list) and len(parsed) > 0:
                return True
        except ValueError:
            pass
    text_content = row.get("text_content")
    if isinstance(text_content, str) and text_content.strip():
        return True
    return False


def _shape_comment_search_row(row: Mapping[str, Any], agency: str) -> dict[str, Any]:
    comment_id = _clean_short(row.get("comment_id"), max_len=MAX_MEMBER_KEY_CHARS)
    if comment_id is None:
        raise ValueError("comments_search row is missing a non-empty comment_id")
    docket_id = _clean_short(row.get("docket_id"))
    target_doc = _clean_short(row.get("comment_on_document_id"))

    title = row.get("title")
    if title is not None:
        title = str(title).replace("\x00", "").strip() or None
    organization = row.get("organization")
    if organization is not None:
        organization = str(organization).replace("\x00", "").strip() or None
    comment_text = clean_comment_body(row.get("comment_text"), row.get("comment"))

    # Enforce SpicyEngine's 16 MiB total row text byte bound across title + comment_text + organization.
    remaining = MAX_ROW_TEXT_BYTES
    if title is not None:
        title, used = _truncate_utf8(title, min(remaining, 64 * 1024))
        remaining -= used
        title = title or None
    if organization is not None:
        organization, used = _truncate_utf8(organization, min(remaining, 64 * 1024))
        remaining -= used
        organization = organization or None
    if comment_text is not None:
        comment_text, _ = _truncate_utf8(comment_text, remaining)
        comment_text = comment_text or None

    posted_date = (
        _parse_date(row.get("posted_date"))
        or _parse_date(row.get("receive_date"))
        or _parse_date(row.get("modify_date"))
    )
    has_att = row.get("_has_attachments")
    if isinstance(has_att, bool):
        has_attachments_flag = has_att
    else:
        has_attachments_flag = _row_has_attachments(row)

    return {
        "source_id": "regulations_comments",
        "member_key": comment_id,
        "comment_id": comment_id,
        "title": title,
        "source_url": f"https://www.regulations.gov/comment/{comment_id}",
        "identifiers": _clean_ordered_list((comment_id, docket_id, target_doc)),
        "comment_text": comment_text,
        "organization": organization,
        "agency_code": [agency],
        "docket_id": [docket_id] if docket_id is not None else [],
        "document_type": _clean_ordered_list((row.get("document_type"), row.get("subtype"))),
        "has_attachments": ["true"] if has_attachments_flag else ["false"],
        "posted_date": posted_date,
        "duplicate_comments": _parse_int32(row.get("duplicate_comments")),
    }


def load_prior_shard_manifest(path: Path | None) -> dict[str, dict[str, Any]]:
    """Load prior ``manifest.json`` agency entries, returning ``{}`` when absent."""
    if path is None or not path.is_file():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Invalid shard manifest JSON at {path}")
    agencies = payload.get("agencies", {})
    if not isinstance(agencies, dict):
        raise ValueError(f"Invalid shard manifest agencies map at {path}")
    return {str(k): dict(v) for k, v in agencies.items() if isinstance(v, Mapping)}


def _is_hive_agency_dir(path: Path) -> bool:
    if not path.is_dir():
        return False
    return any(p.is_dir() and p.name.startswith("agency_code=") for p in path.iterdir())


def _sql_path(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _projected_select_sql(available: set[str], *, agency_literal: str | None = None) -> str:
    """Build narrow SQL projection decoding HTML comments and dropping multi-GiB attachment blobs early."""
    def opt(col: str, cast_type: str = "VARCHAR") -> str:
        return f'"{col}"' if col in available else f"NULL::{cast_type}"

    if agency_literal is not None:
        escaped_agency = agency_literal.replace("'", "''")
        agency_expr = f"'{escaped_agency}'::VARCHAR AS agency_code"
    else:
        agency_expr = '"agency_code"'

    if "comment_text" in available and "comment" in available:
        comment_text_expr = (
            'coalesce(nullif(trim("comment_text", E\' \\t\\r\\n\'), \'\'), html_text("comment")) AS comment_text'
        )
    elif "comment_text" in available:
        comment_text_expr = '"comment_text" AS comment_text'
    elif "comment" in available:
        comment_text_expr = 'html_text("comment") AS comment_text'
    else:
        comment_text_expr = "NULL::VARCHAR AS comment_text"

    att_checks: list[str] = []
    if "attachments" in available:
        att_checks.append('("attachments" IS NOT NULL AND len("attachments") > 0)')
    if "attachments_json" in available:
        att_checks.append(
            '("attachments_json" IS NOT NULL AND length(trim("attachments_json")) > 2'
            ' AND trim("attachments_json") != \'[]\')'
        )
    if "text_content" in available:
        att_checks.append('("text_content" IS NOT NULL AND length(trim("text_content")) > 0)')
    has_att_expr = ("(" + " OR ".join(att_checks) + ")") if att_checks else "FALSE"

    return ", ".join([
        agency_expr,
        f'{opt("comment_id")} AS comment_id',
        f'{opt("docket_id")} AS docket_id',
        f'{opt("comment_on_document_id")} AS comment_on_document_id',
        f'{opt("title")} AS title',
        comment_text_expr,
        f'{opt("organization")} AS organization',
        f'{opt("document_type")} AS document_type',
        f'{opt("subtype")} AS subtype',
        f'{has_att_expr} AS _has_attachments',
        f'{opt("posted_date")} AS posted_date',
        f'{opt("receive_date")} AS receive_date',
        f'{opt("modify_date")} AS modify_date',
        f'TRY_CAST({opt("duplicate_comments", "INTEGER")} AS INTEGER) AS duplicate_comments',
    ])


def _write_agency_shard(
    con: duckdb.DuckDBPyConnection,
    relation_sql: str,
    agency: str,
    target_tmp: Path,
    *,
    row_group_size: int = COMMENTS_SEARCH_ROW_GROUP_SIZE,
    max_bytes: int = COMMENTS_SEARCH_MAX_ROW_GROUP_BYTES,
) -> tuple[int, str | None]:
    """Stream sorted rows for one agency into a deterministic ZSTD Parquet file."""
    ordered_sql = (
        f"SELECT * FROM ({relation_sql}) "
        "ORDER BY docket_id NULLS LAST, "
        "coalesce(CAST(posted_date AS VARCHAR), CAST(receive_date AS VARCHAR), CAST(modify_date AS VARCHAR)) NULLS LAST, "
        "comment_id ASC"
    )
    row_count = 0
    max_modify_date: str | None = None
    seen_ids: set[str] = set()
    batch_rows: list[dict[str, Any]] = []

    with BufferedParquetWriter(
        target_tmp,
        COMMENTS_SEARCH_SCHEMA,
        compression="zstd",
        compression_level=3,
        max_bytes=max_bytes,
    ) as writer:
        reader = con.execute(ordered_sql).to_arrow_reader(batch_size=min(row_group_size, 8_192))
        try:
            for batch in reader:
                for raw in batch.to_pylist():
                    shaped = _shape_comment_search_row(raw, agency)
                    cid = shaped["comment_id"]
                    if cid in seen_ids:
                        raise ValueError(f"Duplicate comment_id {cid!r} inside agency {agency!r}")
                    seen_ids.add(cid)
                    mod_val = raw.get("modify_date")
                    if mod_val is not None:
                        mod_str = str(mod_val).strip()
                        if mod_str and (max_modify_date is None or mod_str > max_modify_date):
                            max_modify_date = mod_str
                    batch_rows.append(shaped)
                    row_count += 1
                    if len(batch_rows) >= 4_096:
                        writer.write_table(
                            pa.Table.from_pylist(batch_rows, schema=COMMENTS_SEARCH_SCHEMA),
                            row_group_size=row_group_size,
                        )
                        batch_rows.clear()
        finally:
            reader.close()
        if batch_rows:
            writer.write_table(
                pa.Table.from_pylist(batch_rows, schema=COMMENTS_SEARCH_SCHEMA),
                row_group_size=row_group_size,
            )
            batch_rows.clear()
        if row_count == 0:
            writer.write_table(
                pa.Table.from_pylist([], schema=COMMENTS_SEARCH_SCHEMA),
                row_group_size=row_group_size,
            )

    return row_count, max_modify_date


def plan_and_commit_immutable_shards(
    *,
    collection: str,
    output_dir: Path,
    remote_prefix: str,
    staged_shards: Mapping[str, tuple[Path, int, str | None]],
    prior_agencies: Mapping[str, Mapping[str, Any]],
    extra_manifest_fields: Mapping[str, Any] | None = None,
    dataset_manifest: Mapping[str, Any] | None = None,
) -> tuple[dict[str, dict[str, Any]], ShardSwapPlan, Path, int]:
    """Commit deterministic content-addressed agency shards and compute the delta R2 swap plan.

    Unchanged agencies (identical 64-hex SHA-256 within the same ``remote_prefix``) keep their
    exact prior ``part-<sha12>.parquet`` filename with zero uploads and zero deletes. Changed
    agencies write ``part-<newsha12>.parquet`` and schedule deletion of ONLY their superseded
    same-prefix ``part-<oldsha12>.parquet`` key.
    """
    prefix = remote_prefix.strip("/")
    normalized_staged: dict[str, tuple[Path, int, str | None]] = {}
    for raw_agency, staged_val in staged_shards.items():
        checked_agency = _validate_agency_code(raw_agency)
        if checked_agency in normalized_staged:
            raise ValueError(f"Duplicate staged agency after validation: {checked_agency!r}")
        normalized_staged[checked_agency] = staged_val

    agencies_manifest: dict[str, dict[str, Any]] = {}
    uploads: list[ShardUpload] = []
    deletes: list[str] = []
    unchanged: list[str] = []
    changed: list[str] = []
    local_stale_to_unlink: list[Path] = []
    total_rows = 0

    for agency in sorted(normalized_staged):
        tmp_file, row_count, max_modify_date = normalized_staged[agency]
        new_sha256 = _file_sha256(tmp_file)
        byte_size = tmp_file.stat().st_size
        sha12 = new_sha256[:12]
        relative_path = f"agency_code={agency}/part-{sha12}.parquet"
        remote_key = f"{prefix}/{relative_path}" if prefix else relative_path
        dest_path = output_dir / relative_path
        dest_path.parent.mkdir(parents=True, exist_ok=True)

        prior_entry = prior_agencies.get(agency)
        prior_sha256 = prior_entry.get("sha256") if isinstance(prior_entry, Mapping) else None
        prior_key = prior_entry.get("key") if isinstance(prior_entry, Mapping) else None
        raw_prior_rel = prior_entry.get("relative_path") if isinstance(prior_entry, Mapping) else None
        validated_prior_rel = (
            _validate_relative_shard_path(raw_prior_rel, agency)
            if raw_prior_rel is not None and raw_prior_rel != ""
            else None
        )
        same_prefix_key = _remote_key_matches_agency_prefix(prior_key, agency, prefix)

        if prior_sha256 == new_sha256 and same_prefix_key:
            assert isinstance(prior_key, str)
            # Unchanged agency within the same remote prefix: preserve exact prior immutable filename & 0 uploads/deletes.
            prior_key_rel = prior_key[len(prefix) + 1 :] if prefix else prior_key
            kept_rel = (
                validated_prior_rel
                if validated_prior_rel is not None
                else _validate_relative_shard_path(prior_key_rel, agency)
            )
            kept_dest = output_dir / kept_rel
            if not kept_dest.is_file():
                kept_dest.parent.mkdir(parents=True, exist_ok=True)
                tmp_file.replace(kept_dest)
            else:
                tmp_file.unlink(missing_ok=True)
            unchanged.append(agency)
            agencies_manifest[agency] = {
                "key": prior_key,
                "relative_path": kept_rel,
                "sha256": new_sha256,
                "rows": row_count,
                "bytes": byte_size,
                "max_modify_date": max_modify_date,
            }
        else:
            # New, modified, or relocated-prefix agency: place immutable content-addressed shard and schedule upload.
            if same_prefix_key and prior_key == remote_key and prior_sha256 != new_sha256:
                # Astronomical 48-bit prefix collision guard: expand suffix to 16 hex chars.
                relative_path = f"agency_code={agency}/part-{new_sha256[:16]}.parquet"
                remote_key = f"{prefix}/{relative_path}" if prefix else relative_path
                dest_path = output_dir / relative_path
            tmp_file.replace(dest_path)
            changed.append(agency)
            uploads.append(
                ShardUpload(
                    agency_code=agency,
                    local_path=dest_path,
                    remote_key=remote_key,
                    relative_path=relative_path,
                    sha256=new_sha256,
                    rows=row_count,
                    byte_size=byte_size,
                    cache_control=IMMUTABLE_CACHE_CONTROL,
                )
            )
            if same_prefix_key and isinstance(prior_key, str) and prior_key != remote_key:
                deletes.append(prior_key)
            if validated_prior_rel is not None and validated_prior_rel != relative_path:
                local_stale_to_unlink.append(output_dir / validated_prior_rel)
            agencies_manifest[agency] = {
                "key": remote_key,
                "relative_path": relative_path,
                "sha256": new_sha256,
                "rows": row_count,
                "bytes": byte_size,
                "max_modify_date": max_modify_date,
            }
        total_rows += row_count

    removed: list[str] = []
    for old_agency in sorted(set(prior_agencies) - set(normalized_staged)):
        checked_old = _validate_agency_code(old_agency)
        removed.append(checked_old)
        prior_entry = prior_agencies[old_agency]
        old_key = prior_entry.get("key") if isinstance(prior_entry, Mapping) else None
        if _remote_key_matches_agency_prefix(old_key, checked_old, prefix):
            assert isinstance(old_key, str)
            deletes.append(old_key)
        raw_old_rel = prior_entry.get("relative_path") if isinstance(prior_entry, Mapping) else None
        if raw_old_rel is not None and raw_old_rel != "":
            validated_old_rel = _validate_relative_shard_path(raw_old_rel, checked_old)
            local_stale_to_unlink.append(output_dir / validated_old_rel)

    manifest_payload: dict[str, Any] = {
        "format": MANIFEST_FORMAT,
        "collection": collection,
        "remote_prefix": prefix,
        "total_rows": total_rows,
        "agency_count": len(agencies_manifest),
        **(dict(extra_manifest_fields) if extra_manifest_fields else {}),
        "agencies": agencies_manifest,
    }
    manifest_path = output_dir / "manifest.json"
    manifest_tmp = output_dir / ".manifest.json.tmp"
    manifest_tmp.write_text(json.dumps(manifest_payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    manifest_tmp.replace(manifest_path)

    if dataset_manifest is not None:
        dataset_manifest_path = output_dir / "dataset.json"
        dataset_tmp = output_dir / ".dataset.json.tmp"
        dataset_tmp.write_text(json.dumps(dataset_manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        dataset_tmp.replace(dataset_manifest_path)

    # Remove superseded local shards ONLY after manifest.json and dataset.json commit cleanly.
    for stale in local_stale_to_unlink:
        stale.unlink(missing_ok=True)
        if stale.parent.is_dir() and not any(stale.parent.iterdir()):
            stale.parent.rmdir()

    swap_plan = ShardSwapPlan(
        uploads=tuple(uploads),
        deletes=tuple(deletes),
        unchanged_agencies=tuple(unchanged),
        changed_agencies=tuple(changed),
        removed_agencies=tuple(removed),
    )
    return agencies_manifest, swap_plan, manifest_path, total_rows


def apply_shard_swap_to_r2(
    swap_plan: ShardSwapPlan,
    *,
    client: Any,
    bucket: str,
    manifest_path: Path,
    dataset_manifest_path: Path,
    remote_prefix: str,
) -> dict[str, int]:
    """Execute the 3-step immutable shard swap on R2/S3: upload new -> update manifest -> delete old."""
    prefix = remote_prefix.strip("/")
    for item in swap_plan.uploads:
        client.upload_file(
            str(item.local_path),
            bucket,
            item.remote_key,
            ExtraArgs={"ContentType": "application/octet-stream", "CacheControl": item.cache_control},
        )
    client.upload_file(
        str(manifest_path),
        bucket,
        f"{prefix}/manifest.json" if prefix else "manifest.json",
        ExtraArgs={"ContentType": "application/json", "CacheControl": CONTROL_CACHE_CONTROL},
    )
    client.upload_file(
        str(dataset_manifest_path),
        bucket,
        f"{prefix}/dataset.json" if prefix else "dataset.json",
        ExtraArgs={"ContentType": "application/json", "CacheControl": CONTROL_CACHE_CONTROL},
    )
    for old_key in swap_plan.deletes:
        client.delete_object(Bucket=bucket, Key=old_key)
    return {
        "uploaded": len(swap_plan.uploads),
        "deleted": len(swap_plan.deletes),
        "unchanged": len(swap_plan.unchanged_agencies),
    }


def download_prior_manifest_from_r2(
    client: Any,
    *,
    bucket: str,
    remote_prefix: str,
    dest_path: Path,
) -> Path | None:
    """Download prior ``<remote_prefix>/manifest.json`` from R2 S3, returning ``None`` on 404/NoSuchKey.

    Propagates non-404 storage or JSON errors fail-closed so a transient outage never silently
    discards prior shard hashes and forces unnecessary churn or stale-key orphans.
    """
    from botocore.exceptions import ClientError

    prefix = remote_prefix.strip("/")
    key = f"{prefix}/manifest.json" if prefix else "manifest.json"
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = str((exc.response.get("Error") or {}).get("Code") or "")
        if code in {"NoSuchKey", "404", "NotFound"}:
            return None
        raise
    body = response["Body"].read()
    payload = json.loads(body.decode("utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("agencies", {}), dict):
        raise ValueError(f"Invalid prior shard manifest JSON at r2://{bucket}/{key}")
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.name}.tmp")
    tmp_path.write_bytes(body)
    tmp_path.replace(dest_path)
    return dest_path


def build_comments_search(
    source_path: Path,
    output_dir: Path,
    *,
    prior_manifest_path: Path | None = None,
    r2_bucket: str = DEFAULT_R2_BUCKET,
    remote_prefix: str = DEFAULT_REMOTE_PREFIX,
    dataset_input_uri: str | None = None,
    release_id: str | None = None,
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    row_group_size: int = COMMENTS_SEARCH_ROW_GROUP_SIZE,
    max_row_group_bytes: int = COMMENTS_SEARCH_MAX_ROW_GROUP_BYTES,
) -> CommentsSearchBuildResult:
    """Stream federal comments into lean immutable per-agency ``comments_search`` Parquet shards."""
    validate_text_storage(text_storage)
    prefix = remote_prefix.strip("/")
    resolved_uri = (
        dataset_input_uri
        or (f"r2://{r2_bucket}/{prefix}/agency_code=*/part-*.parquet" if prefix else f"r2://{r2_bucket}/agency_code=*/part-*.parquet")
    )
    dataset_manifest = build_comments_search_manifest(
        resolved_uri,
        release_id=release_id,
        text_storage=text_storage,
    )
    source_path = Path(source_path)
    if not source_path.exists():
        raise FileNotFoundError(f"Comments source path does not exist: {source_path}")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    resolved_prior_path = prior_manifest_path if prior_manifest_path is not None else (output_dir / "manifest.json")
    prior_agencies = load_prior_shard_manifest(resolved_prior_path)

    staged_shards: dict[str, tuple[Path, int, str | None]] = {}
    with TemporaryDirectory(prefix=".comments-search-work-", dir=output_dir) as work_str:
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
                projection = _projected_select_sql(available, agency_literal=agency)
                paths_sql = ", ".join(_sql_path(p) for p in parquet_files)
                tmp_shard = shard_tmp_dir / f"{agency}.parquet"
                with duckdb.connect() as con:
                    con.execute("SET threads = 1")
                    register_html_text(con)
                    relation_sql = f"SELECT {projection} FROM read_parquet([{paths_sql}], hive_partitioning=false)"
                    row_count, max_mod = _write_agency_shard(
                        con,
                        relation_sql,
                        agency,
                        tmp_shard,
                        row_group_size=row_group_size,
                        max_bytes=max_row_group_bytes,
                    )
                if row_count > 0:
                    staged_shards[agency] = (tmp_shard, row_count, max_mod)
                else:
                    tmp_shard.unlink(missing_ok=True)
        else:
            if source_path.is_file():
                input_files = [source_path]
            else:
                input_files = sorted(
                    p for p in source_path.rglob("*.parquet") if p.is_file() and not p.name.startswith(".")
                )
            if not input_files:
                raise ValueError(f"No Parquet files found under comments source: {source_path}")
            available = set(pq.read_schema(input_files[0]).names)
            if "agency_code" not in available:
                raise ValueError(f"Comments source lacks required agency_code column: {source_path}")
            if "comment_id" not in available:
                raise ValueError(f"Comments source lacks required comment_id column: {source_path}")

            staging_dir = work_dir / "staged"
            staging_dir.mkdir()
            paths_sql = ", ".join(_sql_path(p) for p in input_files)
            projection = _projected_select_sql(available)

            with duckdb.connect() as con:
                con.execute("SET threads = 1")
                register_html_text(con)
                # Validate coordinates fail-closed before staging per-agency files.
                bad = con.execute(
                    f"""
                    SELECT count(*) FROM read_parquet([{paths_sql}])
                    WHERE agency_code IS NULL
                       OR trim(agency_code) = ''
                       OR agency_code = '{HIVE_NULL}'
                       OR NOT regexp_full_match(agency_code, '[A-Za-z0-9_-]+')
                       OR comment_id IS NULL
                       OR trim(comment_id) = ''
                    """
                ).fetchone()
                if bad and bad[0]:
                    raise ValueError(
                        f"Refusing comments_search build: {bad[0]:,} rows have missing or unsafe agency_code/comment_id"
                    )
                total_input_row = con.execute(f"SELECT count(*) FROM read_parquet([{paths_sql}])").fetchone()
                total_input = int(total_input_row[0]) if total_input_row else 0
                if total_input > 0:
                    stage_sql = f"SELECT {projection} FROM read_parquet([{paths_sql}])"
                    con.sql(stage_sql).to_parquet(
                        str(staging_dir),
                        partition_by=["agency_code"],
                        compression="zstd",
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
                with duckdb.connect() as con:
                    con.execute("SET threads = 1")
                    relation_sql = f"SELECT * FROM read_parquet([{staged_paths_sql}], hive_partitioning=false)"
                    row_count, max_mod = _write_agency_shard(
                        con,
                        relation_sql,
                        agency,
                        tmp_shard,
                        row_group_size=row_group_size,
                        max_bytes=max_row_group_bytes,
                    )
                rmtree(agency_dir)
                if row_count > 0:
                    staged_shards[agency] = (tmp_shard, row_count, max_mod)
                else:
                    tmp_shard.unlink(missing_ok=True)

        agencies_manifest, swap_plan, manifest_path, total_rows = plan_and_commit_immutable_shards(
            collection="comments_search",
            output_dir=output_dir,
            remote_prefix=remote_prefix,
            staged_shards=staged_shards,
            prior_agencies=prior_agencies,
            dataset_manifest=dataset_manifest,
        )

    dataset_manifest_path = output_dir / "dataset.json"

    return CommentsSearchBuildResult(
        output_dir=output_dir,
        manifest_path=manifest_path,
        dataset_manifest_path=dataset_manifest_path,
        total_rows=total_rows,
        agency_count=len(agencies_manifest),
        agencies=agencies_manifest,
        swap_plan=swap_plan,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="build-comments-search",
        description="Build immutable per-agency comments_search Parquet shards for SereneDB delta REINDEX.",
    )
    parser.add_argument("--source", type=Path, required=True, help="Path to comments.parquet or comments/agency dir")
    parser.add_argument("--output-dir", type=Path, required=True, help="Local output directory for immutable shards")
    parser.add_argument(
        "--prior-manifest",
        type=Path,
        default=None,
        help="Optional prior manifest.json for unchanged-agency SHA-256 skip (defaults to <output-dir>/manifest.json)",
    )
    parser.add_argument("--r2-bucket", type=str, default=DEFAULT_R2_BUCKET, help="Target R2 bucket name")
    parser.add_argument("--remote-prefix", type=str, default=DEFAULT_REMOTE_PREFIX, help="Target R2 prefix")
    parser.add_argument("--dataset-input-uri", type=str, default=None, help="Explicit dataset.json parquet glob URI")
    parser.add_argument("--release-id", type=str, default=None, help="Optional release_id for dataset.json")
    parser.add_argument(
        "--text-storage",
        choices=VALID_TEXT_STORAGES,
        default=DEFAULT_LONG_BODY_TEXT_STORAGE,
        help=f"SpicyEngine dataset.json text_storage setting (default: {DEFAULT_LONG_BODY_TEXT_STORAGE})",
    )
    parser.add_argument(
        "--row-group-size",
        type=int,
        default=COMMENTS_SEARCH_ROW_GROUP_SIZE,
        help=f"Target rows per row group (default: {COMMENTS_SEARCH_ROW_GROUP_SIZE})",
    )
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

        r2.require_credentials("Immutable comments_search shard sync")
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
        result = build_comments_search(
            args.source,
            args.output_dir,
            prior_manifest_path=prior_manifest_path,
            r2_bucket=args.r2_bucket,
            remote_prefix=args.remote_prefix,
            dataset_input_uri=args.dataset_input_uri,
            release_id=args.release_id,
            text_storage=args.text_storage,
            row_group_size=args.row_group_size,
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
        "total_rows": result.total_rows,
        "agency_count": result.agency_count,
        "uploads": len(result.swap_plan.uploads),
        "deletes": len(result.swap_plan.deletes),
        "unchanged_agencies": len(result.swap_plan.unchanged_agencies),
    }
    if r2_swap is not None:
        summary["r2_swap"] = r2_swap
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
