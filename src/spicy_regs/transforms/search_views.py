"""Canonical SpicyEngine dataset manifest registry and declarative Lane A view filters.

Produces validated ``dataset.json`` manifests compatible with Spec 2A's
``spicyengine.indexing.dataset.manifest()`` schema (``r2://`` / ``https://`` / ``s3://``
/ local Parquet inputs, payload-tiered ``text_storage``, optional ``excerpt_key``,
declarative SQL-safe ``view_filters``, ``input_options``, ``tablespace``, and
``row_group_size``).

Reuses native date and locator declarations from
:mod:`spicy_regs.transforms.native_publication_fields` and 4-tier citation role
constants from :mod:`spicy_regs.transforms.search_hygiene`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import json
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlsplit

from spicy_docs_citations import BULK_CITATION_KINDS

from spicy_regs.transforms.native_publication_fields import (
    SOURCE_DATES,
    SOURCE_LOCATOR_COLUMNS,
)
from spicy_regs.transforms.search_hygiene import CITATION_ROLE_COLUMNS

#: Valid ``text_storage`` values accepted by SpicyEngine dataset manifests.
VALID_TEXT_STORAGES: tuple[str, ...] = ("source", "auto", "uncompressed")
#: Default ``text_storage`` for long-body / multi-GiB remote Parquet collections (locked from Probe A).
DEFAULT_LONG_BODY_TEXT_STORAGE = "source"
#: Default ``text_storage`` for short-text entity/directory tables (locked from Probe A).
DEFAULT_SHORT_ENTITY_TEXT_STORAGE = "auto"

#: Default R2 / HTTPS locations for Wave 2D / Wave 3 collections.
DEFAULT_R2_BUCKET = "spicy-regs"
DEFAULT_COMMENTS_SEARCH_GLOB = f"r2://{DEFAULT_R2_BUCKET}/search-shards/comments_search/agency_code=*/part-*.parquet"
DEFAULT_COMMENT_ATTACHMENTS_GLOB = (
    f"r2://{DEFAULT_R2_BUCKET}/search-shards/comment_attachment_passages/agency_code=*/part-*.parquet"
)
DEFAULT_FEDERAL_REGISTER_BODIES_URI = (
    f"r2://{DEFAULT_R2_BUCKET}/generations/federal-register-bodies/current/federal_register_document_bodies.parquet"
)
DEFAULT_SPICY_ENTITIES_PREFIX = f"r2://{DEFAULT_R2_BUCKET}/spicyentities/releases/current"
DEFAULT_FEC_RECEIPTS_URI = f"r2://{DEFAULT_R2_BUCKET}/generations/fec-receipts/current/fec_receipts.parquet"
DEFAULT_HOUSE_DISBURSEMENTS_URI = (
    f"r2://{DEFAULT_R2_BUCKET}/generations/house-disbursements/current/house_disbursements.parquet"
)
DEFAULT_STATE_COMMENTS_URL = "https://data.spicy-regs.dev/state_comments.parquet"
DEFAULT_FCC_FILINGS_URL = "https://data.spicy-regs.dev/fcc_filings.parquet"

#: Mandatory SQL-3VL-safe view filter for ``fec_receipts`` (retains NULL, excludes 'deletion').
FEC_RECEIPTS_VIEW_FILTERS: tuple[dict[str, Any], ...] = (
    {"column": "correction_operation", "op": "is_distinct_from", "value": "deletion"},
)
#: Mandatory subtotal exclusion filter for ``house_disbursements``.
HOUSE_DISBURSEMENTS_VIEW_FILTERS: tuple[dict[str, Any], ...] = (
    {"column": "row_kind", "op": "=", "value": "transaction"},
)

_ALLOWED_MANIFEST_KEYS: frozenset[str] = frozenset({
    "input",
    "input_options",
    "fields",
    "label",
    "release_id",
    "facet_labels",
    "facet_aliases",
    "facet_help",
    "cited_reference_coverage",
    "text_storage",
    "text_compression",
    "source_links",
    "excerpt_key",
    "view_filters",
    "tablespace",
    "row_group_size",
})
_ALLOWED_VIEW_FILTER_OPS: frozenset[str] = frozenset({"=", "!=", "is_distinct_from", "is_not_null"})
_ALLOWED_HIVE_TYPES: frozenset[str] = frozenset({"VARCHAR", "INTEGER", "BIGINT", "DATE"})
_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_TABLESPACE_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_CITED_KIND_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_MAX_VIEW_FILTERS = 8
_MAX_HIVE_TYPES = 16
_MAX_FILTER_VALUE_CHARS = 1_000
_MIN_ROW_GROUP_SIZE = 128
_MAX_ROW_GROUP_SIZE = 1_048_576
_MAX_CONFIG_BYTES = 4 * 1024 * 1024
_SPICY_ENTITY_TABLES: dict[str, dict[str, Any]] = {
    "organizations": {
        "label": "SpicyEntities Organizations",
        "title": "canonical_name",
        "identifiers": "org_id",
        "labels": {"audience": "Audience", "org_kind": "Organization kind"},
    },
    "entity_labels": {
        "label": "SpicyEntities Labels & Aliases",
        "title": "label",
        "identifiers": "entity_id",
        "labels": {"label_kind": "Label kind", "entity_kind": "Entity kind"},
    },
    "people": {
        "label": "SpicyEntities People",
        "title": "canonical_name",
        "identifiers": "person_id",
        "labels": {"audience": "Audience"},
    },
}


def _quoted_ident(name: str) -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid SQL column identifier: {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _sql_literal(value: Any) -> str:
    if type(value) is bool:
        return "TRUE" if value else "FALSE"
    if type(value) is int:
        return str(value)
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("View filter literal cannot contain NUL bytes")
        return "'" + value.replace("'", "''") + "'"
    raise ValueError(f"Unsupported view_filters scalar value type: {type(value).__name__}")


def validate_text_storage(text_storage: str) -> str:
    """Validate ``text_storage`` against SpicyEngine's allowed storage modes."""
    if not isinstance(text_storage, str) or text_storage not in VALID_TEXT_STORAGES:
        raise ValueError(f"text_storage must be one of {VALID_TEXT_STORAGES}, got {text_storage!r}")
    return text_storage


def validate_view_filters(view_filters: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Validate declarative Spec 2A ``view_filters`` entries fail-closed."""
    if not isinstance(view_filters, Sequence) or isinstance(view_filters, (str, bytes)):
        raise ValueError("view_filters must be a sequence of filter objects")
    if not 1 <= len(view_filters) <= _MAX_VIEW_FILTERS:
        raise ValueError(f"view_filters must contain 1 to {_MAX_VIEW_FILTERS} predicates")
    normalized: list[dict[str, Any]] = []
    for entry in view_filters:
        if not isinstance(entry, Mapping):
            raise ValueError("Each view_filters entry must be a mapping")
        op = entry.get("op")
        if not isinstance(op, str) or op not in _ALLOWED_VIEW_FILTER_OPS:
            raise ValueError(f"Invalid view_filters op: {op!r}; expected one of {sorted(_ALLOWED_VIEW_FILTER_OPS)}")
        expected_keys = {"column", "op"} if op == "is_not_null" else {"column", "op", "value"}
        if set(entry) != expected_keys:
            raise ValueError(
                f"view_filters entry for op {op!r} requires exact keys {sorted(expected_keys)}, got {sorted(entry)}"
            )
        column = entry["column"]
        if not isinstance(column, str) or not _SQL_IDENT_RE.fullmatch(column):
            raise ValueError(f"Invalid view_filters column: {column!r}")
        if op == "is_not_null":
            normalized.append({"column": column, "op": op})
        else:
            val = entry["value"]
            if isinstance(val, str):
                if len(val) > _MAX_FILTER_VALUE_CHARS or "\x00" in val:
                    raise ValueError(
                        f"view_filters string value must be NUL-free and at most {_MAX_FILTER_VALUE_CHARS} characters"
                    )
            elif type(val) not in (int, bool):
                raise ValueError(f"view_filters value must be str, int, or bool; got {type(val).__name__}")
            normalized.append({"column": column, "op": op, "value": val})
    return normalized


def compile_view_filters_sql(view_filters: Sequence[Mapping[str, Any]]) -> str:
    """Compile validated ``view_filters`` into a SereneDB / DuckDB SQL ``WHERE`` predicate expression."""
    checked = validate_view_filters(view_filters)
    clauses: list[str] = []
    for item in checked:
        col = _quoted_ident(item["column"])
        op = item["op"]
        if op == "is_not_null":
            clauses.append(f"{col} IS NOT NULL")
        elif op == "is_distinct_from":
            clauses.append(f"{col} IS DISTINCT FROM {_sql_literal(item['value'])}")
        elif op == "!=":
            clauses.append(f"{col} <> {_sql_literal(item['value'])}")
        else:
            clauses.append(f"{col} {op} {_sql_literal(item['value'])}")
    return " AND ".join(clauses)


def validate_input_options(options: Mapping[str, Any], *, kind: str = "parquet") -> dict[str, Any]:
    """Validate optional ``input_options`` (forbidding ``union_by_name`` to preserve delta REINDEX)."""
    if kind != "parquet":
        raise ValueError("input_options is supported only for parquet inputs")
    if not isinstance(options, Mapping) or not options:
        raise ValueError("input_options must be a non-empty mapping")
    if "union_by_name" in options:
        raise ValueError("input_options must never set union_by_name (breaks SereneDB delta REINDEX)")
    extra = set(options) - {"hive_partitioning", "hive_types"}
    if extra:
        raise ValueError(f"Unsupported input_options keys: {sorted(extra)}")
    out: dict[str, Any] = {}
    if "hive_partitioning" in options:
        if type(options["hive_partitioning"]) is not bool:
            raise ValueError("input_options.hive_partitioning must be a boolean")
        out["hive_partitioning"] = options["hive_partitioning"]
    if "hive_types" in options:
        hive_types = options["hive_types"]
        if not isinstance(hive_types, Mapping) or not 1 <= len(hive_types) <= _MAX_HIVE_TYPES:
            raise ValueError(f"input_options.hive_types must map 1 to {_MAX_HIVE_TYPES} column names to allowed SQL types")
        cleaned_types: dict[str, str] = {}
        for col, sql_type in hive_types.items():
            if not isinstance(col, str) or not _SQL_IDENT_RE.fullmatch(col):
                raise ValueError(f"Invalid input_options.hive_types column: {col!r}")
            if not isinstance(sql_type, str) or sql_type not in _ALLOWED_HIVE_TYPES:
                raise ValueError(
                    f"Invalid input_options.hive_types type {sql_type!r}; expected one of {sorted(_ALLOWED_HIVE_TYPES)}"
                )
            cleaned_types[col] = sql_type
        out["hive_types"] = cleaned_types
    return out


def _validate_cited_reference_coverage(targets: Any) -> list[str]:
    if not isinstance(targets, list) or len(set(targets)) != len(targets):
        raise ValueError("Declare unique cited_reference_coverage targets with fields.citation_occurrences")
    validated: list[str] = []
    for target in targets:
        if not isinstance(target, str) or not 0 < len(target) <= _MAX_FILTER_VALUE_CHARS or "\x00" in target:
            raise ValueError("Declare unique cited_reference_coverage targets with fields.citation_occurrences")
        kind, colon, rest = target.partition(":")
        if "*" in target:
            if not colon or rest != "*" or not _CITED_KIND_RE.fullmatch(kind):
                raise ValueError("Malformed cited_reference_coverage wildcard; use '<kind>:*'")
        elif not colon or not _CITED_KIND_RE.fullmatch(kind) or not rest or rest != rest.strip():
            raise ValueError("Malformed cited_reference_coverage target; use '<kind>:<key>' or '<kind>:*'")
        validated.append(target)
    return validated


def validate_dataset_manifest(value: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a SpicyEngine dataset manifest against Spec 2A §4.2 rules."""
    if not isinstance(value, Mapping):
        raise ValueError("Dataset manifest must be a mapping")
    extra = set(value) - _ALLOWED_MANIFEST_KEYS
    if extra:
        raise ValueError(f"Unsupported dataset manifest keys: {sorted(extra)}")
    normalized = dict(value)
    if "text_storage" in normalized and "text_compression" in normalized:
        raise ValueError("Specify only one of text_storage or text_compression")
    if "text_storage" in normalized:
        validate_text_storage(normalized["text_storage"])
    if "text_compression" in normalized and normalized["text_compression"] not in ("auto", "uncompressed"):
        raise ValueError("text_compression must be 'auto' or 'uncompressed'")
    if "excerpt_key" in normalized:
        if (
            normalized.get("text_storage") != "source"
            or not isinstance(normalized["excerpt_key"], str)
            or not normalized["excerpt_key"]
        ):
            raise ValueError("excerpt_key requires text_storage='source' and a non-empty column name")

    source = normalized.get("input")
    if not isinstance(source, Mapping) or len(source) != 1 or not set(source) <= {"parquet", "iceberg", "table"}:
        raise ValueError("input must name one parquet path/glob, iceberg location, or native table")
    kind_raw, location = next(iter(source.items()))
    kind = str(kind_raw)
    if not isinstance(location, str) or not location or len(location) > 4096:
        raise ValueError("input location must be a non-empty string of at most 4096 characters")
    if kind == "table":
        parts = location.split(".")
        if len(parts) != 3 or any(not _SQL_IDENT_RE.fullmatch(part) for part in parts):
            raise ValueError("table input must use catalog.schema.table SQL identifiers")
    else:
        url = urlsplit(location)
        if not (Path(location).is_absolute() or url.scheme in {"https", "s3", "r2"}):
            raise ValueError("input must use an absolute path or an https/s3/r2 URL")
        if url.scheme:
            if url.username is not None or url.password is not None or url.query or url.fragment:
                raise ValueError("Keep credentials, query parameters, and fragments out of input URLs")
            if not url.hostname:
                raise ValueError("Remote input URL requires a host or bucket name")

    fields = normalized.get("fields", {})
    if not isinstance(fields, Mapping):
        raise ValueError("fields must be a mapping")
    if "cited_reference_coverage" in normalized:
        if not fields.get("citation_occurrences"):
            raise ValueError("Declare unique cited_reference_coverage targets with fields.citation_occurrences")
        normalized["cited_reference_coverage"] = _validate_cited_reference_coverage(
            normalized["cited_reference_coverage"]
        )
    if "source_links" in normalized:
        if {"listed_on", "pdf_url"} & set(fields.keys()):
            raise ValueError("Choose citation columns or a separate source_links file")
        src_links = normalized["source_links"]
        if not isinstance(src_links, str) or not 0 < len(src_links) <= 4096 or not Path(src_links).is_absolute():
            raise ValueError("source_links requires an absolute path of at most 4096 characters")
    if normalized.get("text_storage") == "source" and (kind not in {"parquet", "table"} or fields.get("embedding")):
        raise ValueError("text_storage='source' requires a plain parquet or table view without an embedding cast")

    # Enforce disjoint column roles (matching spicyengine.prepared_fields.from_schema).
    role_cols: list[str] = []
    for role_name in ("title", "url", "identifiers"):
        col = fields.get(role_name)
        if isinstance(col, str):
            role_cols.append(col)
    text_cols = fields.get("text", [])
    if isinstance(text_cols, list):
        role_cols.extend(col for col in text_cols if isinstance(col, str))
    if len(set(role_cols)) != len(role_cols):
        raise ValueError("fields names one column in two roles")

    if "view_filters" in normalized:
        normalized["view_filters"] = validate_view_filters(normalized["view_filters"])
    if "input_options" in normalized:
        normalized["input_options"] = validate_input_options(normalized["input_options"], kind=kind)
    if "tablespace" in normalized:
        ts = normalized["tablespace"]
        if not isinstance(ts, str) or not _TABLESPACE_RE.fullmatch(ts):
            raise ValueError(f"Invalid tablespace identifier: {ts!r}")
    if "row_group_size" in normalized:
        rgs = normalized["row_group_size"]
        if type(rgs) is not int or not _MIN_ROW_GROUP_SIZE <= rgs <= _MAX_ROW_GROUP_SIZE:
            raise ValueError(
                f"row_group_size must be an integer from {_MIN_ROW_GROUP_SIZE} to {_MAX_ROW_GROUP_SIZE}, got {rgs!r}"
            )
    label = normalized.get("label", "Search dataset")
    if not isinstance(label, str) or not 0 < len(label) <= 200:
        raise ValueError("label must be 1..200 characters")
    if "release_id" in normalized:
        rid = normalized["release_id"]
        if not isinstance(rid, str) or not 0 < len(rid) <= 200 or not rid.strip() or not rid.isprintable():
            raise ValueError("release_id must be a printable string of 1..200 characters")
    if len(json.dumps(normalized, ensure_ascii=False, allow_nan=False).encode("utf-8")) > _MAX_CONFIG_BYTES:
        raise ValueError("Dataset configuration exceeds 4 MiB")
    return normalized


def source_date_column(table: str, fallback: str | None = None) -> str | None:
    """Resolve the canonical primary publisher date column via ``native_publication_fields.SOURCE_DATES``."""
    dates = SOURCE_DATES.get(table, ())
    if dates:
        return dates[0]
    return fallback


def source_locator_columns(table: str) -> tuple[str, ...]:
    """Resolve native locator columns via ``native_publication_fields.SOURCE_LOCATOR_COLUMNS``."""
    raw = SOURCE_LOCATOR_COLUMNS.get(table, "")
    return tuple(raw.split()) if raw else ()


def _with_optional_manifest_knobs(
    manifest: dict[str, Any],
    *,
    release_id: str | None = None,
    excerpt_key: str | None = None,
    tablespace: str | None = None,
    row_group_size: int | None = None,
    input_options: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if release_id is not None:
        manifest["release_id"] = release_id
    if excerpt_key is not None and manifest.get("text_storage") == "source":
        manifest["excerpt_key"] = excerpt_key
    if tablespace is not None:
        manifest["tablespace"] = tablespace
    if row_group_size is not None:
        manifest["row_group_size"] = row_group_size
    if input_options is not None:
        manifest["input_options"] = validate_input_options(input_options)
    return validate_dataset_manifest(manifest)


def build_comments_search_manifest(
    location: str | Path = DEFAULT_COMMENTS_SEARCH_GLOB,
    *,
    release_id: str | None = None,
    label: str = "Federal Public Comments",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the immutable per-agency glob manifest for ``comments_search``."""
    storage = validate_text_storage(text_storage)
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "fields": {
            "title": "title",
            "url": "source_url",
            "identifiers": "identifiers",
            "text": ["comment_text", "organization"],
            "date_default": "posted_date",
            "labels": {
                "agency_code": "Agency",
                "docket_id": "Docket",
                "document_type": "Document type",
                "has_attachments": "Has attachments",
                "posted_date": "Posted date",
            },
        },
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        tablespace=tablespace,
        row_group_size=row_group_size,
        input_options={"hive_partitioning": False},
    )


def build_comment_attachment_passages_manifest(
    location: str | Path = DEFAULT_COMMENT_ATTACHMENTS_GLOB,
    *,
    release_id: str | None = None,
    kinds: Sequence[str] = BULK_CITATION_KINDS,
    label: str = "Federal Comment Attachment Passages",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the immutable per-agency glob manifest for chunked ``comment_attachment_passages``."""
    storage = validate_text_storage(text_storage)
    coverage = [f"{kind}:*" for kind in dict.fromkeys(kinds)]
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "fields": {
            "title": "title",
            "url": "source_url",
            "identifiers": "identifiers",
            "text": ["text"],
            "date_default": "document_date",
            "citation_occurrences": "citation_occurrences",
            "citation_versions": "citation_versions",
            "citation_roles": dict(CITATION_ROLE_COLUMNS),
            "source_digests": {"text": "source_text_sha256"},
            "labels": {
                "cited_reference": "Cited references",
                "agency_code": "Agency",
                "docket_id": "Docket",
                "attachment_formats": "Attachment format",
                "extraction_status": "Extraction status",
                "document_date": "Comment date",
            },
        },
        "cited_reference_coverage": coverage,
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        excerpt_key="source_text_sha256",
        tablespace=tablespace,
        row_group_size=row_group_size,
        input_options={"hive_partitioning": False},
    )


def build_fec_receipts_manifest(
    location: str | Path = DEFAULT_FEC_RECEIPTS_URI,
    *,
    release_id: str | None = None,
    label: str = "FEC Individual Receipts",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the Lane A direct-R2 manifest for ``fec_receipts`` with SQL-3VL-safe deletion guard."""
    storage = validate_text_storage(text_storage)
    date_col = source_date_column("fec_receipts", "transaction_date")
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "view_filters": [dict(item) for item in FEC_RECEIPTS_VIEW_FILTERS],
        "fields": {
            "title": "contributor_name",
            "identifiers": "record_id",
            "text": ["memo_text", "purpose", "receipt_description", "employer", "occupation"],
            **({"date_default": date_col} if date_col else {}),
            "labels": {
                "transaction_date": "Transaction date",
            },
        },
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        tablespace=tablespace,
        row_group_size=row_group_size,
    )


def build_house_disbursements_manifest(
    location: str | Path = DEFAULT_HOUSE_DISBURSEMENTS_URI,
    *,
    release_id: str | None = None,
    label: str = "House Disbursements",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the Lane A direct-R2 manifest for ``house_disbursements`` filtering to transaction rows only."""
    storage = validate_text_storage(text_storage)
    date_col = source_date_column("house_disbursements", "transaction_date")
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "view_filters": [dict(item) for item in HOUSE_DISBURSEMENTS_VIEW_FILTERS],
        "fields": {
            "title": "vendor_name",
            "url": "source_url",
            "identifiers": "document",
            "text": ["description", "organization", "program"],
            **({"date_default": date_col} if date_col else {}),
            "labels": {
                "transaction_date": "Transaction date",
            },
        },
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        tablespace=tablespace,
        row_group_size=row_group_size,
    )


def build_federal_register_bodies_manifest(
    location: str | Path = DEFAULT_FEDERAL_REGISTER_BODIES_URI,
    *,
    release_id: str | None = None,
    label: str = "Federal Register Full Text",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    excerpt_key: str | None = "text_sha256",
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the Wave 3 Lane A direct-R2 canary manifest for ``federal_register_document_bodies``."""
    storage = validate_text_storage(text_storage)
    date_col = source_date_column("federal_register_document_bodies", "publication_date")
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "fields": {
            "title": "title",
            "url": "body_url",
            "identifiers": "document_number",
            "text": ["body_text"],
            **({"date_default": date_col} if date_col else {}),
            "labels": {
                "publication_date": "Publication date",
            },
        },
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        excerpt_key=excerpt_key,
        tablespace=tablespace,
        row_group_size=row_group_size,
    )


def build_spicy_entities_manifest(
    table: str = "organizations",
    location: str | Path | None = None,
    *,
    release_id: str | None = None,
    label: str | None = None,
    text_storage: str = DEFAULT_SHORT_ENTITY_TEXT_STORAGE,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the Wave 3 Lane A direct-R2 manifest for short-text ``spicy_entities`` tables.

    Defaults to ``text_storage="auto"`` (compressed ``INCLUDE``) per Stream 1D Probe A
    (16.1 ms warm / 41.5 ms cold for +13.7 MiB on 910k organizations).
    """
    if table not in _SPICY_ENTITY_TABLES:
        raise ValueError(f"Unsupported spicy_entities table {table!r}; expected one of {sorted(_SPICY_ENTITY_TABLES)}")
    spec = _SPICY_ENTITY_TABLES[table]
    storage = validate_text_storage(text_storage)
    resolved_location = str(location) if location is not None else f"{DEFAULT_SPICY_ENTITIES_PREFIX}/{table}.parquet"
    manifest: dict[str, Any] = {
        "input": {"parquet": resolved_location},
        "label": label or spec["label"],
        "text_storage": storage,
        "fields": {
            "title": spec["title"],
            "identifiers": spec["identifiers"],
            "labels": dict(spec["labels"]),
        },
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        tablespace=tablespace,
        row_group_size=row_group_size,
    )


def build_state_comments_manifest(
    location: str | Path = DEFAULT_STATE_COMMENTS_URL,
    *,
    release_id: str | None = None,
    label: str = "State Regulatory Public Comments",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the Wave 3 Lane A manifest for Civic Tech DC ``state_comments``."""
    storage = validate_text_storage(text_storage)
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "fields": {
            "title": "title",
            "url": "url",
            "identifiers": "comment_id",
            "text": ["comment"],
        },
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        tablespace=tablespace,
        row_group_size=row_group_size,
    )


def build_fcc_filings_manifest(
    location: str | Path = DEFAULT_FCC_FILINGS_URL,
    *,
    release_id: str | None = None,
    label: str = "FCC ECFS Filings",
    text_storage: str = DEFAULT_LONG_BODY_TEXT_STORAGE,
    date_default: str | None = None,
    tablespace: str | None = None,
    row_group_size: int | None = None,
) -> dict[str, Any]:
    """Build the Wave 3 Lane A manifest for Civic Tech DC ``fcc_filings``.

    Omits ``date_default`` by default because raw ``fcc_filings.date_submission`` is
    stored as ``VARCHAR``; pass ``date_default="date_submission"`` only when targeting
    a projected shard with a typed ``DATE``/``TIMESTAMPTZ`` column.
    """
    storage = validate_text_storage(text_storage)
    fields: dict[str, Any] = {
        "identifiers": "id_submission",
        "text": ["text_data"],
    }
    if date_default:
        fields["date_default"] = date_default
        fields["labels"] = {date_default: "Submission date"}
    manifest: dict[str, Any] = {
        "input": {"parquet": str(location)},
        "label": label,
        "text_storage": storage,
        "fields": fields,
    }
    return _with_optional_manifest_knobs(
        manifest,
        release_id=release_id,
        tablespace=tablespace,
        row_group_size=row_group_size,
    )


#: Canonical registry of collection manifest builders.
COLLECTION_MANIFEST_BUILDERS: dict[str, Callable[..., dict[str, Any]]] = {
    "comments_search": build_comments_search_manifest,
    "comment_attachment_passages": build_comment_attachment_passages_manifest,
    "fec_receipts": build_fec_receipts_manifest,
    "house_disbursements": build_house_disbursements_manifest,
    "federal_register_bodies": build_federal_register_bodies_manifest,
    "federal_register_document_bodies": build_federal_register_bodies_manifest,
    "spicy_entities": build_spicy_entities_manifest,
    "spicy_entities_organizations": lambda **kw: build_spicy_entities_manifest("organizations", **kw),
    "spicy_entities_entity_labels": lambda **kw: build_spicy_entities_manifest("entity_labels", **kw),
    "spicy_entities_people": lambda **kw: build_spicy_entities_manifest("people", **kw),
    "state_comments": build_state_comments_manifest,
    "fcc_filings": build_fcc_filings_manifest,
}


def list_registered_views() -> tuple[str, ...]:
    """Return sorted registered collection manifest names."""
    return tuple(sorted(COLLECTION_MANIFEST_BUILDERS))


def build_collection_manifest(name: str, **kwargs: Any) -> dict[str, Any]:
    """Build and validate a SpicyEngine dataset manifest by registered collection name."""
    builder = COLLECTION_MANIFEST_BUILDERS.get(name)
    if builder is None:
        raise ValueError(f"Unknown search view collection {name!r}; expected one of {list_registered_views()}")
    return builder(**kwargs)
