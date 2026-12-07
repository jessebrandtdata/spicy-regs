"""Immutable table generations and a single conditional publication pointer.

Writers verify all remote bytes before changing the pointer. Readers resolve
the pointer once per operation and use immutable table URLs. The materialized
rulemaking dataset publishes under its own pointer (``SNAPSHOT_POINTER``),
which readers resolve the same way. Legacy bare URLs remain readable only for
tables neither pointer names.

The pointer is ``INDEX_V2_KEY`` alone; it lists split tables (a table stored as
several files) via compact O(1) ``memberManifest`` + ``memberCount`` references
pointing to the generation's pinned ``members.json`` manifest (while remaining
backward-compatible with legacy inline ``members`` arrays). Readers resolve any
table's files through :func:`table_members`. Newly published or partitioned
tables enforce a coarse partition budget (``<= MAX_TABLE_MEMBERS`` members/table,
targeting ~250-500 MiB shards). The older ``publication.json`` is neither written
nor read: one left in a bucket is a stale copy that names whatever generations it
last did.
Source-evidence blobs are content-addressed and stored once for all artifacts.

A version-2 family entry may also state ``publishedAt``: the UTC instant its
publisher moved the pointer to that generation, never when the data was read.
:func:`publish_generation` stamps it at the pointer write. Entries written
before that were stamped once by a backfill on 2026-10-03
(:data:`PUBLISHED_AT_BACKFILLED_THROUGH`), so every entry carries it. A new
optional key may not reach a live bucket until every reader admits it: a
``parse_index`` that predates it requires the exact family key set and refuses
the whole index. The server image that admits it deploys first.
"""

from __future__ import annotations

import base64
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait as wait_futures
import hashlib
import json
import os
import re
import threading
import time
from collections.abc import Generator, Iterable, Iterator, Mapping, MutableMapping, Sequence
from contextlib import closing, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime
from dataclasses import dataclass
from pathlib import Path
from tempfile import mkstemp
from typing import TYPE_CHECKING, Any, BinaryIO, Callable, ContextManager, NamedTuple
from urllib.parse import urlsplit

from spicy_regs.identity_review import PERSON_LOGBOOK_FROZEN_MESSAGE
from spicy_regs.runtime_bounds import checkpoint, remaining_timeout

import httpx
from loguru import logger

if TYPE_CHECKING:
    from botocore.exceptions import ClientError

#: Families permanently frozen at a live generation; staging or publishing a new generation is refused.
FROZEN_FAMILIES: Mapping[str, str] = {
    "person-identity-decisions": PERSON_LOGBOOK_FROZEN_MESSAGE,
}
#: The publication pointer: every family's current generation, split tables included.
INDEX_V2_KEY = "publication.v2.json"
#: The materialized rulemaking dataset's pointer to its current snapshot manifest.
SNAPSHOT_POINTER = "materialized/rulemaking/latest.json"
#: A materialized snapshot id: safe in an object key and inlined SQL. ``pipelines.materialized`` writes and reads by it.
SNAPSHOT_ID = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
#: Snapshot format versions a reader accepts. A published snapshot outlives the
#: code that wrote it, and the prior generation a run restores from was written
#: before version 2 made ``visibility`` required, so refusing version 1 outright
#: would strand every existing dataset's state at its next build.
SNAPSHOT_FORMAT_VERSIONS = (1, 2)
INDEX_LIMIT = 1024 * 1024
#: Non-blocking warning threshold (80% of ``INDEX_LIMIT``, rounded up: 838,861 B).
INDEX_WARNING_BYTES = (INDEX_LIMIT * 4 + 4) // 5
#: Hard coarse partition budget per partitioned table for newly published/partitioned tables.
#: Target coarse shards of ~250-500 MiB (``TARGET_PARTITION_SHARD_MIN_BYTES``..``TARGET_PARTITION_SHARD_MAX_BYTES``)
#: so DuckDB/Hyparquet metadata reads stay bounded and per-family member manifests stay compact.
MAX_TABLE_MEMBERS = 50
#: Recommended lower shard size target (~250 MiB) when selecting partition granularity for new split tables.
TARGET_PARTITION_SHARD_MIN_BYTES = 250 * 1024 * 1024
#: Recommended upper shard size target (~500 MiB) when selecting partition granularity for new split tables.
TARGET_PARTITION_SHARD_MAX_BYTES = 500 * 1024 * 1024
READ_SNAPSHOT_SCOPE = "referenced-families"
_COMPACT_SNAPSHOT_KEYS = frozenset({"format", "version", "scope", "indexSha256", "indexFamilyCount", "families"})
PART_BYTES = 64 * 1024 * 1024
#: Concurrent multipart UploadPart calls per large object; bounded by _PART_BUFFER_SEMAPHORE.
MULTIPART_WORKERS = 4
#: Concurrent member uploads/verifications across a multi-member generation.
STAGE_UPLOAD_WORKERS = 4
#: Global cap on concurrent in-flight PART_BYTES part buffers (<= 512 MiB peak across nested pools).
_MAX_IN_FLIGHT_PARTS = 8
_PART_BUFFER_SEMAPHORE = threading.BoundedSemaphore(_MAX_IN_FLIGHT_PARTS)
#: Maximum single-request S3/R2 CopyObject source size (5 GiB).
_MAX_SINGLE_COPY_BYTES = 5 * 1024**3
#: Tail byte range read from public Parquet files to verify PAR1 footer trailer without downloading bodies.
PARQUET_FOOTER_TAIL_BYTES = 64 * 1024
EVIDENCE_PREFIX = "source-evidence"
#: Concurrent blob requests while publishing evidence, as r2.py bounds its uploads.
EVIDENCE_WORKERS = 8
#: Bytes per read when a stored evidence blob is read back, so eight concurrent read-backs hold eight chunks.
_READ_BACK_CHUNK = 1024 * 1024
#: Capped retries per ``PART_BYTES`` window during evidence blob read-back on transient S3 stream/transport errors.
_READ_BACK_MAX_RETRIES = 6
#: Capped total transient retries across all windows of one evidence blob read-back.
_READ_BACK_MAX_TOTAL_RETRIES = 64
#: An evidence manifest lists every retained body and its journal every
#: capture, so both grow with a run's reads (house communications' 1,043
#: captures: a 261 KB manifest and a 588 KB journal, 2026-09-26). Rulespec
#: bounds a manifest at the same 64 MiB.
EVIDENCE_CONTROL_LIMIT = 64 * 1024 * 1024
FEC_DESCRIPTOR_LIMIT = 8 * 1024 * 1024
_IMMUTABLE_HEADERS = {"ContentType": "application/octet-stream", "CacheControl": "public, max-age=31536000, immutable"}
_BLOB_KEY = re.compile(r"blobs/sha256/([0-9a-f]{64})\Z")
_POINTER_ATTEMPTS = 8
_NAME = re.compile(r"[a-z][a-z0-9_-]*\Z")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_FAMILY_KEYS = frozenset({"prefix", "logicalId", "artifactDigest", "tables"})
#: ``publishedAt``, the one optional family field: when the publisher moved the family's pointer to this
#: generation, as a UTC instant. It says when the pointer moved, not when the data was read.
_INSTANT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z\Z")
_PARTITION_VALUE = re.compile(r"[A-Za-z0-9_.-]+\Z")
_PART = re.compile(r"part-\d{6}\.parquet\Z")
_MANIFEST_KEY = re.compile(r"[a-z][a-z0-9_.-]*\.json\Z")
_GENERATION_PREFIX = re.compile(r"generations/[a-z][a-z0-9_-]*/[0-9a-f]{64}\Z")
_MEMBER_PATH = re.compile(r"generations/[a-z][a-z0-9_-]*/[0-9a-f]{64}/(.+)\Z")
_snapshot: ContextVar[tuple[str, dict] | None] = ContextVar("publication_snapshot", default=None)


class PublicationIndex(dict):
    """A parsed publication index that retains the base URL it was loaded from (never serialized)."""

    base_url: str | None = None


class PublicationError(RuntimeError):
    """Publication or resolution cannot establish one complete generation."""


class NativeConversionProof(NamedTuple):
    """In-memory result of this invocation's complete processing restoration checks.

    Only native_conversion creates this after checking every captured table's
    schema, metadata, ordered values and repetitions, plus native receipts and
    family membership. A row count cannot supply this proof, nor can a saved
    receipt on its own word: a prepared receipt's restoration stands in only
    under the digest its operator carried from the preparation and under the
    same admission key (native_conversion.publish_prepared).
    """

    logical_id: str
    artifact_digest: str
    prior_entry: bytes
    restored_tables: frozenset[str]


def _conversion_tables(proof: NativeConversionProof | None, artifact, prior: Mapping | None) -> frozenset[str]:
    """Bind the restoration proof to the admitted candidate and the complete live prior."""
    if proof is None:
        return frozenset()
    from rulespec_artifacts import canonical_json_bytes

    if (not isinstance(proof, NativeConversionProof) or prior is None or "etlReceipts" in prior
            or not artifact.root["spec"].get("etlReceipts")
            or proof.logical_id != artifact.pin.logical_id or proof.artifact_digest != artifact.pin.artifact_digest
            or proof.prior_entry != canonical_json_bytes(prior)
            or proof.restored_tables != frozenset(prior["tables"])
            or artifact.root["spec"]["readSnapshot"]["families"].get(artifact.root["spec"]["family"]) != prior):
        raise PublicationError("Native conversion proof differs from the candidate or complete captured family")
    return proof.restored_tables


def empty_index() -> dict:
    return {"format": "spicy-regs-publication", "version": 1, "families": {}}


def _pairs(pairs):
    """JSON object-pairs hook that refuses a repeated key.

    Readers such as the MCP server parse the index without ETL dependencies, so
    this cannot use Rulespec's parser.
    """
    result = {}
    for key, value in pairs:
        if key in result:
            raise PublicationError("Publication index repeats a key")
        result[key] = value
    return result


def _counts(value: Mapping) -> bool:
    return all(type(value[field]) is int and value[field] >= 0 for field in ("byteSize", "rows"))


def is_split_table(table: Mapping) -> bool:
    """Whether a table descriptor represents a partitioned multi-member table (inline or externalized)."""
    return "members" in table or "memberManifest" in table or "partitionColumns" in table


def is_externalized_split_table(table: Mapping) -> bool:
    """Whether a split table externalizes its member list into a pinned per-family manifest."""
    return "memberManifest" in table


def table_member_count(table: Mapping) -> int:
    """Number of Parquet files declared for ``table`` (1 for single-file tables)."""
    if "members" in table:
        return len(table["members"])
    if "memberCount" in table:
        return table["memberCount"]
    return 1


def _validate_partition_columns(table: Mapping) -> list[str]:
    by = table["partitionColumns"]
    if (not isinstance(by, list) or not by or len(set(by)) != len(by)
            or not all(isinstance(column, str) and _NAME.fullmatch(column) for column in by)
            or not set(by) <= {column[0] for column in table["columns"]}):
        raise ValueError("invalid partition columns")
    return by


def _validate_member_manifest_ref(manifest: Any) -> dict[str, Any]:
    if not isinstance(manifest, dict) or set(manifest) != {"key", "sha256", "byteSize"}:
        raise ValueError("invalid memberManifest reference")
    key = manifest["key"]
    if not isinstance(key, str) or ".." in key or not _MANIFEST_KEY.fullmatch(key):
        raise ValueError("invalid memberManifest key")
    if not isinstance(manifest["sha256"], str) or not _DIGEST.fullmatch(manifest["sha256"]):
        raise ValueError("invalid memberManifest digest")
    byte_size = manifest["byteSize"]
    if type(byte_size) is not int or byte_size < 1 or byte_size > EVIDENCE_CONTROL_LIMIT:
        raise ValueError("invalid memberManifest byteSize")
    return manifest


def _split_table(key: str, table: Mapping) -> None:
    """A split table: its members partition it by declared columns, and their counts sum to the table's.

    A partition column is a plain name, since it spells a directory of every member key.
    """
    if set(table) != {"byteSize", "rows", "columns", "partitionColumns", "members"} or not _counts(table):
        raise ValueError("invalid split table descriptor")
    by = _validate_partition_columns(table)
    members, seen = table["members"], set()
    if not isinstance(members, list) or not members:
        raise ValueError("split table has no members")
    for member in members:
        if set(member) != {"key", "sha256", "byteSize", "rows", "partition"} or not _counts(member):
            raise ValueError("invalid member descriptor")
        partition = member["partition"]
        if (not isinstance(partition, dict) or set(partition) != set(by)
                or not all(isinstance(v, str) and v not in (".", "..") and _PARTITION_VALUE.fullmatch(v)
                           for v in partition.values())):
            raise ValueError("invalid member partition")
        # JSON object order is not directory order: canonical serialization sorts
        # keys. The explicit partitionColumns list alone declares their order.
        directory = "/".join([key[:-8], *(f"{column}={partition[column]}" for column in by)])
        name = member["key"].removeprefix(directory + "/")
        if name == member["key"] or not _PART.fullmatch(name) or member["key"] in seen:
            raise ValueError("member key differs from its partition")
        if not _DIGEST.fullmatch(member["sha256"]):
            raise ValueError("invalid member digest")
        seen.add(member["key"])
    if (sum(m["rows"] for m in members) != table["rows"]
            or sum(m["byteSize"] for m in members) != table["byteSize"]):
        raise ValueError("member counts differ from their table's")


def _externalized_split_table(key: str, table: Mapping) -> None:
    """A split table whose per-member array lives in the generation's pinned ``members.json`` manifest."""
    if (set(table) != {"byteSize", "rows", "columns", "partitionColumns", "memberCount", "memberManifest"}
            or not _counts(table)):
        raise ValueError("invalid externalized split table descriptor")
    _validate_partition_columns(table)
    member_count = table["memberCount"]
    if type(member_count) is not int or member_count < 1:
        raise ValueError("invalid memberCount")
    _validate_member_manifest_ref(table["memberManifest"])


def member_table(key: str) -> str:
    """The table a member key belongs to: the key itself for a single file, else ``<first directory>.parquet``."""
    return key if "/" not in key else key.split("/", 1)[0] + ".parquet"


def member_partition(key: str) -> dict[str, str]:
    """A split member's ``col=value`` directories, in order; a malformed one raises ``ValueError``."""
    partition = {}
    for part in key.split("/")[1:-1]:
        column, separator, value = part.partition("=")
        if not separator:
            raise ValueError(f"member directory is not col=value: {part!r}")
        partition[column] = value
    return partition


def table_entries(
    tables: Mapping,
    members,
    *,
    member_manifest: Mapping | None = None,
) -> dict[str, dict]:
    """Index descriptors for a generation's declared ``tables`` from its member descriptors, in the index's shape.

    A table declaring ``partitionColumns`` is split: its members are ``<table>/<col>=<value>/part-NNNNNN.parquet``
    and must add up to it. When ``member_manifest`` is provided (``{"key", "sha256", "byteSize"}``), split tables
    emit the O(1) externalized reference (``memberCount`` + ``memberManifest``) after validating every member;
    otherwise they emit legacy inline ``members``. Any other table is exactly one member at its own key.
    ``ValueError`` names a mismatch.
    """
    grouped: dict[str, list] = {}
    for member in members:
        grouped.setdefault(member_table(member.object_key), []).append(member)
    if not tables or set(grouped) != set(tables):
        raise ValueError("Generation membership differs from its table declarations")
    normalized_manifest = (
        _validate_member_manifest_ref({
            "key": member_manifest["key"],
            "sha256": member_manifest["sha256"],
            "byteSize": member_manifest["byteSize"],
        })
        if member_manifest is not None
        else None
    )
    entries = {}
    for key, declared in tables.items():
        found = sorted(grouped[key], key=lambda member: member.object_key)
        if "partitionColumns" not in declared:
            if [member.object_key for member in found] != [key]:
                raise ValueError("Generation membership differs from its table declarations")
            entries[key] = {"sha256": found[0].sha256, "byteSize": found[0].byte_size, **declared}
            continue
        inline_entry = {**declared, "byteSize": sum(member.byte_size for member in found), "members": [
            {"key": member.object_key, "sha256": member.sha256, "byteSize": member.byte_size,
             "rows": member.record_count, "partition": member_partition(member.object_key)} for member in found]}
        _split_table(key, inline_entry)
        if normalized_manifest is not None:
            external_entry = {
                **declared,
                "byteSize": inline_entry["byteSize"],
                "memberCount": len(found),
                "memberManifest": dict(normalized_manifest),
            }
            _externalized_split_table(key, external_entry)
            entries[key] = external_entry
        else:
            entries[key] = inline_entry
    return entries


def _artifact_member_manifest_ref(artifact) -> dict[str, Any] | None:
    """Extract the single pinned ``memberManifests`` reference from an admitted generation root."""
    refs = artifact.root.get("memberManifests")
    if not isinstance(refs, list) or len(refs) != 1 or not isinstance(refs[0], Mapping):
        return None
    ref = refs[0]
    return {
        "key": ref.get("objectKey"),
        "sha256": ref.get("sha256"),
        "byteSize": ref.get("byteSize"),
    }


def generation_entry(artifact, members, *, inline_members: bool = False) -> dict:
    """Describe a verified generation using its admitted member descriptors.

    Publication and read-only recovery use the same immutable family fields;
    only a successful pointer write adds ``publishedAt``.
    Split tables externalize their per-member Parquet arrays into the generation's
    pinned ``members.json`` manifest (``memberCount`` + ``memberManifest``) by default
    so ``publication.v2.json`` grows O(1) per split table rather than O(N) per member.
    Internal processing checkpoint sidecars (``role == "checkpoint"``) are
    deliberately omitted from ``publication.v2.json`` so public catalogs,
    ODCS/DDK bridges, and MCP serving never expose them.
    """
    from spicy_regs.processing_checkpoints import CHECKPOINT_ROLE
    from spicy_regs.subject_catalog import shared_receipt_logs

    spec = artifact.root["spec"]
    members = list(members)
    has_split = any("partitionColumns" in desc for desc in (spec.get("tables") or {}).values())
    manifest_ref: dict[str, Any] | None = None
    if has_split and not inline_members:
        manifest_ref = _artifact_member_manifest_ref(artifact)
        if manifest_ref is None:
            raise PublicationError("Split-table generation requires a single pinned memberManifests entry")
    try:
        tables = (
            table_entries(
                spec["tables"],
                [
                    m for m in members
                    if m.object_key != "etl_receipts.parquet" and m.role != CHECKPOINT_ROLE
                ],
                member_manifest=manifest_ref,
            )
            if spec["tables"]
            else {}
        )
    except ValueError as exc:
        raise PublicationError(str(exc)) from exc
    entry = {
        "prefix": f"generations/{spec['family']}/{artifact.pin.artifact_digest.removeprefix('sha256:')}",
        "logicalId": artifact.pin.logical_id,
        "artifactDigest": artifact.pin.artifact_digest,
        "tables": tables,
    }
    if "etlReceipts" in spec:
        declared = spec["etlReceipts"]
        receipt = next(m for m in members if m.object_key == "etl_receipts.parquet")
        entry["etlReceipts"] = {
            "key": receipt.object_key, "sha256": receipt.sha256, "byteSize": receipt.byte_size,
            "rows": receipt.record_count, "columns": declared["columns"], "generationId": declared["generationId"],
            "datasets": [p["dataset"] for p in declared["policies"] if p["dataset"] not in shared_receipt_logs()],
        }
    return entry


def _validate_index_mapping(value: Any) -> dict:
    """Validate a parsed publication index mapping without re-serializing."""
    if (
        not isinstance(value, dict)
        or set(value) != {"format", "version", "families"}
        or value["format"] != "spicy-regs-publication"
        or type(value["version"]) is not int
        or value["version"] not in (1, 2)
        or not isinstance(value["families"], dict)
    ):
        raise ValueError("invalid publication index")
    seen = set()
    dataset_owners = set()
    for family, entry in value["families"].items():
        if not _NAME.fullmatch(family) or not _FAMILY_KEYS <= set(entry) <= _FAMILY_KEYS | {"publishedAt", "etlReceipts"}:
            raise ValueError("invalid family")
        if "publishedAt" in entry:
            instant = entry["publishedAt"]
            if not isinstance(instant, str) or not _INSTANT.fullmatch(instant):
                raise ValueError("invalid publication instant")
            datetime.fromisoformat(instant)  # a calendar instant, not only its shape
        digest = entry["artifactDigest"]
        if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
            raise ValueError("invalid artifact pin")
        if entry["prefix"] != f"generations/{family}/{digest.removeprefix('sha256:')}":
            raise ValueError("prefix differs from artifact identity")
        if not isinstance(entry["logicalId"], str) or not entry["logicalId"].startswith("urn:"):
            raise ValueError("invalid logical identity")
        if not isinstance(entry["tables"], dict) or (not entry["tables"] and "etlReceipts" not in entry):
            raise ValueError("empty family")
        if "etlReceipts" in entry:
            receipt = entry["etlReceipts"]
            if ({"key", "sha256", "byteSize", "rows", "columns", "generationId", "datasets"} != set(receipt)
                    or receipt["key"] != "etl_receipts.parquet"
                    or not _DIGEST.fullmatch(receipt["sha256"]) or not _counts(receipt)
                    or not isinstance(receipt["generationId"], str) or not receipt["generationId"]
                    or not isinstance(receipt["columns"], list) or not receipt["columns"]
                    or any(not isinstance(c, list) or len(c) != 2
                           or not all(isinstance(v, str) and v for v in c) for c in receipt["columns"])
                    or len({c[0] for c in receipt["columns"]}) != len(receipt["columns"])
                    or not isinstance(receipt["datasets"], list) or not receipt["datasets"]
                    or any(not isinstance(name, str) or not _NAME.fullmatch(name) for name in receipt["datasets"])
                    or len(set(receipt["datasets"])) != len(receipt["datasets"])):
                raise ValueError("invalid ETL receipt member")
        datasets = {key.removesuffix(".parquet") for key in entry["tables"]}
        datasets.update(entry.get("etlReceipts", {}).get("datasets", []))
        if datasets & dataset_owners:
            raise ValueError("multiply owned dataset")
        dataset_owners.update(datasets)
        for key, table in entry["tables"].items():
            if not key.endswith(".parquet") or not _NAME.fullmatch(key[:-8]) or key in seen:
                raise ValueError("invalid or multiply owned table")
            seen.add(key)
            columns = table.get("columns")
            if not isinstance(columns, list) or not columns:
                raise ValueError("missing columns")
            if any(
                not isinstance(c, list) or len(c) != 2 or not all(isinstance(x, str) and x for x in c)
                for c in columns
            ):
                raise ValueError("invalid columns")
            if len({c[0] for c in columns}) != len(columns):
                raise ValueError("duplicate columns")
            if "members" in table and value["version"] == 2:
                _split_table(key, table)
                continue
            if "memberManifest" in table and value["version"] == 2:
                _externalized_split_table(key, table)
                continue
            if set(table) != {"sha256", "byteSize", "rows", "columns"}:
                raise ValueError("invalid table descriptor")
            if not _DIGEST.fullmatch(table["sha256"]):
                raise ValueError("invalid table digest")
            if not _counts(table):
                raise ValueError("invalid table counts")
    return value


def parse_index(raw: bytes) -> dict:
    """Validate the small mutable pointer without claiming payload verification.

    Version 1 lists only single-file tables. Version 2 may also list split tables, each with its members.
    A family's optional ``publishedAt`` is preserved as a valid UTC instant ending in ``Z``.
    """
    if len(raw) > INDEX_LIMIT:
        raise PublicationError("Publication index exceeds its byte limit")
    try:
        value = json.loads(raw, object_pairs_hook=_pairs)
        return _validate_index_mapping(value)
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise PublicationError("Invalid publication index") from exc


def parse_read_snapshot(raw: bytes) -> dict:
    """Validate a generation's ``spec.readSnapshot`` (empty, legacy full index, or compact referenced-families).

    Live ``publication.v2.json`` pointers must still use :func:`parse_index`, which refuses compact snapshots.
    """
    if len(raw) > INDEX_LIMIT:
        raise PublicationError("Publication read snapshot exceeds its byte limit")
    try:
        value = json.loads(raw, object_pairs_hook=_pairs)
        if not isinstance(value, dict):
            raise ValueError("invalid read snapshot")
        if not value:
            return {}
        if "scope" not in value:
            return _validate_index_mapping(value)
        if (
            set(value) != _COMPACT_SNAPSHOT_KEYS
            or value["scope"] != READ_SNAPSHOT_SCOPE
            or not isinstance(value["indexSha256"], str)
            or not _DIGEST.fullmatch(value["indexSha256"])
            or type(value["indexFamilyCount"]) is not int
            or not isinstance(value["families"], dict)
            or value["indexFamilyCount"] < len(value["families"])
        ):
            raise ValueError("invalid compact read snapshot")
        _validate_index_mapping({
            "format": value["format"],
            "version": value["version"],
            "families": value["families"],
        })
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise PublicationError("Invalid publication read snapshot") from exc
    return value


def compact_read_snapshot(
    index: Mapping | None,
    *,
    family: str,
    parents: Mapping[str, Mapping] | None = None,
    extra_families: Sequence[str] = (),
) -> dict:
    """Compact a captured publication index to its digest, count, and referenced family entries."""
    if isinstance(extra_families, (str, bytes)) or any(
        not isinstance(name, str) or not _NAME.fullmatch(name) for name in extra_families
    ):
        raise ValueError("extra_families must be a sequence of valid family names")
    if not index:
        return {}
    from rulespec_artifacts import canonical_json_bytes

    parent_families = {
        parent["family"]
        for parent in (parents or {}).values()
        if isinstance(parent, Mapping) and isinstance(parent.get("family"), str)
    }
    if "scope" in index:
        parsed = parse_read_snapshot(canonical_json_bytes(index))
        if missing := sorted(parent_families - set(parsed["families"])):
            raise PublicationError(f"Compact read snapshot omits required parent families: {missing}")
        return deepcopy(parsed)
    raw = canonical_json_bytes(index)
    parsed = parse_index(raw)
    keep = ({family} | parent_families | set(extra_families)) & set(parsed["families"])
    return {
        "format": parsed["format"],
        "version": parsed["version"],
        "scope": READ_SNAPSHOT_SCOPE,
        "indexSha256": "sha256:" + hashlib.sha256(raw).hexdigest(),
        "indexFamilyCount": len(parsed["families"]),
        "families": {name: deepcopy(parsed["families"][name]) for name in sorted(keep)},
    }


def read_snapshot_matches(
    recorded: Mapping | None,
    full_index: Mapping,
    *,
    family: str,
    parents: Mapping[str, Mapping] | None = None,
    extra_families: Sequence[str] = (),
) -> bool:
    """Whether ``recorded`` (legacy full index or compact snapshot) binds the exact ``full_index`` for ``family``."""
    from rulespec_artifacts import canonical_json_bytes

    if not isinstance(recorded, Mapping) or not recorded or not isinstance(full_index, Mapping) or not full_index:
        return False
    try:
        recorded_raw = canonical_json_bytes(recorded)
        parsed = parse_read_snapshot(recorded_raw)
        full_raw = canonical_json_bytes(full_index)
        parse_index(full_raw)
        if "scope" not in parsed:
            return recorded_raw == full_raw
        expected = compact_read_snapshot(
            full_index,
            family=family,
            parents=parents,
            extra_families=extra_families,
        )
        return recorded_raw == canonical_json_bytes(expected)
    except (PublicationError, ValueError, TypeError):
        return False


_BOUNDED_GET_MAX_ATTEMPTS = 4
_TRANSIENT_MAX_BACKOFF_S = 60


def _is_transient_status(status_code: int) -> bool:
    """True for retryable HTTP rate-limit and server errors."""
    return status_code == 429 or status_code >= 500


def _bounded_get(
    url: str, *, allow_missing: bool, headers: Mapping[str, str] | None = None, limit: int = INDEX_LIMIT
) -> bytes | None:
    """GET at most ``limit`` bytes; a 404 is ``None`` only when ``allow_missing``.

    Retries bounded transient transport failures and 429/5xx statuses after closing each response stream.
    """
    request_headers = {"User-Agent": "spicy-regs", **(headers or {})}
    for attempt in range(1, _BOUNDED_GET_MAX_ATTEMPTS + 1):
        checkpoint()
        retry_reason: str | None = None
        try:
            with httpx.stream(
                "GET", url, headers=request_headers, follow_redirects=True, timeout=remaining_timeout(60)
            ) as response:
                try:
                    if allow_missing and response.status_code == 404:
                        return None
                    if _is_transient_status(response.status_code) and attempt < _BOUNDED_GET_MAX_ATTEMPTS:
                        retry_reason = f"HTTP {response.status_code}"
                    else:
                        response.raise_for_status()
                        raw = bytearray()
                        for chunk in response.iter_bytes():
                            checkpoint()
                            raw.extend(chunk)
                            if len(raw) > limit:
                                raise PublicationError(f"{url} exceeds its byte limit")
                        return bytes(raw)
                finally:
                    close = getattr(response, "close", None)
                    if callable(close):
                        close()
        except httpx.TransportError as exc:
            if attempt == _BOUNDED_GET_MAX_ATTEMPTS:
                raise
            retry_reason = f"{type(exc).__name__}: {exc}"
        backoff = min(2**attempt, _TRANSIENT_MAX_BACKOFF_S)
        logger.warning(
            "Bounded GET {} failed ({}), attempt {}/{}; retrying in {}s",
            url, retry_reason, attempt, _BOUNDED_GET_MAX_ATTEMPTS, backoff,
        )
        time.sleep(remaining_timeout(backoff))
    raise AssertionError("unreachable")  # pragma: no cover


def load_index_bytes(base_url: str) -> bytes | None:
    """The publication pointer's bytes as served, unparsed; ``None`` when it is absent (HTTP 404)."""
    return _bounded_get(
        f"{base_url.rstrip('/')}/{INDEX_V2_KEY}", allow_missing=True, headers={"Cache-Control": "no-cache"}
    )


def load_index(base_url: str) -> dict:
    """Read the publication pointer. Only a 404 permits legacy table resolution."""
    raw = load_index_bytes(base_url)
    parsed = empty_index() if raw is None else parse_index(raw)
    result = PublicationIndex(parsed)
    result.base_url = base_url.rstrip("/")
    return result


def rulemaking_receipt(snapshot: Mapping) -> dict | None:
    """The captured snapshot's declared receipt member, if it has one.

    The internal member must belong to the same snapshot and run as its subjects.
    Validate its path and digest before a consumer constructs a URL from it.
    """
    manifest = snapshot.get("manifest", {})
    declaration = manifest.get("etlReceipts")
    if declaration is None:
        if "etl_receipts.parquet" in manifest.get("artifacts", {}):
            raise PublicationError("Rulemaking snapshot has an undeclared receipt member")
        return None
    try:
        snapshot_id = snapshot["snapshot_id"]
        prefix = f"materialized/rulemaking/snapshots/{snapshot_id}"
        generation = declaration["generationId"]
        record = manifest["artifacts"]["etl_receipts.parquet"]
        datasets = [policy["dataset"] for policy in declaration["policies"]]
        if (not SNAPSHOT_ID.fullmatch(snapshot_id)
                or snapshot["manifest_key"] != f"{prefix}/manifest.json"
                or manifest["snapshot_id"] != snapshot_id or manifest["dataset"] != "rulemaking"
                or declaration["key"] != "etl_receipts.parquet"
                or not isinstance(generation, str) or not generation or generation != manifest["run_id"]
                or record["remote_key"] != f"{prefix}/etl_receipts.parquet"
                or record["visibility"] != "internal"
                or not isinstance(record["sha256"], str) or not re.fullmatch(r"[0-9a-f]{64}", record["sha256"])
                or any(type(record[name]) is not int or record[name] < 0 for name in ("bytes", "rows"))
                or not datasets or any(not isinstance(name, str) or not _NAME.fullmatch(name) for name in datasets)
                or len(set(datasets)) != len(datasets)):
            raise ValueError("receipt is not the declared snapshot/run member")
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise PublicationError("Invalid rulemaking snapshot receipt") from exc
    return {**record, "generationId": generation, "datasets": datasets}


def load_rulemaking_snapshot(base_url: str, *, read=None) -> dict | None:
    """Read the rulemaking pointer and the manifest it names, once; ``None`` while no snapshot is published.

    Returns the snapshot id, its manifest key and, by table key, the record of
    each artifact the manifest marks public. As ``pipelines.materialized``
    reads its prior generation, both documents must be a readable format
    version, the same one, of this dataset and one snapshot; each public
    artifact must also sit at its own name under that snapshot's prefix,
    because readers inline these keys into URLs and SQL. An artifact that does
    not say it is public is left out.
    """
    read = _bounded_get if read is None else read
    base = base_url.rstrip("/")
    raw = read(f"{base}/{SNAPSHOT_POINTER}", allow_missing=True, headers={"Cache-Control": "no-cache"})
    if raw is None:
        return None
    root = SNAPSHOT_POINTER.removesuffix("latest.json")
    dataset = root.removeprefix("materialized/").rstrip("/")
    try:
        pointer = json.loads(raw, object_pairs_hook=_pairs)
        snapshot_id = pointer["snapshot_id"]
        prefix = f"{root}snapshots/{snapshot_id}"
        if pointer["format_version"] not in SNAPSHOT_FORMAT_VERSIONS or pointer["dataset"] != dataset:
            raise ValueError("pointer is not a readable rulemaking pointer")
        if not SNAPSHOT_ID.fullmatch(snapshot_id) or pointer["manifest_key"] != f"{prefix}/manifest.json":
            raise ValueError("pointer names no manifest of its own snapshot")
        raw = read(f"{base}/{prefix}/manifest.json", allow_missing=False)
        assert raw is not None
        manifest = json.loads(raw, object_pairs_hook=_pairs)
        if (manifest["format_version"], manifest["dataset"], manifest["snapshot_id"]) != (
            pointer["format_version"], dataset, snapshot_id
        ):
            raise ValueError("pointer and manifest name different snapshots")
        tables = {key: record for key, record in manifest["artifacts"].items() if record.get("visibility") == "public"}
        for key, record in tables.items():
            if not key.endswith(".parquet") or not _NAME.fullmatch(key[:-8]) or record["remote_key"] != f"{prefix}/{key}":
                raise ValueError(f"public artifact {key!r} is not its snapshot's member")
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise PublicationError("Invalid rulemaking snapshot") from exc
    snapshot = {"snapshot_id": snapshot_id, "manifest_key": f"{prefix}/manifest.json", "tables": tables,
                "manifest": manifest}
    rulemaking_receipt(snapshot)
    return snapshot


#: The comment files the export receipt identifies at fixed public URLs, as table names; the receipt's agency
#: partitions are downloads, not served tables.
#: Public reads ask for the stored bytes, so ETag and length are the stored version's.
PUBLIC_HEADERS = {"User-Agent": "spicy-regs", "Accept-Encoding": "identity"}

COMMENTS_EXPORT_TABLES = ("comments", "comments_index")


def comments_file_record(record) -> bool:
    """One export receipt file: a stored version, a non-negative size and row count, and its read-back digest."""
    return (isinstance(record, Mapping) and isinstance(record.get("etag"), str) and bool(record["etag"])
            and isinstance(record.get("sha256"), str) and re.fullmatch(r"[0-9a-f]{64}", record["sha256"]) is not None
            and all(type(record.get(name)) is int and record[name] >= 0 for name in ("rows", "bytes")))


def load_comments_publication(base_url: str, *, read=None) -> dict | None:
    """Read the catalog export receipt; fixed member URLs still require version checks.

    This receipt is written only after both public comment files and all agency
    partitions have passed readback. It identifies one catalog snapshot, not an
    immutable generation URL. Readers must check member ETags around their read.
    """
    read = _bounded_get if read is None else read
    raw = read(f"{base_url.rstrip('/')}/comments-publication.json", allow_missing=True,
                       headers={"Cache-Control": "no-cache"})
    if raw is None:
        return None
    try:
        receipt = json.loads(raw, object_pairs_hook=_pairs)
        source = receipt["source"]
        if receipt["format_version"] != 1 or not source["table_uuid"]:
            raise ValueError("unknown receipt format or table identity")
        if any(type(source[key]) is not int or source[key] < 0 for key in ("snapshot_id", "schema_id")):
            raise ValueError("invalid catalog version")
        if not all(comments_file_record(receipt["files"][table + ".parquet"]) for table in COMMENTS_EXPORT_TABLES):
            raise ValueError("invalid public file identity")
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise PublicationError("Invalid comments publication receipt") from exc
    return {"receipt_sha256": "sha256:" + hashlib.sha256(raw).hexdigest(), "receipt": receipt}


def comments_export_pins(base_url: str, comments: Mapping, tables: Iterable[str]) -> dict[str, dict]:
    """Each named export table's pin from a loaded receipt: its file record, fixed URL and the receipt's identity."""
    base = base_url.rstrip("/")
    receipt = comments["receipt"]
    pins = {}
    for table in tables:
        record = receipt["files"][table + ".parquet"]
        pins[table] = {**record, "sha256": "sha256:" + record["sha256"], "kind": "comments-mirror",
                       "family": "comments-mirror", "receipt_sha256": comments["receipt_sha256"],
                       "source": receipt["source"], "urls": [f"{base}/{table}.parquet"]}
    return pins


def public_object_version(url: str, *, timeout: float = 60, attempts: int = 1) -> dict | None:
    """The stored version of a public object, as ``r2.object_version`` states it; ``None`` when it is absent.

    The request asks for the stored bytes: the public host otherwise answers a JSON object gzip-encoded, with a
    weak ETag and no length (``publication.v2.json`` on the custom domain, 2026-10-05). It also bypasses the edge
    cache, which can answer a replaced object's old version. ``attempts`` above one retries 429, 5xx and transport
    failures with a capped backoff; other refusals fail at once. Plain httpx: the MCP image installs neither boto3
    nor SpicyDocs, and ``mutable_versions_match`` reaches this there.
    """
    for attempt in range(1, attempts + 1):
        try:
            response = httpx.head(url, follow_redirects=True, timeout=timeout,
                                  headers={**PUBLIC_HEADERS, "Cache-Control": "no-cache"})
        except httpx.TransportError:
            if attempt == attempts:
                raise
        else:
            if (response.status_code != 429 and response.status_code < 500) or attempt == attempts:
                break
        time.sleep(remaining_timeout(min(2 ** attempt, 16)))
    if response.status_code == 404:
        return None
    response.raise_for_status()
    etag = response.headers.get("etag")
    if not etag:
        raise RuntimeError(f"Public object has no ETag: {url}")
    return {"etag": etag, "bytes": int(response.headers["content-length"])}


def public_version_drift(expected: Mapping[str, Mapping], *, timeout: float = 60, attempts: int = 1) -> list[str]:
    """``url: expected, public`` for each URL whose public stored version is not ``{"etag", "bytes"}`` as expected.

    Any rewrite or removal of an object changes its ETag, so a match binds the bytes a publisher read back.
    """
    def drift(entry: tuple[str, Mapping]) -> str | None:
        url, item = entry
        wanted = {"etag": item["etag"], "bytes": item["bytes"]}
        actual = public_object_version(url, timeout=timeout, attempts=attempts)
        return None if actual == wanted else f"{url}: expected {wanted}, public {actual}"

    if len(expected) == 1:
        return [error for error in map(drift, expected.items()) if error]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=8) as pool:
        return [error for error in pool.map(drift, sorted(expected.items())) if error]


def mutable_versions_match(pins: Mapping[str, Mapping | None]) -> bool:
    """Fixed comment URLs are usable only while their published object versions match the receipt.

    One HEAD per comments-mirror pin; other pins are immutable and pass.
    """
    mutable = {pin["urls"][0]: pin for pin in pins.values() if pin is not None and pin.get("kind") == "comments-mirror"}
    return not mutable or not public_version_drift(mutable, timeout=remaining_timeout(30))


def published_urls(base_url: str, *, index: Mapping | None = None) -> dict[str, list[str]]:
    """Each table the publisher's two pointers name, by name, to its immutable file URLs.

    The publication index's generations come first, then the rulemaking
    snapshot's public artifacts. A table neither names is legacy: its URL is
    the bare ``<name>.parquet`` key, which the caller adds.
    """
    base = base_url.rstrip("/")
    index = load_index(base) if index is None else index
    snapshot = load_rulemaking_snapshot(base)
    manifest_cache: dict[tuple[str, str], bytes] = {}
    urls = {
        table: [
            f"{base}/{member.path}"
            for member in table_members(index, f"{table}.parquet", base_url=base, manifest_cache=manifest_cache)
        ]
        for table in parquet_tables(index)
    }
    for key, record in (snapshot or {"tables": {}})["tables"].items():
        urls.setdefault(key.removesuffix(".parquet"), [f"{base}/{record['remote_key']}"])
    return urls


@dataclass(frozen=True)
class DownloadedMember:
    """Byte verification tied to the actual final file, rather than a later path lookup."""
    sha256: str
    byte_size: int
    state: tuple[int, int, int, int, int, int]


RESUME_STALLS = 12  # consecutive reconnects that add no byte before a member fetch gives up
#: Each member request's timeout when the caller sets none. httpx's own default is 5 seconds, and the public host
#: took longer than that to answer one 95 MB member's headers: run 42875578221 (2026-11-10) died on that ReadTimeout.
MEMBER_REQUEST_TIMEOUT = 120.0
_STRONG_ETAG = re.compile(r'"[\x21\x23-\x7e\x80-\xff]*"')


def _resume_etag(response) -> str | None:
    """The strong ETag that makes a byte-range resume of this response safe, or ``None`` when it cannot be resumed.

    Same rule as ``spicy_docs.transport.resume.PartialDownload``: an encoded body has no stable byte offsets, and a
    weak or missing validator cannot pin the object across ranges.
    """
    etag = response.headers.get("etag")
    if (response.headers.get("content-encoding") or "identity").lower() != "identity" or not etag:
        return None
    return etag if _STRONG_ETAG.fullmatch(etag) else None


class _MemberAbsent(Exception):
    """The first response for a member was HTTP 404."""


def _resumable_body(url: str, label: str, headers: Mapping[str, str] | None,
                    timeout: float | None) -> Generator[bytes | None, None, None]:
    """Yield one object's body across connection resets: ``b""`` once the first response is accepted, then its chunks.

    ``None`` means the object changed: every byte yielded before it must be discarded and the body restarts at 0.
    The public host resets long responses (seven members from 163 MB to 3.5 GB in one mirror run), so a transport
    error mid-body reconnects for the remainder: ``Range`` from the held byte with ``If-Match`` on the body's strong
    ETag, admitting only HTTP 206 with the exact remaining ``Content-Range`` and the same ETag (the rules of
    ``explorer_publications._range``). A 200 or 412 answer means the object changed or the range was ignored.
    Resume is gated on a strong ETag rather than on a pin, so a mutable legacy key resumes too; the pin is
    :class:`_PinnedBody`'s rule. A transport error before any byte is held (a timeout waiting for the headers)
    asks again from the start; one mid-body without a strong ETag restarts the body at 0, at most
    ``RESUME_STALLS`` times. ``RESUME_STALLS`` reconnects in a row without progress, or the caller's runtime
    deadline, end the body. An in-process reconnect is used rather than ``PartialDownload``'s fsync'd checkpoint
    because this contract keeps no state across processes. A 404 before any response was accepted raises
    :class:`_MemberAbsent`; any other refusal raises ``RuntimeError``, and is not retried.
    """
    etag, source, held, stalls, restarts, resuming, started = None, None, 0, 0, 0, False, False
    while True:
        sent = dict(headers or {})
        if resuming:
            sent |= {"Range": f"bytes={held}-", "If-Match": etag, "Accept-Encoding": "identity"}
        limit = remaining_timeout(MEMBER_REQUEST_TIMEOUT if timeout is None else timeout)
        request: dict = {name: value for name, value in (("headers", sent or None), ("timeout", limit))
                         if value is not None}
        start = held
        retry_status = None
        try:
            with httpx.stream("GET", url, follow_redirects=True, **request) as response:
                status = response.status_code
                if _is_transient_status(status):
                    stalls += 1
                    if stalls >= RESUME_STALLS:
                        raise RuntimeError(f"Failed to download {label} from R2: HTTP {status}")
                    retry_status = status
                elif resuming and status in (200, 412):
                    logger.warning("{} changed or ignored the range at byte {}; restarting", label, held)
                    yield None
                    etag, source, held, start, resuming = None, None, 0, 0, False
                    if status == 412:
                        stalls += 1
                        if stalls >= RESUME_STALLS:
                            raise RuntimeError(f"{label} kept changing during download")
                        continue
                elif resuming:
                    match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("content-range", ""))
                    if (status != 206 or match is None or int(match[1]) != held
                            or int(match[2]) != int(match[3]) - 1 or response.headers.get("etag") != etag):
                        raise RuntimeError(f"Resume of {label} did not return the exact remaining range "
                                           f"(HTTP {status})")
                elif status == 404 and not started:
                    raise _MemberAbsent(label)
                elif status != 200:
                    raise RuntimeError(f"Failed to download {label} from R2: HTTP {status}")
                if retry_status is None:
                    if status == 200:
                        source = response
                    if not started:
                        started = True
                        yield b""
                    for chunk in response.iter_bytes():
                        yield chunk
                        held += len(chunk)
                    return
        except httpx.TransportError as error:
            etag = etag or (_resume_etag(source) if source is not None else None)
            stalls = 0 if held > start else stalls + 1
            if stalls >= RESUME_STALLS:
                raise RuntimeError(f"{label}: {stalls} reconnects without progress at byte {held}") from error
            if held and etag is None:
                # No strong validator pins a byte range of this body: discard what arrived and ask for all of it.
                restarts += 1
                if restarts >= RESUME_STALLS:
                    raise RuntimeError(f"{label}: {restarts} restarts, and no ETag to resume on") from error
                logger.warning("{} reset at byte {} ({}) with no ETag to resume on; restarting",
                               label, held, type(error).__name__)
                yield None
                source, held = None, 0
            else:
                logger.warning("{} reset at byte {} ({}); {}", label, held, type(error).__name__,
                               "resuming" if etag else "asking again")
            time.sleep(remaining_timeout(min(60, 2 ** stalls)))
            resuming = etag is not None
            continue
        if retry_status is not None:
            backoff = min(60, 2 ** stalls)
            logger.warning("{} failed (HTTP {}), attempt {}/{}; retrying in {}s",
                           label, retry_status, stalls, RESUME_STALLS, backoff)
            time.sleep(remaining_timeout(backoff))


class _PinnedBody:
    """One member's body, chunk by chunk, held to its pin while it streams.

    The single streaming loop behind :func:`fetch_member` and :func:`verify_member`, fed by
    :func:`_resumable_body`, so the pin holds across resumed ranges. ``None`` passes through as the restart marker
    and resets the digest. A pinned body longer than its pin stops at the first excess chunk; once exhausted,
    ``sha256`` and ``byte_size`` describe what arrived, and a pinned body that differs raises.
    """

    def __init__(self, chunks: Iterator[bytes | None], member: Member, label: str):
        self._chunks, self._member, self._label = chunks, member, label
        self.sha256: str | None = None
        self.byte_size = 0

    def __iter__(self) -> Iterator[bytes | None]:
        member, digest = self._member, hashlib.sha256()
        for chunk in self._chunks:
            checkpoint()
            if chunk is None:
                digest, self.byte_size = hashlib.sha256(), 0
                yield None
                continue
            self.byte_size += len(chunk)
            if member.sha256 is not None and self.byte_size > (member.byte_size or 0):
                raise RuntimeError(f"Published generation member differs from its pin: {self._label}")
            digest.update(chunk)
            yield chunk
        self.sha256 = "sha256:" + digest.hexdigest()
        if member.sha256 is not None and (member.byte_size != self.byte_size or member.sha256 != self.sha256):
            raise RuntimeError(f"Published generation member differs from its pin: {self._label}")


@contextmanager
def _member_body(base_url: str, member: Member, label: str, *, headers: Mapping[str, str] | None,
                 timeout: float | None) -> Iterator[_PinnedBody | None]:
    """``None`` only when an unpinned (legacy) file is absent (HTTP 404); any other refusal raises."""
    with closing(_resumable_body(f"{base_url.rstrip('/')}/{member.path}", label, headers, timeout)) as chunks:
        try:
            next(chunks)
        except _MemberAbsent:
            if member.sha256 is not None:
                raise RuntimeError(f"Published generation member is missing: {label}") from None
            logger.info("{} not found on R2 (404)", label)
            body = None
        else:
            body = _PinnedBody(chunks, member, label)
        yield body


def fetch_member(base_url: str, member: Member, local_path: Path, label: str | None = None, *,
                 headers: Mapping[str, str] | None = None, timeout: float | None = None) -> DownloadedMember | bool:
    """Stream one table file to ``local_path`` through a sibling temp file, checked against its pin when it has one.

    ``False`` only when an unpinned (legacy) file is absent (HTTP 404). A missing pinned member, any other status, a
    transport error that outlasts the bounded retries (``_resumable_body``) or bytes that differ from the pin raise,
    leaving ``local_path`` untouched and no temp file. ``headers`` and ``timeout`` pass through to each request when
    given; without a ``timeout`` each request has ``MEMBER_REQUEST_TIMEOUT``.
    Each byte is hashed once, as it arrives; a restarted body truncates the temp file and the digest.
    """
    label = label or member.path
    from spicy_regs.local_data import file_state_from_stat

    temp_path = None
    try:
        with _member_body(base_url, member, label, headers=headers, timeout=timeout) as body:
            if body is None:
                return False
            fd, temporary = mkstemp(prefix=local_path.name + ".", suffix=".tmp", dir=local_path.parent)
            temp_path = Path(temporary)
            with os.fdopen(fd, "wb") as out:
                for chunk in body:
                    if chunk is None:
                        out.seek(0)
                        out.truncate()
                        continue
                    out.write(chunk)
                out.flush()
                written = file_state_from_stat(os.fstat(out.fileno()))
                if written[2] != body.byte_size or file_state_from_stat(temp_path.lstat()) != written:
                    raise RuntimeError(f"Downloaded member changed before adoption: {label}")
                temp_path.replace(local_path)
                state = file_state_from_stat(os.fstat(out.fileno()))
                if state[:4] + state[5:] != written[:4] + written[5:]:
                    raise RuntimeError(f"Downloaded member changed during adoption: {label}")
                if file_state_from_stat(local_path.lstat()) != state:
                    raise RuntimeError(f"Downloaded member replaced during adoption: {label}")
                result = DownloadedMember(str(body.sha256), body.byte_size, state)
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise
    logger.info("Downloaded {} from R2", label)
    return result


@contextmanager
def open_member(base_url: str, member: Member):
    """A seekable ranged reader over one pinned member: its stored size must equal the pin, and one ETag keeps the
    ranges consistent within the read. The whole-file SHA-256 is not verified."""
    from spicy_regs.sources.remote_parquet import open_published_http

    if member.byte_size is None:
        raise ValueError(f"A ranged read needs a pinned member: {member.path}")
    with open_published_http(f"{base_url.rstrip('/')}/{member.path}", byte_size=member.byte_size) as stream:
        yield stream


def _public_range_get(url: str, *, headers: Mapping[str, str], timeout: float = 60, attempts: int = 4) -> httpx.Response:
    """Bounded range GET with retry on 429, 5xx and transport failures."""
    for attempt in range(1, attempts + 1):
        checkpoint()
        try:
            response = httpx.get(url, follow_redirects=True, timeout=remaining_timeout(timeout), headers=headers)
        except httpx.TransportError:
            if attempt == attempts:
                raise
        else:
            if not _is_transient_status(response.status_code) or attempt == attempts:
                return response
        time.sleep(remaining_timeout(min(2 ** attempt, 16)))
    raise AssertionError("unreachable")  # pragma: no cover


def _normalize_strong_etag(value: Any) -> str | None:
    """Return the unquoted strong ETag token, or ``None`` if absent, empty, or weak (``W/...``)."""
    if not isinstance(value, str):
        return None
    trimmed = value.strip()
    if not trimmed or trimmed.startswith(("W/", "w/")):
        return None
    unquoted = trimmed[1:-1] if len(trimmed) >= 2 and trimmed[0] == '"' and trimmed[-1] == '"' else trimmed
    return unquoted if unquoted and '"' not in unquoted else None


def _quote_strong_etag(value: Any) -> str:
    """Format a validated strong ETag as a quoted HTTP/S3 entity-tag (``"..."``)."""
    token = _normalize_strong_etag(value)
    if token is None:
        raise PublicationError(f"Weak or invalid ETag refused: {value!r}")
    return f'"{token}"'


def _etags_equal(left: Any, right: Any) -> bool:
    """Compare two strong ETags ignoring outer quote wrapping; weak or absent ETags never match."""
    norm_left = _normalize_strong_etag(left)
    norm_right = _normalize_strong_etag(right)
    return norm_left is not None and norm_left == norm_right


def verify_public_parquet_footer(
    url: str,
    *,
    byte_size: int,
    etag: str,
    timeout: float = 60,
    attempts: int = 4,
) -> int:
    """Read only the trailing 64 KiB range of a public Parquet object and verify 206 + PAR1 trailer."""
    if byte_size < 12:
        raise PublicationError(f"Public Parquet object is too small ({byte_size} bytes): {url}")
    quoted_etag = _quote_strong_etag(etag)
    start = max(0, byte_size - PARQUET_FOOTER_TAIL_BYTES)
    end = byte_size - 1
    expected_len = end - start + 1
    headers = {
        **PUBLIC_HEADERS,
        "Cache-Control": "no-cache",
        "Range": f"bytes={start}-{end}",
        "If-Match": quoted_etag,
    }
    response = _public_range_get(url, headers=headers, timeout=timeout, attempts=attempts)
    if response.status_code != 206:
        raise PublicationError(f"Public Parquet footer check returned HTTP {response.status_code}, expected 206: {url}")
    content_range = response.headers.get("content-range")
    expected_range = f"bytes {start}-{end}/{byte_size}"
    if content_range != expected_range:
        raise PublicationError(
            f"Public Parquet footer check returned Content-Range {content_range!r}, expected {expected_range!r}: {url}"
        )
    response_etag = response.headers.get("etag")
    if response_etag is not None and not _etags_equal(response_etag, quoted_etag):
        raise PublicationError(
            f"Public Parquet footer check observed ETag drift ({response_etag!r} != {quoted_etag!r}): {url}"
        )
    tail = response.content
    if len(tail) != expected_len:
        raise PublicationError(
            f"Public Parquet footer check returned {len(tail)} bytes, expected {expected_len}: {url}"
        )
    if start == 0 and tail[:4] != b"PAR1":
        raise PublicationError(f"Public Parquet object lacks PAR1 header magic: {url}")
    if tail[-4:] != b"PAR1":
        raise PublicationError(f"Public Parquet object lacks PAR1 trailer magic: {url}")
    footer_len = int.from_bytes(tail[-8:-4], "little")
    if footer_len <= 0 or footer_len + 12 > byte_size:
        raise PublicationError(f"Public Parquet object has invalid footer length {footer_len}: {url}")
    return len(tail)


def verify_member_head_and_footer(
    base_url: str,
    member: Member,
    *,
    expected_etag: str | None = None,
    timeout: float = 60,
    attempts: int = 4,
) -> int:
    """Verify one pinned member anonymously via HEAD (200, ContentLength, ETag) + 64 KiB Parquet footer range check.

    Returns the footer bytes read (0 for non-Parquet members).
    """
    if member.sha256 is None or member.byte_size is None:
        raise ValueError(f"Read-back needs a pinned member: {member.path}")
    url = f"{base_url.rstrip('/')}/{member.path}"
    version = public_object_version(url, timeout=remaining_timeout(timeout), attempts=attempts)
    if version is None:
        raise PublicationError(f"Published generation member is missing publicly: {member.path}")
    if version["bytes"] != member.byte_size:
        raise PublicationError(
            f"Public member {member.path} has Content-Length {version['bytes']}, expected {member.byte_size}"
        )
    if _normalize_strong_etag(version.get("etag")) is None:
        raise PublicationError(f"Public member {member.path} has missing or weak ETag {version.get('etag')!r}")
    if expected_etag is not None and not _etags_equal(version["etag"], expected_etag):
        raise PublicationError(
            f"Public member {member.path} has ETag {version['etag']!r}, expected {expected_etag!r}"
        )
    if not member.path.endswith(".parquet"):
        return 0
    return verify_public_parquet_footer(
        url,
        byte_size=member.byte_size,
        etag=version["etag"],
        timeout=timeout,
        attempts=attempts,
    )


def verify_member(base_url: str, member: Member, label: str | None = None) -> int:
    """Stream one pinned member as an anonymous consumer receives it and hold it to its pin; nothing is written.

    Returns the byte count. An absent member, any other status, a transport error that cannot be resumed or bytes
    that differ raise.
    ``Accept-Encoding: identity`` keeps the hash over the stored bytes rather than a decoded transfer.
    """
    if member.sha256 is None:
        raise ValueError(f"Read-back needs a pinned member: {member.path}")
    label = label or member.path
    with _member_body(base_url, member, label, headers={"User-Agent": "spicy-regs", "Accept-Encoding": "identity"},
                      timeout=60) as body:
        assert body is not None  # a pinned 404 raised above
        for _ in body:
            pass
    return body.byte_size


_HIVE_TYPE_RE = re.compile(r"[A-Za-z][A-Za-z0-9_(), ]*\Z")
_HIVE_NULL_SENTINELS = frozenset({"NULL", "__HIVE_DEFAULT_PARTITION__"})


def _hive_paths_compatible(paths: Sequence[str], partition_types: Mapping[str, str]) -> bool:
    """Whether every path carries matching trailing ``col=val`` segments and no extraneous ``=`` ancestors."""
    if not paths or not partition_types:
        return False
    expected = list(partition_types)
    width = len(expected)
    for col, dtype in partition_types.items():
        if not _NAME.fullmatch(col) or not isinstance(dtype, str) or not _HIVE_TYPE_RE.fullmatch(dtype):
            return False
    for raw_path in paths:
        path_only = urlsplit(raw_path).path if "://" in raw_path else raw_path.replace("\\", "/")
        dirs = [segment for segment in path_only.split("/")[:-1] if segment]
        if len(dirs) < width:
            return False
        if any("=" in segment for segment in dirs[:-width]):
            return False
        trailing = dirs[-width:]
        parsed_cols: list[str] = []
        for segment in trailing:
            col, sep, val = segment.partition("=")
            if not sep or not _PARTITION_VALUE.fullmatch(val) or val.upper() in _HIVE_NULL_SENTINELS:
                return False
            parsed_cols.append(col)
        if parsed_cols != expected:
            return False
    return True


def parquet_scan(paths: Sequence[str], *, partition_types: Mapping[str, str] | None = None) -> str:
    """``read_parquet`` over one table's files as a SQL expression.

    When ``partition_types`` declares a split table's partition columns and DuckDB types and every path ends
    in matching ``<col>=<value>`` directories without extraneous ``=`` ancestors, Hive partitioning is enabled
    with explicit ``hive_types`` so DuckDB prunes non-matching files before opening their Parquet footers
    while keeping exact column order and types. Otherwise Hive partitioning stays off so a path's ``col=value``
    never injects an unexpected or mis-typed column.
    """
    listed = ", ".join("'" + path.replace("'", "''") + "'" for path in paths)
    if partition_types and _hive_paths_compatible(paths, partition_types):
        typed = ", ".join(
            f"'{col.replace(chr(39), chr(39) * 2)}': '{dtype.replace(chr(39), chr(39) * 2)}'"
            for col, dtype in partition_types.items()
        )
        return f"read_parquet([{listed}], hive_partitioning = true, hive_types = {{{typed}}})"
    return f"read_parquet([{listed}], hive_partitioning = false)"


def current_index(base_url: str) -> dict:
    """Return the index bound by the active ``snapshot`` for ``base_url``, otherwise load it."""
    held = _snapshot.get()
    return held[1] if held is not None and held[0] == base_url.rstrip("/") else load_index(base_url)


def family_root(raw: bytes, entry: Mapping) -> dict:
    """Parse an artifact root and require it to be the one ``entry`` pins; the caller chooses where ``raw`` came from."""
    from rulespec_artifacts import ArtifactVerificationError, expected_artifact_digest, parse_canonical_json

    try:
        root = parse_canonical_json(raw)
    except ArtifactVerificationError as exc:
        raise PublicationError("Pinned root is not canonical artifact JSON") from exc
    if (not isinstance(root, dict) or root.get("artifactDigest") != entry["artifactDigest"]
            or expected_artifact_digest(root) != entry["artifactDigest"]
            or root.get("logicalId") != entry["logicalId"] or not isinstance(root.get("inputs"), list)):
        raise PublicationError("Pinned root differs from its captured pin")
    return root


def _root_bytes(base_url: str, entry: Mapping) -> bytes:
    raw = _bounded_get(f"{base_url.rstrip('/')}/{entry['prefix']}/artifact.json", allow_missing=False)
    assert raw is not None
    return raw


def load_family_root(base_url: str, entry: Mapping) -> tuple[bytes, dict]:
    """Read only the pinned prior root for lineage over HTTPS; this does not re-admit its tables."""
    raw = _root_bytes(base_url, entry)
    return raw, family_root(raw, entry)


def family_checkpoint_members(
    root: Mapping, manifest_members: Iterable[Mapping], entry: Mapping
) -> dict[str, tuple[dict, Member]]:
    """Resolve pinned internal checkpoint sidecar members from an admitted root and its manifest members."""
    from rulespec_artifacts import ArtifactVerificationError, validate_object_key
    from spicy_regs.processing_checkpoints import CHECKPOINT_DIR, CHECKPOINT_ROLE, CHECKPOINT_VISIBILITY

    cp_spec = root.get("spec", {}).get("processingCheckpoints")
    if not cp_spec:
        return {}
    if not isinstance(cp_spec, Mapping):
        raise PublicationError("Pinned generation root has invalid processingCheckpoints declaration")
    by_key: dict[str, Mapping] = {}
    for item in manifest_members:
        if not isinstance(item, Mapping):
            continue
        if item.get("role") != CHECKPOINT_ROLE:
            continue
        key = item.get("objectKey")
        if not isinstance(key, str):
            raise PublicationError("Pinned generation manifest has invalid checkpoint member key")
        try:
            validated = validate_object_key(key, path="processingCheckpoints.objectKey")
        except ArtifactVerificationError as exc:
            raise PublicationError(f"Pinned generation checkpoint key is unsafe: {key!r}") from exc
        if (
            not validated.startswith(f"{CHECKPOINT_DIR}/")
            or not validated.endswith(".parquet")
            or validated in by_key
        ):
            raise PublicationError(f"Pinned generation manifest has duplicate or invalid checkpoint member: {key!r}")
        by_key[validated] = item
    if set(by_key) != set(cp_spec):
        raise PublicationError("Pinned generation checkpoint manifest differs from artifact root declaration")
    prefix = entry["prefix"]
    resolved: dict[str, tuple[dict, Member]] = {}
    for key, declared in cp_spec.items():
        if not isinstance(declared, Mapping) or declared.get("visibility") != CHECKPOINT_VISIBILITY:
            raise PublicationError(f"Pinned checkpoint {key!r} does not declare internal visibility")
        manifest_item = by_key[key]
        sha = manifest_item.get("sha256")
        byte_size = manifest_item.get("byteSize")
        rows = manifest_item.get("recordCount")
        if (
            not isinstance(sha, str)
            or not _DIGEST.fullmatch(sha)
            or type(byte_size) is not int
            or byte_size < 0
            or (rows is not None and (type(rows) is not int or rows < 0))
        ):
            raise PublicationError(f"Pinned checkpoint {key!r} has invalid manifest digest or size")
        resolved[key] = (dict(declared), Member(f"{prefix}/{key}", sha, byte_size, rows))
    return resolved


def load_family_manifest_members(
    base_url: str, entry: Mapping, *, root: Mapping | None = None
) -> tuple[dict, list[dict]]:
    """Fetch and SHA-256-verify ``memberManifests`` for a published family entry."""
    from rulespec_artifacts import parse_admitted_json, sha256_digest, validate_object_key

    if root is None:
        _, root = load_family_root(base_url, entry)
    base = base_url.rstrip("/")
    prefix = entry["prefix"]
    members: list[dict] = []
    for ref in root.get("memberManifests", ()):
        if not isinstance(ref, Mapping):
            raise PublicationError("Pinned generation root has malformed memberManifests entry")
        key = validate_object_key(ref.get("objectKey"), path="memberManifests.objectKey")
        raw = _bounded_get(f"{base}/{prefix}/{key}", allow_missing=False, limit=EVIDENCE_CONTROL_LIMIT)
        if raw is None or sha256_digest(raw) != ref.get("sha256"):
            raise PublicationError(f"Pinned generation manifest {prefix}/{key} differs from its digest")
        doc = parse_admitted_json(raw)
        if not isinstance(doc, Mapping) or not isinstance(doc.get("members"), list):
            raise PublicationError(f"Pinned generation manifest {prefix}/{key} has invalid members list")
        members.extend(doc["members"])
    return dict(root), members


def checkpoint_members_for_family(base_url: str, entry: Mapping) -> dict[str, tuple[dict, Member]]:
    """Return pinned internal checkpoint members for ``entry``, or ``{}`` when none are declared."""
    _, root = load_family_root(base_url, entry)
    if not root.get("spec", {}).get("processingCheckpoints"):
        return {}
    _, manifest_members = load_family_manifest_members(base_url, entry, root=root)
    return family_checkpoint_members(root, manifest_members, entry)


def read_pinned_root(base_url: str, entry: Mapping) -> dict:
    """The root at ``entry``'s immutable prefix, read the way the MCP server reads members.

    The URL is pinned and the root must name the pin, but its digest is not
    recomputed: the server image does not install rulespec-artifacts, which
    :func:`load_family_root` verifies with for lineage.
    """
    try:
        root = json.loads(_root_bytes(base_url, entry), object_pairs_hook=_pairs)
    except ValueError as exc:
        raise PublicationError("Pinned root is not JSON") from exc
    if (not isinstance(root, dict) or root.get("artifactDigest") != entry["artifactDigest"]
            or root.get("logicalId") != entry.get("logicalId")):
        raise PublicationError("Pinned root differs from its captured pin")
    return root


def load_evidence_journal(base_url: str, pin: Mapping, *, predating_ok: bool = False) -> bytes:
    """Read one published source-evidence journal, each hop checked against the digest above it; no blob is read.

    The root must be the one ``pin`` names and current completed-build evidence
    (refused before any member is requested), its member manifest the bytes the
    root declares, and the journal the bytes that manifest declares. With
    ``predating_ok``, evidence written before ``evidence_version`` 2 reads as an
    empty journal instead, for a caller that inherits nothing from it.
    """
    from rulespec_artifacts import ROOT_OBJECT_KEY, parse_admitted_json, sha256_digest

    from spicy_regs.source_evidence import (
        JOURNAL,
        SourceEvidenceError,
        predates_current_evidence,
        require_current_evidence_root,
    )

    prefix = f"{base_url.rstrip('/')}/{EVIDENCE_PREFIX}/{pin['artifactDigest'].removeprefix('sha256:')}"

    def pinned(key: str, digest: str) -> bytes:
        raw = _bounded_get(f"{prefix}/{key}", allow_missing=False, limit=EVIDENCE_CONTROL_LIMIT)
        if raw is None or sha256_digest(raw) != digest:
            raise PublicationError(f"Source evidence {key} differs from its declared digest")
        return raw

    raw_root = _bounded_get(f"{prefix}/{ROOT_OBJECT_KEY}", allow_missing=False)
    assert raw_root is not None
    root = family_root(raw_root, pin)
    if predating_ok and predates_current_evidence(root):
        return b""
    try:
        require_current_evidence_root(root)
    except SourceEvidenceError as error:
        raise PublicationError(f"Inherited source evidence refused: {error}") from error
    for reference in root["memberManifests"]:
        manifest = parse_admitted_json(pinned(reference["objectKey"], reference["sha256"]))
        for member in manifest["members"]:
            if member["objectKey"] == JOURNAL:
                return pinned(JOURNAL, member["sha256"])
    raise PublicationError("Source evidence declares no journal")


@contextmanager
def snapshot(base_url: str) -> Iterator[dict]:
    """Bind all member reads in this operation to one pointer observation."""
    selected = current_index(base_url)
    token = _snapshot.set((base_url.rstrip("/"), selected))
    try:
        yield selected
    finally:
        _snapshot.reset(token)


@contextmanager
def with_snapshot(base_url: str, index: dict) -> Iterator[dict]:
    """Bind all member reads for ``base_url`` to an already-loaded authoritative index."""
    token = _snapshot.set((base_url.rstrip("/"), index))
    try:
        yield index
    finally:
        _snapshot.reset(token)


def parquet_tables(index: Mapping) -> tuple[str, ...]:
    """Active Parquet table names, independent of any consumer's supported-table list."""
    return tuple(sorted({key.removesuffix(".parquet")
                         for family in index["families"].values()
                         for key in family["tables"] if key.endswith(".parquet")}))


class Member(NamedTuple):
    """One file of a table: its path under the public base and, when published, its pin."""

    path: str
    sha256: str | None
    byte_size: int | None
    rows: int | None

    @property
    def key(self) -> str:
        """The file's key within its generation, ``<table>.parquet`` or a split member's; a legacy file's own path.

        A downloaded table keeps this layout locally. A pinned member's path must be
        ``generations/<family>/<digest>/<key>``.
        """
        if self.sha256 is None:
            return self.path
        match = _MEMBER_PATH.fullmatch(self.path)
        if match is None:
            raise PublicationError(f"Member path is not under a generation prefix: {self.path}")
        return match[1]


def _validate_generation_prefix(entry: Mapping) -> str:
    """Validate that a family entry declares a canonical ``generations/<family>/<digest>`` prefix."""
    prefix = entry.get("prefix")
    if not isinstance(prefix, str) or not _GENERATION_PREFIX.fullmatch(prefix):
        raise PublicationError(f"Invalid generation prefix: {prefix!r}")
    digest = entry.get("artifactDigest")
    if digest is not None:
        if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
            raise PublicationError(f"Invalid generation artifactDigest: {digest!r}")
        if not prefix.endswith("/" + digest.removeprefix("sha256:")):
            raise PublicationError(f"Generation prefix {prefix!r} differs from artifactDigest {digest!r}")
    return prefix


def parse_external_table_members(key: str, table: Mapping, manifest_raw: bytes) -> list[dict[str, Any]]:
    """Verify and extract a split table's canonical member descriptors from its pinned ``members.json`` bytes."""
    if not is_externalized_split_table(table):
        raise PublicationError(f"{key} does not declare an externalized memberManifest")
    try:
        manifest_ref = _validate_member_manifest_ref(table["memberManifest"])
    except ValueError as exc:
        raise PublicationError(f"Invalid memberManifest reference for {key}: {exc}") from exc
    member_count = table.get("memberCount")
    if type(member_count) is not int or member_count < 1:
        raise PublicationError(f"Invalid memberCount for {key}: {member_count!r}")
    if not isinstance(manifest_raw, (bytes, bytearray)):
        raise PublicationError(f"Member manifest {manifest_ref['key']} for {key} must be bytes")
    expected_size = manifest_ref["byteSize"]
    expected_sha = manifest_ref["sha256"]
    if len(manifest_raw) > EVIDENCE_CONTROL_LIMIT or len(manifest_raw) != expected_size:
        raise PublicationError(
            f"Member manifest {manifest_ref['key']} for {key} has byteSize {len(manifest_raw)}, "
            f"expected {expected_size}"
        )
    actual_sha = "sha256:" + hashlib.sha256(manifest_raw).hexdigest()
    if actual_sha != expected_sha:
        raise PublicationError(
            f"Member manifest {manifest_ref['key']} for {key} differs from its pinned digest"
        )
    try:
        doc = json.loads(manifest_raw, object_pairs_hook=_pairs)
    except (ValueError, UnicodeDecodeError) as exc:
        raise PublicationError(f"Member manifest {manifest_ref['key']} for {key} is not valid JSON") from exc
    if (
        not isinstance(doc, dict)
        or doc.get("format") != "spicy-artifact-members"
        or doc.get("formatVersion") != "1.0"
        or not isinstance(doc.get("members"), list)
    ):
        raise PublicationError(f"Member manifest {manifest_ref['key']} for {key} has an unsupported format")
    resolved: list[dict[str, Any]] = []
    try:
        for item in doc["members"]:
            if not isinstance(item, Mapping):
                raise ValueError("malformed manifest member")
            if item.get("role") != "table":
                continue
            obj_key = item.get("objectKey")
            if not isinstance(obj_key, str) or obj_key == "etl_receipts.parquet":
                continue
            if member_table(obj_key) != key:
                continue
            rows = item.get("recordCount")
            byte_size = item.get("byteSize")
            sha = item.get("sha256")
            if type(rows) is not int or type(byte_size) is not int or not isinstance(sha, str):
                raise ValueError("invalid manifest member counts or digest")
            resolved.append({
                "key": obj_key,
                "sha256": sha,
                "byteSize": byte_size,
                "rows": rows,
                "partition": member_partition(obj_key),
            })
        resolved.sort(key=lambda m: m["key"])
        if len(resolved) != member_count:
            raise ValueError(
                f"resolved {len(resolved)} member(s), expected memberCount {member_count}"
            )
        _split_table(
            key,
            {
                "byteSize": table["byteSize"],
                "rows": table["rows"],
                "columns": table["columns"],
                "partitionColumns": table["partitionColumns"],
                "members": resolved,
            },
        )
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise PublicationError(f"Invalid externalized member manifest for {key}: {exc}") from exc
    return resolved


def _read_local_manifest_file(path: Path, expected_size: int) -> bytes:
    if type(expected_size) is not int or expected_size < 1 or expected_size > EVIDENCE_CONTROL_LIMIT:
        raise PublicationError(f"Invalid expected byteSize for local member manifest {path}: {expected_size!r}")
    if path.is_symlink() or not path.is_file():
        raise PublicationError(f"Local member manifest is missing or a symlink: {path}")
    size = path.stat().st_size
    if size > EVIDENCE_CONTROL_LIMIT or size != expected_size:
        raise PublicationError(f"Local member manifest {path} has byteSize {size}, expected {expected_size}")
    return path.read_bytes()


def _load_manifest_bytes(
    entry: Mapping,
    manifest_ref: Mapping,
    *,
    base_url: str | None = None,
    client=None,
    bucket: str | None = None,
    local_root: Path | None = None,
    generation_dir: Path | None = None,
    fetch_manifest: Callable[[str, Mapping], bytes] | None = None,
    manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> bytes:
    prefix = _validate_generation_prefix(entry)
    try:
        validated_ref = _validate_member_manifest_ref(manifest_ref)
    except ValueError as exc:
        raise PublicationError(f"Invalid memberManifest reference under {prefix}: {exc}") from exc
    manifest_key = validated_ref["key"]
    remote_key = f"{prefix}/{manifest_key}"
    expected_sha = validated_ref["sha256"]
    expected_size = validated_ref["byteSize"]
    cache_key = (remote_key, expected_sha)
    if manifest_cache is not None:
        cached = manifest_cache.get(cache_key)
        if cached is not None:
            return cached
    raw: bytes | None = None
    if fetch_manifest is not None:
        raw = fetch_manifest(remote_key, validated_ref)
    elif generation_dir is not None and (generation_dir / manifest_key).exists():
        raw = _read_local_manifest_file(generation_dir / manifest_key, expected_size)
    elif local_root is not None and (local_root / remote_key).exists():
        raw = _read_local_manifest_file(local_root / remote_key, expected_size)
    elif client is not None and bucket is not None:
        stored = _get_bounded(client, bucket, remote_key, limit=EVIDENCE_CONTROL_LIMIT)
        if stored is None:
            raise PublicationError(f"Stored member manifest is missing: {remote_key}")
        raw = stored[0]
    elif base_url is not None:
        raw = _bounded_get(
            f"{base_url.rstrip('/')}/{remote_key}",
            allow_missing=False,
            limit=EVIDENCE_CONTROL_LIMIT,
        )
    elif local_root is not None:
        raise PublicationError(
            f"Externalized memberManifest {remote_key!r} was not found under {local_root}; "
            "pass --prior-root pointing to cached prior generation manifests or hydrate the saved index"
        )
    else:
        raise PublicationError(
            f"Table references externalized memberManifest {remote_key!r}; "
            "pass base_url, client/bucket, local_root, or fetch_manifest to resolve its members"
        )
    if (
        not isinstance(raw, (bytes, bytearray))
        or len(raw) > EVIDENCE_CONTROL_LIMIT
        or len(raw) != expected_size
        or "sha256:" + hashlib.sha256(raw).hexdigest() != expected_sha
    ):
        raise PublicationError(f"Member manifest {remote_key} differs from its pinned digest or byteSize")
    raw_bytes = bytes(raw)
    if manifest_cache is not None:
        manifest_cache[cache_key] = raw_bytes
    return raw_bytes


def _infer_base_url(index: Mapping | None, family: str, entry: Mapping) -> str | None:
    if isinstance(index, PublicationIndex) and index.base_url:
        return index.base_url
    held = _snapshot.get()
    if held is not None:
        snap_base, snap_index = held
        if snap_index is index or (
            isinstance(snap_index, Mapping)
            and snap_index.get("families", {}).get(family, {}).get("artifactDigest") == entry.get("artifactDigest")
        ):
            return snap_base
    return None


def resolve_table_member_descriptors(
    entry: Mapping,
    key: str,
    *,
    base_url: str | None = None,
    client=None,
    bucket: str | None = None,
    local_root: Path | None = None,
    generation_dir: Path | None = None,
    fetch_manifest: Callable[[str, Mapping], bytes] | None = None,
    manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> list[dict[str, Any]]:
    """Resolve canonical member dicts for ``key`` in family ``entry`` (single-file, inline split, or externalized)."""
    table = entry["tables"][key]
    if "members" in table:
        return list(table["members"])
    if is_externalized_split_table(table):
        raw = _load_manifest_bytes(
            entry,
            table["memberManifest"],
            base_url=base_url,
            client=client,
            bucket=bucket,
            local_root=local_root,
            generation_dir=generation_dir,
            fetch_manifest=fetch_manifest,
            manifest_cache=manifest_cache,
        )
        return parse_external_table_members(key, table, raw)
    return [{"key": key, **table}]


def hydrate_index(
    index: Mapping,
    *,
    tables: Iterable[str] | None = None,
    base_url: str | None = None,
    client=None,
    bucket: str | None = None,
    local_root: Path | None = None,
    fetch_manifest: Callable[[str, Mapping], bytes] | None = None,
    manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> dict:
    """Return a deep copy of ``index`` with externalized split tables hydrated into inline ``members`` lists.

    When ``tables`` is given (table names with or without ``.parquet``), only those tables are hydrated.
    """
    selected = (
        {name if name.endswith(".parquet") else f"{name}.parquet" for name in tables}
        if tables is not None
        else None
    )
    hydrated = deepcopy(dict(index))
    cache = {} if manifest_cache is None else manifest_cache
    for family, entry in hydrated.get("families", {}).items():
        inferred_base = base_url if base_url is not None else _infer_base_url(index, family, entry)
        for key, table in list(entry.get("tables", {}).items()):
            if selected is not None and key not in selected:
                continue
            if not is_externalized_split_table(table):
                continue
            members = resolve_table_member_descriptors(
                entry,
                key,
                base_url=inferred_base,
                client=client,
                bucket=bucket,
                local_root=local_root,
                fetch_manifest=fetch_manifest,
                manifest_cache=cache,
            )
            entry["tables"][key] = {
                "byteSize": table["byteSize"],
                "rows": table["rows"],
                "columns": table["columns"],
                "partitionColumns": table["partitionColumns"],
                "members": members,
            }
    return hydrated


def validate_partition_budget(
    key: str,
    member_count: int,
    byte_size: int,
    *,
    prior: Mapping | None = None,
    max_members: int = MAX_TABLE_MEMBERS,
    allow_over_partition: bool = False,
) -> None:
    """Enforce the coarse partition budget (<=50 members/table; target ~250-500 MiB shards).

    Newly published tables, newly partitioned tables (single-file -> split), and tables
    crossing above ``max_members`` are hard-gated unless ``allow_over_partition=True``.
    Existing live tables already published above ``max_members`` (for example, 31 GiB
    ``court_opinion_texts.parquet`` at 77 ~402 MiB shards) are grandfathered at or below
    their prior member count with a warning, while growing past that prior count still
    requires explicit opt-in.
    """
    if type(max_members) is not int or max_members < 1:
        raise ValueError("max_members must be a positive integer")
    if allow_over_partition or member_count <= max_members:
        return
    avg_mib = (byte_size / member_count / (1024 * 1024)) if member_count > 0 else 0.0
    prior_count = table_member_count(prior) if (prior is not None and is_split_table(prior)) else None
    if prior_count is not None and prior_count > max_members and member_count <= prior_count:
        logger.warning(
            "publication: {} has {} partition members (exceeds <= {} budget, avg {:.1f} MiB/shard); "
            "grandfathered at or below prior count of {} members",
            key, member_count, max_members, avg_mib, prior_count,
        )
        return
    min_mib = TARGET_PARTITION_SHARD_MIN_BYTES // (1024 * 1024)
    max_mib = TARGET_PARTITION_SHARD_MAX_BYTES // (1024 * 1024)
    guidance = (
        f"Target coarse ~{min_mib}-{max_mib} MiB shards (e.g. partition by year/block/fiscal year instead of "
        f"quarter/filing) or compact into a single Parquet file; pass allow_over_partition_tables={{{key!r}}} / "
        f"--allow-over-partition-table {key} only when multi-tens-of-GiB volume legitimately requires "
        f">{max_members} shards."
    )
    if prior_count is not None and prior_count > max_members:
        raise PublicationError(
            f"Refusing to grow grandfathered over-partitioned table {key} from {prior_count} to "
            f"{member_count} members (budget <= {max_members} members/table; avg shard {avg_mib:.1f} MiB). "
            + guidance
        )
    raise PublicationError(
        f"Refusing to publish {key} with {member_count} partition members "
        f"(exceeds coarse partition budget of <= {max_members} members/table; avg shard {avg_mib:.1f} MiB). "
        + guidance
    )


def table_members(
    index: Mapping,
    key: str,
    *,
    base_url: str | None = None,
    client=None,
    bucket: str | None = None,
    local_root: Path | None = None,
    generation_dir: Path | None = None,
    fetch_manifest: Callable[[str, Mapping], bytes] | None = None,
    manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> tuple[Member, ...]:
    """Every file of table ``key``, in index order; one unpinned member at the bare key when no family publishes it.

    Transparently resolves single-file tables, legacy inline ``members`` lists, and externalized
    ``memberManifest`` references. The bare-key fallback is what keeps legacy table URLs readable.
    """
    owner = table_owner(index, key)
    if owner is None:
        return (Member(key, None, None, None),)
    family, entry = owner
    prefix = entry["prefix"]
    effective_base = base_url if base_url is not None else _infer_base_url(index, family, entry)
    resolved = resolve_table_member_descriptors(
        entry,
        key,
        base_url=effective_base,
        client=client,
        bucket=bucket,
        local_root=local_root,
        generation_dir=generation_dir,
        fetch_manifest=fetch_manifest,
        manifest_cache=manifest_cache,
    )
    return tuple(Member(f"{prefix}/{m['key']}", m["sha256"], m["byteSize"], m["rows"]) for m in resolved)


def table_descriptor(index: Mapping, key: str) -> dict | None:
    """The index's descriptor for table ``key`` (rows, bytes, columns and, when split, partition metadata), or ``None``."""
    owner = table_owner(index, key)
    return None if owner is None else owner[1]["tables"][key]


def table_pin(index: Mapping, key: str) -> dict:
    """Pin a managed table, including every member of a partitioned table.

    Single-file tables retain their byte digest. A split table has no single
    byte stream: ``tableDescriptorDigest`` hashes its complete UTF-8 JSON
    descriptor with sorted keys, compact separators and unescaped Unicode.
    For legacy inline split tables this hashes every member directly; for
    externalized split tables it hashes the descriptor containing the pinned
    ``memberManifest`` SHA-256 and ``memberCount``, committing to every member
    without network I/O.
    """
    owner = table_owner(index, key)
    if owner is None:
        raise PublicationError(f"Cannot pin an unmanaged table: {key}")
    descriptor = owner[1]["tables"][key]
    if is_split_table(descriptor):
        raw = json.dumps(descriptor, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False, allow_nan=False).encode("utf-8")
        digest = {"tableDescriptorDigest": "sha256:" + hashlib.sha256(raw).hexdigest()}
    else:
        digest = {"sha256": descriptor["sha256"]}
    return {**digest, "byteSize": descriptor["byteSize"], "family": owner[0],
            "artifactDigest": owner[1]["artifactDigest"]}


def single_member(
    index: Mapping,
    key: str,
    *,
    base_url: str | None = None,
    client=None,
    bucket: str | None = None,
    local_root: Path | None = None,
    generation_dir: Path | None = None,
    fetch_manifest: Callable[[str, Mapping], bytes] | None = None,
    manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> Member:
    """The one file of table ``key``; a split table with multiple members refuses, naming the resolver its reader needs."""
    descriptor = table_descriptor(index, key)
    if descriptor is not None and table_member_count(descriptor) != 1:
        raise PublicationError(
            f"{key} is published as {table_member_count(descriptor)} files; read it through table_members"
        )
    members = table_members(
        index,
        key,
        base_url=base_url,
        client=client,
        bucket=bucket,
        local_root=local_root,
        generation_dir=generation_dir,
        fetch_manifest=fetch_manifest,
        manifest_cache=manifest_cache,
    )
    if len(members) != 1:
        raise PublicationError(f"{key} is published as {len(members)} files; read it through table_members")
    return members[0]


def table_owner(index: Mapping, key: str) -> tuple[str, Mapping] | None:
    """The family publishing ``key`` in ``index`` and its entry, or ``None`` for a legacy table."""
    return next(((name, entry) for name, entry in index["families"].items() if key in entry["tables"]), None)


def _missing(error: ClientError) -> bool:
    return error.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}


def _precondition(error: ClientError) -> bool:
    """A refused conditional write or read; S3 reports a concurrent conditional write as ``ConditionalRequestConflict``."""
    return (
        error.response.get("Error", {}).get("Code") in {"412", "PreconditionFailed", "ConditionalRequestConflict"}
        or error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 412
    )


def _invalid_range(error: ClientError) -> bool:
    return (
        error.response.get("Error", {}).get("Code") in {"416", "InvalidRange"}
        or error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 416
    )


def _is_transient_client_error(error: ClientError) -> bool:
    code = str(error.response.get("Error", {}).get("Code") or "")
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return (
        code in {"429", "500", "502", "503", "504", "SlowDown", "RequestTimeout",
                 "InternalError", "ServiceUnavailable", "Throttling"}
        or (isinstance(status, int) and _is_transient_status(status))
    )


def _is_strong_etag(etag: object) -> bool:
    return isinstance(etag, str) and etag != '""' and _STRONG_ETAG.fullmatch(etag) is not None


def _transient_s3_read_errors() -> tuple[type[BaseException], ...]:
    from http.client import IncompleteRead

    from botocore.exceptions import (
        ConnectionClosedError,
        ConnectionError as BotoConnectionError,
        IncompleteReadError,
        ReadTimeoutError,
        ResponseStreamingError,
    )
    from urllib3.exceptions import ProtocolError, ReadTimeoutError as Urllib3ReadTimeoutError

    return (
        ResponseStreamingError,
        IncompleteReadError,
        ReadTimeoutError,
        ConnectionClosedError,
        BotoConnectionError,
        ProtocolError,
        Urllib3ReadTimeoutError,
        IncompleteRead,
    )


def _stored_bytes_match(
    client,
    bucket: str,
    key: str,
    *,
    expected_size: int,
    expected_sha256: str,
) -> bool:
    """Read back a stored evidence blob in bounded ``PART_BYTES`` ranges and verify full-object size and SHA-256.

    Objects up to ``PART_BYTES`` begin with a single unranged GET (keeping 1-GET cost and compatibility with
    minimal test stores) and resume from the exact byte offset with ``Range`` and ``IfMatch`` on transient
    botocore/urllib3 stream or transport errors. Objects larger than ``PART_BYTES`` read in bounded ``PART_BYTES``
    windows pinned to one strong ``ETag`` via ``IfMatch``, resuming mid-window from the exact byte offset on
    transient errors.

    Returns ``False`` when the object is absent at byte 0 or its complete stored size/bytes differ from the
    declared content address. Raises :class:`PublicationError` on mid-read object replacement or ETag drift
    (412 / ETag mismatch / unexpected ``ContentRange`` or HTTP status), stream truncation before promised bytes,
    missing/weak ETag when a ranged continuation is required, or exhausted retries.
    """
    from botocore.exceptions import ClientError

    transient_errors = _transient_s3_read_errors()
    digest = hashlib.sha256()
    total_retries = 0
    pinned_etag: str | None = None

    def backoff_or_fail(window_retries: int, offset: int, exc: BaseException) -> None:
        if window_retries > _READ_BACK_MAX_RETRIES or total_retries > _READ_BACK_MAX_TOTAL_RETRIES:
            raise PublicationError(
                f"Stored evidence blob {key} read-back failed at byte {offset} "
                f"after {window_retries - 1} retries"
            ) from exc
        delay = min(2 ** (window_retries - 1), _TRANSIENT_MAX_BACKOFF_S)
        logger.warning(
            "Stored evidence blob {} read-back interrupted at byte {} ({}), retry {}/{}; waiting {}s",
            key, offset, type(exc).__name__, window_retries, _READ_BACK_MAX_RETRIES, delay,
        )
        time.sleep(remaining_timeout(delay))

    if expected_size == 0:
        window_retries = 0
        while True:
            checkpoint()
            try:
                response = client.get_object(Bucket=bucket, Key=key)
            except ClientError as exc:
                if _missing(exc):
                    return False
                if _is_transient_client_error(exc):
                    window_retries += 1
                    total_retries += 1
                    backoff_or_fail(window_retries, 0, exc)
                    continue
                raise
            except transient_errors as exc:
                window_retries += 1
                total_retries += 1
                backoff_or_fail(window_retries, 0, exc)
                continue
            body = response["Body"]
            try:
                content_length = response.get("ContentLength")
                if content_length is not None and content_length != 0:
                    return False
                if body.read(_READ_BACK_CHUNK):
                    return False
                return "sha256:" + digest.hexdigest() == expected_sha256
            except transient_errors as exc:
                window_retries += 1
                total_retries += 1
                backoff_or_fail(window_retries, 0, exc)
                continue
            finally:
                body.close()

    multi_range = expected_size > PART_BYTES
    offset = 0
    while offset < expected_size:
        window_end = min(offset + PART_BYTES, expected_size) - 1
        window_retries = 0
        while offset <= window_end:
            checkpoint()
            attempt_start = offset
            ranged = multi_range or attempt_start > 0
            expected_len = window_end - attempt_start + 1
            request_kwargs: dict[str, object] = {"Bucket": bucket, "Key": key}
            if ranged:
                request_kwargs["Range"] = f"bytes={attempt_start}-{window_end}"
            if pinned_etag is not None:
                request_kwargs["IfMatch"] = pinned_etag
            try:
                response = client.get_object(**request_kwargs)
            except ClientError as exc:
                if _missing(exc):
                    if attempt_start == 0 and pinned_etag is None:
                        return False
                    raise PublicationError(
                        f"Stored evidence blob {key} disappeared during read-back at byte {attempt_start}"
                    ) from exc
                if _precondition(exc):
                    raise PublicationError(
                        f"Stored evidence blob {key} changed during read-back at byte {attempt_start} "
                        f"(ETag {pinned_etag})"
                    ) from exc
                if _invalid_range(exc):
                    if attempt_start == 0 and pinned_etag is None:
                        return False
                    raise PublicationError(
                        f"Stored evidence blob {key} range became invalid during read-back at byte {attempt_start}"
                    ) from exc
                if _is_transient_client_error(exc):
                    window_retries += 1
                    total_retries += 1
                    backoff_or_fail(window_retries, offset, exc)
                    continue
                raise
            except transient_errors as exc:
                window_retries += 1
                total_retries += 1
                backoff_or_fail(window_retries, offset, exc)
                continue

            body = response["Body"]
            try:
                etag = response.get("ETag")
                if pinned_etag is None:
                    if multi_range and not _is_strong_etag(etag):
                        raise PublicationError(
                            f"Stored evidence blob {key} has no strong ETag for ranged read-back"
                        )
                    if _is_strong_etag(etag):
                        pinned_etag = etag
                elif etag != pinned_etag:
                    raise PublicationError(
                        f"Stored evidence blob {key} ETag changed during read-back "
                        f"(expected {pinned_etag!r}, got {etag!r})"
                    )

                content_length = response.get("ContentLength")
                if ranged:
                    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                    if status is not None and status != 206:
                        raise PublicationError(
                            f"Stored evidence blob {key} did not honor Range bytes={attempt_start}-{window_end} "
                            f"(HTTP {status})"
                        )
                    content_range = response.get("ContentRange")
                    expected_range = f"bytes {attempt_start}-{window_end}/{expected_size}"
                    if content_range != expected_range:
                        if attempt_start == 0 and isinstance(content_range, str):
                            match = re.fullmatch(r"bytes 0-(\d+)/(\d+)", content_range)
                            if match is not None and int(match[2]) != expected_size:
                                return False
                        raise PublicationError(
                            f"Stored evidence blob {key} returned unexpected ContentRange {content_range!r} "
                            f"(expected {expected_range!r})"
                        )
                    if content_length is not None and content_length != expected_len:
                        raise PublicationError(
                            f"Stored evidence blob {key} returned ContentLength {content_length} "
                            f"for range bytes={attempt_start}-{window_end} (expected {expected_len})"
                        )
                elif content_length is not None and content_length != expected_size:
                    return False

                read_in_attempt = 0
                while True:
                    checkpoint()
                    chunk = body.read(_READ_BACK_CHUNK)
                    if not chunk:
                        break
                    read_in_attempt += len(chunk)
                    if read_in_attempt > expected_len:
                        if not ranged and attempt_start == 0:
                            return False
                        raise PublicationError(
                            f"Stored evidence blob {key} exceeded requested range bytes={attempt_start}-{window_end}"
                        )
                    digest.update(chunk)
                    offset += len(chunk)

                if read_in_attempt < expected_len:
                    if not ranged and attempt_start == 0 and content_length is None:
                        return False
                    raise PublicationError(
                        f"Stored evidence blob {key} truncated during read-back at byte {offset} "
                        f"(expected {expected_len} bytes, got {read_in_attempt})"
                    )
            except transient_errors as exc:
                if offset > 0 and pinned_etag is None:
                    raise PublicationError(
                        f"Stored evidence blob {key} has no strong ETag to resume read-back at byte {offset}"
                    ) from exc
                window_retries += 1
                total_retries += 1
                backoff_or_fail(window_retries, offset, exc)
                continue
            finally:
                body.close()

    return (offset, "sha256:" + digest.hexdigest()) == (expected_size, expected_sha256)


def _head(client, bucket: str, key: str, **options) -> dict | None:
    """HEAD one object; only absence is ``None``, so permission and 5xx errors propagate."""
    from botocore.exceptions import ClientError

    try:
        return client.head_object(Bucket=bucket, Key=key, **options)
    except ClientError as exc:
        if _missing(exc):
            return None
        raise


def file_identity(path: Path, *, part_bytes: int = PART_BYTES) -> dict:
    """Size, SHA-256 and the S3/R2 ETag of ``path`` uploaded in ``part_bytes`` parts, in one read.

    A single-part upload's ETag is the file's MD5; a multipart one is the MD5 of
    the part MD5s plus the part count. ``_put_immutable`` uses ``PART_BYTES``;
    boto3's managed transfer uses 8 MiB parts.
    """
    with path.open("rb") as stream:
        return _stream_identity(stream, part_bytes=part_bytes)


def _stream_identity(stream, *, part_bytes: int = PART_BYTES) -> dict:
    """Measure the same upload identity for a file or a decoded central original."""
    digest = hashlib.sha256()
    parts, size = [], 0
    while chunk := stream.read(part_bytes):
        checkpoint()
        digest.update(chunk)
        size += len(chunk)
        parts.append(hashlib.md5(chunk, usedforsecurity=False).digest())
    if len(parts) <= 1:
        etag = (parts[0] if parts else hashlib.md5(b"", usedforsecurity=False).digest()).hex()
    else:
        etag = f"{hashlib.md5(b''.join(parts), usedforsecurity=False).hexdigest()}-{len(parts)}"
    return {"bytes": size, "sha256": "sha256:" + digest.hexdigest(), "etag": f'"{etag}"'}


def _get_bounded(client, bucket: str, key: str, *, limit: int = INDEX_LIMIT) -> tuple[bytes, str] | None:
    """Read a small control object and its ETag; only absence is ``None`` and oversize refuses."""
    from botocore.exceptions import ClientError

    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if _missing(exc):
            return None
        raise
    body = response["Body"]
    try:
        raw = body.read(limit + 1)
    finally:
        body.close()
    if len(raw) > limit:
        raise PublicationError(f"{key} exceeds its byte limit")
    etag = response.get("ETag")
    return raw, etag if isinstance(etag, str) else ""


def _stored_index_with_raw(client, bucket: str) -> tuple[dict, str | None, bytes | None]:
    """Read the stored publication index, its conditional-write token, and exact wire bytes.

    While the index is absent it is empty with no token, so the first write creates it. A response without an
    ETag refuses.
    """
    stored = _get_bounded(client, bucket, INDEX_V2_KEY)
    if stored is None:
        return {**empty_index(), "version": 2}, None, None
    raw, etag = stored
    if not isinstance(etag, str) or not etag:
        raise PublicationError("Publication index has no conditional-write token")
    return {**parse_index(raw), "version": 2}, etag, raw


def _stored_index(client, bucket: str) -> tuple[dict, str | None]:
    """Read the stored publication index and its conditional-write token.

    While the index is absent it is empty with no token, so the first write creates it. A response without an
    ETag refuses.
    """
    index, etag, _ = _stored_index_with_raw(client, bucket)
    return index, etag


def _put_pointer(client, bucket: str, key: str, raw: bytes, etag: str | None) -> bool:
    """Replace pointer ``key`` only if it still has ``etag`` (``None``: only if absent); ``False`` when it moved."""
    from botocore.exceptions import ClientError

    condition = {"IfMatch": etag} if etag is not None else {"IfNoneMatch": "*"}
    try:
        client.put_object(Bucket=bucket, Key=key, Body=raw, ContentType="application/json",
                          CacheControl="no-store, no-cache, must-revalidate", **condition)
    except ClientError as exc:
        if not _precondition(exc):
            raise
        return False
    return True


@dataclass(frozen=True)
class ImmutableUploadResult:
    """Identity and outcome of one conditional immutable upload.

    Evaluates truthy only when this call created the object and storage answered
    with the exact single-part or composite multipart ETag of the bytes sent.
    """

    etag: str
    sha256: str
    byte_size: int
    created: bool
    server_etag: str | None = None

    def __bool__(self) -> bool:
        return self.created and _etags_equal(self.server_etag, self.etag)


def _copy_unchanged_member(
    client,
    bucket: str,
    source_key: str,
    destination_key: str,
    *,
    check_absent: bool = True,
    source_if_match: str | None = None,
) -> str | None:
    """Copy an unchanged member server-side instead of re-uploading its bytes.

    Returns the destination object's strong ``ETag`` from ``CopyObjectResult`` when storage reports it.
    When ``check_absent`` is ``False``, the caller has already verified absence via ``_head``,
    avoiding a redundant HEAD round-trip; a concurrent ``PreconditionFailed`` when the destination now
    exists returns ``None`` so the caller's post-staging verification decides. When ``source_if_match``
    is provided, ``CopySourceIfMatch`` pins a mutable source object to that exact ETag and a source-side
    ``PreconditionFailed`` propagates loudly.
    """
    from botocore.exceptions import ClientError

    if check_absent and _head(client, bucket, destination_key) is not None:
        return None
    extra: dict[str, Any] = {}
    if source_if_match is not None:
        extra["CopySourceIfMatch"] = _quote_strong_etag(source_if_match)
    try:
        result = client.copy_object(
            Bucket=bucket,
            Key=destination_key,
            CopySource={"Bucket": bucket, "Key": source_key},
            **extra,
        )
    except ClientError as exc:
        if not check_absent and _precondition(exc):
            if source_if_match is None or _head(client, bucket, destination_key) is not None:
                return None
        raise
    if isinstance(result, Mapping):
        copy_result = result.get("CopyObjectResult")
        if isinstance(copy_result, Mapping):
            etag = copy_result.get("ETag")
            if _normalize_strong_etag(etag) is not None:
                return etag
    return None


def _create_multipart(
    client,
    bucket: str,
    key: str,
    upload_parts: Callable[[str], list[dict]],
) -> tuple[bool, str | None]:
    """Create-only multipart lifecycle: any failure aborts; a refused completion means the key already exists.

    Returns ``(created, server_etag)`` where ``created`` is ``False`` on a 412 precondition refusal.
    """
    from botocore.exceptions import ClientError

    args = {"Bucket": bucket, "Key": key}
    upload_id = client.create_multipart_upload(**args, **_IMMUTABLE_HEADERS)["UploadId"]
    completing = False
    try:
        parts = upload_parts(upload_id)
        completing = True
        response = client.complete_multipart_upload(
            **args, UploadId=upload_id, MultipartUpload={"Parts": parts}, IfNoneMatch="*",
        )
    except BaseException as exc:
        client.abort_multipart_upload(**args, UploadId=upload_id)
        if not completing or not isinstance(exc, ClientError) or not _precondition(exc):
            raise
        return False, None
    server_etag = response.get("ETag") if isinstance(response, Mapping) else None
    return True, server_etag if isinstance(server_etag, str) and server_etag else None


def _put_immutable(
    client, bucket: str, key: str, path: Path, *, sha256: str | None = None,
) -> ImmutableUploadResult:
    """Conditional creation, including parallel multipart completion for large tables.

    Every request carries Content-MD5 and no SHA-256 checksum, so storage refuses bytes
    damaged in transit. R2 refuses Content-MD5 beside a SHA-256 checksum ("You can only
    specify one non-default checksum at a time") and answers NotImplemented to a SHA-256
    checksum on UploadPart (probe, 2026-11-01). The ETag is then the whole-object MD5 or
    the composite MD5 over these parts, which a later HEAD can compare (:func:`verify_stored_member`).
    With ``sha256``, the bytes actually sent must hash to it before the object is created, so a
    content-addressed key never holds other bytes.
    """
    return _put_immutable_stream(client, bucket, key, lambda: path.open("rb"), path.stat().st_size, sha256=sha256)


def _put_immutable_stream(
    client, bucket, key, open_body, size, *, sha256=None,
) -> ImmutableUploadResult:
    """Conditional bounded upload from any supported original-byte reader.

    Computes exact SHA-256 and S3/R2 single-part or composite multipart ETag in-flight with zero
    extra I/O, parallelizing multipart ``upload_part`` calls up to ``MULTIPART_WORKERS`` with
    bounded memory. Returns :class:`ImmutableUploadResult`, which is truthy only when this call
    created the object and storage answered with our exact computed ETag.
    """
    from botocore.exceptions import ClientError

    if size > PART_BYTES * 10_000:
        raise PublicationError("Generation member exceeds the bounded multipart size")
    digest = hashlib.sha256()

    def assert_content_address() -> str:
        actual = "sha256:" + digest.hexdigest()
        if sha256 is not None and actual != sha256:
            raise PublicationError(f"Bytes sent for {key} differ from their content address")
        return actual

    if size <= PART_BYTES:
        with open_body() as stream:
            raw = stream.read(size + 1)
            if len(raw) != size:
                raise PublicationError(f"Bytes sent for {key} differ from their declared size")
        digest.update(raw)
        actual_sha = assert_content_address()
        md5_raw = hashlib.md5(raw, usedforsecurity=False).digest()
        content_md5 = base64.b64encode(md5_raw).decode()
        expected_etag = f'"{md5_raw.hex()}"'
        try:
            created = client.put_object(
                Bucket=bucket,
                Key=key,
                **_IMMUTABLE_HEADERS,
                Body=raw,
                ContentMD5=content_md5,
                ContentLength=size,
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if not _precondition(exc):
                raise
            return ImmutableUploadResult(
                etag=expected_etag, sha256=actual_sha, byte_size=size, created=False, server_etag=None,
            )
        server_etag = created.get("ETag") if isinstance(created, Mapping) else None
        return ImmutableUploadResult(
            etag=expected_etag,
            sha256=actual_sha,
            byte_size=size,
            created=True,
            server_etag=server_etag if isinstance(server_etag, str) and server_etag else None,
        )

    part_md5s: list[bytes] = []
    actual_sha_holder: list[str] = []
    planned_parts = (size + PART_BYTES - 1) // PART_BYTES
    workers = min(MULTIPART_WORKERS, max(1, planned_parts))

    def upload_parts(upload_id: str) -> list[dict]:
        def send_part(part_number: int, chunk_bytes: bytes, chunk_md5_b64: str) -> dict:
            try:
                checkpoint()
                result = client.upload_part(
                    Bucket=bucket,
                    Key=key,
                    UploadId=upload_id,
                    PartNumber=part_number,
                    Body=chunk_bytes,
                    ContentMD5=chunk_md5_b64,
                )
                return {"PartNumber": part_number, "ETag": result["ETag"]}
            finally:
                _PART_BUFFER_SEMAPHORE.release()

        parts: list[dict] = []
        in_flight = set()
        observed = 0
        part_number = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            try:
                with open_body() as stream:
                    while True:
                        while len(in_flight) >= workers:
                            done, in_flight = wait_futures(in_flight, return_when=FIRST_COMPLETED)
                            for fut in done:
                                parts.append(fut.result())
                        _PART_BUFFER_SEMAPHORE.acquire()
                        try:
                            chunk = stream.read(PART_BYTES)
                            if not chunk:
                                _PART_BUFFER_SEMAPHORE.release()
                                break
                            checkpoint()
                            observed += len(chunk)
                            if observed > size:
                                raise PublicationError(f"Bytes sent for {key} exceed their declared size")
                            part_number += 1
                            digest.update(chunk)
                            md5_raw = hashlib.md5(chunk, usedforsecurity=False).digest()
                            part_md5s.append(md5_raw)
                            md5_b64 = base64.b64encode(md5_raw).decode()
                            fut = pool.submit(send_part, part_number, chunk, md5_b64)
                        except BaseException:
                            _PART_BUFFER_SEMAPHORE.release()
                            raise
                        in_flight.add(fut)
                while in_flight:
                    done, in_flight = wait_futures(in_flight, return_when=FIRST_COMPLETED)
                    for fut in done:
                        parts.append(fut.result())
            except BaseException:
                still_running = []
                for fut in in_flight:
                    if fut.cancel():
                        _PART_BUFFER_SEMAPHORE.release()
                    else:
                        still_running.append(fut)
                if still_running:
                    wait_futures(still_running)
                raise
        if observed != size:
            raise PublicationError(f"Bytes sent for {key} differ from their declared size")
        actual_sha_holder.append(assert_content_address())
        parts.sort(key=lambda item: item["PartNumber"])
        return parts

    created, server_etag = _create_multipart(client, bucket, key, upload_parts)
    expected_etag = f'"{hashlib.md5(b"".join(part_md5s), usedforsecurity=False).hexdigest()}-{len(part_md5s)}"'
    return ImmutableUploadResult(
        etag=expected_etag,
        sha256=actual_sha_holder[0],
        byte_size=size,
        created=created,
        server_etag=server_etag,
    )


def verify_stored_member(
    client,
    bucket: str,
    member: Member,
    open_local: Callable[[], ContextManager[BinaryIO]] | None = None,
    *,
    expected_etag: str | None = None,
) -> str | None:
    """Hold one stored member to its pin by a hash storage computed itself: one HEAD, no body read.

    Returns the hash that matched: ``"sha256"``, the SHA-256 checksum the uploader sent and storage checked, or
    ``"md5"``, a single-part or supported-layout multipart ETag storage computed. ``None`` when neither is comparable
    (no checksum or ETag, or a composite hash over an unknown or different part layout):
    the caller then streams the bytes (:func:`verify_member`). A missing object, another size, a full-object checksum
    or single-part ETag that differs, or a local candidate that no longer matches its pin raises.

    When ``expected_etag`` is supplied (e.g. from :class:`ImmutableUploadResult`), a matching HEAD ETag verifies
    immediately with zero local reads and zero remote GETs.
    """
    if member.sha256 is None or member.byte_size is None:
        raise ValueError(f"Read-back needs a pinned member: {member.path}")
    head = _head(client, bucket, member.path, ChecksumMode="ENABLED")
    if head is None:
        raise RuntimeError(f"Published generation member is missing: {member.path}")
    differs = RuntimeError(f"Published generation member differs from its pin: {member.path}")
    if head["ContentLength"] != member.byte_size:
        raise differs
    checksum = head.get("ChecksumSHA256")
    etag = _normalize_strong_etag(head.get("ETag")) or ""
    if expected_etag is not None:
        wanted_etag = _normalize_strong_etag(expected_etag)
        if wanted_etag is not None:
            if etag and etag == wanted_etag:
                return "md5"
            if etag and "-" not in etag and "-" not in wanted_etag:
                raise differs
        if open_local is None:
            return None
    # The uploader puts an object of at most PART_BYTES whole, so its checksum is the SHA-256 the pin names.
    if checksum and "-" not in checksum and member.byte_size <= PART_BYTES:
        if checksum != base64.b64encode(bytes.fromhex(member.sha256.removeprefix("sha256:"))).decode():
            raise differs
        return "sha256"
    if not checksum and "-" in etag:
        count = (member.byte_size + PART_BYTES - 1) // PART_BYTES
        # The maintained uploader uses this width and at most 10,000 parts.
        # Another count/shape cannot establish that layout and must stream.
        if not 1 < count <= 10_000 or re.fullmatch(rf"[0-9a-f]{{32}}-{count}", etag) is None:
            return None
        if open_local is None:
            return None
        with open_local() as stream:
            identity = _stream_identity(stream, part_bytes=PART_BYTES)
        if identity["sha256"] != member.sha256 or identity["bytes"] != member.byte_size:
            raise RuntimeError(f"Local candidate differs from its pin: {member.path}")
        return "md5" if identity["etag"].strip('"') == etag else None
    if not checksum and not etag:
        return None
    if open_local is None:
        return None
    digest, whole_md5, parts = hashlib.sha256(), hashlib.md5(usedforsecurity=False), []
    with open_local() as stream:
        while chunk := stream.read(PART_BYTES):
            checkpoint()
            digest.update(chunk)
            if checksum:
                parts.append(hashlib.sha256(chunk).digest())
            else:
                whole_md5.update(chunk)
    if "sha256:" + digest.hexdigest() != member.sha256:
        raise RuntimeError(f"Local candidate differs from its pin: {member.path}")
    if checksum:  # composite over PART_BYTES parts; storage may omit the part-count suffix
        composite = base64.b64encode(hashlib.sha256(b"".join(parts)).digest()).decode()
        return "sha256" if checksum in (composite, f"{composite}-{len(parts)}") else None
    if etag != whole_md5.hexdigest():
        raise differs
    return "md5"


class _S3Members:
    """Rulespec storage adapter: list exact membership and stream actual bytes."""

    def __init__(self, client, bucket: str, prefix: str):
        self.client, self.bucket, self.prefix = client, bucket, prefix + "/"

    def keys(self):
        pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=self.prefix)
        for page in pages:
            for entry in page.get("Contents", []):
                yield entry["Key"][len(self.prefix) :]

    @contextmanager
    def open(self, object_key: str) -> Iterator[BinaryIO]:
        from botocore.exceptions import ClientError
        from rulespec_artifacts import MemberNotFoundError

        try:
            result = self.client.get_object(Bucket=self.bucket, Key=self.prefix + object_key)
        except ClientError as exc:
            if _missing(exc):
                raise MemberNotFoundError(object_key) from exc
            raise
        body = result["Body"]
        try:
            yield body
        finally:
            body.close()


class _EvidenceMembers:
    """Admission source for one evidence artifact whose blobs live in the shared prefix.

    Metadata members come from ``source-evidence/<digest>/``. Each
    ``blobs/sha256/<hex>`` member comes from the locally admitted copy when
    stored bytes were already shown equal to it (``trusted``, see
    :func:`publish_evidence`), and otherwise directly from the shared remote prefix.
    """

    def __init__(self, client, bucket: str, prefix: str, local, blobs: set[str], trusted: set[str]):
        self.artifact = _S3Members(client, bucket, prefix)
        self.shared = _S3Members(client, bucket, EVIDENCE_PREFIX)
        self.local, self.blobs, self.trusted = local, blobs, trusted

    def keys(self):
        yield from sorted({*self.artifact.keys(), *self.blobs})

    @contextmanager
    def open(self, object_key: str) -> Iterator[BinaryIO]:
        source = (self.local if object_key in self.trusted
                  else self.shared if object_key in self.blobs else self.artifact)
        with source.open(object_key) as stream:
            yield stream


def _verification_error(code: str, path: str, message: str):
    from rulespec_artifacts import ArtifactVerificationError, VerificationIssue

    return ArtifactVerificationError(VerificationIssue(code=code, path=path, message=message))


def _read_bounded_s3_member(source: _S3Members, key: str, *, limit: int) -> bytes:
    with source.open(key) as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise _verification_error("invalid.limit", key, f"remote control object exceeds {limit} byte limit")
    return raw


def _verify_remote_root_and_manifests(
    remote: _S3Members,
    expected_pin,
    *,
    root_limit: int = INDEX_LIMIT,
    manifest_limit: int = EVIDENCE_CONTROL_LIMIT,
) -> tuple[dict, set[str], dict[str, dict]]:
    """Verify remote artifact.json and every memberManifest via bounded GET against ``expected_pin``."""
    from rulespec_artifacts import (
        ROOT_OBJECT_KEY,
        expected_artifact_digest,
        expected_logical_id,
        parse_admitted_json,
        parse_canonical_json,
        sha256_digest,
    )

    raw_root = _read_bounded_s3_member(remote, ROOT_OBJECT_KEY, limit=root_limit)
    remote_root = parse_canonical_json(raw_root)
    if (
        not isinstance(remote_root, dict)
        or remote_root.get("artifactDigest") != expected_pin.artifact_digest
        or remote_root.get("logicalId") != expected_pin.logical_id
        or expected_artifact_digest(remote_root) != expected_pin.artifact_digest
        or expected_logical_id(remote_root) != expected_pin.logical_id
    ):
        raise _verification_error("invalid.identity", ROOT_OBJECT_KEY, "stored artifact root differs from its pin")
    manifest_keys: set[str] = set()
    declared_members: dict[str, dict] = {}
    for reference in remote_root.get("memberManifests", ()):
        manifest_key = reference["objectKey"]
        manifest_keys.add(manifest_key)
        raw_manifest = _read_bounded_s3_member(remote, manifest_key, limit=manifest_limit)
        if sha256_digest(raw_manifest) != reference["sha256"]:
            raise _verification_error("invalid.manifest", manifest_key, "stored member manifest digest mismatch")
        if "byteSize" in reference and len(raw_manifest) != reference["byteSize"]:
            raise _verification_error("invalid.manifest", manifest_key, "stored member manifest byteSize mismatch")
        manifest = parse_admitted_json(raw_manifest)
        for item in manifest.get("members", ()):
            member_key = item["objectKey"]
            if member_key in declared_members:
                raise _verification_error("invalid.manifest", member_key, "duplicate member declaration")
            declared_members[member_key] = item
    return remote_root, manifest_keys, declared_members


def _stream_verify_s3_member(remote: _S3Members, key: str, *, expected_sha256: str, expected_size: int) -> None:
    """Verify one remote member's exact byte size and SHA-256 by streaming its body."""
    digest = hashlib.sha256()
    observed = 0
    with remote.open(key) as stream:
        while chunk := stream.read(_READ_BACK_CHUNK):
            checkpoint()
            observed += len(chunk)
            if observed > expected_size:
                raise _verification_error("invalid.member-digest", key, "stored member exceeds declared byteSize")
            digest.update(chunk)
    actual_sha = "sha256:" + digest.hexdigest()
    if observed != expected_size or actual_sha != expected_sha256:
        raise _verification_error("invalid.member-digest", key, "stored member bytes differ from declared digest")


def _require_evidence_blob_limit(
    blob_sizes: Sequence[tuple[str, int]],
    *,
    max_blob_bytes: int | None = None,
    allow_large_evidence_blobs: bool = False,
) -> None:
    """Refuse publishing ``>50 MiB`` evidence blobs into R2 ``source-evidence/blobs/`` unless explicitly overridden."""
    if allow_large_evidence_blobs:
        return
    from spicy_regs.source_evidence import BULK_ARCHIVE_HASH_ONLY_BYTES, format_byte_limit

    limit = BULK_ARCHIVE_HASH_ONLY_BYTES if max_blob_bytes is None else max_blob_bytes
    if type(limit) is not int or limit < 1:
        raise ValueError("max_blob_bytes must be a positive integer")
    oversized = [(key, size) for key, size in blob_sizes if size > limit]
    if oversized:
        first_key, first_size = oversized[0]
        raise PublicationError(
            f"Refusing to publish {len(oversized)} evidence blob(s) exceeding the {format_byte_limit(limit)} "
            f"bulk archive limit (first: {first_key} at {first_size:,} bytes); rebuild with "
            "policy='hash_only' so multi-GB bulk inputs never duplicate into R2 source-evidence/blobs/ "
            "(or pass allow_large_evidence_blobs=True / --allow-large-evidence-blobs if explicitly authorized)"
        )


def publish_evidence(
    client,
    bucket: str,
    path: Path,
    artifact,
    *,
    archive_root: Path | None = None,
    verify_remote_bytes: bool = False,
    max_blob_bytes: int | None = None,
    allow_large_evidence_blobs: bool = False,
) -> None:
    """Upload one locally admitted evidence artifact and verify stored remote objects before admission.

    Blob members are content-addressed under ``source-evidence/blobs/sha256/<hex>``. By default
    (``verify_remote_bytes=False``), newly uploaded blobs — whose parts were validated server-side
    by ``Content-MD5`` + ``IfNoneMatch="*"`` and whose SHA-256 was verified in-flight — are confirmed
    via ``HEAD (ContentLength, ETag)`` without downloading multi-GB payloads back, and small metadata
    objects under ``source-evidence/<digest>/`` are verified via ``GET`` against ``artifact.pin``
    without re-hashing trusted local blobs. Pass ``verify_remote_bytes=True`` (``--deep-audit``) for
    full-body resumable ranged ``GET`` read-back and full ``admit_artifact`` verification.

    Blobs strictly larger than 50 MiB (``BULK_ARCHIVE_HASH_ONLY_BYTES``) are refused fail-closed
    unless ``allow_large_evidence_blobs=True`` so immutable bulk archives never duplicate into R2
    ``source-evidence/blobs/``.
    """
    from collections import Counter
    from rulespec_artifacts import ROOT_OBJECT_KEY, admit_artifact, iter_member_descriptors
    from spicy_regs.source_evidence import EvidenceMemberSource

    local = EvidenceMemberSource(path, archive_root=archive_root)
    prefix = f"{EVIDENCE_PREFIX}/{artifact.pin.artifact_digest.removeprefix('sha256:')}"
    declared = {member.object_key: member for member in iter_member_descriptors(artifact, local)}
    blobs, metadata = [], []
    for key in sorted(local.keys()):
        match, member = _BLOB_KEY.fullmatch(key), declared.get(key)
        if match is None or member is None:
            metadata.append(key)
            continue
        if member.sha256 != "sha256:" + match[1]:
            raise PublicationError(f"Evidence blob {key} is not addressed by its content")
        blobs.append(key)
    _require_evidence_blob_limit(
        [(key, declared[key].byte_size) for key in blobs],
        max_blob_bytes=max_blob_bytes,
        allow_large_evidence_blobs=allow_large_evidence_blobs,
    )

    def stored_bytes_match(key: str) -> bool:
        """Read the stored blob back in bounded resumable ranges; ``True`` when size and SHA-256 match."""
        member = declared[key]
        assert member.sha256 is not None
        return _stored_bytes_match(
            client,
            bucket,
            f"{EVIDENCE_PREFIX}/{key}",
            expected_size=member.byte_size,
            expected_sha256=member.sha256,
        )

    def store(key: str) -> str | None:
        """Make storage hold the blob; how its stored bytes were shown equal to the local ones, else ``None``."""
        remote = f"{EVIDENCE_PREFIX}/{key}"
        stored = _head(client, bucket, remote)
        how = "read back"
        if stored is None:
            upload = _put_immutable_stream(
                client,
                bucket,
                remote,
                lambda: local.open(key),
                declared[key].byte_size,
                sha256=declared[key].sha256,
            )
            if not verify_remote_bytes:
                after = _head(client, bucket, remote)
                if after is None or after.get("ContentLength") != declared[key].byte_size:
                    logger.warning(
                        "Stored evidence blob {} is absent or wrong length after upload; admission will refuse it", key
                    )
                    return None
                if upload and _etags_equal(after.get("ETag"), upload.etag):
                    return "verified via HEAD"
                if not upload.created and _etags_equal(after.get("ETag"), upload.etag):
                    return "already stored"
                # Fallback to bounded read-back only when storage returned no ETag or a foreign/other-width ETag.
                if stored_bytes_match(key):
                    return how
                logger.warning(
                    "Stored evidence blob {} differs from its content address; admission will refuse it", key
                )
                return None
            if upload:
                how = "created with the sent MD5 as ETag and read back"
        else:
            if stored.get("ContentLength") != declared[key].byte_size:
                if not verify_remote_bytes:
                    logger.warning(
                        "Stored evidence blob {} has ContentLength {}, expected {}; admission will refuse it",
                        key, stored.get("ContentLength"), declared[key].byte_size,
                    )
                    return None
            else:
                with local.open(key) as stream:
                    identity = _stream_identity(stream)
                if stored["ContentLength"] == identity["bytes"] and _etags_equal(stored.get("ETag"), identity["etag"]):
                    return "already stored"
        if stored_bytes_match(key):
            return how
        logger.warning("Stored evidence blob {} is absent or differs from its content address; admission will "
                       "refuse it", key)
        return None

    with ThreadPoolExecutor(max_workers=EVIDENCE_WORKERS) as pool:
        shown = dict(zip(blobs, pool.map(store, blobs), strict=True))
    if blobs:
        logger.info("Evidence blobs: {}", ", ".join(
            f"{count:,} {how or 'refused'}" for how, count in Counter(shown.values()).most_common()))
    if not verify_remote_bytes and (refused := [key for key, how in shown.items() if how is None]):
        raise _verification_error(
            "invalid.member-digest",
            refused[0],
            f"stored evidence blob(s) failed digest verification: {', '.join(refused)}",
        )
    for key in metadata:
        remote = f"{prefix}/{key}"
        expected_size = (path / key).stat().st_size
        stored = _head(client, bucket, remote)
        if stored is not None:
            if stored.get("ContentLength") != expected_size:
                raise PublicationError(
                    f"Stored evidence metadata {remote} has ContentLength "
                    f"{stored.get('ContentLength')}, expected {expected_size}"
                )
            continue
        _put_immutable(client, bucket, remote, path / key)
    if verify_remote_bytes:
        admit_artifact(
            _EvidenceMembers(client, bucket, prefix, local, set(blobs), {key for key, how in shown.items() if how}),
            expected_pin=artifact.pin,
        )
        if refused := [key for key, how in shown.items() if how is None]:
            raise PublicationError(f"Stored evidence blob(s) failed read-back: {', '.join(refused)}")
        return
    # Fast verified-metadata admission: verify every small control/metadata member remotely by GET
    # and trust each central blob already confirmed via Content-MD5 + HEAD (ContentLength, ETag).
    remote_meta = _S3Members(client, bucket, prefix)
    blob_set = set(blobs)
    remote_keys = set(remote_meta.keys())
    expected_meta = set(metadata)
    if extra := sorted(remote_keys - expected_meta):
        raise _verification_error("invalid.membership-extra", extra[0], f"undeclared evidence metadata under {prefix}")
    if missing := sorted(expected_meta - remote_keys):
        raise _verification_error("invalid.membership-missing", missing[0], f"missing evidence metadata under {prefix}")
    _, manifest_keys, remote_members = _verify_remote_root_and_manifests(remote_meta, artifact.pin)
    expected_all = {ROOT_OBJECT_KEY, *manifest_keys, *remote_members}
    actual_all = remote_keys | blob_set
    if extra_all := sorted(actual_all - expected_all):
        raise _verification_error("invalid.membership-extra", extra_all[0], "undeclared evidence member")
    if missing_all := sorted(expected_all - actual_all):
        raise _verification_error("invalid.membership-missing", missing_all[0], "missing declared evidence member")
    for member_key, item in sorted(remote_members.items()):
        if member_key in blob_set:
            if not shown.get(member_key):
                raise _verification_error("invalid.member-digest", member_key, "evidence blob was not verified")
            declared_member = declared[member_key]
            if item["sha256"] != declared_member.sha256 or item["byteSize"] != declared_member.byte_size:
                raise _verification_error("invalid.member-digest", member_key, "remote manifest disagrees with blob pin")
        else:
            _stream_verify_s3_member(
                remote_meta,
                member_key,
                expected_sha256=item["sha256"],
                expected_size=item["byteSize"],
            )


def publish_evidence_index(client, bucket: str, family: str, path: Path) -> str:
    """Create an append-only, content-addressed index of retained originals beside the shared blobs.

    ``source-evidence/indexes/<family>/<sha256>.parquet``: an existing object
    under that key already holds these bytes, so a rerun writes nothing new.
    """
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", family):
        raise PublicationError(f"Invalid evidence index family {family!r}")
    identity = file_identity(path)
    key = f"{EVIDENCE_PREFIX}/indexes/{family}/{identity['sha256'].removeprefix('sha256:')}.parquet"
    _put_immutable(client, bucket, key, path, sha256=identity["sha256"])
    stored = _head(client, bucket, key)
    if stored is None or (stored["ContentLength"], stored.get("ETag")) != (identity["bytes"], identity["etag"]):
        raise PublicationError(f"Evidence index {key} differs from its local bytes")
    return key


def publish_generation(directory: Path, *, client, bucket: str, prior_index: Mapping,
                       evidence_directories: tuple[Path, ...] = (), added_tables: frozenset[str] = frozenset(),
                       receipt_only_tables: frozenset[str] = frozenset(), exact_prior: bool = False,
                       allow_shrink_tables: frozenset[str] = frozenset(),
                       compact_tables: frozenset[str] = frozenset(),
                       allow_over_partition_tables: frozenset[str] = frozenset(),
                       allow_large_evidence_blobs: bool = False,
                       conversion_proof: NativeConversionProof | None = None, before_pointer=None,
                       verify_remote_bytes: bool = False,
                       admitted_artifact=None,
                       copy_sources: Mapping[str, str] | None = None,
                       copy_source_etags: Mapping[str, str] | None = None) -> PublishedIndex:
    """Verify/upload/verify, then compare-and-swap the publication pointer.

    Validation and conditional-write refusals preserve the current pointer.
    A transport failure after the pointer request can have an uncertain result;
    reread the index to establish whether the complete generation is current.
    ``added_tables`` is an explicit migration: the family's table set may grow by
    exactly those tables. ``receipt_only_tables`` explicitly moves processing
    tables into the shared receipt member; each must have a receipt-only policy.
    A published table stops having receipts only once its installed policy is marked
    ``subject_catalog.RECEIPTS_RETIRED``: it keeps its table and is never claimed by a receipt member again, on this
    and every other publishing path (:func:`_stage_verified_generation`).
    Prior immutable bytes remain retained. Unreferenced immutable uploads may
    remain and are safe to reuse. A pointer
    moved by another family's writer is reread and this family's entry merged
    onto it, which equals a first attempt made a moment later; a change to this
    family or its tables refuses as stale and never overwrites the other writer.
    Managed parents must also remain current on every pointer attempt.
    Input provenance and semantic quality are separate checks.
    ``exact_prior`` also holds the captured publication timestamp unchanged on every pointer retry.
    ``allow_shrink_tables`` bypasses the byte-size check and, for tables in ``ROW_CONSERVED_TABLES``,
    the row-count shrink check for the exact table keys named.
    ``allow_over_partition_tables`` explicitly overrides the coarse ``<=50`` member/table budget
    for the exact table keys named (intended only for genuinely multi-tens-of-GiB tables).
    ``conversion_proof`` replaces the byte-size heuristic only for original tables
    completely restored by this native-conversion invocation; it also requires the exact prior on every retry.
    ``before_pointer`` runs after immutable staging and before the timestamp on each pointer attempt. A callback
    exception preserves the current pointer. Callers that pause for an observer should make their gate one-shot.
    ``verify_remote_bytes=True`` opts into full-body S3 read-back (``--deep-audit``); by default staged
    members are verified by per-part ``Content-MD5`` + ``HEAD (ContentLength, ETag)`` while small control files
    are verified by ``GET``.
    """
    from rulespec_artifacts import LocalMemberSource
    from spicy_regs.generations import admit_generation_for_publication, verify_admitted_local_states

    if admitted_artifact is not None and not verify_remote_bytes:
        verify_admitted_local_states(directory, admitted_artifact)
        artifact = admitted_artifact
    else:
        artifact = admit_generation_for_publication(directory, verify_pages=verify_remote_bytes)
    return _publish_verified_generation(
        artifact, LocalMemberSource(directory), client=client, bucket=bucket, prior_index=prior_index,
        evidence_directories=evidence_directories, added_tables=added_tables, receipt_only_tables=receipt_only_tables,
        allow_shrink_tables=allow_shrink_tables, compact_tables=compact_tables,
        allow_over_partition_tables=allow_over_partition_tables,
        allow_large_evidence_blobs=allow_large_evidence_blobs,
        exact_prior=exact_prior, conversion_proof=conversion_proof, before_pointer=before_pointer, local=directory,
        upload_member=lambda prefix, key: _put_immutable(client, bucket, prefix + "/" + key, directory / key),
        verify_remote_bytes=verify_remote_bytes,
        copy_sources=copy_sources,
        copy_source_etags=copy_source_etags,
    )


#: Opt-in local mirror root (the operator's ``corpora/spicyregs/output/publication``); unset in CI.
PUBLICATION_MIRROR = "SPICYGOV_PUBLICATION_MIRROR"
_ROOT_FILES = ("artifact.json", "members.json")
SNAPSHOT_DIRECTORY = "publication.v2"  # content-addressed copies of the pointer under a mirror root


def generation_files(
    entry: Mapping,
    *,
    base_url: str | None = None,
    client=None,
    bucket: str | None = None,
    local_root: Path | None = None,
    generation_dir: Path | None = None,
    fetch_manifest: Callable[[str, Mapping], bytes] | None = None,
    manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> dict[str, Member]:
    """Every file under a published family entry's generation prefix, by key.

    The tables' members and the receipt member carry their pins; the artifact root and member list
    are unpinned here (``artifactDigest`` pins the root). This is the key set ``_stage_verified_generation`` uploads.
    """
    prefix = entry["prefix"]
    files = {name: Member(f"{prefix}/{name}", None, None, None) for name in _ROOT_FILES}
    cache = {} if manifest_cache is None else manifest_cache
    described = [
        m
        for key in entry["tables"]
        for m in resolve_table_member_descriptors(
            entry,
            key,
            base_url=base_url,
            client=client,
            bucket=bucket,
            local_root=local_root,
            generation_dir=generation_dir,
            fetch_manifest=fetch_manifest,
            manifest_cache=cache,
        )
    ]
    if receipt := entry.get("etlReceipts"):
        described.append(receipt)
    for m in described:
        files[m["key"]] = Member(f"{prefix}/{m['key']}", m["sha256"], m["byteSize"], m.get("rows"))
    return files


def mirror_generation(root: Path, entry: Mapping, *, local: Path | None = None,
                      base_url: str | None = None) -> dict[str, int]:
    """Place one published generation under ``root`` in the R2 key layout, ``<root>/<prefix>/<key>``; return counts.

    A file already present at its pinned size is kept without rehashing: the prefix is content-addressed and this
    function, like the sync it replaces, only ever renames a checked file into place. Otherwise a key held in
    ``local`` is cloned (copy-on-write ``cp -c`` on APFS, a byte copy elsewhere; never a hardlink, so a later edit of
    the build directory cannot reach the mirror), and any other key is fetched from ``base_url`` by ``fetch_member``,
    which checks it against its pin. With neither, the key is counted ``missing``. The artifact root is then checked
    against the entry's ``artifactDigest``.
    """
    counts = {"kept": 0, "cloned": 0, "fetched": 0, "missing": 0}

    def _mirror_one(key: str, member: Member) -> None:
        target = root / member.path
        if _mirrored(target, member):
            counts["kept"] += 1
        elif local is not None and (local / key).is_file():
            _clone_into(local / key, target, member.byte_size)
            counts["cloned"] += 1
        elif base_url is not None:
            target.parent.mkdir(parents=True, exist_ok=True)
            if fetch_member(base_url, member, target) is False:
                raise PublicationError(f"{member.path} is absent from {base_url}")
            counts["fetched"] += 1
        else:
            counts["missing"] += 1

    resolved_files = generation_files(entry, generation_dir=local, local_root=root, base_url=base_url)
    for key, member in sorted(resolved_files.items()):
        _mirror_one(key, member)
    for key, (_, cp_member) in sorted(_local_checkpoint_members(root, entry).items()):
        _mirror_one(key, cp_member)
    return counts


def _local_checkpoint_members(root: Path, entry: Mapping) -> dict[str, tuple[dict, Member]]:
    """Return pinned internal checkpoint members when ``root`` holds ``entry``'s verified root and manifests."""
    held = root / entry["prefix"] / "artifact.json"
    if not held.is_file():
        return {}
    parsed_root = family_root(held.read_bytes(), entry)
    if not parsed_root.get("spec", {}).get("processingCheckpoints"):
        return {}
    from rulespec_artifacts import parse_admitted_json, sha256_digest, validate_object_key

    manifest_members: list[dict] = []
    for ref in parsed_root.get("memberManifests", ()):
        m_key = validate_object_key(ref["objectKey"], path="memberManifests.objectKey")
        m_path = root / entry["prefix"] / m_key
        if not m_path.is_file():
            return {}
        raw = m_path.read_bytes()
        if sha256_digest(raw) != ref["sha256"]:
            raise PublicationError(f"Mirrored manifest {m_key} differs from its pin")
        manifest_members.extend(parse_admitted_json(raw).get("members", ()))
    if not manifest_members:
        return {}
    return family_checkpoint_members(parsed_root, manifest_members, entry)


def _mirrored(target: Path, member: Member) -> bool:
    """``target`` holds ``member`` as far as the mirror checks: present, at its pinned size when it has one."""
    return target.is_file() and (member.byte_size is None or target.stat().st_size == member.byte_size)


def mirror_absent_bytes(root: Path, entry: Mapping, *, base_url: str | None = None) -> int:
    """The pinned bytes ``mirror_generation`` would still have to write under ``root`` for ``entry``."""
    all_members = list(generation_files(entry, local_root=root, base_url=base_url).values())
    try:
        all_members.extend(cp_member for _, cp_member in _local_checkpoint_members(root, entry).values())
    except PublicationError:
        pass
    return sum(member.byte_size or 0 for member in all_members if not _mirrored(root / member.path, member))


def prune_superseded(root: Path, entry: Mapping) -> list[Path]:
    """Delete every other generation of ``entry``'s family under ``root``; return what was removed.

    The mirror's retention rule: it holds the selected generation per family and nothing older. R2 keeps every
    published generation (``restore_family`` rolls back there), so a superseded local copy is only disk.
    """
    import shutil

    selected = root / entry["prefix"]
    removed = [path for path in sorted(selected.parent.iterdir())
               if path != selected and path.is_dir() and re.fullmatch(r"[0-9a-f]{64}", path.name)]
    for path in removed:
        shutil.rmtree(path)
    return removed


def mirror_index(root: Path, raw: bytes) -> Path:
    """Keep the publication pointer ``raw`` that selects the mirrored generations as a content-addressed snapshot.

    The snapshot is ``<root>/publication.v2/<sha256 of raw>.json``, the exact bytes stored at ``INDEX_V2_KEY``, so a
    mirrored generation can be traced to the selection that named it. Written once (an existing name already holds
    these bytes) and renamed into place; ``<root>/publication.v2.json`` itself is never rewritten here, because a
    mirror can lag the live pointer.
    """
    parse_index(raw)
    target = root / SNAPSHOT_DIRECTORY / f"{hashlib.sha256(raw).hexdigest()}.json"
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        temporary.write_bytes(raw)
        temporary.replace(target)
    return target


class PublishedIndex(dict):
    """The index a publish wrote; ``mirror`` reports the opt-in local mirror (``None`` when it is not configured).

    A ``dict`` so every caller that reads, copies or serializes the index is unchanged; the report is an attribute,
    so it never enters a serialized index.
    """

    mirror: dict | None = None
    catalog_refresh_request: dict | None = None
    member_etags: dict[str, str] | None = None


def _published(
    index: dict,
    raw: bytes,
    family: str,
    local: Path | None,
    *,
    member_etags: dict[str, str] | None = None,
) -> PublishedIndex:
    from spicy_regs.catalog_refresh_request import notify

    result = PublishedIndex(index)
    result.mirror = _mirror_published(index, raw, family, local)
    result.catalog_refresh_request = notify("publication-complete", {
        "family":family,"publicationSha256":"sha256:"+hashlib.sha256(raw).hexdigest(),
        "artifactDigest":index["families"][family]["artifactDigest"],
    })
    result.member_etags = dict(member_etags) if member_etags is not None else None
    return result


def _mirror_published(index: Mapping, raw: bytes, family: str, local: Path | None) -> dict | None:
    """After the pointer moved, mirror ``family``'s generation and the pointer when ``PUBLICATION_MIRROR`` is set.

    Never raises: the publish has already succeeded, so a failure is logged and returned as ``error`` (the caller's
    exit status is unchanged) and left to ``spicy-regs mirror``, which also brings in generations published
    elsewhere (CI) and keys a remote promotion never held locally.
    """
    if not (root := os.environ.get(PUBLICATION_MIRROR)):
        return None
    target = Path(root).expanduser().resolve()
    entry = index["families"][family]
    outcome: dict = {"root": str(target), "prefix": entry["prefix"]}
    try:
        outcome |= mirror_generation(target, entry, local=local)
        outcome["snapshot"] = str(mirror_index(target, raw).relative_to(target))
    except Exception as error:
        logger.warning("publication: {} is published but its local mirror failed: {!r}", entry["prefix"], error)
        return outcome | {"error": f"{type(error).__name__}: {error}"}
    logger.info("publication: mirrored {} under {}: {}", entry["prefix"], target, outcome)
    if outcome["missing"]:
        logger.warning("publication: {} file(s) of {} are not held locally; run `spicy-regs mirror {} --family {}`",
                       outcome["missing"], entry["prefix"], target, family)
    return outcome


def _clone_into(source: Path, target: Path, size: int | None) -> None:
    import shutil
    import subprocess
    import sys

    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        if sys.platform != "darwin" or subprocess.run(["cp", "-c", str(source), str(temporary)],
                                                      capture_output=True).returncode != 0:
            shutil.copyfile(source, temporary)
        if temporary.stat().st_size != (source.stat().st_size if size is None else size):
            raise PublicationError(f"Mirror copy of {source.name} is incomplete")
        temporary.replace(target)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


#: Byte floor for a table that kept its rows and columns, as a fraction of its prior. Measured on fec_committees:
#: a writer's layout change alone left 0.392 (0.295 had it been one row group); within one layout, every value
#: but the key nulled leaves 0.163, and every string but the key emptied leaves 0.371, above this floor.
_KEPT_ROWS_MIN_RATIO = 0.2
#: Byte floor for the single transition publish of a recorded policy migration that retires columns while
#: keeping every partition's rows and every surviving column's type (e.g. ss-ewbj dropping bulky repeated JSON
#: columns cut scorecard_item_links from 4.2 MB to 0.8 MB, ratio 0.189, with all 47,419 rows preserved).
_RETIRED_COLUMNS_MIN_RATIO = 0.05


def _generation_scoped_tables() -> frozenset[str]:
    """Tables that describe only the generation holding them: its producer members, their footers and conversions.

    Their size follows the writer that produced the members, not the amount of data: DuckDB's merge writes no
    ``ARROW:schema`` footer, a pyarrow writer writes one the size of the schema's field metadata (49,720 bytes for
    ``document_citations``), and the recorded footers halved this table on 2026-10-14 (ratio 0.461) with every
    row and checkpoint intact. A byte-size guard against the previous generation cannot see data loss in them.
    """
    from spicy_regs.navigation_read_outcomes import FILE_TABLES

    return frozenset(name + ".parquet" for name in FILE_TABLES.values())


ROW_CONSERVED_TABLES: frozenset[str] = frozenset({"dockets.parquet"})
"""Tables that must keep at least as many rows as the selected prior."""


@dataclass(frozen=True)
class RowShrink:
    """A reviewed row-count floor that applies to a specific prior artifact digest."""

    reason: str
    min_rows: int
    prior_digest: str | None = None

    def __post_init__(self) -> None:
        if not self.reason.strip():
            raise ValueError("RowShrink requires a review reason")
        if self.prior_digest is not None and not _DIGEST.fullmatch(self.prior_digest):
            raise ValueError("RowShrink requires a valid prior artifact digest")
        if self.min_rows < 0:
            raise ValueError("RowShrink requires a nonnegative row floor")


#: Reviewed exceptions for tables in ROW_CONSERVED_TABLES.
ROW_SHRINK_ALLOWED: dict[str, RowShrink] = {}


def _assert_rows_conserved(
    key: str,
    table: Mapping,
    prior: Mapping | None,
    *,
    prior_digest: str | None = None,
    allow_shrink: bool = False,
) -> None:
    """Refuse a net row loss on a conserved table unless an explicit override covers it."""
    if key not in ROW_CONSERVED_TABLES or prior is None:
        return
    held, rows = prior.get("rows"), table.get("rows")
    if held is None or rows is None or rows >= held:
        return
    if allow_shrink:
        logger.warning("{}: {:,} rows against {:,} in its prior, overridden via allow_shrink_tables", key, rows, held)
        return
    allowed = ROW_SHRINK_ALLOWED.get(key)
    if (
        allowed is not None
        and prior_digest is not None
        and allowed.prior_digest == prior_digest
        and rows >= allowed.min_rows
    ):
        logger.warning("{}: {:,} rows against {:,} in its prior, reviewed: {}", key, rows, held, allowed.reason)
        return
    raise PublicationError(
        f"{key} would fall from {held:,} rows to {rows:,}. "
        f"Review a ROW_SHRINK_ALLOWED entry for prior artifactDigest {prior_digest}"
    )


def _require_receipt_archive_pins(family: str, live: str, datasets) -> None:
    """Refuse the first generation without a retired table's receipts until the docs pin the one they live in.

    That is the family's current generation, the last with receipts: weekly retention deletes it within days unless
    docs/pins/receipt-archive.json cites it (generation_retention). The file is read through retention's own reader
    from the checkout the publishing job runs in; an install without docs/ cannot publish a retirement.
    """
    from spicy_regs import generation_retention

    if not generation_retention.RECEIPT_ARCHIVE.is_file():
        raise PublicationError(f"Cannot check the receipt archive pins: {generation_retention.RECEIPT_ARCHIVE} is not "
                               "readable here; publish a retirement from a spicy-regs checkout")
    pins = generation_retention.receipt_archive_pins()
    for name in sorted(datasets):
        pin = pins.get(name, {})
        if pin.get("artifactDigest") != live or pin.get("family") != family:
            raise PublicationError(
                f"{name} leaves its receipts in {family} generation {live}, but docs/pins/receipt-archive.json pins "
                f"{pin.get('family')} {pin.get('artifactDigest')}: pin the live generation before this publish "
                f"(scripts/pin_receipt_archive.py {family})")


def require_live_receipt_pins(index: dict, datasets) -> None:
    """Refuse at a run's start, before any work, a publish :func:`_require_receipt_archive_pins` would refuse at its end.

    For each of ``datasets`` whose receipts are retired and whose live family still lists them (its first
    receipts-free publication is still to come), the pin must name that live generation. A sweep republishes some
    such families after every batch, so a pin written before the merge can be overtaken by a run on the old code.
    """
    from spicy_regs.subject_catalog import retired_receipt_datasets

    for name in sorted(set(datasets) & retired_receipt_datasets()):
        owner = next(
            (
                (family, entry)
                for family, entry in index["families"].items()
                if name in entry.get("etlReceipts", {}).get("datasets", ())
            ),
            None,
        )
        if owner is not None:
            _require_receipt_archive_pins(owner[0], owner[1]["artifactDigest"], [name])


def preflight_receipt_cutover(
    datasets: Iterable[str],
    *,
    public_url: str | None = None,
    offline: bool = False,
    read_snapshot: Mapping | None = None,
) -> None:
    """Check receipt archive pins before preparing a manual build.

    When ``offline`` is True (or ``public_url`` is explicitly blank), check only an
    explicitly supplied ``read_snapshot`` without network I/O; actual publication
    still enforces live archive pins against R2. Otherwise check the live index at
    ``public_url``, ``R2_PUBLIC_URL``, or ``VERIFIED_PUBLIC_URL``.
    """
    from spicy_regs.public_url import resolve_r2_base_url
    from spicy_regs.sources.r2 import VERIFIED_PUBLIC_URL

    if offline or (public_url is not None and not public_url.strip()):
        if read_snapshot is not None:
            require_live_receipt_pins(dict(read_snapshot), datasets)
        return
    # A captured read snapshot can be older than the receipt generation the publisher must archive.
    base = resolve_r2_base_url(public_url or os.getenv("R2_PUBLIC_URL") or VERIFIED_PUBLIC_URL)
    require_live_receipt_pins(load_index(base), datasets)


def _member_byte_size(source, key: str) -> int:
    """Measure exact byte size of an artifact root/manifest member from ``source``."""
    with source.open(key) as stream:
        size = 0
        while chunk := stream.read(_READ_BACK_CHUNK):
            size += len(chunk)
        return size


def _verify_compacted_table_partitions(
    generation_dir: Path | None,
    key: str,
    table: Mapping,
    prior: Mapping,
) -> None:
    """Verify an explicit split-to-single-file compaction kept every prior column, row, and partition."""
    if table["columns"] != prior["columns"]:
        raise PublicationError(f"Compacted {key} columns differ from its prior generation")
    if table["rows"] < prior["rows"] or table["byteSize"] <= 0:
        raise PublicationError(
            f"Compacted {key} cannot lose rows or be empty "
            f"({table['rows']} rows vs prior {prior['rows']}, {table['byteSize']} bytes)"
        )
    if generation_dir is None:
        raise PublicationError(f"Compacted {key} requires a local generation directory to verify prior partitions")
    if key != Path(key).name or key in {"", ".", ".."}:
        raise PublicationError(f"Compacted table key {key!r} must be a single file name")
    resolved_root = generation_dir.resolve()
    parquet_path = generation_dir / key
    if (
        parquet_path.is_symlink()
        or not parquet_path.is_file()
        or not parquet_path.resolve().is_relative_to(resolved_root)
    ):
        raise PublicationError(f"Compacted {key} is missing its single-file Parquet output")
    prior_partitions = _partition_rows(prior)
    if not prior_partitions:
        return
    import duckdb

    part_cols = prior["partitionColumns"]
    quoted = ", ".join('CAST("' + col.replace('"', '""') + '" AS VARCHAR)' for col in part_cols)
    group_by = ", ".join(str(idx) for idx in range(1, len(part_cols) + 1))
    try:
        with duckdb.connect() as con:
            rows = con.execute(
                f"SELECT {quoted}, COUNT(*) FROM read_parquet(?, hive_partitioning = false) GROUP BY {group_by}",
                [str(parquet_path)],
            ).fetchall()
    except duckdb.Error as exc:
        raise PublicationError(f"Compacted {key} could not be read as Parquet: {exc}") from exc
    actual_partitions: dict[tuple[tuple[str, str], ...], int] = {}
    for row in rows:
        part_key = tuple(sorted(zip(part_cols, row[:-1], strict=True)))
        actual_partitions[part_key] = int(row[-1])
    missing_or_shrunk = [
        "/".join(f"{c}={dict(p)[c]}" for c in part_cols)
        + f" (prior={prior_count}, compacted={actual_partitions.get(p, 0)})"
        for p, prior_count in sorted(prior_partitions.items())
        if actual_partitions.get(p, 0) < prior_count
    ]
    if missing_or_shrunk:
        raise PublicationError(
            f"Compacted {key} lost or shrank prior partitions: " + ", ".join(missing_or_shrunk[:10])
        )


def _validate_generation_staging_gates(
    artifact,
    members: list,
    *,
    index: dict,
    client=None,
    bucket: str | None = None,
    generation_dir: Path | None = None,
    added_tables: frozenset[str] = frozenset(),
    receipt_only_tables: frozenset[str] = frozenset(),
    allow_shrink_tables: frozenset[str] = frozenset(),
    compact_tables: frozenset[str] = frozenset(),
    allow_over_partition_tables: frozenset[str] = frozenset(),
    conversion_proof: NativeConversionProof | None = None,
    _verified_replacement_tables: frozenset[str] = frozenset(),
    prior_base_url: str | None = None,
    prior_local_root: Path | None = None,
    prior_manifest_cache: MutableMapping[tuple[str, str], bytes] | None = None,
) -> tuple[dict, str, dict | None]:
    """Run every publication gate (status, policies, parents, partitions, shrink, membership, receipts, index merge).

    Shared by live staging (:func:`_stage_verified_generation`) and metadata-only dry-runs so both enforce
    identical rules without duplicating guard logic.
    """
    from spicy_regs.etl_policy_registry import installed_policies, require_registered_receipts
    from spicy_regs.processing_checkpoints import CHECKPOINT_ROLE, KIND_SOURCE_COLUMNS, uses_source_columns_checkpoint
    from spicy_regs.sources.r2 import _assert_upload_safe, _get_remote_size
    from spicy_regs.subject_catalog import retired_receipt_datasets, shared_receipt_logs

    if artifact.root["spec"]["publicationStatus"] != "complete-family":
        raise PublicationError("A local partial candidate cannot be published")
    require_registered_receipts(artifact.root["spec"]["tables"], artifact.root["spec"].get("etlReceipts"))
    family = artifact.root["spec"]["family"]
    if not _NAME.fullmatch(family):
        raise PublicationError("Invalid family name")
    if reason := FROZEN_FAMILIES.get(family):
        raise PublicationError(reason)
    converted = _conversion_tables(conversion_proof, artifact, index["families"].get(family))
    _assert_parents_current(index, artifact.root["spec"].get("parents", {}))
    entry = generation_entry(artifact, members)
    tables = entry["tables"]
    candidate_inline_tables = (
        table_entries(
            artifact.root["spec"]["tables"],
            [m for m in members if m.object_key != "etl_receipts.parquet" and m.role != CHECKPOINT_ROLE],
        )
        if artifact.root["spec"]["tables"]
        else {}
    )
    exempt = converted | _verified_replacement_tables | _generation_scoped_tables()
    old_family = index["families"].get(family)
    cp_spec = artifact.root["spec"].get("processingCheckpoints") or {}
    externalizing_sidecars = False
    if cp_spec and old_family is not None and client is not None and bucket is not None:
        old_root_stored = _get_bounded(client, bucket, f"{old_family['prefix']}/artifact.json")
        if old_root_stored is not None:
            try:
                old_root_doc = family_root(old_root_stored[0], old_family)
            except PublicationError:
                old_root_doc = None
            if old_root_doc is not None and not old_root_doc.get("spec", {}).get("processingCheckpoints"):
                externalizing_sidecars = True
    if unknown_compact := sorted(set(compact_tables) - set(tables)):
        raise PublicationError(
            "Compacted table(s) not declared by generation: " + ", ".join(unknown_compact)
        )
    if unknown_over_part := sorted(set(allow_over_partition_tables) - set(tables)):
        raise PublicationError(
            "Over-partition override table(s) not declared by generation: " + ", ".join(unknown_over_part)
        )
    manifest_cache = {} if prior_manifest_cache is None else prior_manifest_cache
    # The guards run per table: a partition of a split table may legitimately shrink, but none may vanish,
    # since a build that forgot a partition would otherwise pass whenever the rest outweighs the shrink ratio.
    # Bytes follow the writer's layout as well as the data, so a table whose index shows every partition kept its
    # rows and the table its columns faces only the lower floor (:func:`_keeps_rows_and_columns`, and its limits).
    for key, table in tables.items():
        prior_owner = table_owner(index, key)
        prior = None if prior_owner is None else prior_owner[1]["tables"][key]
        if is_split_table(table):
            validate_partition_budget(
                key,
                table_member_count(table),
                table["byteSize"],
                prior=prior,
                allow_over_partition=(key in allow_over_partition_tables),
            )
        candidate_view = candidate_inline_tables[key]
        if prior is not None and is_externalized_split_table(prior):
            assert prior_owner is not None
            prior_family_name, prior_family_entry = prior_owner
            inferred_prior_base = (
                prior_base_url
                if prior_base_url is not None
                else _infer_base_url(index, prior_family_name, prior_family_entry)
            )
            prior_members = resolve_table_member_descriptors(
                prior_family_entry,
                key,
                base_url=inferred_prior_base,
                client=client,
                bucket=bucket,
                local_root=prior_local_root,
                manifest_cache=manifest_cache,
            )
            prior_view: dict[str, Any] | None = {**prior, "members": prior_members}
        else:
            prior_view = dict(prior) if prior is not None else None
        if key in compact_tables and prior_view is not None and "partitionColumns" in prior_view:
            if "partitionColumns" in table:
                raise PublicationError(
                    f"{key} was declared in compact_tables but candidate is still partitioned"
                )
            _verify_compacted_table_partitions(generation_dir, key, candidate_view, prior_view)
            continue
        if prior_view and (missing := _partitions(prior_view) - _partitions(candidate_view)):
            raise PublicationError(f"{key} lacks partitions its prior generation holds: " + ", ".join(sorted(
                "/".join(f"{c}={dict(p)[c]}" for c in prior_view["partitionColumns"]) for p in missing)))
        if key not in exempt:
            prior_digest = (
                prior_owner[1]["artifactDigest"] if prior_owner is not None else (old_family or {}).get("artifactDigest")
            )
            if prior_view is not None:
                old_size: int | None = prior_view["byteSize"]
            elif client is not None and bucket is not None:
                old_size = _get_remote_size(client, bucket, key)
            else:
                old_size = None
            if (
                externalizing_sidecars
                and prior_view is not None
                and table["columns"] == prior_view["columns"]
                and table["byteSize"] > 0
            ):
                dataset = key.removesuffix(".parquet")
                sidecar_bytes = sum(
                    member.byte_size
                    for member in members
                    if member.role == CHECKPOINT_ROLE
                    and (cp_spec.get(member.object_key) or {}).get("kind") == KIND_SOURCE_COLUMNS
                    and (cp_spec.get(member.object_key) or {}).get("dataset") == dataset
                )
                if sidecar_bytes > 0:
                    kept = _keeps_rows_and_columns(candidate_view, prior_view)
                    min_row_ratio = float(os.getenv("R2_MIN_SIZE_RATIO", "0.5"))
                    if (
                        not kept
                        and key not in allow_shrink_tables
                        and prior_view.get("rows", 0) > 0
                        and table["rows"] / prior_view["rows"] < min_row_ratio
                    ):
                        raise RuntimeError(
                            f"Refusing to upload {key}: row count would drop from {prior_view['rows']} to "
                            f"{table['rows']} (ratio {table['rows'] / prior_view['rows']:.3f} < threshold "
                            f"{min_row_ratio}) during checkpoint sidecar externalization. "
                            "Pass allow_shrink=True to override."
                        )
                    # Only checkpoint-enabled datasets can count sidecar bytes toward the byte floor.
                    eligible_sidecar_bytes = sidecar_bytes if uses_source_columns_checkpoint(dataset) else 0
                    _assert_upload_safe(
                        table["byteSize"] + eligible_sidecar_bytes,
                        old_size,
                        key,
                        floor=_KEPT_ROWS_MIN_RATIO if kept else None,
                        allow_shrink=(key in allow_shrink_tables),
                    )
                    _assert_rows_conserved(
                        key, table, prior_view, prior_digest=prior_digest, allow_shrink=(key in allow_shrink_tables),
                    )
                    continue
            if _is_legitimately_empty_discovery_signals(key, table, artifact, index):
                floor = 0.0
            elif prior_view is not None and _is_declared_column_retirement_keeping_rows(
                key, candidate_view, prior_view, artifact
            ):
                floor = _RETIRED_COLUMNS_MIN_RATIO
            else:
                kept = prior_view is not None and _keeps_rows_and_columns(candidate_view, prior_view)
                floor = _KEPT_ROWS_MIN_RATIO if kept else None
            _assert_upload_safe(
                table["byteSize"], old_size, key, floor=floor, allow_shrink=(key in allow_shrink_tables),
            )
            _assert_rows_conserved(
                key, table, prior_view, prior_digest=prior_digest, allow_shrink=(key in allow_shrink_tables),
            )
    # The table set may change only by an explicit migration: exactly the declared added tables join, none leave.
    # A union, so the declaration is inert once those tables are published.
    allowed_receipt_only = {p["dataset"] + ".parquet" for p in
                            artifact.root["spec"].get("etlReceipts", {}).get("policies", []) if p["receipt_only"]}
    if not set(receipt_only_tables) <= allowed_receipt_only or set(receipt_only_tables) & set(tables):
        raise PublicationError("Only explicitly classified processing tables may move into receipts")
    expected_tables = (set((old_family or {}).get("tables", {})) | set(added_tables)) - set(receipt_only_tables)
    if old_family is not None and set(tables) != expected_tables:
        raise PublicationError("Family membership changed; explicit migration is required")
    # ``datasets`` is the family's claim: every index reader gives each listed name one owning family. A shared log
    # is in the receipt member and in the generation's stated policies, and is claimed by no family.
    shared = shared_receipt_logs()
    claimed = set(entry.get("etlReceipts", {}).get("datasets", []))
    # A retirement is declared once, on the dataset's installed policy (subject_catalog.RECEIPTS_RETIRED), never
    # inferred, and read here whatever path publishes (ss-ag1j): a table dataset stays published without receipts, a
    # receipt-only dataset leaves without becoming a public table, and no generation may claim receipts for either
    # again. The prior generation's receipt member is not touched; retention keeps it as long as
    # docs/pins/receipt-archive.json cites it.
    retired = retired_receipt_datasets()
    if retired & claimed:
        raise PublicationError("A retired receipt dataset publishes no receipts")
    # An entry written before logs were shared may still list one; ceasing to list it drops no ownership.
    dropped = set((old_family or {}).get("etlReceipts", {}).get("datasets", [])) - claimed - shared
    receipt_only = {name for name, policy in installed_policies().items() if policy.receipt_only}
    if not {name + ".parquet" for name in (dropped & retired) - receipt_only} <= set(tables):
        raise PublicationError("A retired receipt dataset keeps its table and publishes no receipts")
    if dropped & retired and old_family is not None:
        _require_receipt_archive_pins(family, old_family["artifactDigest"], dropped & retired)
    # The member itself may go only when every dataset it owned is retired: one holding shared logs alone stays.
    if (old_family and "etlReceipts" in old_family and "etlReceipts" not in entry
            and not (dropped and dropped <= retired)):
        raise PublicationError("Cannot publish a generation that drops required ETL receipts")
    if dropped - retired:
        raise PublicationError("Cannot publish a generation that drops receipt dataset ownership")
    _merge_family(index, family, entry)
    return entry, family, old_family


def _verify_staged_generation_head(
    client,
    bucket: str,
    prefix: str,
    artifact,
    source,
    members: list,
    outcomes: Mapping[str, tuple[str, Any]],
    *,
    staged_etags: dict[str, str] | None = None,
) -> None:
    """Verify staged generation control files via GET and data members via HEAD (ContentLength, ETag)."""
    from rulespec_artifacts import ROOT_OBJECT_KEY

    remote = _S3Members(client, bucket, prefix)
    expected_keys = set(source.keys())
    remote_keys = set(remote.keys())
    if extra := sorted(remote_keys - expected_keys):
        raise _verification_error("invalid.membership-extra", extra[0], f"undeclared object under {prefix}")
    if missing := sorted(expected_keys - remote_keys):
        raise _verification_error("invalid.membership-missing", missing[0], f"missing object under {prefix}")
    _, manifest_keys, declared_members = _verify_remote_root_and_manifests(remote, artifact.pin)
    expected_from_manifest = {ROOT_OBJECT_KEY, *manifest_keys, *declared_members}
    if extra_m := sorted(remote_keys - expected_from_manifest):
        raise _verification_error("invalid.membership-extra", extra_m[0], f"undeclared member under {prefix}")
    if missing_m := sorted(expected_from_manifest - remote_keys):
        raise _verification_error("invalid.membership-missing", missing_m[0], f"missing declared member under {prefix}")

    member_by_key = {member.object_key: member for member in members}

    def verify_one(key: str) -> tuple[str, str | None]:
        declared = declared_members[key]
        member = member_by_key.get(key)
        expected_sha = declared["sha256"]
        expected_size = declared["byteSize"]
        if member is None or member.sha256 != expected_sha or member.byte_size != expected_size:
            raise _verification_error("invalid.member-digest", key, "remote manifest differs from admitted member pin")
        remote_key = f"{prefix}/{key}"
        pinned = Member(remote_key, expected_sha, expected_size, member.record_count)
        kind, receipt = outcomes.get(key, ("already_staged", None))
        if kind == "uploaded" and isinstance(receipt, ImmutableUploadResult):
            if receipt.sha256 != expected_sha or receipt.byte_size != expected_size:
                raise _verification_error(
                    "invalid.member-digest", key, "uploaded bytes differ from declared member digest"
                )
            if (
                receipt.created
                and receipt.server_etag is not None
                and not _etags_equal(receipt.server_etag, receipt.etag)
            ):
                raise _verification_error(
                    "invalid.member-digest",
                    key,
                    f"upload response ETag {receipt.server_etag!r} differs from sent Content-MD5 {receipt.etag!r}",
                )
            head = _head(client, bucket, remote_key)
            if head is None or head.get("ContentLength") != expected_size:
                raise _verification_error(
                    "invalid.member-digest", key, "stored generation member missing or wrong ContentLength after upload"
                )
            head_etag = head.get("ETag")
            if _etags_equal(head_etag, receipt.etag):
                return remote_key, _quote_strong_etag(head_etag)
            if receipt.created:
                raise _verification_error(
                    "invalid.member-digest",
                    key,
                    f"stored generation member ETag {head_etag!r} differs from sent Content-MD5 {receipt.etag!r}",
                )
            # 412 race with a concurrent writer that may have used a different part layout.
            try:
                how = verify_stored_member(client, bucket, pinned, lambda k=key: source.open(k))
            except RuntimeError as exc:
                raise _verification_error("invalid.member-digest", key, str(exc)) from exc
            if how is None:
                _stream_verify_s3_member(remote, key, expected_sha256=expected_sha, expected_size=expected_size)
            norm_head = _normalize_strong_etag(head_etag)
            return remote_key, f'"{norm_head}"' if norm_head is not None else None
        if kind == "copied" and _normalize_strong_etag(receipt) is not None:
            head = _head(client, bucket, remote_key)
            if head is None or head.get("ContentLength") != expected_size:
                raise _verification_error(
                    "invalid.member-digest", key, "copied generation member missing or wrong ContentLength"
                )
            head_etag = head.get("ETag")
            if _normalize_strong_etag(head_etag) is None:
                raise _verification_error("invalid.member-digest", key, "copied generation member has no strong ETag")
            if not _etags_equal(head_etag, receipt):
                raise _verification_error(
                    "invalid.member-digest",
                    key,
                    f"copied generation member ETag {head_etag!r} differs from CopyObjectResult {receipt!r}",
                )
            return remote_key, _quote_strong_etag(head_etag)
        # Already staged (or copy returned None / custom upload_member returning None):
        # HEAD + verify_stored_member, falling back to GET only if opaque.
        try:
            how = verify_stored_member(client, bucket, pinned, lambda k=key: source.open(k))
        except RuntimeError as exc:
            raise _verification_error("invalid.member-digest", key, str(exc)) from exc
        if how is None:
            _stream_verify_s3_member(remote, key, expected_sha256=expected_sha, expected_size=expected_size)
        head = _head(client, bucket, remote_key)
        head_etag = head.get("ETag") if isinstance(head, Mapping) else None
        norm_head = _normalize_strong_etag(head_etag)
        return remote_key, f'"{norm_head}"' if norm_head is not None else None

    member_keys = sorted(declared_members)
    if len(member_keys) <= 1:
        verified = [verify_one(key) for key in member_keys]
    else:
        with ThreadPoolExecutor(max_workers=min(STAGE_UPLOAD_WORKERS, len(member_keys))) as pool:
            verified = list(pool.map(verify_one, member_keys))
    if staged_etags is not None:
        for remote_key, etag in verified:
            if etag is not None:
                staged_etags[remote_key] = etag


def _stage_verified_generation(
    artifact, source, *, upload_member, client, bucket: str, index: dict,
    evidence_directories: tuple[Path, ...] = (), added_tables: frozenset[str] = frozenset(),
    receipt_only_tables: frozenset[str] = frozenset(),
    allow_shrink_tables: frozenset[str] = frozenset(),
    compact_tables: frozenset[str] = frozenset(),
    allow_over_partition_tables: frozenset[str] = frozenset(),
    allow_large_evidence_blobs: bool = False,
    conversion_proof: NativeConversionProof | None = None, members=None,
    _verified_replacement_tables: frozenset[str] = frozenset(),
    verify_remote_bytes: bool = False,
    copy_sources: Mapping[str, str] | None = None,
    copy_source_etags: Mapping[str, str] | None = None,
    staged_etags: dict[str, str] | None = None,
) -> dict:
    """Check and upload one verified generation without making it visible."""
    from rulespec_artifacts import admit_artifact, iter_member_descriptors
    from spicy_regs.source_evidence import INPUT_ROLE, PRIOR_ROLE, verify_evidence

    members = list(iter_member_descriptors(artifact, source)) if members is None else list(members)
    local_root = getattr(source, "root", None)
    prior_manifest_cache: dict[tuple[str, str], bytes] = {}
    entry, family, old_family = _validate_generation_staging_gates(
        artifact,
        members,
        index=index,
        client=client,
        bucket=bucket,
        generation_dir=local_root if isinstance(local_root, Path) else None,
        added_tables=added_tables,
        receipt_only_tables=receipt_only_tables,
        allow_shrink_tables=allow_shrink_tables,
        compact_tables=compact_tables,
        allow_over_partition_tables=allow_over_partition_tables,
        conversion_proof=conversion_proof,
        _verified_replacement_tables=_verified_replacement_tables,
        prior_manifest_cache=prior_manifest_cache,
    )
    prefix = entry["prefix"]
    evidence = [verify_evidence(path, verify_blobs=verify_remote_bytes) for path in evidence_directories]
    declared = [item for item in artifact.root["inputs"] if item["role"] == INPUT_ROLE]
    actual = [{"role": INPUT_ROLE, **item.pin.as_dict()} for item in evidence]
    if actual != declared:
        raise PublicationError("Generation source evidence is missing or differs from its input pins")
    for path, item in zip(evidence_directories, evidence, strict=True):
        if item.root["spec"]["family"] != family:
            raise PublicationError("Source evidence belongs to a different family")
        if item.root["inputs"] != [value for value in artifact.root["inputs"] if value["role"] == PRIOR_ROLE]:
            raise PublicationError("Source evidence and generation name different inherited inputs")
        publish_evidence(
            client,
            bucket,
            path,
            item,
            verify_remote_bytes=verify_remote_bytes,
            allow_large_evidence_blobs=allow_large_evidence_blobs,
        )
    # Members whose bytes the prior generation (or an explicitly verified bucket copy source)
    # already holds under the same digest are copied server-side instead of re-uploaded.
    # A split table's members are compared one by one, so an untouched partition is copied, never re-uploaded.
    prior_members: dict[str, tuple[str | None, int | None]] = (
        {
            member["key"]: (member["sha256"], member["byteSize"])
            for key in old_family.get("tables", {})
            for member in resolve_table_member_descriptors(
                old_family,
                key,
                client=client,
                bucket=bucket,
                manifest_cache=prior_manifest_cache,
            )
        }
        if old_family is not None
        else {}
    )
    if artifact.root["spec"].get("processingCheckpoints") and old_family is not None:
        old_root_raw = _get_bounded(client, bucket, f"{old_family['prefix']}/artifact.json")
        if old_root_raw is not None:
            try:
                old_root = family_root(old_root_raw[0], old_family)
                if old_root.get("spec", {}).get("processingCheckpoints"):
                    from rulespec_artifacts import parse_admitted_json, sha256_digest, validate_object_key

                    old_manifest_members: list[dict] = []
                    for ref in old_root.get("memberManifests", ()):
                        m_key = validate_object_key(ref["objectKey"], path="memberManifests.objectKey")
                        m_raw = _get_bounded(
                            client, bucket, f"{old_family['prefix']}/{m_key}", limit=EVIDENCE_CONTROL_LIMIT
                        )
                        if m_raw is None or sha256_digest(m_raw[0]) != ref["sha256"]:
                            old_manifest_members = []
                            break
                        old_manifest_members.extend(parse_admitted_json(m_raw[0]).get("members", ()))
                    for cp_key, (_, cp_member) in family_checkpoint_members(
                        old_root, old_manifest_members, old_family
                    ).items():
                        prior_members[cp_key] = (cp_member.sha256, cp_member.byte_size)
            except PublicationError:
                pass
    prior_prefix = old_family.get("prefix") if old_family is not None else None
    current = {member.object_key: (member.sha256, member.byte_size) for member in members}
    source_keys = sorted(source.keys())

    def stage_one(key: str) -> tuple[str, str, Any]:
        destination_key = f"{prefix}/{key}"
        stored = _head(client, bucket, destination_key)
        if stored is not None:
            expected_size = current[key][1] if key in current else _member_byte_size(source, key)
            if stored.get("ContentLength") != expected_size:
                raise PublicationError(
                    f"Stored generation member {destination_key} has ContentLength "
                    f"{stored.get('ContentLength')}, expected {expected_size}"
                )
            return key, "already_staged", stored
        if (
            prior_prefix is not None
            and key in current
            and prior_members.get(key) == current[key]
            and current[key][1] <= _MAX_SINGLE_COPY_BYTES
        ):
            copy_etag = _copy_unchanged_member(
                client, bucket, f"{prior_prefix}/{key}", destination_key, check_absent=False
            )
            if copy_etag is None:
                return key, "already_staged", None
            return key, "copied", copy_etag
        if (
            copy_sources is not None
            and key in copy_sources
            and key in current
            and current[key][1] <= _MAX_SINGLE_COPY_BYTES
        ):
            copy_etag = _copy_unchanged_member(
                client,
                bucket,
                copy_sources[key],
                destination_key,
                check_absent=False,
                source_if_match=(copy_source_etags or {}).get(key),
            )
            if copy_etag is None:
                return key, "already_staged", None
            return key, "copied", copy_etag
        upload_result = upload_member(prefix, key)
        return key, "uploaded", upload_result

    if len(source_keys) <= 1:
        staged = [stage_one(key) for key in source_keys]
    else:
        with ThreadPoolExecutor(max_workers=min(STAGE_UPLOAD_WORKERS, len(source_keys))) as pool:
            staged = list(pool.map(stage_one, source_keys))
    outcomes = {key: (kind, receipt) for key, kind, receipt in staged}
    reused = sum(1 for _, kind, _ in staged if kind == "copied")
    already_staged = sum(1 for _, kind, _ in staged if kind == "already_staged")
    if reused:
        logger.info("publication: reused {} unchanged member(s) across generation prefixes", reused)
    if already_staged:
        logger.info("publication: skipped {} already-staged immutable member(s) under {}", already_staged, prefix)
    if verify_remote_bytes:
        admit_artifact(_S3Members(client, bucket, prefix), expected_pin=artifact.pin)
        if staged_etags is not None:
            for member in members:
                remote_key = f"{prefix}/{member.object_key}"
                head = _head(client, bucket, remote_key)
                if isinstance(head, Mapping) and isinstance(head.get("ETag"), str) and head["ETag"]:
                    staged_etags[remote_key] = head["ETag"]
    else:
        _verify_staged_generation_head(
            client,
            bucket,
            prefix,
            artifact,
            source,
            members,
            outcomes,
            staged_etags=staged_etags,
        )
    # Coverage metadata has its own prefix: table artifacts remain Parquet-only.
    # Save and verify it before advancing the table pointer, including callers
    # that publish native retained generations without RollupPipeline.
    from io import BytesIO
    from rulespec_artifacts import canonical_json_bytes
    from spicy_regs.source_catalog.input_proof import input_proof
    from spicy_regs.source_evidence import EvidenceMemberSource

    proof_prefix = f"generation-inputs/{family}/{artifact.pin.artifact_digest.removeprefix('sha256:')}"
    receipt, controls = input_proof(
        artifact,
        source,
        tuple((EvidenceMemberSource(path), item) for path, item in zip(evidence_directories, evidence, strict=True)),
        members=members,
        client=client,
        bucket=bucket,
        manifest_cache=prior_manifest_cache,
    )
    for name, raw in sorted({**controls, "inputs.json": canonical_json_bytes(receipt)}.items()):
        if isinstance(raw, tuple):
            owner, member, expected_sha, size = raw
            def open_body(owner=owner, member=member):
                return owner.open(member)
        else:
            expected_sha, size = "sha256:" + hashlib.sha256(raw).hexdigest(), len(raw)
            def open_body(raw=raw):
                return BytesIO(raw)
        proof_key = proof_prefix + "/" + name
        stored = _head(client, bucket, proof_key)
        upload_receipt: ImmutableUploadResult | None = None
        if stored is not None:
            if stored.get("ContentLength") != size:
                raise PublicationError(
                    f"Stored generation input proof {proof_key} has ContentLength "
                    f"{stored.get('ContentLength')}, expected {size}"
                )
        else:
            upload_receipt = _put_immutable_stream(client, bucket, proof_key, open_body, size, sha256=expected_sha)
        if verify_remote_bytes:
            with _S3Members(client, bucket, proof_prefix).open(name) as body:
                if _stream_identity(body)["sha256"] != expected_sha:
                    raise PublicationError("Stored generation input proof differs from its exact inputs")
        else:
            head = _head(client, bucket, proof_key) if upload_receipt is not None else stored
            if head is None or head.get("ContentLength") != size:
                raise PublicationError("Stored generation input proof differs from its exact inputs")
            if upload_receipt is not None:
                if (
                    upload_receipt.created
                    and upload_receipt.server_etag is not None
                    and not _etags_equal(upload_receipt.server_etag, upload_receipt.etag)
                ):
                    raise PublicationError("Stored generation input proof differs from its exact inputs")
                if not _etags_equal(head.get("ETag"), upload_receipt.etag):
                    with _S3Members(client, bucket, proof_prefix).open(name) as body:
                        if _stream_identity(body)["sha256"] != expected_sha:
                            raise PublicationError("Stored generation input proof differs from its exact inputs")
            else:
                with open_body() as local_stream:
                    local_id = _stream_identity(local_stream)
                if local_id["sha256"] != expected_sha or local_id["bytes"] != size:
                    raise PublicationError("Stored generation input proof differs from its exact inputs")
                if not _etags_equal(head.get("ETag"), local_id["etag"]):
                    with _S3Members(client, bucket, proof_prefix).open(name) as body:
                        if _stream_identity(body)["sha256"] != expected_sha:
                            raise PublicationError("Stored generation input proof differs from its exact inputs")
    return entry


def _publish_verified_generation(
    artifact, source, *, upload_member, client, bucket: str, prior_index: Mapping,
    evidence_directories: tuple[Path, ...] = (), added_tables: frozenset[str] = frozenset(),
    receipt_only_tables: frozenset[str] = frozenset(), exact_prior: bool = False,
    allow_shrink_tables: frozenset[str] = frozenset(),
    compact_tables: frozenset[str] = frozenset(),
    allow_over_partition_tables: frozenset[str] = frozenset(),
    allow_large_evidence_blobs: bool = False,
    conversion_proof: NativeConversionProof | None = None,
    before_pointer=None, local: Path | None = None,
    verify_remote_bytes: bool = False,
    copy_sources: Mapping[str, str] | None = None,
    copy_source_etags: Mapping[str, str] | None = None,
) -> PublishedIndex:
    """Shared publication gates; both callers fully verify their source first.

    ``local`` is the directory ``upload_member`` reads, for the opt-in local mirror once the pointer moves; the
    returned ``PublishedIndex.mirror`` reports that mirror's outcome.
    """
    family = artifact.root["spec"]["family"]
    if reason := FROZEN_FAMILIES.get(family):
        raise PublicationError(reason)
    index, etag = _stored_index(client, bucket)
    exact_prior = exact_prior or conversion_proof is not None
    _assert_family_unchanged(index, prior_index, family, exact=exact_prior)
    staged_etags: dict[str, str] = {}
    entry = _stage_verified_generation(
        artifact, source, upload_member=upload_member, client=client, bucket=bucket, index=index,
        evidence_directories=evidence_directories, added_tables=added_tables,
        receipt_only_tables=receipt_only_tables, allow_shrink_tables=allow_shrink_tables,
        compact_tables=compact_tables,
        allow_over_partition_tables=allow_over_partition_tables,
        allow_large_evidence_blobs=allow_large_evidence_blobs,
        conversion_proof=conversion_proof,
        verify_remote_bytes=verify_remote_bytes,
        copy_sources=copy_sources,
        copy_source_etags=copy_source_etags,
        staged_etags=staged_etags,
    )
    # Each lost race means another writer's pointer write succeeded, so
    # contention resolves in at most one round per concurrent writer.
    for _ in range(_POINTER_ATTEMPTS):
        _assert_parents_current(index, artifact.root["spec"].get("parents", {}))
        if before_pointer is not None:
            before_pointer()
        # Stamped per attempt, so it is the instant this write moves the pointer. Replaying the generation already
        # current moves nothing, so its entry is kept as stored, with or without an instant.
        current = index["families"].get(family)
        already_current = _generation_entry(current) == entry
        moved = current if already_current else {**entry, "publishedAt": _instant()}
        updated, raw = _merge_family(index, family, moved)
        try:
            written = _put_pointer(client, bucket, INDEX_V2_KEY, raw, etag)
        except Exception as exc:
            if not exact_prior and not already_current:
                try:
                    reread, _, reread_raw = _stored_index_with_raw(client, bucket)
                except Exception:
                    raise exc from None
                if reread_raw is not None and _generation_entry(reread["families"].get(family)) == entry:
                    logger.warning(
                        "publication: pointer write for {} raised {} after landing; reconciled live {}",
                        family, type(exc).__name__, INDEX_V2_KEY,
                    )
                    return _published(reread, reread_raw, family, local, member_etags=staged_etags)
            raise
        if written:
            return _published(updated, raw, family, local, member_etags=staged_etags)
        logger.info("publication: pointer moved concurrently; merging {} onto the reread index", family)
        index, etag, reread_raw = _stored_index_with_raw(client, bucket)
        if not exact_prior and reread_raw is not None and _generation_entry(index["families"].get(family)) == entry:
            logger.warning(
                "publication: pointer write for {} returned precondition conflict, but live {} already holds "
                "this generation (lost acknowledgement reconciled)",
                family, INDEX_V2_KEY,
            )
            return _published(index, reread_raw, family, local, member_etags=staged_etags)
        _assert_family_unchanged(index, prior_index, family, exact=exact_prior)
    raise PublicationError("Publication changed concurrently; retry from a fresh snapshot")


def fec_compatibility_key(observations_digest: str, query_digest: str) -> str:
    """Immutable public descriptor location for one exact FEC selection."""
    if not all(isinstance(value, str) and _DIGEST.fullmatch(value)
               for value in (observations_digest, query_digest)):
        raise PublicationError("FEC descriptor requires exact artifact digests")
    return (f"fec-compatibility/v1/{observations_digest.removeprefix('sha256:')}/"
            f"{query_digest.removeprefix('sha256:')}.json")


def _publish_fec_descriptor(compatibility, *, observations_digest, query_digest,
                            client, bucket: str, public_base_url: str) -> None:
    """Deliver the checked descriptor and verify both storage and public bytes."""
    path, digest = Path(compatibility.descriptor_path), compatibility.descriptor_sha256
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise PublicationError("FEC descriptor requires its checked SHA-256")
    if path.stat().st_size > FEC_DESCRIPTOR_LIMIT:
        raise PublicationError("FEC descriptor exceeds its byte limit")
    key = fec_compatibility_key(observations_digest, query_digest)
    _put_immutable(client, bucket, key, path, sha256=digest)
    response = client.get_object(Bucket=bucket, Key=key)
    try:
        raw = response["Body"].read(FEC_DESCRIPTOR_LIMIT + 1)
    finally:
        response["Body"].close()
    if len(raw) > FEC_DESCRIPTOR_LIMIT or "sha256:" + hashlib.sha256(raw).hexdigest() != digest:
        raise PublicationError("Stored FEC descriptor differs from its checked bytes")
    public = _bounded_get(public_base_url.rstrip("/") + "/" + key,
                          limit=FEC_DESCRIPTOR_LIMIT, allow_missing=False)
    if public != raw:
        raise PublicationError("Public FEC descriptor differs from its checked bytes")


def publish_fec_release(
    directory: Path, *, observations_basis: dict, query_basis: dict,
    client, bucket: str, prior_index: Mapping, public_base_url: str,
    evidence_directories: tuple[Path, ...] = (), receipt_only_tables: frozenset[str] = frozenset(),
) -> dict:
    """Select proved observations and the exact compatible historical query together.

    The retained query keeps its production lineage and publication timestamp.
    Maintained verifiers bind both selections and the serving compatibility
    evidence. Only observations are staged; no retained query bodies are copied.
    The composed observations proof replaces the size heuristic for its prior
    tables, while membership, receipts, evidence and transport checks still run.
    """
    from rulespec_artifacts import LocalMemberSource
    from spicy_regs.fec_release_verification import verify_publication_basis
    from spicy_regs.fec_query_compatibility import verify_retained_query_compatibility

    observations = verify_publication_basis(directory, observations_basis)
    if observations.root["spec"]["family"] != "fec-observations":
        raise PublicationError("FEC release proof must name fec-observations")
    old = prior_index["families"].get("fec-observations")
    query = prior_index["families"].get("fec-query")
    if old is None or query is None:
        raise PublicationError("Retained FEC release requires both captured families")
    if observations.proof["priorPin"] != {key: old[key] for key in ("logicalId", "artifactDigest")}:
        raise PublicationError("FEC observations proof names another prior generation")
    compatibility = verify_retained_query_compatibility(observations, query, query_basis)
    if compatibility.entry != query or compatibility.observations_pin != observations.pin:
        raise PublicationError("FEC compatibility proof names another selection")

    def check():
        observations.check()
        compatibility.check()

    index, etag = _stored_index(client, bucket)
    for family in ("fec-observations", "fec-query"):
        _assert_family_unchanged(index, prior_index, family, exact=True)
    check()
    _publish_fec_descriptor(
        compatibility, observations_digest=observations.pin.artifact_digest,
        query_digest=query["artifactDigest"], client=client, bucket=bucket, public_base_url=public_base_url,
    )
    entry = _stage_verified_generation(
        observations, LocalMemberSource(directory), client=client, bucket=bucket, index=index,
        members=observations.members, evidence_directories=evidence_directories,
        receipt_only_tables=receipt_only_tables,
        _verified_replacement_tables=frozenset(old["tables"]),
        upload_member=lambda prefix, key: _put_immutable(client, bucket, prefix + "/" + key, directory / key),
    )
    for _ in range(_POINTER_ATTEMPTS):
        for family in ("fec-observations", "fec-query"):
            _assert_family_unchanged(index, prior_index, family, exact=True)
        _assert_parents_current(index, observations.root["spec"].get("parents", {}))
        current = index["families"].get("fec-observations")
        moved = current if _generation_entry(current) == entry else {**entry, "publishedAt": _instant()}
        updated, _ = _merge_family(index, "fec-observations", moved)
        updated, raw = _merge_family(updated, "fec-query", compatibility.entry)
        check()
        if _put_pointer(client, bucket, INDEX_V2_KEY, raw, etag):
            return _published(updated, raw, "fec-observations", directory)
        index, etag = _stored_index(client, bucket)
    raise PublicationError("Publication changed concurrently; retry from a fresh snapshot")


def stored_family(client, bucket: str, family: str) -> dict | None:
    """``family``'s entry in the stored index, read with credentials: what the pointer names now, never a cached copy.

    A transport failure after the pointer request leaves the result uncertain (:func:`publish_generation`); this is
    the reread that settles it.
    """
    return _stored_index(client, bucket)[0]["families"].get(family)


def restore_family(client, bucket: str, family: str, entry: Mapping | None, *, expected: Mapping | None) -> dict:
    """Point ``family`` back at ``entry``, an earlier generation whose objects are still stored; return the index.

    A rollback is a pointer write, never a publish: :func:`publish_generation` refuses a generation that drops
    receipts. ``expected`` is the generation the family must still name (``None``: whatever it names now), so a
    generation another writer published since is not discarded unseen. ``entry`` is restored as it was captured,
    ``publishedAt`` included.

    ``entry=None`` restores prior absence. It requires the exact recorded ``expected`` entry, including its
    publication time, and removes only that family through the same conditional pointer write. Immutable objects
    remain stored. An already-absent family is an idempotent success when a recorded expected entry was supplied.
    """
    if entry is None:
        if expected is None:
            raise PublicationError("Restoring family absence requires the recorded expected release")
    else:
        prefix = entry["prefix"]
        restore_manifest_cache: dict[tuple[str, str], bytes] = {}
        stored: dict[str, int | None] = {f"{prefix}/artifact.json": None}
        for key, table in entry["tables"].items():
            if is_externalized_split_table(table):
                manifest_ref = table["memberManifest"]
                stored[f"{prefix}/{manifest_ref['key']}"] = manifest_ref["byteSize"]
            for member in resolve_table_member_descriptors(
                entry, key, client=client, bucket=bucket, manifest_cache=restore_manifest_cache,
            ):
                stored[f"{prefix}/{member['key']}"] = member["byteSize"]
        for key, size in stored.items():
            head = _head(client, bucket, key)
            if head is None or (size is not None and head["ContentLength"] != size):
                raise PublicationError(f"Cannot restore {family}: {key} is no longer stored as published")
    for _ in range(_POINTER_ATTEMPTS):
        index, etag = _stored_index(client, bucket)
        if etag is None:
            raise PublicationError("No publication index holds this family")
        current = index["families"].get(family)
        if current == entry:
            return index
        matches = current == expected if entry is None else _generation_entry(current) == _generation_entry(expected)
        if expected is not None and not matches:
            raise PublicationError(f"{family} names another generation than the one being rolled back")
        if entry is None:
            updated, raw = _without_families(index, (family,))
        else:
            updated, raw = _merge_family(index, family, dict(entry))
        if _put_pointer(client, bucket, INDEX_V2_KEY, raw, etag):
            return updated
    raise PublicationError("Publication changed concurrently; retry the rollback")


def _without_families(index: Mapping, names: Iterable[str]) -> tuple[dict, bytes]:
    """``index`` without ``names``' entries, and its canonical bytes checked as an index; the rest is kept as is."""
    from rulespec_artifacts import canonical_json_bytes

    updated = deepcopy(dict(index))
    for name in names:
        del updated["families"][name]
    raw = canonical_json_bytes(updated)
    parse_index(raw)
    return updated, raw


class FamilyRemoval(NamedTuple):
    """One planned index write that drops whole families: the bytes read, their ETag, the exact bytes to store."""

    before: bytes
    etag: str
    after: bytes
    removed: dict[str, dict]


def plan_family_removal(raw: bytes, etag: str, names: Iterable[str], *, roots: Mapping[str, Mapping],
                        held: Mapping[str, str]) -> FamilyRemoval:
    """Plan dropping ``names`` from the stored index ``raw``; nothing is written.

    Taking a family out of the index unpublishes it: readers resolve tables only through the index, and its
    generations stay stored (``generation_retention`` keeps a family's newest three once the index stops naming it).
    Refused: a name the index lacks; removing every family; a family that another family's current root (``roots``,
    every other family's, by family) records as a parent, by its ``family`` or by a table key the family owns (as
    ``generations._check_parents`` resolves it), since that family's next build reads it through the index; and a
    family whose name or current digest (bare hex) ``held`` maps to a reason, such as a pin document or a rulemaking
    input.
    """
    index = parse_index(raw)
    names = sorted(set(names))
    if not names:
        raise PublicationError("Name at least one family to remove")
    if missing := [name for name in names if name not in index["families"]]:
        raise PublicationError(f"Not in the publication index: {', '.join(missing)}")
    if len(names) == len(index["families"]):
        raise PublicationError("Refusing to remove every family: the index would be empty")
    removed = {name: index["families"][name] for name in names}
    if unread := sorted(set(index["families"]) - set(removed) - set(roots)):
        raise PublicationError(f"Current roots not read, so their parents are unchecked: {', '.join(unread)}")
    reasons = [f"{name} is held by {held[token]}" for name, entry in removed.items()
               for token in (name, entry["artifactDigest"].removeprefix("sha256:")) if token in held]
    for family, root in sorted(roots.items()):
        if family in removed:
            continue
        for key, parent in sorted((root.get("spec", {}).get("parents") or {}).items()):
            owner = table_owner(index, key)
            for read in {parent.get("family"), owner and owner[0]} & removed.keys():
                reasons.append(f"{read} is a parent of {family} ({key})")
    if reasons:
        raise PublicationError("Refusing to remove: " + "; ".join(reasons))
    return FamilyRemoval(raw, etag, _without_families(index, names)[1], removed)


def check_family_removal(before: bytes, after: bytes, names: Iterable[str]) -> dict[str, int]:
    """Prove ``after`` is ``before`` without ``names``: each is absent and every other entry is byte-identical.

    Entries are compared as canonical JSON, the form the stored index is written in. Any other difference refuses.
    """
    from rulespec_artifacts import canonical_json_bytes

    old, new = parse_index(before), parse_index(after)
    names = set(names)
    if present := sorted(names & set(new["families"])):
        raise PublicationError(f"Still in the publication index: {', '.join(present)}")
    kept = set(old["families"]) - names
    if set(new["families"]) != kept:
        raise PublicationError(f"Families added or lost besides the removal: {sorted(set(new['families']) ^ kept)}")
    if changed := [family for family in sorted(kept) if canonical_json_bytes(old["families"][family])
                   != canonical_json_bytes(new["families"][family])]:
        raise PublicationError(f"Entries changed besides the removal: {', '.join(changed)}")
    if {key: old[key] for key in old if key != "families"} != {key: new[key] for key in new if key != "families"}:
        raise PublicationError("The index header changed besides the removal")
    return {"before": len(old["families"]), "after": len(new["families"]), "identical": len(kept)}


class RemovalOutcome(NamedTuple):
    """What the stored index holds after a removal's write attempt: ``removed``, ``not_written`` or ``index_moved``."""

    status: str
    stored: bytes
    note: str


def write_family_removal(client, bucket: str, removal: FamilyRemoval) -> RemovalOutcome:
    """Store ``removal.after`` only if the index still has ``removal.etag``, then settle what the stored index holds.

    The write is the conditional pointer write every publisher uses, tried once. Its answer alone is not trusted: a
    PUT whose response is lost and which the client resends meets its own write as a changed ETag and is refused,
    and a raised error may follow a write that landed. So the stored index is always read back and decides:
    the planned bytes (``removed``, saying so when the answer disagreed), the bytes the plan read (``not_written``),
    or anything else (``index_moved``, with the hashes and how it differs). Only a failed read-back raises.
    """
    try:
        answer = "refused (precondition failed)" if not _put_pointer(
            client, bucket, INDEX_V2_KEY, removal.after, removal.etag) else ""
    except Exception as failure:  # the read-back below decides; the error is reported with it
        answer = f"raised {type(failure).__name__}: {failure}"
    stored = _get_bounded(client, bucket, INDEX_V2_KEY)
    if stored is None:
        raise PublicationError(f"The publication index is absent after the write ({answer or 'accepted'})")
    raw = stored[0]
    if raw == removal.after:
        check_family_removal(removal.before, raw, removal.removed)
        return RemovalOutcome("removed", raw, answer and f"The write {answer}, but the stored index holds the "
                                                         "planned bytes: its response was lost")
    if raw == removal.before:
        return RemovalOutcome("not_written", raw, f"The write {answer or 'was accepted'}; the stored index still "
                                                   "holds the bytes the plan read: nothing was written. Plan again")
    try:
        check_family_removal(removal.before, raw, removal.removed)
        detail = "the removal holds but the bytes differ"
    except PublicationError as exc:
        detail = str(exc)
    stored_sha, planned_sha, read_sha = (hashlib.sha256(value).hexdigest() for value in (raw, removal.after, removal.before))
    return RemovalOutcome("index_moved", raw, (
        f"The write {answer or 'was accepted'}; the index moved: stored sha256 {stored_sha} is neither the planned "
        f"{planned_sha} nor the read {read_sha} ({detail})"))


def _partition(member: Mapping) -> tuple[tuple[str, str], ...]:
    """A file's partition as sorted ``(column, value)`` pairs; ``()`` for a single file.

    Sorted because the two sides list the columns differently: the stored index is canonical JSON, which sorts
    them, and a new generation's entry lists them in directory order.
    """
    return tuple(sorted(member.get("partition", {}).items()))


def _partitions(table: Mapping) -> set[tuple[tuple[str, str], ...]]:
    """The partitions a split table's members hold, each as :func:`_partition` keys it; none for a single file."""
    return {_partition(member) for member in table.get("members", ())}


def _partition_rows(table: Mapping) -> dict[tuple[tuple[str, str], ...], int]:
    """Rows per partition, each as :func:`_partition` keys it, a single file being the one partition ``()``."""
    rows: dict[tuple[tuple[str, str], ...], int] = {}
    for member in table.get("members", (table,)):
        partition = _partition(member)
        rows[partition] = rows.get(partition, 0) + member["rows"]
    return rows


def _is_legitimately_empty_discovery_signals(
    key: str, table: Mapping, artifact, index: Mapping,
) -> bool:
    """Whether ``discovery_signals.parquet`` has 0 rows with non-empty ``documents.parquet`` evidence.

    Quiet periods legitimately produce zero spike rows (~520 B Parquet) after a populated prior (~1,225 B);
    every non-zero shrink and every other table keeps the ordinary guard.
    """
    if key != "discovery_signals.parquet" or table.get("rows") != 0:
        return False
    parents = artifact.root["spec"].get("parents", {})
    if "documents.parquet" in parents and not parents["documents.parquet"].get("byteSize"):
        return False
    docs = table_descriptor(index, "documents.parquet")
    if docs is not None and not docs.get("rows"):
        return False
    return True


def _keeps_rows_and_columns(table: Mapping, prior: Mapping) -> bool:
    """Whether ``table`` records exactly ``prior``'s columns and at least its rows in every partition ``prior`` holds.

    Such a table may shrink to :data:`_KEPT_ROWS_MIN_RATIO` of its prior's bytes, not only to the ordinary ratio:
    its bytes can halve with nothing lost, as when ``fec_committees`` went from 1,767 row groups to 176 on
    2026-11-09 (10.2 MB to 4.0 MB, ratio 0.392, all 89,974 rows and 16 columns kept). A lost row or a changed
    column leaves the ordinary ratio in force, as does a single file rebuilt as a split table, which holds no
    partition its prior holds. These are counts, names and types: rows kept with their values emptied, or exchanged
    for as many others, look the same, and nothing at publication compares values with the prior generation. The
    floor refuses only a wipe that takes most of the bytes.
    """
    kept = _partition_rows(table)
    return (table["columns"] == prior["columns"]
            and all(kept.get(partition, -1) >= rows for partition, rows in _partition_rows(prior).items()))


def _is_declared_column_retirement_keeping_rows(
    key: str, table: Mapping, prior: Mapping, artifact,
) -> bool:
    """Whether ``table`` kept every partition's rows across a recorded policy migration that retired columns.

    Dropping bulky repeated JSON columns under an explicit ``policy_migrations.json`` upgrade can legitimately
    shrink a Parquet file below 0.2x with zero rows lost. Admitted only on the exact transition from a recorded
    earlier policy's schema to the installed policy's schema while keeping every partition's row count and
    surviving column types intact; subsequent publishes under the same policy have no dropped columns and fall
    back to the ordinary guard automatically.
    """
    if not key.endswith(".parquet") or not table.get("rows"):
        return False
    kept = _partition_rows(table)
    if not all(kept.get(partition, -1) >= rows for partition, rows in _partition_rows(prior).items()):
        return False
    prior_cols = {name: typ for name, typ in prior["columns"]}
    curr_cols = {name: typ for name, typ in table["columns"]}
    if not (set(prior_cols) - set(curr_cols)):
        return False
    if not all(curr_cols[name] == prior_cols[name] for name in set(prior_cols) & set(curr_cols)):
        return False
    dataset = key[:-len(".parquet")]
    from spicy_regs.etl_policy_registry import installed_policies
    from spicy_regs.etl_receipts import DatasetPolicy
    from spicy_regs.policy_migrations import _recorded, descriptor_digest
    from spicy_regs.subject_catalog import descriptor_of

    installed_digest, earlier_entries = _recorded(dataset)
    curr_policy = installed_policies().get(dataset)
    if not installed_digest or not earlier_entries or curr_policy is None:
        return False
    if descriptor_digest(curr_policy) != installed_digest:
        return False
    policies = artifact.root["spec"].get("etlReceipts", {}).get("policies", ())
    receipt_descriptor = next((p for p in policies if p.get("dataset") == dataset), None)
    if (receipt_descriptor is not None
            and descriptor_digest(DatasetPolicy.from_descriptor(descriptor_of(receipt_descriptor))) != installed_digest):
        return False
    if set(curr_policy.subject_schema.names) != set(curr_cols):
        return False
    return any(set(entry.policy.subject_schema.names) == set(prior_cols) for entry in earlier_entries)


def _instant(seconds: float | None = None) -> str:
    """A ``publishedAt`` value for ``seconds`` since the epoch, or for now: UTC, whole seconds, a trailing Z."""
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(seconds))


def _generation_entry(entry: Mapping | None) -> dict | None:
    """``entry`` without ``publishedAt``: the generation it names, not when the pointer moved to it."""
    return None if entry is None else {key: value for key, value in entry.items() if key != "publishedAt"}


def _assert_family_unchanged(index: Mapping, prior_index: Mapping, family: str, *, exact: bool = False) -> None:
    """Hold the captured generation, or the complete captured entry when ``exact`` includes ``publishedAt``."""
    before, current = prior_index["families"].get(family), index["families"].get(family)
    unchanged = current == before if exact else _generation_entry(current) == _generation_entry(before)
    if not unchanged:
        raise PublicationError("Family changed since the build read its inputs; rebuild before publishing")


def _assert_parents_current(index: Mapping, parents: Mapping) -> None:
    """Hold managed parents to the exact index used by the conditional write."""
    from spicy_regs.generations import _check_parents

    try:
        _check_parents(parents, index)
    except ValueError as exc:
        raise PublicationError("Managed parent changed since the build read its inputs; rebuild before publishing") from exc


def _merge_family(index: dict, family: str, entry: dict) -> tuple[dict, bytes]:
    """Update one family, preserving unique subject and receipt-only dataset ownership.

    Ownership is what an entry lists. A shared log (``subject_catalog.SHARED_LOG``) is never listed, so every other
    dataset, a retry checkpoint included, keeps exactly one family, by the same rule every index reader applies.
    """
    from rulespec_artifacts import canonical_json_bytes

    datasets = {key.removesuffix(".parquet") for key in entry["tables"]}
    datasets.update(entry.get("etlReceipts", {}).get("datasets", []))
    for owner, other in index["families"].items():
        owned = {key.removesuffix(".parquet") for key in other["tables"]}
        owned.update(other.get("etlReceipts", {}).get("datasets", []))
        if owner != family and (overlap := datasets & owned):
            raise PublicationError(f"{sorted(overlap)} already belongs to family {owner}")
    updated = deepcopy(index)
    updated["families"][family] = entry
    raw = canonical_json_bytes(updated)
    parse_index(raw)
    if len(raw) >= INDEX_WARNING_BYTES:
        logger.warning(
            "publication: {} reached {:,} bytes ({:.1f}% of {:,}-byte INDEX_LIMIT across {} families)",
            INDEX_V2_KEY,
            len(raw),
            100.0 * len(raw) / INDEX_LIMIT,
            INDEX_LIMIT,
            len(updated["families"]),
        )
    return updated, raw


#: When the one-time ``publishedAt`` backfill was applied to the live index (2026-10-03, round 5, its only run; the
#: command was removed once every entry carried the key). Every ``publishedAt`` at or before it was written by that
#: backfill: the last object write under the generation's prefix, with the pointer moved at or after it. Every later
#: one was stamped at the pointer write. A writer-stamped value at or before this instant would be the move itself,
#: which "at or after" still describes.
PUBLISHED_AT_BACKFILLED_THROUGH = "2026-10-03T16:13:56Z"


def published_at_basis(instant: str | None) -> str | None:
    """What a ``publishedAt`` value observed: ``pointer_move``, or ``last_object_write`` for one the backfill wrote."""
    if instant is None:
        return None
    moved = datetime.fromisoformat(instant) > datetime.fromisoformat(PUBLISHED_AT_BACKFILLED_THROUGH)
    return "pointer_move" if moved else "last_object_write"


def receipt_members(index: Mapping, *, dataset: str | None = None) -> tuple[Member, ...]:
    """Resolve the shared receipt table from the same captured index as subjects.

    Dataset-scoped reads require receipts in that subject's selected family;
    no bare-key or previous-generation fallback is permitted. Unscoped reads
    combine the receipt member of every selected migrated family.
    """
    entries = list(index["families"].values())
    if dataset is not None:
        from spicy_regs.subject_catalog import shared_receipt_logs
        if dataset in shared_receipt_logs():
            raise PublicationError(f"{dataset} is a shared log with no owning family: read its rows from the "
                                   "receipt member of one of the family's own datasets")
        owner = table_owner(index, dataset + ".parquet")
        if owner is not None:
            if dataset not in owner[1].get("etlReceipts", {}).get("datasets", []):
                raise PublicationError(f"Dataset has no generation-bound receipts: {dataset}")
            entries = [owner[1]]
        else:
            entries = [entry for entry in entries if dataset in entry.get("etlReceipts", {}).get("datasets", [])]
            if len(entries) != 1:
                raise PublicationError(f"Dataset has no unambiguous generation-bound receipts: {dataset}")
    return tuple(Member(f"{entry['prefix']}/{receipt['key']}", receipt["sha256"],
                        receipt["byteSize"], receipt["rows"])
                 for entry in entries if (receipt := entry.get("etlReceipts")))
