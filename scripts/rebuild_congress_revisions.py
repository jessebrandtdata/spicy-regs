#!/usr/bin/env python3
"""Bootstrap dated-revision cutover tables for amendments, nominations, and treaties.

Reconstructs authentic revision-schema Parquet tables (``congress-subjects/2``
for ``amendments``, ``congress-subjects/4`` for ``nominations``, and
``congress-subjects/3`` for ``treaties``) from immutable R2
``source-evidence/`` lineage blobs first, live-fetching from Congress.gov ONLY
the remaining un-evidenced gaps (with resumable fsynced disk checkpoints and
``#405`` HTTP 5xx refusal resilience), then enforcing a strict fail-closed
parity check against the live pre-revision R2 table.

Every verified local build stages an admitted immutable generation alongside its
sealed ``CaptureEvidence`` (inheriting the live prior generation root and
carrying ``congress-index-selection`` for nominations/treaties). Operators can
inspect the local output and report first, then run ``--publish-staged`` to
publish THAT exact verified generation and sealed evidence bundle without
rebuilding or losing live Congress.gov wire provenance. Both ``--publish`` and
``--publish-staged`` are OFF by default.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import date, datetime
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4
import zlib

import duckdb
import httpx
from loguru import logger
import pyarrow.parquet as pq
from rulespec_artifacts import ArtifactPin
from spicy_docs.reading.json_input import load_decimal_json
from spicy_docs.reading.paged_json import PagedJsonSourceError
from spicy_docs.schemas.congress_activity_tables import shape_amendment
from spicy_docs.sources.congress.listing import (
    LIST_ROUTES,
    MAX_LIMIT,
    CongressListingReader,
    list_route_url,
)
from spicy_docs.transport.credentials import scrub_credential
from spicy_docs.transport.http import RetryableHTTPStatusError

from spicy_regs.congress_revisions import (
    DATED_CONGRESS_TABLES,
    LOGICAL_IDENTITIES,
    REDERIVED_REVISION_COLUMNS,
    REQUIRED_REVISION_COLUMNS,
    compatible_list_observation,
    compatible_list_to_detail_completion,
    current_source_relation_sql,
    is_frozen_amendment_latest_action_advance,
    list_record_sha256,
    logical_key_for_row,
    require_revision_schema,
    revision_sha256,
    select_current_rows,
    validate_revision_instant,
    validate_revision_row,
)
from spicy_regs.congress_subjects import IDENTITIES, INPUT_COLUMNS, subject_schema
from spicy_regs.congress_tables import as_builder_input, to_public
from spicy_regs.generations import admit_generation_for_publication, build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.navigation_read_outcomes import (
    POLICIES as NAVIGATION_OUTCOME_POLICIES,
    family_tables,
)
from spicy_regs.public_url import resolve_r2_base_url
from spicy_regs.source_evidence import CaptureEvidence, SourceEvidenceError, verify_evidence
from spicy_regs.sources import publication, r2
from spicy_regs.sources.congress_bills import (
    API_KEY_ENV_VARS,
    _resolve_api_key,
    list_identity,
    listing_reader,
)
from spicy_regs.transforms.build_amendments import (
    BUDGET as AMENDMENTS_BUDGET,
    CHECKED_THROUGH_KEY,
    DETAIL_REFUSED_KEY,
    MAX_DETAIL_REFUSALS_PER_RUN,
    MAX_PAGES as AMENDMENTS_MAX_PAGES,
    _amendment_id,
    _checked_through_metadata,
    _is_refusal_in_cooldown,
    _is_server_5xx_error,
    _prior_checked_through,
    _prior_detail_refused,
    _read_detail as read_amendment_detail,
    _refusal_key,
    _shape_revision_row as shape_amendment_revision_row,
)
from spicy_regs.transforms.build_congress_index import (
    INDEX_SPECS,
    MAX_PAGES as INDEX_MAX_PAGES,
    _detail as read_index_detail,
    _Listed,
    _shape_index_revision_row,
)
from spicy_regs.transforms.table_merge import merge_table

SUPPORTED_FAMILIES: tuple[str, ...] = DATED_CONGRESS_TABLES
USER_AGENT = "spicy-regs-congress-revisions-rebuild/1.0 (+https://github.com/mikewolfd/spicy-regs)"
DEFAULT_MAX_HISTORY = 500
DEFAULT_WORKERS = 16
MAX_CONTROL_BYTES = 64 * 1024 * 1024
MAX_BLOB_BYTES = 32 * 1024 * 1024
MAX_PARQUET_BYTES = 256 * 1024 * 1024
_HASH_CHUNK = 64 * 1024
_SHA256_RE = re.compile(r"^sha256:([0-9a-f]{64})$")
_REVISION_META_COLUMNS = frozenset(REQUIRED_REVISION_COLUMNS)

_ROUTE_PATTERNS: dict[str, tuple[tuple[str, re.Pattern[str]], ...]] = {
    "amendments": (
        ("list", re.compile(r"^/v3/amendment(?:/(\d+))?$")),
        ("detail", re.compile(r"^/v3/amendment/(\d+)/([a-zA-Z]+)/(\d+)$")),
    ),
    "nominations": (
        ("list", re.compile(r"^/v3/nomination(?:/(\d+))?$")),
        ("detail", re.compile(r"^/v3/nomination/(\d+)/([^/]+)$")),
        ("committees", re.compile(r"^/v3/nomination/(\d+)/([^/]+)/committees$")),
        ("hearings", re.compile(r"^/v3/nomination/(\d+)/([^/]+)/hearings$")),
    ),
    "treaties": (
        ("list", re.compile(r"^/v3/treaty(?:/(\d+))?$")),
        ("detail", re.compile(r"^/v3/treaty/(\d+)/(\d+)$")),
    ),
}

_ROUTE_NAME_BY_KIND: dict[tuple[str, str], str] = {
    ("amendments", "list"): "amendment",
    ("amendments", "detail"): "amendment-detail",
    ("nominations", "list"): "nomination",
    ("nominations", "detail"): "nomination-detail",
    ("nominations", "committees"): "nomination-committees",
    ("nominations", "hearings"): "nomination-hearings",
    ("treaties", "list"): "treaty",
    ("treaties", "detail"): "treaty-detail",
}

_AMENDMENT_DETAIL_COLUMNS = (
    "sponsor_bioguide_id",
    "sponsor_full_name",
    "amended_bill_id",
    "amended_amendment_id",
)


class CutoverError(RuntimeError):
    """Base error for Congress revisions cutover bootstrap."""


class CutoverConflictError(ValueError):
    """Raised fail-closed when two same-date observations disagree on shaped facts."""


class CutoverParityError(ValueError):
    """Raised fail-closed when rebuilt output fails schema, metadata, or live-R2 parity checks."""


class CutoverIncompleteError(RuntimeError):
    """Raised when a bounded run stops with remaining live-fetch gaps saved in checkpoints."""


@dataclass(frozen=True, slots=True)
class RetainedCapture:
    hop_index: int
    journal_pos: int
    kind: str
    url_key: tuple[str, ...] | None
    sha256: str
    byte_size: int
    content_encoding: str
    requested_url: str
    observed_at: str | None


@dataclass(frozen=True, slots=True)
class HopRecord:
    hop_index: int
    generation_digest: str
    source_evidence_digests: tuple[str, ...]
    captures: tuple[RetainedCapture, ...]


@dataclass(frozen=True)
class LineageWalkResult:
    family: str
    live_entry: dict[str, Any]
    live_root_raw: bytes
    total_hops: int
    evidenced_hops: int
    hops: tuple[HopRecord, ...]
    unique_blobs: dict[str, int]  # sha256 -> byte_size


@dataclass(frozen=True, slots=True)
class _OrphanDetailRef:
    hop_index: int
    detail_sha256: str
    detail_byte_size: int
    detail_encoding: str
    committees_refs: tuple[tuple[str, int, str], ...] = ()
    hearings_refs: tuple[tuple[str, int, str], ...] = ()


@dataclass
class ReplayState:
    family: str
    revisions: dict[tuple[str, ...], dict[datetime, dict[str, Any]]] = field(default_factory=dict)
    latest_list: dict[tuple[str, ...], tuple[datetime, str, dict[str, Any]]] = field(default_factory=dict)
    seen_list_digests: dict[tuple[tuple[str, ...], datetime], str] = field(default_factory=dict)
    orphan_details: dict[tuple[str, ...], _OrphanDetailRef] = field(default_factory=dict)
    frozen_list_refresh: dict[tuple[str, ...], tuple[datetime, str, dict[str, Any]]] = field(default_factory=dict)
    list_captures_replayed: int = 0
    detail_captures_replayed: int = 0
    multi_revision_keys: int = 0

    def all_rows(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for by_dt in self.revisions.values():
            rows.extend(by_dt.values())
        return rows


@dataclass(frozen=True)
class GapPlan:
    family: str
    live_row_count: int
    replayed_revision_count: int
    replayed_current_count: int
    multi_revision_key_count: int
    missing_list_keys: tuple[tuple[str, ...], ...]
    stale_list_keys: tuple[tuple[str, ...], ...]
    list_gap_congresses: tuple[int, ...]
    detail_gap_keys: tuple[tuple[str, ...], ...]
    known_refused_in_cooldown: tuple[str, ...]
    live_checked_through: dict[str, date]
    live_detail_refused: dict[str, dict[str, Any]]
    live_by_congress: dict[str, int]
    replayed_by_congress: dict[str, int]
    frozen_list_refresh_keys: tuple[tuple[str, ...], ...] = ()

    def summary(self) -> dict[str, Any]:
        return {
            "family": self.family,
            "live_row_count": self.live_row_count,
            "replayed_revision_count": self.replayed_revision_count,
            "replayed_current_count": self.replayed_current_count,
            "multi_revision_key_count": self.multi_revision_key_count,
            "missing_list_key_count": len(self.missing_list_keys),
            "stale_list_key_count": len(self.stale_list_keys),
            "frozen_list_refresh_key_count": len(self.frozen_list_refresh_keys),
            "frozen_list_refresh_keys": [
                ":".join(k) if len(k) > 1 else k[0] for k in self.frozen_list_refresh_keys
            ],
            "list_gap_congresses": list(self.list_gap_congresses),
            "detail_gap_key_count": len(self.detail_gap_keys),
            "known_refused_in_cooldown": list(self.known_refused_in_cooldown),
            "live_by_congress": self.live_by_congress,
            "replayed_by_congress": self.replayed_by_congress,
        }


@dataclass(frozen=True)
class GapFillResult:
    live_list_congresses_walked: tuple[int, ...]
    orphan_details_resolved: int
    live_details_fetched: int
    live_details_resumed_from_checkpoint: int
    live_details_refused_5xx: tuple[str, ...]
    checked_through: dict[str, date]
    detail_refused: dict[str, dict[str, Any]]
    remaining_detail_gaps: int
    detail_only_retained_resolved: int = 0


@dataclass(frozen=True)
class TableValidationReport:
    family: str
    total_rows: int
    current_rows: int
    multi_revision_keys: int
    duckdb_current_rows: int
    builder_roundtrip_rows: int
    checked_through: dict[str, str]
    detail_refused: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class ParityReport:
    family: str
    validation: TableValidationReport
    live_logical_keys: int
    rebuilt_logical_keys: int
    added_logical_keys: int
    live_by_congress: dict[str, int]
    rebuilt_by_congress: dict[str, int]
    metrics: dict[str, dict[str, int]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "family": self.family,
            "total_rows": self.validation.total_rows,
            "current_rows": self.validation.current_rows,
            "multi_revision_keys": self.validation.multi_revision_keys,
            "duckdb_current_rows": self.validation.duckdb_current_rows,
            "builder_roundtrip_rows": self.validation.builder_roundtrip_rows,
            "live_logical_keys": self.live_logical_keys,
            "rebuilt_logical_keys": self.rebuilt_logical_keys,
            "added_logical_keys": self.added_logical_keys,
            "live_by_congress": self.live_by_congress,
            "rebuilt_by_congress": self.rebuilt_by_congress,
            "metrics": self.metrics,
            "checked_through": self.validation.checked_through,
            "detail_refused_keys": sorted(self.validation.detail_refused),
        }


def _sha256_hex(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _verify_bytes(raw: bytes, expected_sha256: str, expected_size: int | None = None, *, label: str = "blob") -> bytes:
    match = _SHA256_RE.fullmatch(expected_sha256)
    if match is None:
        raise SourceEvidenceError(f"{label}: invalid expected sha256 {expected_sha256!r}")
    actual_hex = _sha256_hex(raw)
    if actual_hex != match.group(1):
        raise SourceEvidenceError(
            f"{label}: sha256 mismatch (expected {expected_sha256}, got sha256:{actual_hex})"
        )
    if expected_size is not None and len(raw) != expected_size:
        raise SourceEvidenceError(
            f"{label}: byte_size mismatch (expected {expected_size}, got {len(raw)})"
        )
    return raw


def _verify_file_streaming(
    path: Path, expected_sha256: str, expected_size: int | None = None, *, label: str = "blob"
) -> None:
    """Verify an on-disk cached file without buffering its full bytes in memory."""
    match = _SHA256_RE.fullmatch(expected_sha256)
    if match is None:
        raise SourceEvidenceError(f"{label}: invalid expected sha256 {expected_sha256!r}")
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as fh:
        while chunk := fh.read(_HASH_CHUNK):
            size += len(chunk)
            digest.update(chunk)
    actual_hex = digest.hexdigest()
    if actual_hex != match.group(1):
        raise SourceEvidenceError(
            f"{label}: sha256 mismatch (expected {expected_sha256}, got sha256:{actual_hex})"
        )
    if expected_size is not None and size != expected_size:
        raise SourceEvidenceError(f"{label}: byte_size mismatch (expected {expected_size}, got {size})")


def _decode_blob(raw: bytes, content_encoding: str | None) -> bytes:
    enc = (content_encoding or "identity").strip().lower()
    if enc in ("", "identity"):
        if raw.startswith(b"\x1f\x8b"):
            return zlib.decompress(raw, 16 + zlib.MAX_WBITS)
        return raw
    if enc in ("gzip", "x-gzip"):
        return zlib.decompress(raw, 16 + zlib.MAX_WBITS)
    if enc == "deflate":
        try:
            return zlib.decompress(raw)
        except zlib.error:
            return zlib.decompress(raw, -zlib.MAX_WBITS)
    raise SourceEvidenceError(f"Unsupported retained blob content_encoding: {content_encoding!r}")


def _extract_records(route_name: str, raw: bytes, content_encoding: str | None = None) -> list[dict[str, Any]]:
    decoded = _decode_blob(raw, content_encoding)
    doc = load_decimal_json(decoded, source=f"retained {route_name}", error_type=PagedJsonSourceError)
    if not isinstance(doc, Mapping):
        raise SourceEvidenceError(f"Retained {route_name} response is not a JSON object")
    route = LIST_ROUTES[route_name]
    key_path = (route.records_key,) if isinstance(route.records_key, str) else tuple(route.records_key)
    payload: Any = doc
    for segment in key_path:
        if not isinstance(payload, Mapping):
            payload = None
            break
        payload = payload.get(segment)
    if payload is None:
        return []
    if route.single_record:
        if not isinstance(payload, Mapping):
            raise SourceEvidenceError(f"Retained {route_name} '{route.records_key}' is not an object")
        return [dict(payload)]
    if isinstance(payload, Mapping):
        return [dict(payload)]
    if not isinstance(payload, list):
        raise SourceEvidenceError(f"Retained {route_name} '{route.records_key}' is not a list or object")
    records: list[dict[str, Any]] = []
    for item in payload:
        if not isinstance(item, Mapping):
            raise SourceEvidenceError(f"Retained {route_name} element is not an object")
        records.append(dict(item))
    return records


def _classify_capture_url(family: str, requested_url: str) -> tuple[str, tuple[str, ...] | None] | None:
    parsed = urlsplit(requested_url)
    if parsed.scheme != "https" or parsed.hostname != "api.congress.gov":
        return None
    for kind, pattern in _ROUTE_PATTERNS[family]:
        match = pattern.fullmatch(parsed.path)
        if not match:
            continue
        if kind == "list":
            return kind, None
        if family == "amendments":
            congress, amdt_type, number = match.groups()
            return kind, (f"{congress}-{amdt_type.lower()}-{number}",)
        if family == "nominations":
            congress, nom_num = match.groups()
            return kind, (congress, f"PN{nom_num}")
        if family == "treaties":
            congress, number = match.groups()
            return kind, (congress, number, "")
    return None


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


class R2ArtifactStore:
    """Verified, disk-cached reader for immutable R2 generations and source-evidence blobs."""

    def __init__(
        self,
        *,
        base_url: str,
        cache_dir: Path,
        fetch: Callable[[str], bytes] | None = None,
        index: Mapping[str, Any] | None = None,
        user_agent: str = USER_AGENT,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.cache_dir = cache_dir
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._fetch_override = fetch
        self._injected_index = dict(index) if index is not None else None
        self._user_agent = user_agent
        self._thread_local = threading.local()
        self._clients: list[httpx.Client] = []
        self._clients_lock = threading.Lock()

    def _http_client(self) -> httpx.Client:
        client = getattr(self._thread_local, "client", None)
        if client is None:
            client = httpx.Client(
                headers={"User-Agent": self._user_agent},
                timeout=60.0,
                follow_redirects=True,
            )
            self._thread_local.client = client
            with self._clients_lock:
                self._clients.append(client)
        return client

    def close(self) -> None:
        with self._clients_lock:
            for client in self._clients:
                client.close()
            self._clients.clear()

    def __enter__(self) -> R2ArtifactStore:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def fetch_raw(
        self,
        key: str,
        *,
        max_bytes: int = MAX_CONTROL_BYTES,
        headers: Mapping[str, str] | None = None,
    ) -> bytes:
        clean_key = key.lstrip("/")
        if self._fetch_override is not None:
            raw = self._fetch_override(clean_key)
            if len(raw) > max_bytes:
                raise SourceEvidenceError(f"{clean_key}: exceeds byte bound ({len(raw)} > {max_bytes})")
            return raw
        url = f"{self.base_url}/{clean_key}"
        req_headers = dict(headers) if headers else None
        last_error: Exception | None = None
        for attempt in range(5):
            try:
                client = self._http_client()
                with client.stream("GET", url, headers=req_headers) as response:
                    if response.status_code in (429, 500, 502, 503, 504):
                        last_error = httpx.HTTPStatusError(
                            f"HTTP {response.status_code} for {clean_key}",
                            request=response.request,
                            response=response,
                        )
                        time.sleep(min(2.0**attempt * 0.5, 10.0))
                        continue
                    response.raise_for_status()
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in response.iter_bytes():
                        total += len(chunk)
                        if total > max_bytes:
                            raise SourceEvidenceError(f"{clean_key}: exceeds byte bound ({total} > {max_bytes})")
                        chunks.append(chunk)
                    return b"".join(chunks)
            except (httpx.TransportError, httpx.TimeoutException) as exc:
                last_error = exc
                time.sleep(min(2.0**attempt * 0.5, 10.0))
        raise SourceEvidenceError(f"Failed fetching {clean_key} after retries: {last_error}")

    def get_index(self) -> dict[str, Any]:
        if self._injected_index is not None:
            return dict(self._injected_index)
        raw = self.fetch_raw(
            publication.INDEX_V2_KEY,
            max_bytes=MAX_CONTROL_BYTES,
            headers={"Cache-Control": "no-cache"},
        )
        return publication.parse_index(raw)

    def _cache_path(self, subdir: str, sha256_digest: str) -> Path:
        match = _SHA256_RE.fullmatch(sha256_digest)
        if match is None:
            raise SourceEvidenceError(f"{subdir}: invalid cache digest {sha256_digest!r}")
        hex_digest = match.group(1)
        return self.cache_dir / subdir / hex_digest[:2] / hex_digest

    def get_verified_bytes(
        self,
        key: str,
        *,
        expected_sha256: str,
        expected_size: int | None = None,
        subdir: str = "blobs",
        max_bytes: int = MAX_BLOB_BYTES,
    ) -> bytes:
        cached = self._cache_path(subdir, expected_sha256)
        if cached.exists():
            raw = cached.read_bytes()
            try:
                return _verify_bytes(raw, expected_sha256, expected_size, label=key)
            except SourceEvidenceError:
                cached.unlink(missing_ok=True)
        raw = self.fetch_raw(key, max_bytes=max_bytes)
        _verify_bytes(raw, expected_sha256, expected_size, label=key)
        _atomic_write_bytes(cached, raw)
        return raw

    def ensure_cached_blob(self, sha256_digest: str, byte_size: int) -> None:
        """Ensure blob ``sha256_digest`` is verified on disk without returning/pinning its bytes in RAM."""
        key = "source-evidence/blobs/sha256/" + sha256_digest.removeprefix("sha256:")
        cached = self._cache_path("blobs", sha256_digest)
        if cached.exists():
            try:
                _verify_file_streaming(cached, sha256_digest, byte_size, label=key)
                return
            except SourceEvidenceError:
                cached.unlink(missing_ok=True)
        raw = self.fetch_raw(key, max_bytes=MAX_BLOB_BYTES)
        _verify_bytes(raw, sha256_digest, byte_size, label=key)
        _atomic_write_bytes(cached, raw)

    def get_artifact_root_with_raw(
        self, key: str, entry: Mapping[str, Any], *, subdir: str = "artifacts"
    ) -> tuple[bytes, dict[str, Any]]:
        digest = str(entry["artifactDigest"])
        cached = self._cache_path(subdir, digest)
        if cached.exists():
            raw = cached.read_bytes()
            try:
                return raw, publication.family_root(raw, entry)
            except Exception:
                cached.unlink(missing_ok=True)
        raw = self.fetch_raw(key, max_bytes=MAX_CONTROL_BYTES)
        root = publication.family_root(raw, entry)
        _atomic_write_bytes(cached, raw)
        return raw, root

    def get_artifact_root(self, key: str, entry: Mapping[str, Any], *, subdir: str = "artifacts") -> dict[str, Any]:
        _, root = self.get_artifact_root_with_raw(key, entry, subdir=subdir)
        return root

    def read_cached_blob(self, sha256_digest: str, byte_size: int) -> bytes:
        key = "source-evidence/blobs/sha256/" + sha256_digest.removeprefix("sha256:")
        return self.get_verified_bytes(
            key,
            expected_sha256=sha256_digest,
            expected_size=byte_size,
            subdir="blobs",
            max_bytes=MAX_BLOB_BYTES,
        )

    def download_live_member(self, index: Mapping[str, Any], table_key: str, destination: Path) -> Path:
        member = publication.single_member(index, table_key)
        if member.sha256 is None:
            raise SourceEvidenceError(f"{table_key}: live R2 member {member.path} lacks declared sha256")
        raw = self.get_verified_bytes(
            member.path,
            expected_sha256=member.sha256,
            expected_size=member.byte_size,
            subdir="live_tables",
            max_bytes=MAX_PARQUET_BYTES,
        )
        _atomic_write_bytes(destination, raw)
        return destination

    def download_live_table(self, index: Mapping[str, Any], family: str, destination: Path) -> Path:
        return self.download_live_member(index, f"{family}.parquet", destination)


def walk_retained_lineage(
    store: R2ArtifactStore,
    index: Mapping[str, Any],
    family: str,
    *,
    max_history: int = DEFAULT_MAX_HISTORY,
) -> LineageWalkResult:
    """Walk immutable R2 generation lineage for ``family`` and verify every retained journal."""
    if family not in SUPPORTED_FAMILIES:
        raise ValueError(f"Unsupported family {family!r}; expected one of {SUPPORTED_FAMILIES}")
    families = index.get("families", {})
    if family not in families:
        raise CutoverError(f"Family {family!r} is absent from live R2 publication index")
    live_entry = dict(families[family])
    entry = dict(live_entry)
    live_root_raw: bytes | None = None
    seen: set[str] = set()
    newest_first_hops: list[tuple[str, tuple[str, ...], tuple[RetainedCapture, ...]]] = []
    unique_blobs: dict[str, int] = {}
    evidenced_hops = 0

    for _ in range(max_history):
        digest = str(entry["artifactDigest"])
        if digest in seen:
            raise SourceEvidenceError(f"{family}: cycle in prior-generation lineage at {digest}")
        seen.add(digest)
        raw_root, root = store.get_artifact_root_with_raw(entry["prefix"] + "/artifact.json", entry)
        if live_root_raw is None:
            live_root_raw = raw_root
        if root["spec"].get("family") != family:
            raise SourceEvidenceError(f"{family}: generation {digest} changed family to {root['spec'].get('family')!r}")

        source_inputs = [item for item in root.get("inputs", []) if item.get("role") == "source-evidence"]
        hop_se_digests: list[str] = []
        hop_captures: list[RetainedCapture] = []
        if source_inputs:
            evidenced_hops += 1
        for src in source_inputs:
            se_digest = str(src["artifactDigest"])
            se_prefix = "source-evidence/" + se_digest.removeprefix("sha256:")
            se_root = store.get_artifact_root(se_prefix + "/artifact.json", src, subdir="source_evidence_roots")
            if se_root["spec"].get("family") != family or se_root["spec"].get("outcome") != "build-complete":
                raise SourceEvidenceError(
                    f"{family}: source-evidence {se_digest} has unexpected family/outcome {se_root['spec']!r}"
                )
            ev_version = se_root["spec"].get("evidence_version")
            declared: dict[str, dict[str, Any]] = {}
            for manifest_desc in se_root.get("memberManifests", []):
                m_raw = store.get_verified_bytes(
                    se_prefix + "/" + manifest_desc["objectKey"],
                    expected_sha256=manifest_desc["sha256"],
                    expected_size=manifest_desc["byteSize"],
                    subdir="manifests",
                    max_bytes=MAX_CONTROL_BYTES,
                )
                for member in json.loads(m_raw)["members"]:
                    declared[member["objectKey"]] = member
            journal_desc = declared.get("journal.jsonl")
            if journal_desc is None:
                raise SourceEvidenceError(f"{family}: source-evidence {se_digest} lacks declared journal.jsonl")
            j_raw = store.get_verified_bytes(
                se_prefix + "/journal.jsonl",
                expected_sha256=journal_desc["sha256"],
                expected_size=journal_desc["byteSize"],
                subdir="journals",
                max_bytes=MAX_CONTROL_BYTES,
            )
            hop_se_digests.append(se_digest)
            for position, line in enumerate(j_raw.splitlines(), 1):
                if not line.strip():
                    continue
                event = json.loads(line)
                if (
                    event.get("event") != "capture"
                    or event.get("method") != "GET"
                    or event.get("status_code") != 200
                    or event.get("response_complete", True) is not True
                    or event.get("body_retained", ev_version is None) is not True
                    or event.get("source_validation") == "refused"
                    or str(event.get("stage") or "").endswith(":refused")
                ):
                    continue
                classified = _classify_capture_url(family, str(event.get("requested_url") or ""))
                if classified is None:
                    continue
                kind, url_key = classified
                blob_sha = str(event.get("sha256") or "")
                if _SHA256_RE.fullmatch(blob_sha) is None:
                    raise SourceEvidenceError(f"{family}: capture in {se_digest}:{position} has invalid sha256")
                member_key = "blobs/sha256/" + blob_sha.removeprefix("sha256:")
                body = declared.get(member_key)
                if (
                    body is None
                    or body.get("sha256") != blob_sha
                    or body.get("byteSize") != event.get("byte_size")
                    or event.get("blob_member", member_key) != member_key
                ):
                    raise SourceEvidenceError(
                        f"{family}: capture in {se_digest}:{position} is not declared consistently by manifest"
                    )
                byte_size = int(body["byteSize"])
                prev_size = unique_blobs.get(blob_sha)
                if prev_size is not None and prev_size != byte_size:
                    raise SourceEvidenceError(f"{family}: inconsistent byteSize for {blob_sha}")
                unique_blobs[blob_sha] = byte_size
                hop_captures.append(
                    RetainedCapture(
                        hop_index=-1,  # assigned after chronological reversal
                        journal_pos=position,
                        kind=kind,
                        url_key=url_key,
                        sha256=blob_sha,
                        byte_size=byte_size,
                        content_encoding=str(event.get("content_encoding") or "identity"),
                        requested_url=str(event["requested_url"]),
                        observed_at=event.get("observed_at"),
                    )
                )

        newest_first_hops.append((digest, tuple(hop_se_digests), tuple(hop_captures)))
        priors = [item for item in root.get("inputs", []) if item.get("role") == "prior-generation"]
        if not priors:
            break
        if len(priors) != 1:
            raise SourceEvidenceError(f"{family}: generation {digest} has {len(priors)} prior-generation inputs")
        prior_digest = str(priors[0]["artifactDigest"])
        entry = {
            **priors[0],
            "prefix": f"generations/{family}/{prior_digest.removeprefix('sha256:')}",
        }
    else:
        raise CutoverError(f"{family}: lineage exceeded max_history={max_history} hops")

    assert live_root_raw is not None
    chronological: list[HopRecord] = []
    for hop_idx, (gen_digest, se_digests, raw_caps) in enumerate(reversed(newest_first_hops)):
        reindexed = tuple(
            RetainedCapture(
                hop_index=hop_idx,
                journal_pos=c.journal_pos,
                kind=c.kind,
                url_key=c.url_key,
                sha256=c.sha256,
                byte_size=c.byte_size,
                content_encoding=c.content_encoding,
                requested_url=c.requested_url,
                observed_at=c.observed_at,
            )
            for c in raw_caps
        )
        chronological.append(HopRecord(hop_idx, gen_digest, se_digests, reindexed))

    return LineageWalkResult(
        family=family,
        live_entry=live_entry,
        live_root_raw=live_root_raw,
        total_hops=len(chronological),
        evidenced_hops=evidenced_hops,
        hops=tuple(chronological),
        unique_blobs=unique_blobs,
    )


def _shape_family_row(
    family: str,
    list_record: Mapping[str, Any],
    *,
    list_digest: str,
    detail_record: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if family == "amendments":
        return shape_amendment_revision_row(list_record, list_digest=list_digest, detail_record=detail_record)
    return dict(
        _shape_index_revision_row(
            INDEX_SPECS[family],
            list_record,
            list_digest=list_digest,
            detail_record=detail_record,
        )
    )


def _shape_detail_only_revision_row(
    family: str,
    detail_record: Mapping[str, Any],
) -> dict[str, Any]:
    """Shape an authentic detail-only revision when a record vanished from list endpoints but retains verified /detail.

    Sets ``list_update_date = None`` and hashes ``"list": None`` in ``source_revision_sha256`` so
    zero list fields or digests are ever fabricated.
    """
    raw_detail_ts = detail_record.get("updateDate")
    validate_revision_instant(raw_detail_ts, field="detail_update_date", table=family)
    detail_ts = str(raw_detail_ts)
    if family == "amendments":
        row = dict(shape_amendment(detail_record))
    else:
        spec = INDEX_SPECS[family]
        row = dict(spec.shape(detail_record, detail_record))
        if family == "nominations" and row.get("detail_read") != "true":
            raise CutoverParityError(
                f"{family}: retained orphan detail for {logical_key_for_row(family, row)} lacks complete "
                "committees/hearings captures"
            )
    row["update_date"] = detail_ts
    row["list_update_date"] = None
    row["detail_update_date"] = detail_ts
    row["detail_read"] = "true"
    row["source_revision_sha256"] = revision_sha256(family, detail_record=detail_record)
    return row


def _logical_key_from_list(family: str, record: Mapping[str, Any]) -> tuple[str, ...]:
    if family == "amendments":
        return (_amendment_id(record),)
    shaped = INDEX_SPECS[family].shape(record, None)
    return logical_key_for_row(family, shaped)


def _verify_detail_identity(family: str, detail: Mapping[str, Any], expected_key: tuple[str, ...]) -> None:
    if family == "amendments":
        if "congress" in detail and "type" in detail and "number" in detail:
            stated = (_amendment_id(detail),)
            if stated != expected_key:
                raise SourceEvidenceError(f"amendments: detail identity {stated} differs from requested {expected_key}")
        return
    spec = INDEX_SPECS[family]
    stated_row = spec.shape(detail, detail)
    stated_key = logical_key_for_row(family, stated_row)
    if stated_key != expected_key:
        raise SourceEvidenceError(f"{family}: detail identity {stated_key} differs from requested {expected_key}")


def _non_meta_facts_equal(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    keys = (set(left) | set(right)) - _REVISION_META_COLUMNS
    return all(left.get(col) == right.get(col) for col in keys)


def _non_null_subset_compatible(
    baseline: Mapping[str, Any],
    superset: Mapping[str, Any],
    *,
    ignore_columns: frozenset[str] = frozenset(),
) -> bool:
    skip = _REVISION_META_COLUMNS | ignore_columns
    for col, base_val in baseline.items():
        if col in skip or base_val is None:
            continue
        if superset.get(col) != base_val:
            return False
    return True


def _merge_revision_row(
    family: str,
    existing: dict[str, Any],
    candidate: dict[str, Any],
) -> dict[str, Any]:
    """Resolve two observations at the same ``(logical_key, effective_dt)`` cleanly or fail closed."""
    if existing == candidate:
        return existing
    if existing.get("source_revision_sha256") == candidate.get("source_revision_sha256"):
        if _non_meta_facts_equal(existing, candidate):
            return candidate
        raise CutoverConflictError(
            f"{family}: identical source_revision_sha256 with differing columns for "
            f"{logical_key_for_row(family, existing)} at {existing.get('update_date')}"
        )

    ignore_cols = REDERIVED_REVISION_COLUMNS.get(family, frozenset())
    if compatible_list_to_detail_completion(family, existing, candidate, ignore_columns=ignore_cols):
        return candidate
    if compatible_list_to_detail_completion(family, candidate, existing, ignore_columns=ignore_cols):
        return existing

    # Cleanly absorb a compatible list-only observation at T2 when an already detail-read row
    # at effective update_date=T2 (sourced from list_update_date < T2 with detail_update_date=T2)
    # agrees on every non-null shaped column of the list-only row.
    if existing.get("detail_read") == "true" and candidate.get("detail_read") == "false":
        if _non_null_subset_compatible(candidate, existing, ignore_columns=ignore_cols):
            return existing
    elif existing.get("detail_read") == "false" and candidate.get("detail_read") == "true":
        if _non_null_subset_compatible(existing, candidate, ignore_columns=ignore_cols):
            return candidate

    # Two observations with the same detail_read state at the exact same effective timestamp:
    # allow lossless enrichment (e.g., nomination committees/hearings added on re-read) or
    # identical shaped facts (unmapped upstream raw JSON key addition), while failing closed
    # on any contradictory shaped column value.
    if existing.get("detail_read") == "true" and candidate.get("detail_read") == "true":
        if _non_null_subset_compatible(existing, candidate, ignore_columns=ignore_cols):
            return candidate
        if _non_null_subset_compatible(candidate, existing, ignore_columns=ignore_cols):
            return existing
    elif existing.get("detail_read") == "false" and candidate.get("detail_read") == "false":
        if _non_meta_facts_equal(existing, candidate):
            return candidate

    diffs = sorted(
        col
        for col in (set(existing) | set(candidate)) - _REVISION_META_COLUMNS
        if existing.get(col) != candidate.get(col)
    )
    raise CutoverConflictError(
        f"{family}: conflicting same-date revisions for {logical_key_for_row(family, existing)} "
        f"at {existing.get('update_date')} (differing columns: {diffs})"
    )


def _row_list_dt(family: str, row: Mapping[str, Any]) -> datetime | None:
    list_ts = row.get("list_update_date")
    if list_ts is None:
        return None
    return validate_revision_instant(list_ts, field="list_update_date", table=family)


def _latest_action_already_superseded(
    state: ReplayState,
    key: tuple[str, ...],
    after_dt: datetime,
    list_row: Mapping[str, Any],
) -> bool:
    """Whether a strictly newer recorded revision already matches or supersedes ``list_row``'s latestAction."""
    new_date = list_row.get("latest_action_date")
    new_text = list_row.get("latest_action_text")
    for eff_dt, rev in state.revisions.get(key, {}).items():
        if eff_dt <= after_dt:
            continue
        rev_date = rev.get("latest_action_date")
        rev_text = rev.get("latest_action_text")
        if (rev_date, rev_text) == (new_date, new_text):
            return True
        if rev_date is not None and new_date is not None and str(rev_date) > str(new_date):
            return True
    return False


def _has_detail_read_at_list_dt(
    state: ReplayState,
    key: tuple[str, ...],
    list_dt: datetime,
    list_row: Mapping[str, Any],
    *,
    list_record: dict[str, Any] | None = None,
    list_digest: str | None = None,
) -> bool:
    """Whether ``state`` already holds a detail-read revision covering ``list_dt`` (or queues frozen-list refresh)."""
    ignore_cols = REDERIVED_REVISION_COLUMNS.get(state.family, frozenset())
    ordered_details = [
        (eff_dt, rev)
        for eff_dt, rev in sorted(state.revisions.get(key, {}).items(), reverse=True)
        if rev.get("detail_read") == "true"
    ]
    same_list_dt = [
        (eff_dt, rev)
        for eff_dt, rev in ordered_details
        if _row_list_dt(state.family, rev) == list_dt
    ]
    if same_list_dt:
        if any(compatible_list_observation(state.family, rev, list_row) for _, rev in same_list_dt):
            return True
        newest_eff_dt, newest_rev = same_list_dt[0]
        if state.family == "amendments" and is_frozen_amendment_latest_action_advance(newest_rev, list_row):
            if not _latest_action_already_superseded(state, key, newest_eff_dt, list_row):
                if list_record is not None and list_digest is not None:
                    state.frozen_list_refresh[key] = (list_dt, list_digest, list_record)
            return True
        raise CutoverConflictError(
            f"{state.family}: conflicting same-date list observation for {key} "
            f"at {list_row.get('list_update_date')}"
        )

    same_eff_dt = [(eff_dt, rev) for eff_dt, rev in ordered_details if eff_dt == list_dt]
    if same_eff_dt:
        if any(_non_null_subset_compatible(list_row, rev, ignore_columns=ignore_cols) for _, rev in same_eff_dt):
            return True
        newest_eff_dt, newest_rev = same_eff_dt[0]
        if state.family == "amendments" and is_frozen_amendment_latest_action_advance(newest_rev, list_row):
            if not _latest_action_already_superseded(state, key, newest_eff_dt, list_row):
                if list_record is not None and list_digest is not None:
                    state.frozen_list_refresh[key] = (list_dt, list_digest, list_record)
            return True
        raise CutoverConflictError(
            f"{state.family}: conflicting same-date list observation for {key} "
            f"at {list_row.get('list_update_date')}"
        )
    return False


def _record_revision(
    state: ReplayState,
    key: tuple[str, ...],
    row: dict[str, Any],
    *,
    list_record: dict[str, Any] | None = None,
    list_digest: str | None = None,
) -> None:
    eff_dt = validate_revision_instant(row["update_date"], field="update_date", table=state.family)
    row_list_dt = _row_list_dt(state.family, row)
    if row.get("detail_read") == "false":
        list_ts = row.get("list_update_date") or row["update_date"]
        list_dt = validate_revision_instant(list_ts, field="list_update_date", table=state.family)
        if _has_detail_read_at_list_dt(
            state,
            key,
            list_dt,
            row,
            list_record=list_record,
            list_digest=list_digest,
        ):
            pending_frozen = state.frozen_list_refresh.get(key)
            if pending_frozen is not None and row_list_dt is not None and row_list_dt > pending_frozen[0]:
                state.frozen_list_refresh.pop(key, None)
            return
        existing_stub = state.revisions.get(key, {}).get(eff_dt)
        if (
            existing_stub is not None
            and existing_stub.get("detail_read") == "false"
            and state.family == "amendments"
            and is_frozen_amendment_latest_action_advance(existing_stub, row)
        ):
            if not _latest_action_already_superseded(state, key, eff_dt, row):
                if list_record is not None and list_digest is not None:
                    state.frozen_list_refresh[key] = (list_dt, list_digest, list_record)
            return
    by_dt = state.revisions.setdefault(key, {})
    existing = by_dt.get(eff_dt)
    if existing is None:
        by_dt[eff_dt] = row
    else:
        by_dt[eff_dt] = _merge_revision_row(state.family, existing, row)

    # Clear any pending frozen-list refresh once a strictly newer list_update_date lands.
    pending_frozen = state.frozen_list_refresh.get(key)
    if pending_frozen is not None and row_list_dt is not None and row_list_dt > pending_frozen[0]:
        state.frozen_list_refresh.pop(key, None)

    # Cross-instant list-only stub coalescing: when Congress.gov /detail carries a newer updateDate
    # than /list (e.g. +1s), coalesce a prior detail_read='false' stub at exact list_update_date=L
    # ONLY when its stored source_revision_sha256 cryptographically equals ``list_digest``.
    if row.get("detail_read") == "true" and row_list_dt is not None and list_digest is not None:
        if eff_dt > row_list_dt:
            stub = by_dt.get(row_list_dt)
            if stub is not None and stub.get("detail_read") == "false":
                stub_list_ts = stub.get("list_update_date") or stub.get("update_date")
                stub_list_dt = validate_revision_instant(
                    stub_list_ts, field="list_update_date", table=state.family
                )
                if stub_list_dt == row_list_dt and stub.get("source_revision_sha256") == list_digest:
                    by_dt.pop(row_list_dt, None)


def _register_list_observation(
    state: ReplayState,
    key: tuple[str, ...],
    list_dt: datetime,
    list_digest: str,
    list_record: dict[str, Any],
) -> None:
    prev_digest = state.seen_list_digests.get((key, list_dt))
    if prev_digest is None:
        state.seen_list_digests[(key, list_dt)] = list_digest
    elif prev_digest != list_digest:
        # Verify shaped list facts do not conflict at the same list_update_date.
        list_row = _shape_family_row(state.family, list_record, list_digest=list_digest, detail_record=None)
        existing = state.revisions.get(key, {}).get(list_dt)
        if existing is not None:
            if compatible_list_observation(state.family, existing, list_row):
                pass
            else:
                ignore_cols = REDERIVED_REVISION_COLUMNS.get(state.family, frozenset())
                if existing.get("detail_read") == "true" and _non_null_subset_compatible(
                    list_row, existing, ignore_columns=ignore_cols
                ):
                    state.seen_list_digests[(key, list_dt)] = list_digest
                elif existing.get("detail_read") == "false" and _non_meta_facts_equal(existing, list_row):
                    state.seen_list_digests[(key, list_dt)] = list_digest
                elif state.family == "amendments" and is_frozen_amendment_latest_action_advance(existing, list_row):
                    # Deferred to _record_revision / _has_detail_read_at_list_dt so frozen_list_refresh is tracked.
                    pass
                else:
                    raise CutoverConflictError(
                        f"{state.family}: conflicting same-date list observation for {key} at {list_record['updateDate']}"
                    )
    cur_latest = state.latest_list.get(key)
    prior_max_dt = max(state.revisions[key]) if key in state.revisions else None
    if (cur_latest is None or list_dt >= cur_latest[0]) and (prior_max_dt is None or list_dt >= prior_max_dt):
        state.latest_list[key] = (list_dt, list_digest, list_record)


def _assemble_detail_from_refs(
    store: R2ArtifactStore,
    family: str,
    url_key: tuple[str, ...],
    detail_ref: tuple[str, int, str],
    committees_refs: Sequence[tuple[str, int, str]] = (),
    hearings_refs: Sequence[tuple[str, int, str]] = (),
) -> dict[str, Any]:
    detail_route = _ROUTE_NAME_BY_KIND[(family, "detail")]
    raw = store.read_cached_blob(detail_ref[0], detail_ref[1])
    details = _extract_records(detail_route, raw, detail_ref[2])
    if len(details) != 1:
        raise SourceEvidenceError(f"{family}: retained detail for {url_key} contained {len(details)} records")
    detail = dict(details[0])
    _verify_detail_identity(family, detail, url_key)
    if family == "nominations":
        if committees_refs:
            committees: list[dict[str, Any]] = []
            for sha, size, enc in committees_refs:
                c_raw = store.read_cached_blob(sha, size)
                committees.extend(_extract_records("nomination-committees", c_raw, enc))
            detail["committee_records"] = committees
        if hearings_refs:
            hearings: list[dict[str, Any]] = []
            for sha, size, enc in hearings_refs:
                h_raw = store.read_cached_blob(sha, size)
                hearings.extend(_extract_records("nomination-hearings", h_raw, enc))
            detail["hearing_records"] = hearings
    return detail


def _prefetch_blobs_bounded(
    store: R2ArtifactStore,
    unique_blobs: Mapping[str, int],
    *,
    workers: int,
) -> None:
    """Download/verify all retained blobs to disk with bounded in-flight futures and zero RAM retention."""
    if not unique_blobs:
        return
    worker_count = max(1, workers)
    max_in_flight = worker_count * 4
    blob_iter = iter(unique_blobs.items())
    in_flight: set[Future[None]] = set()
    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        try:
            while True:
                while len(in_flight) < max_in_flight:
                    try:
                        sha, size = next(blob_iter)
                    except StopIteration:
                        break
                    in_flight.add(pool.submit(store.ensure_cached_blob, sha, size))
                if not in_flight:
                    break
                done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                for fut in done:
                    fut.result()
        except BaseException:
            for fut in in_flight:
                fut.cancel()
            raise


def replay_retained_captures(
    store: R2ArtifactStore,
    lineage: LineageWalkResult,
    *,
    workers: int = DEFAULT_WORKERS,
) -> ReplayState:
    """Download/verify retained blobs to disk cache and replay hops chronologically with bounded RAM."""
    family = lineage.family
    if lineage.unique_blobs:
        logger.info("{}: verifying/caching {:,} unique retained R2 blobs...", family, len(lineage.unique_blobs))
        _prefetch_blobs_bounded(store, lineage.unique_blobs, workers=workers)

    state = ReplayState(family=family)
    list_route = _ROUTE_NAME_BY_KIND[(family, "list")]

    for hop in lineage.hops:
        if not hop.captures:
            continue
        # 1. Collect list observations in this hop (supporting multi-pass pooled walks).
        hop_lists: dict[tuple[str, ...], dict[datetime, tuple[str, dict[str, Any]]]] = defaultdict(dict)
        hop_detail_refs: dict[tuple[str, ...], tuple[str, int, str]] = {}
        hop_comm_by_url: dict[tuple[str, ...], dict[str, tuple[str, int, str]]] = defaultdict(dict)
        hop_hear_by_url: dict[tuple[str, ...], dict[str, tuple[str, int, str]]] = defaultdict(dict)

        for cap in hop.captures:
            if cap.kind == "list":
                state.list_captures_replayed += 1
                raw = store.read_cached_blob(cap.sha256, cap.byte_size)
                for rec in _extract_records(list_route, raw, cap.content_encoding):
                    key = _logical_key_from_list(family, rec)
                    list_dt = validate_revision_instant(rec["updateDate"], field="list_update_date", table=family)
                    digest = list_record_sha256(family, rec)
                    prev_in_hop = hop_lists[key].get(list_dt)
                    if prev_in_hop is not None and prev_in_hop[0] != digest:
                        r1 = _shape_family_row(family, prev_in_hop[1], list_digest=prev_in_hop[0])
                        r2 = _shape_family_row(family, rec, list_digest=digest)
                        if not _non_meta_facts_equal(r1, r2):
                            if family == "amendments" and is_frozen_amendment_latest_action_advance(r1, r2):
                                hop_lists[key][list_dt] = (digest, rec)
                                continue
                            if family == "amendments" and is_frozen_amendment_latest_action_advance(r2, r1):
                                continue
                            raise CutoverConflictError(
                                f"{family}: conflicting same-date list records in hop {hop.hop_index} for {key} "
                                f"at {rec['updateDate']}"
                            )
                    hop_lists[key][list_dt] = (digest, rec)
            elif cap.kind == "detail" and cap.url_key is not None:
                hop_detail_refs[cap.url_key] = (cap.sha256, cap.byte_size, cap.content_encoding)
            elif cap.kind == "committees" and cap.url_key is not None:
                hop_comm_by_url[cap.url_key][cap.requested_url] = (cap.sha256, cap.byte_size, cap.content_encoding)
            elif cap.kind == "hearings" and cap.url_key is not None:
                hop_hear_by_url[cap.url_key][cap.requested_url] = (cap.sha256, cap.byte_size, cap.content_encoding)

        # 2. Register list observations; emit historical list-only rows (and current list-only rows
        #    when no detail was captured for that key in this same hop). Whenever a hop has BOTH
        #    list and detail for a key, always defer hop_lists[key][max_dt_in_hop] to step 3 so
        #    frozen list.updateDate + advancing detail.updateDate pairs cleanly as a distinct revision.
        same_hop_list: dict[tuple[str, ...], tuple[datetime, str, dict[str, Any]]] = {}
        for key, by_dt in hop_lists.items():
            max_dt_in_hop = max(by_dt)
            for list_dt in sorted(by_dt):
                list_digest, list_rec = by_dt[list_dt]
                if list_dt == max_dt_in_hop and key in hop_detail_refs:
                    same_hop_list[key] = (list_dt, list_digest, list_rec)
                    continue
                _register_list_observation(state, key, list_dt, list_digest, list_rec)
                row = _shape_family_row(family, list_rec, list_digest=list_digest, detail_record=None)
                _record_revision(state, key, row, list_record=list_rec, list_digest=list_digest)

        # 3. Pair each detail capture in this hop with same_hop_list[key] first (or pending
        #    frozen_list_refresh when detail advances past prior_max_dt, else state.latest_list[key]),
        #    enforcing detail_dt >= list_dt.
        for key, detail_ref in hop_detail_refs.items():
            state.detail_captures_replayed += 1
            comm_refs = tuple(hop_comm_by_url.get(key, {}).values())
            hear_refs = tuple(hop_hear_by_url.get(key, {}).values())
            prior_max_dt = max(state.revisions[key]) if key in state.revisions else None
            paired_from_same_hop = key in same_hop_list
            detail: dict[str, Any] | None = None
            detail_dt: datetime | None = None
            if paired_from_same_hop:
                paired: tuple[datetime, str, dict[str, Any]] | None = same_hop_list[key]
            elif key in state.frozen_list_refresh:
                detail = _assemble_detail_from_refs(store, family, key, detail_ref, comm_refs, hear_refs)
                detail_raw_ts = detail.get("updateDate")
                if detail_raw_ts is not None:
                    detail_dt = validate_revision_instant(detail_raw_ts, field="detail_update_date", table=family)
                if detail_dt is not None and prior_max_dt is not None and detail_dt > prior_max_dt:
                    paired = state.frozen_list_refresh[key]
                else:
                    paired = state.latest_list.get(key) or state.frozen_list_refresh[key]
            else:
                paired = state.latest_list.get(key)
            if paired is None:
                state.orphan_details[key] = _OrphanDetailRef(
                    hop_index=hop.hop_index,
                    detail_sha256=detail_ref[0],
                    detail_byte_size=detail_ref[1],
                    detail_encoding=detail_ref[2],
                    committees_refs=comm_refs,
                    hearings_refs=hear_refs,
                )
                continue
            list_dt, list_digest, list_rec = paired
            if detail is None:
                detail = _assemble_detail_from_refs(store, family, key, detail_ref, comm_refs, hear_refs)
                detail_raw_ts = detail.get("updateDate")
                if detail_raw_ts is not None:
                    detail_dt = validate_revision_instant(detail_raw_ts, field="detail_update_date", table=family)
            if detail_dt is not None and detail_dt < list_dt:
                # Never attach a stale detail predating our latest list observation;
                # register & persist the deferred same-hop list observation so gap-fill fetches fresh detail.
                if paired_from_same_hop:
                    d_dt, d_digest, d_rec = same_hop_list.pop(key)
                    _register_list_observation(state, key, d_dt, d_digest, d_rec)
                    _record_revision(
                        state,
                        key,
                        _shape_family_row(family, d_rec, list_digest=d_digest),
                        list_record=d_rec,
                        list_digest=d_digest,
                    )
                continue
            row = _shape_family_row(family, list_rec, list_digest=list_digest, detail_record=detail)
            _record_revision(state, key, row, list_digest=list_digest)
            state.seen_list_digests.setdefault((key, list_dt), list_digest)
            cur_latest = state.latest_list.get(key)
            if cur_latest is None or list_dt >= cur_latest[0]:
                state.latest_list[key] = (list_dt, list_digest, list_rec)
            same_hop_list.pop(key, None)
            state.orphan_details.pop(key, None)
            pending_frozen = state.frozen_list_refresh.get(key)
            if pending_frozen is not None:
                f_dt, f_dig, f_rec = pending_frozen
                f_row = _shape_family_row(family, f_rec, list_digest=f_dig)
                row_eff_dt = validate_revision_instant(row["update_date"], field="update_date", table=family)
                advanced_past_prior = prior_max_dt is None or row_eff_dt > prior_max_dt
                if list_dt > f_dt or (
                    advanced_past_prior
                    and (
                        compatible_list_observation(family, row, f_row)
                        or (
                            row.get("latest_action_date") is not None
                            and f_row.get("latest_action_date") is not None
                            and str(row["latest_action_date"]) > str(f_row["latest_action_date"])
                        )
                        or (
                            row.get("latest_action_date") == f_row.get("latest_action_date")
                            and row.get("latest_action_text") == f_row.get("latest_action_text")
                        )
                    )
                ):
                    state.frozen_list_refresh.pop(key, None)

    state.multi_revision_keys = sum(1 for by_dt in state.revisions.values() if len(by_dt) > 1)
    logger.info(
        "{}: replayed {:,} hops ({:,} list captures, {:,} detail captures) -> "
        "{:,} logical keys ({:,} total revisions, {:,} multi-revision keys, {:,} orphan details)",
        family,
        lineage.total_hops,
        state.list_captures_replayed,
        state.detail_captures_replayed,
        len(state.revisions),
        sum(len(v) for v in state.revisions.values()),
        state.multi_revision_keys,
        len(state.orphan_details),
    )
    return state


def _congress_of_row(family: str, row: Mapping[str, Any]) -> str:
    if family == "treaties":
        return str(row["congress_received"])
    return str(row["congress"])


def _live_row_is_enriched(family: str, row: Mapping[str, Any]) -> bool:
    if family == "amendments":
        return any(row.get(col) is not None for col in _AMENDMENT_DETAIL_COLUMNS)
    if family == "nominations":
        return (
            row.get("detail_read") == "true"
            or row.get("committees_json") is not None
            or row.get("hearings_json") is not None
        )
    if family == "treaties":
        return row.get("detail_read") == "true" or row.get("package_id") is not None
    return False


def _refusal_key_for_amendment_row(row: Mapping[str, Any]) -> str:
    return f"{row.get('congress')}:{str(row.get('amendment_type') or '').lower()}:{row.get('amendment_number')}"


def _read_live_rows(live_parquet_path: Path, family: str) -> tuple[dict[tuple[str, ...], dict[str, Any]], Counter[str]]:
    table = pq.read_table(live_parquet_path)
    live_by_key: dict[tuple[str, ...], dict[str, Any]] = {}
    by_congress: Counter[str] = Counter()
    for row in table.to_pylist():
        key = logical_key_for_row(family, row)
        live_by_key[key] = row
        by_congress[_congress_of_row(family, row)] += 1
    return live_by_key, by_congress


def plan_live_gaps(
    family: str,
    replay: ReplayState,
    live_parquet_path: Path,
    *,
    today: date | None = None,
) -> GapPlan:
    """Compare replayed retained state against live pre-revision R2 Parquet and list exact gaps."""
    run_today = today or date.today()
    live_by_key, live_by_congress = _read_live_rows(live_parquet_path, family)
    replayed_rows = replay.all_rows()
    replayed_current = select_current_rows(replayed_rows, family, require_full_schema=True) if replayed_rows else {}

    replayed_by_congress: Counter[str] = Counter()
    for row in replayed_current.values():
        replayed_by_congress[_congress_of_row(family, row)] += 1

    live_checked_through = _prior_checked_through(live_parquet_path) if family == "amendments" else {}
    live_detail_refused = _prior_detail_refused(live_parquet_path) if family == "amendments" else {}

    missing_list_keys: list[tuple[str, ...]] = []
    stale_list_keys: list[tuple[str, ...]] = []
    frozen_list_refresh_keys: list[tuple[str, ...]] = []
    detail_gap_keys: list[tuple[str, ...]] = []
    known_refused_in_cooldown: list[str] = []
    gap_congresses: set[int] = set()

    for key, live_row in sorted(live_by_key.items()):
        congress_str = _congress_of_row(family, live_row)
        live_enriched = _live_row_is_enriched(family, live_row)
        replayed_row = replayed_current.get(key)
        has_frozen_refresh = key in replay.frozen_list_refresh
        if has_frozen_refresh:
            frozen_list_refresh_keys.append(key)

        needs_list = False
        needs_detail = False

        if replayed_row is None:
            missing_list_keys.append(key)
            needs_list = True
        else:
            live_ts = live_row.get("update_date")
            if live_ts is not None:
                live_dt = validate_revision_instant(live_ts, field="update_date", table=family)
                replayed_dt = validate_revision_instant(replayed_row["update_date"], field="update_date", table=family)
                if live_dt > replayed_dt:
                    stale_list_keys.append(key)
                    needs_list = True

        if needs_list and congress_str.isdecimal():
            gap_congresses.add(int(congress_str))

        if family == "amendments":
            rkey = _refusal_key_for_amendment_row(live_row)
            if has_frozen_refresh:
                stamp = str(replay.frozen_list_refresh[key][2]["updateDate"])
            else:
                stamp = str(replayed_row["list_update_date"]) if replayed_row is not None else live_row.get("update_date")
            if _is_refusal_in_cooldown(live_detail_refused.get(rkey), stamp, run_today):
                if replayed_row is None or replayed_row.get("detail_read") != "true":
                    known_refused_in_cooldown.append(rkey)
                needs_detail = False
            elif has_frozen_refresh or needs_list or replayed_row is None or replayed_row.get("detail_read") != "true":
                needs_detail = True
        elif family == "nominations":
            if live_enriched and (
                needs_list
                or replayed_row is None
                or replayed_row.get("detail_read") != "true"
                or (live_row.get("committees_json") is not None and replayed_row.get("committees_json") is None)
                or (live_row.get("hearings_json") is not None and replayed_row.get("hearings_json") is None)
            ):
                needs_detail = True
        elif family == "treaties":
            is_unpartitioned = not str(live_row.get("suffix") or "")
            if is_unpartitioned and live_enriched and (
                needs_list or replayed_row is None or replayed_row.get("detail_read") != "true"
            ):
                needs_detail = True

        if needs_detail:
            detail_gap_keys.append(key)

    return GapPlan(
        family=family,
        live_row_count=len(live_by_key),
        replayed_revision_count=len(replayed_rows),
        replayed_current_count=len(replayed_current),
        multi_revision_key_count=replay.multi_revision_keys,
        missing_list_keys=tuple(missing_list_keys),
        stale_list_keys=tuple(stale_list_keys),
        list_gap_congresses=tuple(sorted(gap_congresses)),
        detail_gap_keys=tuple(detail_gap_keys),
        known_refused_in_cooldown=tuple(sorted(known_refused_in_cooldown)),
        live_checked_through=live_checked_through,
        live_detail_refused=live_detail_refused,
        live_by_congress=dict(sorted(live_by_congress.items())),
        replayed_by_congress=dict(sorted(replayed_by_congress.items())),
        frozen_list_refresh_keys=tuple(frozen_list_refresh_keys),
    )


def _create_live_reader(family: str, *, evidence: CaptureEvidence | None = None) -> CongressListingReader:
    api_key = _resolve_api_key()
    if not api_key:
        raise RuntimeError(f"{family}: live gap-fill needs an api.data.gov key ({', '.join(API_KEY_ENV_VARS)})")
    if family == "amendments":
        if evidence is not None:
            from spicy_regs.sources.retained import RetainedCongressListingReader

            return RetainedCongressListingReader(
                budget=AMENDMENTS_BUDGET,
                api_key=api_key,
                evidence=evidence,
            )
        return CongressListingReader(
            budget=AMENDMENTS_BUDGET,
            api_key=api_key,
        )
    return listing_reader(api_key, evidence=evidence)


def _walk_live_list_for_congress(
    family: str,
    reader: Any,
    congress: int,
    checkpoint_file: Path,
    *,
    evidence: CaptureEvidence | None = None,
) -> list[dict[str, Any]]:
    if checkpoint_file.exists():
        loaded = json.loads(checkpoint_file.read_text(encoding="utf-8"))
        if isinstance(loaded, list):
            if evidence is not None:
                evidence.retain_file(
                    checkpoint_file,
                    stage=f"{family}-list-checkpoint-resume",
                    raw_source=False,
                    original_location=checkpoint_file.name,
                    congress=congress,
                    records=len(loaded),
                )
            logger.info("{}: loaded {:,} live list records for Congress {} from checkpoint", family, len(loaded), congress)
            return loaded

    list_route = LIST_ROUTES[_ROUTE_NAME_BY_KIND[(family, "list")]]
    captured: list[dict[str, Any]] = []
    seen_pairs: set[tuple[tuple[str, ...], str, str]] = set()

    def _capture_version(record: Mapping[str, Any]) -> datetime:
        instant = validate_revision_instant(record["updateDate"], field="list_update_date", table=family)
        key = _logical_key_from_list(family, record)
        digest = list_record_sha256(family, record)
        sig = (key, str(record["updateDate"]), digest)
        if sig not in seen_pairs:
            seen_pairs.add(sig)
            captured.append(dict(record))
        return instant

    if family == "amendments":
        url = list_route_url(list_route, congress=congress, limit=MAX_LIMIT, sort="updateDate desc")
        reader.pooled(list_route, url, key=list_identity, version=_capture_version, max_pages=AMENDMENTS_MAX_PAGES)
    else:
        url = list_route_url(list_route, congress=congress, limit=MAX_LIMIT)
        reader.pooled(
            list_route,
            url,
            key=lambda rec: json.dumps(_logical_key_from_list(family, rec)),
            version=_capture_version,
            max_pages=INDEX_MAX_PAGES,
        )
    _atomic_write_bytes(checkpoint_file, json.dumps(captured, separators=(",", ":")).encode("utf-8"))
    logger.info("{}: walked Congress {} live list -> {:,} observations checkpointed", family, congress, len(captured))
    return captured


def _load_detail_checkpoint(path: Path) -> dict[tuple[str, ...], dict[str, Any]]:
    """Load verified HTTP 200 detail checkpoints, tolerating a crash-truncated final line only."""
    if not path.exists():
        return {}
    raw_lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    entries: dict[tuple[str, ...], dict[str, Any]] = {}
    last_idx = len(raw_lines) - 1
    for idx, line in enumerate(raw_lines):
        try:
            item = json.loads(line)
        except json.JSONDecodeError as exc:
            if idx == last_idx:
                logger.warning("Dropping crash-truncated final line in detail checkpoint {}: {}", path.name, exc)
                break
            raise ValueError(f"Malformed non-final line {idx + 1} in detail checkpoint {path.name}: {exc}") from exc
        if not isinstance(item, dict) or item.get("status") != "ok" or not isinstance(item.get("key"), list):
            # Ignore non-ok/legacy entries so 5xx refusals can never bypass cooldown, cap, or outage guards.
            continue
        entries[tuple(str(part) for part in item["key"])] = item
    return entries


def _append_detail_checkpoint(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


def fill_live_gaps(
    family: str,
    replay: ReplayState,
    gap_plan: GapPlan,
    store: R2ArtifactStore,
    live_parquet_path: Path,
    *,
    checkpoint_dir: Path,
    reader: Any | None = None,
    evidence: CaptureEvidence | None = None,
    max_live_details: int | None = None,
    today: date | None = None,
) -> GapFillResult:
    """Live-fetch ONLY un-evidenced gaps from Congress.gov with disk checkpointing and #405 5xx guards."""
    run_today = today or date.today()
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    checked_through = dict(gap_plan.live_checked_through)
    detail_refused = {k: dict(v) for k, v in gap_plan.live_detail_refused.items()}
    prior_refused_keys = frozenset(detail_refused)

    needs_any_live_call = bool(gap_plan.list_gap_congresses or gap_plan.detail_gap_keys)
    active_reader = reader
    if active_reader is None and needs_any_live_call:
        active_reader = _create_live_reader(family, evidence=evidence)

    scrub_secret = str(getattr(active_reader, "api_key", None) or getattr(evidence, "credential", None) or "")

    # Step 3a: Live list walks for uncovered Congresses (checkpointed per Congress).
    # Ingest ONLY gap/stale/orphan/frozen-refresh keys so already-evidenced keys stay anchored to retained
    # R2 history and never gain a spurious unenriched post-snapshot revision that overshadows an enriched row.
    target_list_keys = (
        set(gap_plan.missing_list_keys)
        | set(gap_plan.stale_list_keys)
        | set(replay.orphan_details)
        | set(replay.frozen_list_refresh)
    )
    walked_congresses: list[int] = []
    for congress in gap_plan.list_gap_congresses:
        assert active_reader is not None
        cp_file = checkpoint_dir / f"list_congress_{congress}.json"
        records = _walk_live_list_for_congress(family, active_reader, congress, cp_file, evidence=evidence)
        walked_congresses.append(congress)
        for rec in records:
            key = _logical_key_from_list(family, rec)
            if key not in target_list_keys:
                continue
            list_dt = validate_revision_instant(rec["updateDate"], field="list_update_date", table=family)
            list_digest = list_record_sha256(family, rec)
            _register_list_observation(replay, key, list_dt, list_digest, rec)
            row = _shape_family_row(family, rec, list_digest=list_digest, detail_record=None)
            _record_revision(replay, key, row, list_record=rec, list_digest=list_digest)
        if family == "amendments":
            ckey = str(congress)
            prev = checked_through.get(ckey)
            checked_through[ckey] = run_today if prev is None else max(prev, run_today)

    # Step 3b: Resolve any orphan retained details whose list record just arrived via live list walk.
    orphan_resolved = 0
    for key in list(replay.orphan_details):
        latest = replay.latest_list.get(key)
        if latest is None:
            continue
        list_dt, list_digest, list_rec = latest
        ref = replay.orphan_details[key]
        detail = _assemble_detail_from_refs(
            store,
            family,
            key,
            (ref.detail_sha256, ref.detail_byte_size, ref.detail_encoding),
            ref.committees_refs,
            ref.hearings_refs,
        )
        detail_raw_ts = detail.get("updateDate")
        if detail_raw_ts is not None:
            detail_dt = validate_revision_instant(detail_raw_ts, field="detail_update_date", table=family)
            if detail_dt >= list_dt:
                row = _shape_family_row(family, list_rec, list_digest=list_digest, detail_record=detail)
                _record_revision(replay, key, row, list_digest=list_digest)
                replay.orphan_details.pop(key, None)
                orphan_resolved += 1

    # Step 3c: Honest detail-only fallback ONLY for unlisted live keys (e.g., split-parent nominations
    # PN1189/PN1266 removed from /v3/nomination/{congress}) that ALREADY hold verified retained /detail
    # captures in replay.orphan_details. Sets list_update_date=None and hashes "list": None (zero fabrication).
    # Any missing live R2 key absent from retained lists, live lists, AND retained orphan details fails closed.
    detail_only_retained_resolved = 0
    vanished_keys: list[tuple[str, ...]] = []
    for key in sorted(gap_plan.missing_list_keys):
        if key in replay.latest_list:
            continue
        if key in replay.orphan_details:
            ref = replay.orphan_details[key]
            detail = _assemble_detail_from_refs(
                store,
                family,
                key,
                (ref.detail_sha256, ref.detail_byte_size, ref.detail_encoding),
                ref.committees_refs,
                ref.hearings_refs,
            )
            row = _shape_detail_only_revision_row(family, detail)
            _record_revision(replay, key, row)
            replay.orphan_details.pop(key, None)
            detail_only_retained_resolved += 1
            logger.info(
                "{}: resolved unlisted live key {} honestly from retained hop-{} /detail (list_update_date=None)",
                family,
                key,
                ref.hop_index,
            )
            if evidence is not None:
                evidence.event(
                    "cutover-detail-only-retained",
                    family=family,
                    logical_key=list(key),
                    hop_index=ref.hop_index,
                    detail_sha256=ref.detail_sha256,
                    detail_update_date=row["detail_update_date"],
                    source_revision_sha256=row["source_revision_sha256"],
                )
            continue
        vanished_keys.append(key)
    if vanished_keys:
        raise CutoverParityError(
            f"{family}: {len(vanished_keys):,} live R2 logical key(s) absent from retained source-evidence, "
            f"live Congress.gov list walks, and retained orphan details (refusing to fabricate "
            f"list_update_date/list digest; first 20: {vanished_keys[:20]})"
        )

    # Recompute exact detail keys still needing a live detail fetch after list walk & orphan resolution.
    live_by_key, _ = _read_live_rows(live_parquet_path, family)
    current_after_lists = (
        select_current_rows(replay.all_rows(), family, require_full_schema=True) if replay.revisions else {}
    )

    pending_detail_keys: list[tuple[str, ...]] = []
    for key in gap_plan.detail_gap_keys:
        if key in replay.frozen_list_refresh:
            pending_detail_keys.append(key)
            continue
        cur = current_after_lists.get(key)
        live_row = live_by_key[key]
        if cur is not None and cur.get("detail_read") == "true":
            live_ts = live_row.get("update_date")
            if live_ts is None or validate_revision_instant(cur["update_date"], table=family) >= validate_revision_instant(
                live_ts, table=family
            ):
                if family != "nominations" or (
                    (live_row.get("committees_json") is None or cur.get("committees_json") is not None)
                    and (live_row.get("hearings_json") is None or cur.get("hearings_json") is not None)
                ):
                    continue
        pending_detail_keys.append(key)

    # Sort deterministically (newest live update_date first, then logical key).
    pending_detail_keys.sort(
        key=lambda k: (str(live_by_key[k].get("update_date") or ""), k),
        reverse=True,
    )

    detail_cp_path = checkpoint_dir / "details.jsonl"
    cached_details = _load_detail_checkpoint(detail_cp_path)

    resumed_count = 0
    fetched_count = 0
    detail_attempted = 0
    detail_succeeded = 0
    run_refusals: list[tuple[str, int, str]] = []
    last_5xx_error: RetryableHTTPStatusError | None = None
    remaining = 0

    for idx, key in enumerate(pending_detail_keys):
        is_frozen_refresh = key in replay.frozen_list_refresh
        frozen_prior_max_dt = max(replay.revisions[key]) if is_frozen_refresh and key in replay.revisions else None
        source_list = replay.frozen_list_refresh.get(key) if is_frozen_refresh else replay.latest_list.get(key)
        if source_list is None:
            raise CutoverParityError(
                f"{family}: cannot fetch detail for {key} without an authentic retained or live list observation"
            )
        _, list_digest, list_rec = source_list
        live_row = live_by_key[key]

        # Apply previously checkpointed HTTP 200 detail without repeating API call.
        if key in cached_details:
            cp_entry = cached_details[key]
            detail = dict(cp_entry["detail"])
            row = _shape_family_row(family, list_rec, list_digest=list_digest, detail_record=detail)
            if is_frozen_refresh and frozen_prior_max_dt is not None:
                new_eff_dt = validate_revision_instant(row["update_date"], field="update_date", table=family)
                if new_eff_dt <= frozen_prior_max_dt:
                    raise CutoverConflictError(
                        f"{family}: frozen-list refresh detail for {key} did not advance update_date "
                        f"({row['update_date']} <= {frozen_prior_max_dt.isoformat()})"
                    )
            _record_revision(replay, key, row, list_digest=list_digest)
            if is_frozen_refresh:
                replay.frozen_list_refresh.pop(key, None)
            if family == "amendments":
                detail_refused.pop(_refusal_key_for_amendment_row(live_row), None)
            resumed_count += 1
            continue

        if family == "amendments":
            rkey = _refusal_key_for_amendment_row(live_row)
            stamp = str(list_rec["updateDate"])
            if _is_refusal_in_cooldown(detail_refused.get(rkey), stamp, run_today):
                continue

        if max_live_details is not None and fetched_count >= max_live_details:
            remaining = len(pending_detail_keys) - idx
            break

        assert active_reader is not None
        detail_attempted += 1
        if family == "amendments":
            try:
                detail = read_amendment_detail(active_reader, list_rec)
            except RetryableHTTPStatusError as exc:
                status_code = _is_server_5xx_error(exc)
                if status_code is None:
                    raise
                scrubbed = scrub_credential(str(exc), scrub_secret)
                last_5xx_error = exc
                rkey = _refusal_key(list_rec)
                stamp = list_rec.get("updateDate") or live_row.get("update_date")
                refusal_entry = {
                    "update_date": stamp,
                    "status_code": status_code,
                    "observed_at": run_today.isoformat(),
                }
                run_refusals.append((rkey, status_code, scrubbed))
                detail_refused[rkey] = refusal_entry
                logger.warning(
                    "Amendments cutover: detail route returned persistent HTTP {} for {}: {}",
                    status_code,
                    rkey,
                    scrubbed,
                )
                if evidence is not None:
                    evidence.refusal(exc, stage="amendment-detail")
                    evidence.event(
                        "amendment-detail-refusal",
                        amendment_key=rkey,
                        status_code=status_code,
                        update_date=stamp,
                        message=scrubbed[:300],
                    )
                if len(run_refusals) > MAX_DETAIL_REFUSALS_PER_RUN:
                    raise
                # Never persist refused_5xx into details.jsonl so retries always honor cooldown/cap/outage guards.
                fetched_count += 1
                continue
            detail_succeeded += 1
            detail_refused.pop(_refusal_key(list_rec), None)
        else:
            spec = INDEX_SPECS[family]
            shaped_list = _shape_index_revision_row(spec, list_rec, list_digest=list_digest, detail_record=None)
            listed_entry = _Listed(key=key, record=list_rec, row=shaped_list, list_digest=list_digest)
            assert spec.detail_query is not None
            query = spec.detail_query(shaped_list)
            if query is None:
                continue
            detail = dict(read_index_detail(active_reader, spec, listed_entry, query, LOGICAL_IDENTITIES[family]))
            detail_succeeded += 1

        row = _shape_family_row(family, list_rec, list_digest=list_digest, detail_record=detail)
        if is_frozen_refresh and frozen_prior_max_dt is not None:
            new_eff_dt = validate_revision_instant(row["update_date"], field="update_date", table=family)
            if new_eff_dt <= frozen_prior_max_dt:
                raise CutoverConflictError(
                    f"{family}: frozen-list refresh detail for {key} did not advance update_date "
                    f"({row['update_date']} <= {frozen_prior_max_dt.isoformat()})"
                )
        _record_revision(replay, key, row, list_digest=list_digest)
        if is_frozen_refresh:
            replay.frozen_list_refresh.pop(key, None)
        _append_detail_checkpoint(detail_cp_path, {"key": list(key), "status": "ok", "detail": detail})
        fetched_count += 1

    if resumed_count > 0 and evidence is not None and detail_cp_path.exists():
        evidence.retain_file(
            detail_cp_path,
            stage=f"{family}-detail-checkpoint-resume",
            raw_source=False,
            original_location=detail_cp_path.name,
            resumed_details=resumed_count,
        )

    if (
        family == "amendments"
        and detail_attempted > 0
        and detail_succeeded == 0
        and last_5xx_error is not None
        and any(rkey not in prior_refused_keys for rkey, _, _ in run_refusals)
    ):
        raise last_5xx_error

    if remaining > 0:
        raise CutoverIncompleteError(
            f"{family}: stopped at --max-live-details={max_live_details} with {remaining:,} gap detail(s) remaining; "
            f"re-run with the same --output-dir to resume from {detail_cp_path}"
        )

    return GapFillResult(
        live_list_congresses_walked=tuple(walked_congresses),
        orphan_details_resolved=orphan_resolved,
        live_details_fetched=fetched_count,
        live_details_resumed_from_checkpoint=resumed_count,
        live_details_refused_5xx=tuple(rkey for rkey, _, _ in run_refusals),
        checked_through=checked_through,
        detail_refused=detail_refused,
        remaining_detail_gaps=remaining,
        detail_only_retained_resolved=detail_only_retained_resolved,
    )


def validate_table(
    family: str,
    public_parquet_path: Path,
    *,
    expected_checked_through: Mapping[str, date] | None = None,
    expected_detail_refused: Mapping[str, Mapping[str, Any]] | None = None,
) -> TableValidationReport:
    """Validate a rebuilt public revision-schema Parquet against every #390 and #405 contract invariant."""
    if not public_parquet_path.exists():
        raise CutoverParityError(f"{family}: output Parquet does not exist: {public_parquet_path}")
    table = pq.read_table(public_parquet_path)
    require_revision_schema(family, table.schema.names)

    expected_schema = subject_schema(family).remove_metadata()
    actual_schema = table.schema.remove_metadata()
    if actual_schema != expected_schema:
        raise CutoverParityError(
            f"{family}: public Parquet schema differs from subject_schema({family!r}): "
            f"actual={actual_schema.names}, expected={expected_schema.names}"
        )

    rows = table.to_pylist()
    if not rows:
        raise CutoverParityError(f"{family}: rebuilt Parquet is empty")

    seen_identities: set[tuple[str, ...]] = set()
    id_cols = IDENTITIES[family]
    revisions_per_logical: Counter[tuple[str, ...]] = Counter()
    for idx, row in enumerate(rows):
        validate_revision_row(family, row, require_full_schema=True)
        rev_id = tuple(str(row[col]) for col in id_cols)
        if rev_id in seen_identities:
            raise CutoverParityError(f"{family}: duplicate revision identity at row {idx}: {rev_id}")
        seen_identities.add(rev_id)
        revisions_per_logical[logical_key_for_row(family, row)] += 1

    # Strict current-row selection (fails closed on any same-date conflict).
    current_by_key = select_current_rows(rows, family, require_full_schema=True)

    # Verify DuckDB SQL current selection matches Python current selection exactly.
    sql_path = str(public_parquet_path).replace("'", "''")
    with duckdb.connect() as con:
        con.execute(f"CREATE VIEW \"{family}\" AS SELECT * FROM read_parquet('{sql_path}')")
        current_sql = current_source_relation_sql(family, LOGICAL_IDENTITIES[family], has_digest=True)
        duck_count_row = con.execute(f"SELECT count(*) FROM ({current_sql})").fetchone()
        duck_count = int(duck_count_row[0]) if duck_count_row is not None else 0
    if duck_count != len(current_by_key):
        raise CutoverParityError(
            f"{family}: DuckDB current selection returned {duck_count} rows, expected {len(current_by_key)}"
        )

    checked_through_out: dict[str, str] = {}
    detail_refused_out: dict[str, dict[str, Any]] = {}
    raw_meta = pq.read_metadata(public_parquet_path).metadata or {}
    if family == "amendments":
        if CHECKED_THROUGH_KEY.encode() not in raw_meta:
            raise CutoverParityError(f"amendments: missing required {CHECKED_THROUGH_KEY} metadata")
        parsed_checked = _prior_checked_through(public_parquet_path)
        if not parsed_checked:
            raise CutoverParityError(f"amendments: {CHECKED_THROUGH_KEY} metadata is empty or invalid")
        if expected_checked_through:
            for congress, exp_day in expected_checked_through.items():
                got_day = parsed_checked.get(congress)
                if got_day is None or got_day < exp_day:
                    raise CutoverParityError(
                        f"amendments: checked_through for Congress {congress} regressed ({got_day} < {exp_day})"
                    )
        checked_through_out = {k: v.isoformat() for k, v in sorted(parsed_checked.items())}

        detail_refused_out = _prior_detail_refused(public_parquet_path)
        if DETAIL_REFUSED_KEY.encode() in raw_meta and not detail_refused_out:
            raise CutoverParityError(f"amendments: {DETAIL_REFUSED_KEY} present but unparseable or empty")
        if expected_detail_refused:
            for rkey in expected_detail_refused:
                parts = rkey.split(":")
                aid = f"{parts[0]}-{parts[1]}-{parts[2]}" if len(parts) == 3 else None
                cur = current_by_key.get((aid,)) if aid is not None else None
                healed = cur is not None and cur.get("detail_read") == "true"
                if not healed and rkey not in detail_refused_out:
                    raise CutoverParityError(
                        f"amendments: unhealed 5xx refused key {rkey!r} dropped from {DETAIL_REFUSED_KEY}"
                    )

    # Verify as_builder_input round-trip (ensures #390 incremental rollups accept this cutover table & metadata).
    with tempfile.TemporaryDirectory(prefix=f"validate-{family}-") as tmp:
        builder_rt = Path(tmp) / f"{family}_builder.parquet"
        as_builder_input(family, [public_parquet_path], builder_rt)
        rt_rows = pq.ParquetFile(builder_rt).metadata.num_rows
        if rt_rows != len(rows):
            raise CutoverParityError(
                f"{family}: as_builder_input round-trip returned {rt_rows} rows, expected {len(rows)}"
            )
        if family == "amendments":
            rt_meta = pq.read_metadata(builder_rt).metadata or {}
            if CHECKED_THROUGH_KEY.encode() not in rt_meta:
                raise CutoverParityError(f"amendments: as_builder_input dropped {CHECKED_THROUGH_KEY} metadata")
            if DETAIL_REFUSED_KEY.encode() in raw_meta:
                if DETAIL_REFUSED_KEY.encode() not in rt_meta:
                    raise CutoverParityError(f"amendments: as_builder_input dropped {DETAIL_REFUSED_KEY} metadata")
                if _prior_detail_refused(builder_rt) != detail_refused_out:
                    raise CutoverParityError(f"amendments: as_builder_input altered {DETAIL_REFUSED_KEY} metadata")

    return TableValidationReport(
        family=family,
        total_rows=len(rows),
        current_rows=len(current_by_key),
        multi_revision_keys=sum(1 for n in revisions_per_logical.values() if n > 1),
        duckdb_current_rows=duck_count,
        builder_roundtrip_rows=rt_rows,
        checked_through=checked_through_out,
        detail_refused=detail_refused_out,
    )


def verify_cutover_parity(
    family: str,
    rebuilt_public_path: Path,
    live_public_path: Path,
) -> ParityReport:
    """Fail-closed parity gate comparing rebuilt current rows against live pre-revision R2 Parquet."""
    live_checked = _prior_checked_through(live_public_path) if family == "amendments" else None
    live_refused = _prior_detail_refused(live_public_path) if family == "amendments" else None
    validation = validate_table(
        family,
        rebuilt_public_path,
        expected_checked_through=live_checked,
        expected_detail_refused=live_refused,
    )

    live_by_key, live_by_congress = _read_live_rows(live_public_path, family)
    rebuilt_rows = pq.read_table(rebuilt_public_path).to_pylist()
    rebuilt_current = select_current_rows(rebuilt_rows, family, require_full_schema=True)

    rebuilt_by_congress: Counter[str] = Counter()
    for row in rebuilt_current.values():
        rebuilt_by_congress[_congress_of_row(family, row)] += 1

    # 1. Exact logical-key coverage parity: ZERO lost keys across all Congresses!
    missing_keys = sorted(set(live_by_key) - set(rebuilt_current))
    if missing_keys:
        raise CutoverParityError(
            f"{family}: lost {len(missing_keys):,} logical key(s) compared to live R2 (first 20: {missing_keys[:20]})"
        )
    for congress, live_count in sorted(live_by_congress.items()):
        got_count = rebuilt_by_congress.get(congress, 0)
        if got_count < live_count:
            raise CutoverParityError(
                f"{family}: Congress {congress} key count regressed ({got_count:,} < {live_count:,})"
            )

    # 2. Zero regression in detail-read / sponsor / target / relationship / package_id counts (aggregate AND per-key!).
    metrics: dict[str, dict[str, int]] = {}
    if family == "amendments":
        live_detail = sum(1 for r in live_by_key.values() if _live_row_is_enriched("amendments", r))
        rebuilt_detail = sum(1 for r in rebuilt_current.values() if r.get("detail_read") == "true")
        live_sponsor = sum(1 for r in live_by_key.values() if r.get("sponsor_bioguide_id") is not None)
        rebuilt_sponsor = sum(1 for r in rebuilt_current.values() if r.get("sponsor_bioguide_id") is not None)
        live_bill = sum(1 for r in live_by_key.values() if r.get("amended_bill_id") is not None)
        rebuilt_bill = sum(1 for r in rebuilt_current.values() if r.get("amended_bill_id") is not None)
        live_amdt = sum(1 for r in live_by_key.values() if r.get("amended_amendment_id") is not None)
        rebuilt_amdt = sum(1 for r in rebuilt_current.values() if r.get("amended_amendment_id") is not None)
        metrics = {
            "detail_read": {"live": live_detail, "rebuilt": rebuilt_detail},
            "sponsor_bioguide_id": {"live": live_sponsor, "rebuilt": rebuilt_sponsor},
            "amended_bill_id": {"live": live_bill, "rebuilt": rebuilt_bill},
            "amended_amendment_id": {"live": live_amdt, "rebuilt": rebuilt_amdt},
        }
        regressed_keys = [
            key
            for key, live_row in live_by_key.items()
            if _live_row_is_enriched("amendments", live_row) and rebuilt_current[key].get("detail_read") != "true"
        ]
        if regressed_keys:
            raise CutoverParityError(
                f"amendments: {len(regressed_keys):,} previously enriched key(s) regressed to detail_read='false' "
                f"(first 20: {regressed_keys[:20]})"
            )
        for col in ("sponsor_bioguide_id", "amended_bill_id", "amended_amendment_id"):
            field_regressed = [
                key
                for key, live_row in live_by_key.items()
                if live_row.get(col) is not None and rebuilt_current[key].get(col) is None
            ]
            if field_regressed:
                raise CutoverParityError(
                    f"amendments: {len(field_regressed):,} key(s) regressed non-null {col} to NULL "
                    f"(first 20: {field_regressed[:20]})"
                )
    elif family == "nominations":
        live_detail = sum(1 for r in live_by_key.values() if _live_row_is_enriched("nominations", r))
        rebuilt_detail = sum(1 for r in rebuilt_current.values() if r.get("detail_read") == "true")
        live_comm = sum(1 for r in live_by_key.values() if r.get("committees_json") is not None)
        rebuilt_comm = sum(1 for r in rebuilt_current.values() if r.get("committees_json") is not None)
        live_hear = sum(1 for r in live_by_key.values() if r.get("hearings_json") is not None)
        rebuilt_hear = sum(1 for r in rebuilt_current.values() if r.get("hearings_json") is not None)
        metrics = {
            "detail_read": {"live": live_detail, "rebuilt": rebuilt_detail},
            "committees_json": {"live": live_comm, "rebuilt": rebuilt_comm},
            "hearings_json": {"live": live_hear, "rebuilt": rebuilt_hear},
        }
        regressed_keys = [
            key
            for key, live_row in live_by_key.items()
            if (
                (_live_row_is_enriched("nominations", live_row) and rebuilt_current[key].get("detail_read") != "true")
                or (live_row.get("committees_json") is not None and rebuilt_current[key].get("committees_json") is None)
                or (live_row.get("hearings_json") is not None and rebuilt_current[key].get("hearings_json") is None)
            )
        ]
        if regressed_keys:
            raise CutoverParityError(
                f"nominations: {len(regressed_keys):,} previously detail-read key(s) regressed in detail/relationship fields "
                f"(first 20: {regressed_keys[:20]})"
            )
    elif family == "treaties":
        live_detail = sum(1 for r in live_by_key.values() if _live_row_is_enriched("treaties", r))
        rebuilt_detail = sum(1 for r in rebuilt_current.values() if r.get("detail_read") == "true")
        live_pkg = sum(1 for r in live_by_key.values() if r.get("package_id") is not None)
        rebuilt_pkg = sum(1 for r in rebuilt_current.values() if r.get("package_id") is not None)
        metrics = {
            "detail_read": {"live": live_detail, "rebuilt": rebuilt_detail},
            "package_id": {"live": live_pkg, "rebuilt": rebuilt_pkg},
        }
        regressed_keys = [
            key
            for key, live_row in live_by_key.items()
            if (
                (_live_row_is_enriched("treaties", live_row) and rebuilt_current[key].get("detail_read") != "true")
                or (live_row.get("package_id") is not None and rebuilt_current[key].get("package_id") is None)
            )
        ]
        if regressed_keys:
            raise CutoverParityError(
                f"treaties: {len(regressed_keys):,} previously detail-read key(s) regressed in detail/package_id "
                f"(first 20: {regressed_keys[:20]})"
            )

    for metric_name, pair in metrics.items():
        if pair["rebuilt"] < pair["live"]:
            raise CutoverParityError(
                f"{family}: metric {metric_name!r} regressed ({pair['rebuilt']:,} < {pair['live']:,})"
            )

    return ParityReport(
        family=family,
        validation=validation,
        live_logical_keys=len(live_by_key),
        rebuilt_logical_keys=len(rebuilt_current),
        added_logical_keys=len(set(rebuilt_current) - set(live_by_key)),
        live_by_congress=dict(sorted(live_by_congress.items())),
        rebuilt_by_congress=dict(sorted(rebuilt_by_congress.items())),
        metrics=metrics,
    )


def _write_rebuilt_public_parquet(
    family: str,
    rows: Sequence[Mapping[str, Any]],
    output_dir: Path,
    *,
    checked_through: Mapping[str, date] | None = None,
    detail_refused: Mapping[str, Mapping[str, Any]] | None = None,
) -> Path:
    staging_dir = output_dir / f"_{family}_staging"
    staging_dir.mkdir(parents=True, exist_ok=True)
    parquet_metadata = (
        _checked_through_metadata(None, checked_through or {}, detail_refused) if family == "amendments" else None
    )
    builder_path = merge_table(
        staging_dir,
        name=family,
        columns=INPUT_COLUMNS[family],
        identity=IDENTITIES[family],
        version_column="update_date",
        rows=rows,
        remote_key=f"{family}.parquet",
        download_prior=lambda _key, _path: False,
        prior_present=False,
        parquet_metadata=parquet_metadata,
    )
    public_path = output_dir / f"{family}.parquet"
    left_out, shown = to_public(family, builder_path, public_path)
    if left_out:
        raise CutoverParityError(
            f"{family}: to_public dropped {left_out:,} row(s) during cutover conversion (first: {shown[:10]})"
        )
    builder_path.unlink(missing_ok=True)
    return public_path


def _staged_manifest_path(output_dir: Path, family: str) -> Path:
    return output_dir / f"{family}_staged.json"


def publish_staged_family(
    family: str,
    *,
    output_dir: Path,
    public_url: str | None = None,
) -> dict[str, Any]:
    """Publish a previously built and admitted cutover generation + sealed CaptureEvidence without rebuilding."""
    from spicy_regs.sources.cloudflare import purge_urls

    manifest_path = _staged_manifest_path(output_dir, family)
    if not manifest_path.exists():
        raise CutoverError(
            f"{family}: staged cutover manifest not found at {manifest_path}; run rebuild first without --publish-staged"
        )
    staged = json.loads(manifest_path.read_text(encoding="utf-8"))
    if staged.get("family") != family:
        raise CutoverError(f"{family}: staged manifest belongs to {staged.get('family')!r}")

    gen_dir = Path(staged["generation_dir"])
    evidence_dir = Path(staged["evidence_dir"])
    public_parquet = Path(staged["output_parquet"])
    live_parquet = Path(staged["live_parquet"])
    gen_pin = ArtifactPin(staged["generation_pin"]["logicalId"], staged["generation_pin"]["artifactDigest"])
    ev_pin = ArtifactPin(staged["evidence_pin"]["logicalId"], staged["evidence_pin"]["artifactDigest"])
    captured_index = staged["captured_index"]
    target_public_url = (public_url or staged["r2_base_url"]).rstrip("/")

    # Re-verify parity, sealed CaptureEvidence, and admitted generation before touching R2.
    verify_cutover_parity(family, public_parquet, live_parquet)
    verify_evidence(evidence_dir, expected_pin=ev_pin)
    admitted = admit_generation_for_publication(gen_dir, expected_pin=gen_pin)

    r2.require_credentials("Cutover generation publication")
    client = r2.get_r2_client()
    bucket = os.environ.get("R2_BUCKET_NAME", "spicy-regs")

    # Re-read live index immediately before guarded write so concurrent scheduled runs are never clobbered.
    live_index, _ = publication._stored_index(client, bucket)
    captured_entry = captured_index["families"][family]
    live_entry = live_index["families"].get(family)
    if live_entry is None or live_entry.get("artifactDigest") != captured_entry.get("artifactDigest"):
        raise CutoverError(
            f"{family}: live R2 generation moved during cutover rebuild "
            f"(expected {captured_entry.get('artifactDigest')}, found {(live_entry or {}).get('artifactDigest')}); "
            "re-run rebuild from the new live generation before publishing"
        )
    publication.require_live_receipt_pins(live_index, [family])

    publication.publish_generation(
        directory=gen_dir,
        admitted_artifact=admitted,
        client=client,
        bucket=bucket,
        prior_index=live_index,
        evidence_directories=(evidence_dir,),
        exact_prior=True,
    )
    purge_urls([f"{target_public_url}/{publication.INDEX_V2_KEY}"])
    logger.info("{}: published cutover generation {}", family, admitted.pin.artifact_digest)
    return {
        "family": family,
        "published_generation_digest": str(admitted.pin.artifact_digest),
        "evidence_digest": str(ev_pin.artifact_digest),
        "generation_dir": str(gen_dir),
    }


def rebuild_family(
    family: str,
    *,
    output_dir: Path,
    store: R2ArtifactStore,
    dry_run: bool = False,
    publish: bool = False,
    max_history: int = DEFAULT_MAX_HISTORY,
    workers: int = DEFAULT_WORKERS,
    max_live_details: int | None = None,
    reader: Any | None = None,
    today: date | None = None,
) -> dict[str, Any]:
    """Run lineage walk, retained replay, gap-fill, parity verification, staging, and optional publish."""
    if dry_run and publish:
        raise ValueError("--dry-run and --publish are mutually exclusive")
    output_dir.mkdir(parents=True, exist_ok=True)
    index = store.get_index()
    live_parquet = output_dir / f"_{family}_live_pre_revision.parquet"
    store.download_live_table(index, family, live_parquet)

    lineage = walk_retained_lineage(store, index, family, max_history=max_history)
    replay = replay_retained_captures(store, lineage, workers=workers)
    gap_plan = plan_live_gaps(family, replay, live_parquet, today=today)

    report: dict[str, Any] = {
        "family": family,
        "dry_run": dry_run,
        "publish": publish,
        "live_generation_digest": lineage.live_entry["artifactDigest"],
        "lineage_hops": lineage.total_hops,
        "evidenced_hops": lineage.evidenced_hops,
        "unique_retained_blobs": len(lineage.unique_blobs),
        "gap_plan": gap_plan.summary(),
    }

    if dry_run:
        report_path = output_dir / f"{family}_dry_run_report.json"
        _atomic_write_bytes(report_path, (json.dumps(report, indent=2, sort_keys=True) + "\n").encode("utf-8"))
        logger.info("{}: dry-run report written to {}", family, report_path)
        return report

    checkpoint_dir = output_dir / "_checkpoints" / family
    evidence_dir = output_dir / "_source_evidence" / family
    evidence_dir.mkdir(parents=True, exist_ok=True)
    archive_root = None if os.environ.get("SPICYGOV_RAW_ROOT") else (output_dir / "_raw_archive")
    evidence = CaptureEvidence(evidence_dir, family, archive_root=archive_root)
    try:
        # Inherit the pinned live prior generation root so sealed CaptureEvidence inputs match
        # the staged generation's prior-generation input during _stage_verified_generation.
        evidence.inherit_pinned_root(index, lineage.live_root_raw)
        evidence.event(
            "cutover-lineage-replay",
            family=family,
            live_generation_digest=lineage.live_entry["artifactDigest"],
            lineage_hops=lineage.total_hops,
            evidenced_hops=lineage.evidenced_hops,
            unique_retained_blobs=len(lineage.unique_blobs),
            replayed_current_keys=gap_plan.replayed_current_count,
            live_keys=gap_plan.live_row_count,
            list_gap_congresses=list(gap_plan.list_gap_congresses),
            detail_gap_keys=len(gap_plan.detail_gap_keys),
        )
        gap_fill = fill_live_gaps(
            family,
            replay,
            gap_plan,
            store,
            live_parquet,
            checkpoint_dir=checkpoint_dir,
            reader=reader,
            evidence=evidence,
            max_live_details=max_live_details,
            today=today,
        )
        public_path = _write_rebuilt_public_parquet(
            family,
            replay.all_rows(),
            output_dir,
            checked_through=gap_fill.checked_through,
            detail_refused=gap_fill.detail_refused,
        )
        parity = verify_cutover_parity(family, public_path, live_parquet)
        evidence.event("cutover-parity-passed", **parity.to_dict())
        if family in ("nominations", "treaties"):
            spec = INDEX_SPECS[family]
            evidence.event(
                "congress-index-selection",
                table=family,
                congresses=sorted(int(c) for c in parity.rebuilt_by_congress if c.isdecimal()),
                windows={},
                max_details=0,
                listed=parity.rebuilt_logical_keys,
                outcomes={"cutover_rebuilt": parity.rebuilt_logical_keys},
                unevidenced=[],
                shape_version=spec.shape_version,
            )
        generation_inputs = tuple(evidence.inputs())
        assert evidence.artifact is not None
        ev_pin = evidence.artifact.pin
    except BaseException as exc:
        evidence.finish(exc)
        raise
    else:
        evidence.finish()

    # Build & cryptographically admit the immutable staged generation so the operator can inspect locally
    # and later run --publish-staged without rebuilding or losing CaptureEvidence wire provenance.
    gen_files = [public_path]
    gen_expected_keys = [f"{family}.parquet"]
    gen_schemas = {family: described_schema(subject_schema(family))}
    live_tables = lineage.live_entry.get("tables") or {}
    for companion_name in family_tables((family,)):
        companion_key = f"{companion_name}.parquet"
        if companion_key in live_tables:
            companion_path = store.download_live_member(index, companion_key, output_dir / companion_key)
            gen_files.append(companion_path)
            gen_expected_keys.append(companion_key)
            gen_schemas[companion_name] = described_schema(
                NAVIGATION_OUTCOME_POLICIES[companion_name].subject_schema
            )

    gen_dir = output_dir / "_generations" / family / f"cutover-{int(time.time())}-{uuid4().hex[:8]}"
    artifact = build_generation(
        gen_dir,
        family=family,
        files=gen_files,
        expected_keys=gen_expected_keys,
        schemas=gen_schemas,
        read_snapshot=index,
        inputs=generation_inputs,
    )
    admitted = admit_generation_for_publication(gen_dir, expected_pin=artifact.pin)
    staged_payload = {
        "family": family,
        "r2_base_url": store.base_url,
        "live_generation_digest": lineage.live_entry["artifactDigest"],
        "output_parquet": str(public_path),
        "live_parquet": str(live_parquet),
        "generation_dir": str(gen_dir),
        "generation_pin": admitted.pin.as_dict(),
        "evidence_dir": str(evidence.artifact_dir),
        "evidence_pin": ev_pin.as_dict(),
        "captured_index": index,
    }
    staged_manifest = _staged_manifest_path(output_dir, family)
    _atomic_write_bytes(staged_manifest, (json.dumps(staged_payload, indent=2, sort_keys=True) + "\n").encode("utf-8"))

    report["gap_fill"] = {
        "live_list_congresses_walked": list(gap_fill.live_list_congresses_walked),
        "orphan_details_resolved": gap_fill.orphan_details_resolved,
        "detail_only_retained_resolved": gap_fill.detail_only_retained_resolved,
        "live_details_fetched": gap_fill.live_details_fetched,
        "live_details_resumed_from_checkpoint": gap_fill.live_details_resumed_from_checkpoint,
        "live_details_refused_5xx": list(gap_fill.live_details_refused_5xx),
    }
    report["output_parquet"] = str(public_path)
    report["staged_manifest"] = str(staged_manifest)
    report["staged_generation_digest"] = str(admitted.pin.artifact_digest)
    report["evidence_digest"] = str(ev_pin.artifact_digest)
    report["parity"] = parity.to_dict()

    if publish:
        pub_result = publish_staged_family(family, output_dir=output_dir, public_url=store.base_url)
        report["published_generation_digest"] = pub_result["published_generation_digest"]

    report_path = output_dir / f"{family}_report.json"
    _atomic_write_bytes(report_path, (json.dumps(report, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    logger.info("{}: verified cutover output written to {} (report: {})", family, public_path, report_path)
    return report


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Rebuild dated-revision Congress tables from retained R2 source-evidence blobs + gap-only API fetch."
    )
    parser.add_argument(
        "--families",
        default=",".join(SUPPORTED_FAMILIES),
        help="Comma-separated families to rebuild (subset of: amendments,nominations,treaties).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/revisions_cutover"),
        help="Directory for rebuilt Parquets, staged generations, parity reports, checkpoints, and R2 cache.",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=None,
        help="Optional explicit content-addressed R2 blob cache directory (default: <output-dir>/_r2_cache).",
    )
    parser.add_argument(
        "--r2-base-url",
        default=None,
        help="Public R2 base URL (defaults to SPICY_REGS_R2_URL / R2_PUBLIC_URL / domain default).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Audit retained lineage and compute exact gaps without live Congress.gov API calls or publishing.",
    )
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Build, verify, and publish cutover generation(s) to live R2 in one step (OFF by default).",
    )
    parser.add_argument(
        "--publish-staged",
        action="store_true",
        help="Publish previously verified & staged cutover generation(s) from --output-dir without rebuilding (OFF by default).",
    )
    parser.add_argument(
        "--max-history",
        type=int,
        default=DEFAULT_MAX_HISTORY,
        help=f"Maximum generation lineage hops to walk per family (default: {DEFAULT_MAX_HISTORY}).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=f"Parallel threads for downloading/verifying R2 blobs (default: {DEFAULT_WORKERS}).",
    )
    parser.add_argument(
        "--max-live-details",
        type=int,
        default=None,
        help="Optional cap on live detail requests per run (checkpoints progress and fails closed if gaps remain).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if sum(bool(flag) for flag in (args.dry_run, args.publish, args.publish_staged)) > 1:
        raise SystemExit("ERROR: --dry-run, --publish, and --publish-staged are mutually exclusive")
    families = [item.strip() for item in args.families.split(",") if item.strip()]
    if not families or any(fam not in SUPPORTED_FAMILIES for fam in families):
        raise SystemExit(f"ERROR: --families must be a subset of {', '.join(SUPPORTED_FAMILIES)}")

    results: dict[str, Any] = {}
    if args.publish_staged:
        override_url = resolve_r2_base_url(args.r2_base_url) if args.r2_base_url else None
        for family in families:
            results[family] = publish_staged_family(family, output_dir=args.output_dir, public_url=override_url)
        print(json.dumps(results, indent=2, sort_keys=True))
        return 0

    base_url = resolve_r2_base_url(args.r2_base_url)
    cache_dir = args.cache_dir or (args.output_dir / "_r2_cache")
    with R2ArtifactStore(base_url=base_url, cache_dir=cache_dir) as store:
        for family in families:
            results[family] = rebuild_family(
                family,
                output_dir=args.output_dir,
                store=store,
                dry_run=args.dry_run,
                publish=args.publish,
                max_history=args.max_history,
                workers=args.workers,
                max_live_details=args.max_live_details,
            )
    print(json.dumps(results, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
