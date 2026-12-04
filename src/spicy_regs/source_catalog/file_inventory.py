"""Bounded native file inventories; originals and receipt bodies stay in the archive."""

from __future__ import annotations

import hashlib
import io
import json
import re
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

SCHEMA_ID = "spicy-source-files/v1"
FORMAT = "spicy-source-files-parquet"
MAX_ROWS = 5000
MAX_BYTES = 4 * 1024 * 1024
MAX_DECODED_BYTES = 64 * 1024 * 1024
METADATA_KEYS = {
    "spicy_catalog.format",
    "spicy_catalog.schema_version",
    "spicy_catalog.generation",
    "spicy_catalog.dataset_id",
    "spicy_catalog.inventory_kind",
}
STORAGE_ENCODINGS = frozenset({"raw", "identity", "gzip"})
KEY_FIELDS = frozenset({"content_key", "receipt_key", "original_receipt_key"})
ENCODING_FIELDS = frozenset({"content_encoding", "original_receipt_encoding"})
OPTIONAL_SCHEMA_FIELDS = KEY_FIELDS | ENCODING_FIELDS


def _all_fields():
    import pyarrow as pa

    text, binary = pa.string(), pa.binary(32)
    return [
        pa.field("alias_id", text, nullable=False),
        pa.field("dataset_id", text, nullable=False),
        pa.field("publisher", text),
        pa.field("inventory_kind", text, nullable=False),
        pa.field("name", text, nullable=False),
        pa.field("status", text, nullable=False),
        pa.field("provenance_basis", text, nullable=False),
        pa.field("availability", text, nullable=False),
        pa.field("source_id", text),
        pa.field("source_version", text),
        pa.field("route_id", text),
        pa.field("content_sha256", binary),
        pa.field("original_bytes", pa.uint64()),
        pa.field("content_key", text),
        pa.field("content_encoding", text),
        pa.field("stored_bytes", pa.uint64()),
        pa.field("captured_at", pa.timestamp("us", tz="UTC")),
        pa.field("source_url", text),
        pa.field("source_urls", pa.list_(pa.field("element", text))),
        *[pa.field("period_" + key, text) for key in ("kind", "label", "basis", "start", "end")],
        pa.field(
            "periods",
            pa.list_(
                pa.field(
                    "element", pa.struct([pa.field(key, text) for key in ("kind", "label", "basis", "start", "end")])
                )
            ),
        ),
        pa.field("conflict_fields", pa.list_(pa.field("element", text))),
        pa.field("receipt_key", text),
        pa.field("receipt_sha256", binary),
        pa.field("receipt_entry", pa.uint64()),
        pa.field("receipt_kind", text),
        pa.field("original_receipt_key", text),
        pa.field("original_receipt_encoding", text),
        pa.field("original_receipt_sha256", binary),
        pa.field("original_receipt_pointer", text),
    ]


def _schema_metadata(generation: str, dataset_id: str, inventory_kind: str) -> dict[bytes, bytes]:
    return {
        key.encode(): value.encode()
        for key, value in {
            "spicy_catalog.format": FORMAT,
            "spicy_catalog.schema_version": "1",
            "spicy_catalog.generation": generation,
            "spicy_catalog.dataset_id": dataset_id,
            "spicy_catalog.inventory_kind": inventory_kind,
        }.items()
    }


def _schema_for_fields(present_names: Collection[str], generation: str, dataset_id: str, inventory_kind: str):
    import pyarrow as pa

    selected = set(present_names)
    fields = [field for field in _all_fields() if field.name in selected]
    return pa.schema(fields, metadata=_schema_metadata(generation, dataset_id, inventory_kind))


def schema(
    generation: str,
    dataset_id: str,
    inventory_kind: str,
    *,
    include_keys: Collection[str] = (),
    include_encodings: bool = True,
):
    requested_keys = set(include_keys)
    if not requested_keys <= KEY_FIELDS:
        raise ValueError("Unsupported optional Parquet key field")
    all_names = {field.name for field in _all_fields()}
    selected = (all_names - OPTIONAL_SCHEMA_FIELDS) | requested_keys
    if include_encodings:
        selected |= ENCODING_FIELDS
    return _schema_for_fields(selected, generation, dataset_id, inventory_kind)


def _hex_digest(value: bytes | str | None) -> str | None:
    if isinstance(value, bytes):
        return value.hex() if len(value) == 32 else None
    if isinstance(value, str):
        raw = sha_bytes(value)
        return raw.hex() if raw is not None else None
    return None


def derive_object_key(sha256: bytes | str, encoding: str | None = None, *, gzipped: bool | None = None) -> str:
    """Derive canonical raw-archive object path from content SHA-256 and storage encoding."""
    digest = _hex_digest(sha256)
    if digest is None:
        raise ValueError("Invalid SHA-256 fingerprint for archive object key")
    if encoding is not None:
        if encoding not in STORAGE_ENCODINGS:
            raise ValueError("Invalid storage encoding")
        is_gzip = encoding == "gzip"
    elif gzipped is not None:
        is_gzip = gzipped
    else:
        is_gzip = False
    base = f"objects/sha256/{digest[:2]}/{digest}"
    return base + ".gz" if is_gzip else base


def derive_receipt_key(sha256: bytes | str, kind: str) -> str | None:
    """Derive canonical indexed receipt path from receipt SHA-256 and receipt kind."""
    digest = _hex_digest(sha256)
    if digest is None:
        raise ValueError("Invalid SHA-256 fingerprint for receipt key")
    if kind == "acquisition":
        return f"acquisitions/sha256/{digest[:2]}/{digest}"
    if kind == "frozen-index":
        return "files.jsonl.gz"
    if kind == "retained-manifest":
        return f"objects/sha256/{digest[:2]}/{digest}"
    return None


def object_encoding_from_key(key: str, sha256: bytes | str | None) -> str | None:
    """Return 'raw' or 'gzip' when key matches canonical objects/sha256/<2>/<64>[.gz]."""
    digest = _hex_digest(sha256)
    if digest is None:
        return None
    base = f"objects/sha256/{digest[:2]}/{digest}"
    if key == base:
        return "raw"
    if key == base + ".gz":
        return "gzip"
    return None


def resolve_keys(row: Mapping[str, Any], *, present: Collection[str] | None = None) -> dict[str, str | None]:
    """Resolve and validate content/receipt/original-receipt keys for legacy or slimmed rows."""
    present_set = set(row.keys()) if present is None else set(present)
    content_encoding = row.get("content_encoding") if "content_encoding" in present_set else None
    if content_encoding is not None and content_encoding not in STORAGE_ENCODINGS:
        raise ValueError("Invalid Parquet content storage encoding")
    original_receipt_encoding = (
        row.get("original_receipt_encoding") if "original_receipt_encoding" in present_set else None
    )
    if original_receipt_encoding is not None and original_receipt_encoding not in STORAGE_ENCODINGS:
        raise ValueError("Invalid Parquet original receipt storage encoding")

    content_sha = row.get("content_sha256")
    content_hex = _hex_digest(content_sha)
    if "content_key" in present_set:
        content_key = row.get("content_key")
        if content_key is not None and not contained_key(content_key):
            raise ValueError("Unsafe Parquet receipt key")
        if content_encoding is not None:
            if content_key is None:
                raise ValueError("Parquet content encoding lacks its archive key")
            if content_key.endswith(".gz") != (content_encoding == "gzip"):
                raise ValueError("Parquet content encoding differs from its archive key")
    else:
        if content_encoding is not None and content_sha is None:
            raise ValueError("Parquet content encoding lacks its fingerprint")
        stored_bytes = row.get("stored_bytes")
        original_bytes = row.get("original_bytes")
        if content_sha is not None and (stored_bytes is not None or content_encoding is not None):
            gzipped = (
                content_encoding == "gzip"
                if content_encoding is not None
                else (
                    stored_bytes is not None
                    and original_bytes is not None
                    and stored_bytes != original_bytes
                )
            )
            content_key = derive_object_key(content_sha, gzipped=gzipped)
        else:
            content_key = None

    receipt_sha = row.get("receipt_sha256")
    receipt_hex = _hex_digest(receipt_sha)
    receipt_entry = row.get("receipt_entry")
    receipt_kind = row.get("receipt_kind")
    if receipt_entry is not None and (receipt_entry <= 0 or receipt_sha is None):
        raise ValueError("Incomplete Parquet receipt reference")
    if receipt_kind is not None and receipt_kind not in {"frozen-index", "acquisition", "retained-manifest"}:
        raise ValueError("Invalid Parquet receipt kind")
    if "receipt_key" in present_set:
        receipt_key = row.get("receipt_key")
        if receipt_key is not None and not contained_key(receipt_key):
            raise ValueError("Unsafe Parquet receipt key")
    else:
        if receipt_kind is not None and receipt_sha is None:
            raise ValueError("Parquet receipt kind lacks its fingerprint")
        receipt_key = (
            derive_receipt_key(receipt_sha, receipt_kind)
            if receipt_sha is not None and receipt_kind is not None
            else None
        )
    if receipt_key is not None:
        if (
            receipt_hex is None
            or receipt_entry is None
            or receipt_entry <= 0
            or receipt_kind not in {"frozen-index", "acquisition", "retained-manifest"}
        ):
            raise ValueError("Incomplete Parquet receipt reference")
        expected_kind = (
            "acquisition"
            if receipt_key.startswith("acquisitions/sha256/")
            else "frozen-index"
            if receipt_key.endswith(".jsonl.gz")
            else "retained-manifest"
        )
        if receipt_kind != expected_kind:
            raise ValueError("Parquet receipt kind differs from its key")
        if receipt_kind == "acquisition" and receipt_key != f"acquisitions/sha256/{receipt_hex[:2]}/{receipt_hex}":
            raise ValueError("Parquet acquisition receipt identity differs")
        if receipt_key.startswith("objects/sha256/"):
            base = f"objects/sha256/{receipt_hex[:2]}/{receipt_hex}"
            if receipt_key not in {base, base + ".gz"}:
                raise ValueError("Parquet receipt object identity differs")

    original_sha = row.get("original_receipt_sha256")
    original_hex = _hex_digest(original_sha)
    conflicts = row.get("conflict_fields") or []
    if "original_receipt_key" in present_set:
        original_key = row.get("original_receipt_key")
        if original_key is not None and not contained_key(original_key):
            raise ValueError("Unsafe Parquet receipt key")
        if original_receipt_encoding is not None:
            if original_key is None:
                raise ValueError("Parquet original receipt encoding lacks its archive key")
            if original_key.endswith(".gz") != (original_receipt_encoding == "gzip"):
                raise ValueError("Parquet original receipt encoding differs from its archive key")
    else:
        if original_receipt_encoding is not None and original_sha is None:
            raise ValueError("Parquet original receipt encoding lacks its fingerprint")
        original_available = (
            original_receipt_encoding is not None
            if "original_receipt_encoding" in present_set
            else "original-receipt-unavailable" not in conflicts
        )
        if original_sha is not None and original_available and "original-receipt-unavailable" not in conflicts:
            original_key = derive_object_key(original_sha, gzipped=(original_receipt_encoding == "gzip"))
        else:
            original_key = None

    for object_key, digest_hex in ((content_key, content_hex), (original_key, original_hex)):
        if object_key is not None:
            base = f"objects/sha256/{digest_hex[:2]}/{digest_hex}" if digest_hex is not None else None
            if base is None or object_key not in {base, base + ".gz"}:
                raise ValueError("Parquet archive object identity differs")

    pointer = row.get("original_receipt_pointer")
    if pointer is not None and (safe_pointer(pointer) != pointer or original_key is None):
        raise ValueError("Unsafe Parquet original receipt pointer")

    return {
        "content_key": content_key,
        "receipt_key": receipt_key,
        "original_receipt_key": original_key,
    }


def sha_bytes(value):
    return (
        bytes.fromhex(value.removeprefix("sha256:"))
        if isinstance(value, str) and re.fullmatch(r"(?:sha256:)?[a-f0-9]{64}", value)
        else None
    )


def contained_key(value):
    return (
        isinstance(value, str)
        and bool(value)
        and not value.startswith("/")
        and not any(part in {"", ".", ".."} for part in value.split("/"))
        and not any(char in value for char in "\\?#:%")
    )


def safe_pointer(value):
    if not isinstance(value, str) or len(value) > 2048 or not re.fullmatch(r"(?:/(?:[A-Za-z0-9_.-]|~[01])+)+", value):
        return None
    if re.search(
        r"/(Users|home|private|tmp|Volumes)(/|$)|credential|password|secret|token|api[_-]?key|://|\.\.",
        value,
        re.IGNORECASE,
    ):
        return None
    return value


class ReceiptReferences:
    """Resolve only pinned inputs and indexed archive objects; never scan a tree."""

    def __init__(self, db, dependencies=None):
        self.db, self.pins, self.cache = db, {}, {}
        self.dependencies = dependencies
        row = db.execute("SELECT value FROM metadata WHERE key='receipt_admission'").fetchone()
        admission = json.loads(row[0]) if row else {}
        self.admitted_receipts = admission.get('receipts', {}) if admission.get('version') == 1 else {}
        self.roots = []
        for row in db.execute("SELECT path,sha256,bytes FROM inputs"):
            path, digest, size = row
            self.pins.setdefault(digest, []).append((Path(path), size))
            if Path(path).name == "snapshot.json":
                self.roots.append(Path(path).parent)
            elif Path(path).parent.parent.name == "sha256" and Path(path).parent.parent.parent.name == "acquisitions":
                self.roots.append(Path(path).parents[3])
        self.roots = list(dict.fromkeys(self.roots))
        self.raw = bool(db.execute("SELECT 1 FROM main.sqlite_master WHERE name='raw_objects'").fetchone())

    def observe(self, path):
        if self.dependencies is not None:
            from .export_completion import observation

            value = observation(path)
            key = str(path.absolute())
            if key in self.dependencies and self.dependencies[key] != value:
                raise ValueError("Export reference changed during resolution")
            self.dependencies[key] = value

    def indexed(self, ref):
        key, digest = ref.get("manifest"), ref.get("sha256")
        if not contained_key(key) or sha_bytes(digest) is None:
            return None
        identity = (key, digest)
        if identity not in self.cache:
            candidates = [
                (path, size) for path, size in self.pins.get(digest, []) if path.as_posix().endswith("/" + key)
            ]
            found = False
            for path, size in candidates:
                self.observe(path)
                if path.is_file() and not path.is_symlink() and path.stat().st_size == size:
                    from .storage import digest as hash_file
                    from .selection import identity as file_identity

                    admitted = self.admitted_receipts.get(key)
                    qualified = (admitted is not None and admitted.get('sha256') == digest
                                 and admitted.get('bytes') == size
                                 and admitted.get('custody') == list(file_identity(path)))
                    if not qualified and hash_file(path) != digest:
                        raise ValueError("Pinned receipt bytes changed")
                    found = True
                    break
            self.cache[identity] = key if found else None
        return self.cache[identity]

    def original(self, digest):
        if not self.raw or sha_bytes(digest) is None:
            return None
        cache_key = ("original", digest)
        if cache_key not in self.cache:
            row = self.db.execute(
                "SELECT r.object,r.present,o.bytes FROM main.raw_objects r JOIN main.objects o USING(sha256) WHERE r.sha256=?",
                (digest,),
            ).fetchone()
            found = None
            if row and row[1] and contained_key(row[0]):
                from spicy_docs.storage.raw_archive import CentralRawArchiveStore

                for root in self.roots:
                    path = root / row[0]
                    self.observe(path)
                    # The raw owner prefers an uncompressed object when both
                    # storage forms exist. Preserve that negative decision too.
                    key = f"objects/sha256/{digest.removeprefix('sha256:')[:2]}/{digest.removeprefix('sha256:')}"
                    self.observe(root / key)
                    self.observe(root / (key + '.gz'))
                    if path.is_file():
                        descriptor = CentralRawArchiveStore(root, create=False).describe_blob(digest, row[2])
                        if descriptor["object"] != row[0]:
                            raise ValueError("Original receipt storage key differs")
                        found = row[0]
                        break
            self.cache[cache_key] = found
        return self.cache[cache_key]


def native_row(row, facts, *, dataset_id, publisher, inventory_kind, references):
    from .exporter import file_provenance, safe_text

    mapping = facts.get("mapping") or {}
    provenance = file_provenance(facts, status=row["status"], local=facts.get("encoded_bytes") is not None)
    conflicts = set((mapping.get("field_conflicts") or {}).keys())

    def text(value, field):
        if value is None:
            return None
        if not isinstance(value, str) or safe_text(value) != value:
            conflicts.add(field + "-withheld")
            return None
        return value

    captured = None
    value = provenance.get("capturedAt")
    if value is not None:
        try:
            fraction = re.search(r"\.(\d+)", value)
            if not re.search(r"T.*(?:Z|[+-]\d{2}:\d{2})$", value) or (fraction and len(fraction[1]) > 6):
                raise ValueError("Unsupported capture timestamp")
            captured = datetime.fromisoformat(value)
            if captured.tzinfo is None:
                raise ValueError("Naive capture timestamp")
            captured = captured.astimezone(UTC)
        except (TypeError, ValueError, OverflowError):
            conflicts.add("capture-time-invalid-or-unsupported")
    urls = provenance.get("sourceUrls", [])
    periods = []
    for period in mapping.get("periods") or []:
        # Content locators can resemble private paths. Publish the evidence
        # type without the locator so consumers can distinguish observations
        # from requested dates, while the receipt retains the exact pointer.
        basis = period.get("basis")
        if period.get("origin") == "content" and isinstance(basis, str) and basis.startswith("Original /"):
            basis = "Observed in source content"
        elif (period.get("origin") == "publication-context" and period.get("kind") == "publication-date"
              and period.get("rule") == "exact-original-unique-published-date-context/1"):
            basis = "Observed in pinned publication context"
        item = {key: text(basis if key == "basis" else period.get(key), "period-" + key)
                for key in ("kind", "label", "basis", "start", "end")}
        if item["kind"] and item["label"]:
            periods.append(item)
    ref = mapping.get("receipt_evidence_ref") or {}
    receipt_key = references.indexed(ref)
    entry = ref.get("entry")
    if type(entry) is not int or entry <= 0:
        entry = None
    if ref and (receipt_key is None or entry is None):
        conflicts.add("receipt-reference-unavailable")
    kind = (
        (
            "acquisition"
            if receipt_key.startswith("acquisitions/sha256/")
            else "frozen-index"
            if receipt_key.endswith(".jsonl.gz")
            else "retained-manifest"
        )
        if receipt_key
        else None
    )
    original_sha = provenance.get("originalReceiptSha256")
    original_sha_bytes = sha_bytes(original_sha)
    original_key = references.original(original_sha) if original_sha else None
    pointer = safe_pointer((facts.get("receipt_context") or {}).get("original_receipt_pointer"))
    available_fields = set(row.keys())  # sqlite3.Row membership checks values, not column names.

    content_sha_bytes = sha_bytes(row["sha256"])
    raw_content_key = row["content_key"] if "content_key" in available_fields else None
    raw_content_encoding = row["content_encoding"] if "content_encoding" in available_fields else None
    stored_bytes = row["stored_bytes"] if "stored_bytes" in available_fields else None
    keep_content_key = None
    if raw_content_key is not None:
        derived_content_encoding = object_encoding_from_key(raw_content_key, content_sha_bytes)
        if derived_content_encoding is not None:
            if raw_content_encoding is not None:
                if raw_content_encoding not in STORAGE_ENCODINGS or (raw_content_encoding == "gzip") != (
                    derived_content_encoding == "gzip"
                ):
                    raise ValueError("Content storage encoding differs from archive object key")
                content_encoding = raw_content_encoding
            else:
                content_encoding = derived_content_encoding
        else:
            content_encoding = raw_content_encoding
            keep_content_key = raw_content_key
    else:
        content_encoding = raw_content_encoding

    receipt_sha_bytes = sha_bytes(ref.get("sha256"))
    derived_receipt_key = (
        derive_receipt_key(receipt_sha_bytes, kind) if receipt_sha_bytes is not None and kind is not None else None
    )
    keep_receipt_key = receipt_key if receipt_key is not None and receipt_key != derived_receipt_key else None

    keep_original_key = None
    if original_key is not None:
        original_receipt_encoding = object_encoding_from_key(original_key, original_sha_bytes)
        if original_receipt_encoding is None or "original-receipt-unavailable" in conflicts:
            keep_original_key = original_key
    else:
        original_receipt_encoding = None

    result: dict[str, Any] = {
        "alias_id": row["id"],
        "dataset_id": dataset_id,
        "publisher": text(publisher, "publisher"),
        "inventory_kind": inventory_kind,
        "name": safe_text(row["name"]),
        "status": row["status"],
        "provenance_basis": provenance["basis"],
        "availability": provenance["availability"],
        "source_id": text(mapping.get("native_id"), "source-id"),
        "source_version": text(mapping.get("source_version"), "source-version"),
        "route_id": text(row["route_id"] if "route_id" in available_fields else None, "route-id"),
        "content_sha256": content_sha_bytes,
        "original_bytes": row["bytes"],
        "content_encoding": content_encoding,
        "stored_bytes": stored_bytes,
        "captured_at": captured,
        "source_url": urls[0] if len(urls) == 1 else None,
        "source_urls": urls if len(urls) > 1 else None,
        **{
            "period_" + key: periods[0][key] if len(periods) == 1 else None
            for key in ("kind", "label", "basis", "start", "end")
        },
        "periods": periods if len(periods) > 1 else None,
        "conflict_fields": sorted(conflicts) or None,
        "receipt_sha256": receipt_sha_bytes,
        "receipt_entry": entry,
        "receipt_kind": kind,
        "original_receipt_encoding": original_receipt_encoding,
        "original_receipt_sha256": original_sha_bytes,
        "original_receipt_pointer": pointer if original_key else None,
    }
    if keep_content_key is not None:
        result["content_key"] = keep_content_key
    if keep_receipt_key is not None:
        result["receipt_key"] = keep_receipt_key
    if keep_original_key is not None:
        result["original_receipt_key"] = keep_original_key
    return result


def _prepare_rows_for_encode(
    rows,
    *,
    generation: str,
    dataset_id: str,
    inventory_kind: str,
    include_keys: Collection[str] | None,
    include_encodings: bool,
):
    if include_keys is not None:
        target_schema = schema(
            generation,
            dataset_id,
            inventory_kind,
            include_keys=include_keys,
            include_encodings=include_encodings,
        )
        names = [field.name for field in target_schema]
        return target_schema, [{name: row.get(name) for name in names} for row in rows]

    needed_keys: set[str] = set()
    prepared: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        if "content_key" in item:
            ck = item["content_key"]
            csha = item.get("content_sha256")
            cenc = item.get("content_encoding")
            if ck is not None:
                derived_enc = object_encoding_from_key(ck, csha) if csha is not None else None
                if derived_enc is None:
                    needed_keys.add("content_key")
                elif include_encodings:
                    if cenc is not None and (
                        cenc not in STORAGE_ENCODINGS or (cenc == "gzip") != (derived_enc == "gzip")
                    ):
                        needed_keys.add("content_key")
                    else:
                        item["content_encoding"] = cenc if cenc is not None else derived_enc
                else:
                    stored = item.get("stored_bytes")
                    orig = item.get("original_bytes")
                    inferred_gzip = stored is not None and orig is not None and stored != orig
                    if stored is None or inferred_gzip != (derived_enc == "gzip"):
                        needed_keys.add("content_key")
            elif cenc is not None or (csha is not None and item.get("stored_bytes") is not None):
                needed_keys.add("content_key")

        if "receipt_key" in item:
            rk = item["receipt_key"]
            rsha = item.get("receipt_sha256")
            rkind = item.get("receipt_kind")
            if rk is not None:
                derived = derive_receipt_key(rsha, rkind) if rsha is not None and rkind is not None else None
                if derived is None or rk != derived:
                    needed_keys.add("receipt_key")
            elif rsha is not None and rkind is not None:
                needed_keys.add("receipt_key")

        if "original_receipt_key" in item:
            ok = item["original_receipt_key"]
            osha = item.get("original_receipt_sha256")
            oenc = item.get("original_receipt_encoding")
            conflicts = item.get("conflict_fields") or []
            if ok is not None:
                derived_enc = object_encoding_from_key(ok, osha) if osha is not None else None
                if derived_enc is None or "original-receipt-unavailable" in conflicts:
                    needed_keys.add("original_receipt_key")
                elif include_encodings:
                    if oenc is not None and (
                        oenc not in STORAGE_ENCODINGS or (oenc == "gzip") != (derived_enc == "gzip")
                    ):
                        needed_keys.add("original_receipt_key")
                    else:
                        item["original_receipt_encoding"] = oenc if oenc is not None else derived_enc
                elif derived_enc != "raw":
                    needed_keys.add("original_receipt_key")
            elif oenc is not None or (
                not include_encodings and osha is not None and "original-receipt-unavailable" not in conflicts
            ):
                needed_keys.add("original_receipt_key")

        prepared.append(item)

    if needed_keys:
        for item in prepared:
            if "content_key" in needed_keys and "content_key" not in item:
                csha = item.get("content_sha256")
                cenc = item.get("content_encoding")
                stored = item.get("stored_bytes")
                orig = item.get("original_bytes")
                if csha is not None and (stored is not None or cenc is not None):
                    gzipped = (
                        cenc == "gzip"
                        if cenc is not None
                        else (stored is not None and orig is not None and stored != orig)
                    )
                    item["content_key"] = derive_object_key(csha, gzipped=gzipped)
                else:
                    item["content_key"] = None
            if "receipt_key" in needed_keys and "receipt_key" not in item:
                rsha = item.get("receipt_sha256")
                rkind = item.get("receipt_kind")
                item["receipt_key"] = (
                    derive_receipt_key(rsha, rkind) if rsha is not None and rkind is not None else None
                )
            if "original_receipt_key" in needed_keys and "original_receipt_key" not in item:
                osha = item.get("original_receipt_sha256")
                oenc = item.get("original_receipt_encoding")
                conflicts = item.get("conflict_fields") or []
                original_available = (
                    oenc is not None if include_encodings else "original-receipt-unavailable" not in conflicts
                )
                if osha is not None and original_available and "original-receipt-unavailable" not in conflicts:
                    item["original_receipt_key"] = derive_object_key(osha, gzipped=(oenc == "gzip"))
                else:
                    item["original_receipt_key"] = None

    target_schema = schema(
        generation,
        dataset_id,
        inventory_kind,
        include_keys=needed_keys,
        include_encodings=include_encodings,
    )
    names = [field.name for field in target_schema]
    return target_schema, [{name: item.get(name) for name in names} for item in prepared]


def encode(
    rows,
    *,
    generation,
    dataset_id,
    inventory_kind,
    include_keys: Collection[str] | None = None,
    include_encodings: bool = True,
):
    from spicy_regs.parquet_layout import ParquetWriter
    import pyarrow as pa

    target_schema, projected = _prepare_rows_for_encode(
        rows,
        generation=generation,
        dataset_id=dataset_id,
        inventory_kind=inventory_kind,
        include_keys=include_keys,
        include_encodings=include_encodings,
    )
    table = pa.Table.from_pylist(projected, schema=target_schema)
    output = io.BytesIO()
    with ParquetWriter(
        output,
        table.schema,
        compression="zstd",
        compression_level=3,
        use_dictionary=[field.name for field in table.schema if pa.types.is_string(field.type)],
        write_statistics=True,
        store_schema=False,
    ) as writer:
        writer.add_key_value_metadata(table.schema.metadata)
        writer.write_table(table, row_group_size=MAX_ROWS)
    return output.getvalue()


def validate(body, *, generation, dataset_id, inventory_kind):
    """The same physical schema, identity, privacy and bounds check used by selection."""
    import pyarrow.parquet as pq

    from .exporter import public_url, validate_public

    if len(body) > MAX_BYTES:
        raise ValueError("Parquet file inventory exceeds compressed bound")
    file = pq.ParquetFile(io.BytesIO(body))
    actual_schema = file.schema_arrow
    present_names = actual_schema.names
    present_set = set(present_names)
    all_names = {field.name for field in _all_fields()}
    core_names = all_names - OPTIONAL_SCHEMA_FIELDS
    if (
        len(present_set) != len(present_names)
        or not present_set <= all_names
        or not core_names <= present_set
    ):
        raise ValueError("Parquet file inventory schema or identity differs")
    expected = _schema_for_fields(present_set, generation, dataset_id, inventory_kind)
    metadata = file.metadata.metadata or {}
    if metadata != expected.metadata or not actual_schema.equals(expected, check_metadata=False):
        raise ValueError("Parquet file inventory schema or identity differs")
    if not 0 < file.metadata.num_rows <= MAX_ROWS:
        raise ValueError("Parquet file inventory exceeds row bound")
    if sum(file.metadata.row_group(i).total_byte_size for i in range(file.metadata.num_row_groups)) > MAX_DECODED_BYTES:
        raise ValueError("Parquet file inventory exceeds decoded bound")
    rows = file.read().to_pylist()
    ids = set()
    for row in rows:
        alias = row["alias_id"]
        if not isinstance(alias, str) or not alias.strip() or alias in ids:
            raise ValueError("Missing or duplicate Parquet alias")
        ids.add(alias)
        if row["dataset_id"] != dataset_id or row["inventory_kind"] != inventory_kind:
            raise ValueError("Parquet row identity differs")
        if row["provenance_basis"] not in {"receipt-backed", "provisional", "inferred", "unknown"} or row[
            "availability"
        ] not in {"local", "missing", "external", "not-acquired", "unknown"}:
            raise ValueError("Invalid Parquet file qualification")
        if not all(isinstance(row[key], str) and row[key].strip() for key in ("name", "status")):
            raise ValueError("Missing Parquet file text")
        if row["captured_at"] is not None and row["provenance_basis"] != "receipt-backed":
            raise ValueError("Unqualified Parquet capture time")
        if row["source_url"] is not None and row["source_urls"] is not None:
            raise ValueError("Duplicated Parquet source locations")
        for url in [row["source_url"]] if row["source_url"] else row["source_urls"] or []:
            if not isinstance(url, str) or public_url(url) != url:
                raise ValueError("Unsafe Parquet source URL")
        if row["source_urls"] is not None and (
            len(row["source_urls"]) < 2 or len(set(row["source_urls"])) != len(row["source_urls"])
        ):
            raise ValueError("Invalid Parquet source locations")
        if row["periods"] is not None and (
            len(row["periods"]) < 2
            or any(row["period_" + key] is not None for key in ("kind", "label", "basis", "start", "end"))
        ):
            raise ValueError("Duplicated Parquet period facts")
        if (row["period_kind"] is None) != (row["period_label"] is None):
            raise ValueError("Incomplete Parquet period facts")
        resolve_keys(row, present=present_set)
        public = {}
        for key, value in row.items():
            if key in {
                "content_sha256",
                "receipt_sha256",
                "original_receipt_sha256",
                "captured_at",
                "original_receipt_pointer",
            }:
                continue
            public[key] = value
        validate_public(public)
    return rows


def export_pages(db, output: Path, *, dataset_id, publisher, folder, generation, page_size, inventory_kind, references, emit=None, page_rows=None):
    """Stream selected SQL observations into immutable, size-bounded shards."""
    if dataset_id == "archive:receipts":
        raise ValueError("archive:receipts cannot be exported to public file inventory shards")
    source = "files" if inventory_kind == "active" else "retained_response_files"

    def values(owner, fields, json_fields=()):
        entries = []
        for field in fields:
            expression = f"json_extract(data,'$.{owner + '.' if owner else ''}{field}')"
            entries.extend(["'" + field + "'", "json(" + expression + ")" if field in json_fields else expression])
        return "json_object(" + ",".join(entries) + ")"

    mapping = values(
        "mapping",
        ("acquired_at", "native_id", "source_version", "periods", "field_conflicts", "receipt_evidence_ref"),
        ("periods", "field_conflicts", "receipt_evidence_ref"),
    )
    context = values(
        "receipt_context",
        ("source_url", "requested_url", "resolved_url", "url", "original_receipt_sha256", "original_receipt_pointer"),
    )
    extra = values(
        "",
        (
            "encoded_bytes",
            "source_url",
            "requested_url",
            "resolved_url",
            "original_location",
            "receipt_source_url",
            "receipt_status",
            "receipt_matches",
            "receipt_object",
        ),
    )
    projection = f"json_set({extra},'$.mapping',json({mapping}),'$.receipt_context',json({context})) AS facts"
    if references.raw:
        raw_columns = {row[1] for row in db.execute("PRAGMA main.table_info(raw_objects)")}
        encoding_sql = "r.encoding AS content_encoding" if "encoding" in raw_columns else "NULL AS content_encoding"
        stored_sql = "r.stored_bytes AS stored_bytes" if "stored_bytes" in raw_columns else "NULL AS stored_bytes"
        storage = f"r.object AS content_key,{encoding_sql},{stored_sql}"
    else:
        storage = "NULL AS content_key,NULL AS content_encoding,NULL AS stored_bytes"
    join = " LEFT JOIN main.raw_objects r ON r.sha256=f.sha256" if references.raw else ""
    cursor = db.execute(
        f"SELECT f.id,f.route_id,f.name,f.status,f.sha256,f.bytes,{storage},{projection} FROM {source} f{join} WHERE f.collection_id=? ORDER BY f.id",
        (dataset_id,),
    )
    pages = []

    def write(rows):
        body = encode(rows, generation=generation, dataset_id=dataset_id, inventory_kind=inventory_kind)
        if len(body) > MAX_BYTES:
            if len(rows) == 1:
                raise ValueError("One file observation exceeds the Parquet shard bound")
            middle = len(rows) // 2
            write(rows[:middle])
            write(rows[middle:])
            return
        validate(body, generation=generation, dataset_id=dataset_id, inventory_kind=inventory_kind)
        prefix = "files" if inventory_kind == "active" else "retained-files"
        relative = f"{folder}/{prefix}-{len(pages):05d}.parquet"
        path = output / relative
        if emit is not None:
            emit(path, body)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.exists():
                if path.read_bytes() != body:
                    raise ValueError(f"Immutable export collision: {path}")
            else:
                temporary = path.with_suffix(".tmp")
                temporary.write_bytes(body)
                temporary.replace(path)
        pages.append(
            {
                "path": relative,
                "format": "parquet",
                "schema": SCHEMA_ID,
                "rows": len(rows),
                "bytes": len(body),
                "sha256": "sha256:" + hashlib.sha256(body).hexdigest(),
            }
        )

    sizes = iter(page_rows) if page_rows is not None else None
    while True:
        size = next(sizes, None) if sizes is not None else min(page_size, MAX_ROWS)
        if size is None:
            if cursor.fetchone() is not None:
                raise ValueError("Staged public pages omit candidate rows")
            break
        if not 0 < size <= MAX_ROWS:
            raise ValueError("Invalid staged public page size")
        batch = cursor.fetchmany(size)
        if not batch:
            if sizes is not None:
                raise ValueError("Staged public pages exceed candidate rows")
            break
        if sizes is not None and len(batch) != size:
            raise ValueError("Staged public page size differs from candidate rows")
        rows = [
            native_row(
                row,
                json.loads(row["facts"]),
                dataset_id=dataset_id,
                publisher=publisher,
                inventory_kind=inventory_kind,
                references=references,
            )
            for row in batch
        ]
        write(rows)
    return pages
