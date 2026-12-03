"""Plan which superseded rollup generations and auxiliary prefixes to delete, reading only (decision 36, ss-cn90).

Storage grows as runs times family bytes, so retention keeps every live or
explicitly pinned generation and the last ``KEEP_LAST`` per family. Kept under
``generations/``:

* the family's current generation in ``publication.v2.json`` and its
  predecessors along the ``readSnapshot`` chain, ``KEEP_LAST`` in all. A family
  the index no longer names keeps its newest ``KEEP_LAST`` by upload time;
* every generation explicitly pinned in ``docs/pins/pins.json`` (the single
  local allowlist; ``docs/`` prose and retired pin archives are NOT scanned);
* any legacy ``docspec-fork-generation-pins`` document passed explicitly via
  ``--docspec-pins`` (the archived ``mikewolfd/DocSpec`` GitHub raw URL fetch
  is retired by default under ``ss-pd6x``);
* every generation the Congressional Tech archive pins in its
  ``pins/spicy-generations.json``;
* every generation holding a table the current rulemaking snapshot states as
  an input, by the table's sha256 or native publication digest;
* every generation referenced by the live DDK catalog bridge pointer
  (``ddk-catalogs/spicy-regs/current.json`` -> ``release.manifest.json``) or
  by any configured ``ddk-release-lock-pins`` v1 consumer lock document;
* the managed parents a kept generation records, transitively, so its inputs
  stay readable;
* a generation that stopped being current less than ``GRACE`` ago, when its
  successor on the chain was written, since a run may still be reading it;
* a generation off the chain written after the current one: a publish uploads
  its prefix before it swaps the pointer, so it may be in flight.

Everything else under ``generations/`` is planned for deletion in ``delete``
(deleting members and keeping ``artifact.json`` roots for audit chains).

Auxiliary prefixes are also planned (metadata-only, fail-closed against live
pointers and shared content-addressed stores) in ``auxiliary`` /
``delete_auxiliary``:

* ``generation-inputs/<family>/<sha256>``: kept for any kept generation,
  explicit/external pin, or upload within ``GRACE``;
* ``source-evidence/<sha256>``: **strictly report-only / spared** (never placed
  in ``delete_auxiliary`` and never deleted by ``--prune-auxiliary``). Live
  rollups follow transitive ``rollup-carried-evidence`` / ``body_evidence``
  pins inside ``journal.jsonl`` and standalone ``publish_evidence()`` custody
  directories referenced only from ``source-evidence/indexes/``, so full
  transitive closure is required before deleting any ``source-evidence/``
  prefix. Shared CAS blobs (``source-evidence/blobs/``) and indexes
  (``source-evidence/indexes/``) are never scanned or deleted;
* ``materialized/rulemaking/snapshots/<snapshot_id>``: kept for the live
  ``materialized/rulemaking/latest.json`` pointer, its ``KEEP_LAST`` rollback
  chain, live/locked DDK references, explicit ``docs/pins/pins.json`` entries,
  and in-flight/grace snapshots;
* ``ddk-catalogs/spicy-regs/releases/<release_id>``: kept for the live
  ``ddk-catalogs/spicy-regs/current.json`` pointer, newest ``KEEP_LAST``
  releases, ``ddk-release-lock-pins`` entries, explicit ``docs/pins/pins.json``
  entries, and in-flight/grace releases.

Planning deletes nothing. ``execute`` takes an approved plan and deletes only
the prefixes a fresh plan also marks, so anything published or pinned since is
spared. Each execution leaves its record under ``RECORDS``.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from os import getenv
from pathlib import Path

from spicy_regs.sources import publication

PLAN_FORMAT = "spicy-regs-generation-retention-plan"
KEEP_LAST = 3
#: A rollup reads its parents through the index it captured at start, and a
#: GitHub-hosted job runs at most 6 hours, so a generation stays readable that
#: long after it stops being current.
GRACE = timedelta(hours=6)
PREFIX = "generations/"
GENERATION_INPUTS_PREFIX = "generation-inputs/"
SOURCE_EVIDENCE_PREFIX = f"{publication.EVIDENCE_PREFIX}/"
MATERIALIZED_SNAPSHOTS_PREFIX = "materialized/rulemaking/snapshots/"
DDK_RELEASES_LIST_PREFIX = "ddk-catalogs/spicy-regs/releases/"
ROOT = "artifact.json"
RECORDS = "retention/"
#: DeleteObjects accepts at most this many keys per request.
DELETE_BATCH = 1000
#: Concurrent ListObjectsV2 calls when measuring per-run ``source-evidence/<sha256>/`` dirs.
_SOURCE_EVIDENCE_LIST_WORKERS = 8
DOCS = Path(__file__).resolve().parents[2] / "docs"
#: Single explicit allowlist of locally pinned generations, snapshots, and DDK releases.
EXPLICIT_PINS = DOCS / "pins/pins.json"
EXPLICIT_PINS_FORMAT = "spicy-regs-generation-pins"
ARCHIVE_PINS = "https://congressional-data.spicygov.ai/viewer-publications/pins/spicy-generations.json"
ARCHIVE_S3_PINS = "s3://congressional-tech-raw/viewer-publications/pins/spicy-generations.json"
DOCSPEC_PINS_FORMAT = "docspec-fork-generation-pins"
DDK_BRIDGE_POINTER = "ddk-catalogs/spicy-regs/current.json"
DDK_BRIDGE_RELEASES_PREFIX = "ddk-catalogs/spicy-regs/releases"
DDK_BRIDGE_CATALOG_ID = "urn:spicy-regs:catalog:public"
DDK_LOCK_PINS_FORMAT = "ddk-release-lock-pins"
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_KEY = re.compile(r"generations/([a-z][a-z0-9_-]*)/([0-9a-f]{64})/")
_GENERATION_PREFIX = re.compile(r"generations/[a-z][a-z0-9_-]*/[0-9a-f]{64}\Z")
_GENERATION_INPUTS_KEY = re.compile(r"generation-inputs/([a-z][a-z0-9_-]*)/([0-9a-f]{64})/")
_GENERATION_INPUTS_PREFIX = re.compile(r"generation-inputs/[a-z][a-z0-9_-]*/[0-9a-f]{64}\Z")
_SOURCE_EVIDENCE_DIR = re.compile(r"source-evidence/([0-9a-f]{64})/\Z")
_SNAPSHOT_ID = re.compile(r"snapshot_[a-z0-9][a-z0-9_-]*\Z")
_MATERIALIZED_SNAPSHOT_KEY = re.compile(r"materialized/rulemaking/snapshots/(snapshot_[a-z0-9][a-z0-9_-]*)/")
_MATERIALIZED_SNAPSHOT_PREFIX = re.compile(r"materialized/rulemaking/snapshots/snapshot_[a-z0-9][a-z0-9_-]*\Z")
_DDK_RELEASE_KEY = re.compile(r"ddk-catalogs/spicy-regs/releases/([0-9a-f]{64})/")
_DDK_RELEASE_PREFIX = re.compile(r"ddk-catalogs/spicy-regs/releases/[0-9a-f]{64}\Z")
_AUXILIARY_PREFIXES = (
    _GENERATION_INPUTS_PREFIX,
    _MATERIALIZED_SNAPSHOT_PREFIX,
    _DDK_RELEASE_PREFIX,
)
_NAME = re.compile(r"[a-z][a-z0-9_-]*\Z")
#: Historical receipt-retirement record (unpinned from R2 retention under ss-cn90;
#: retained solely for legacy receipt-switch guards until Part-2 receipt demolition).
RECEIPT_ARCHIVE = DOCS / "pins/receipt-archive.json"
RECEIPT_ARCHIVE_FORMAT = "spicy-regs-receipt-archive"
_DIGEST = re.compile(r"sha256:([0-9a-f]{64})\Z")
_ARCHIVE_DIGEST = re.compile(r"(?:sha256:)?([0-9a-f]{64})\Z")
_NEVER = datetime.min.replace(tzinfo=timezone.utc)
_EXPLICIT_PIN_TOP_KEYS = frozenset({
    "format",
    "version",
    "description",
    "generations",
    "materialized_snapshots",
    "ddk_releases",
})
_EXPLICIT_GEN_ALLOWED_KEYS = frozenset({"family", "artifactDigest", "reason", "addedAt", "ticket"})
_EXPLICIT_SNAP_ALLOWED_KEYS = frozenset({"snapshotId", "reason", "addedAt", "ticket"})
_EXPLICIT_DDK_ALLOWED_KEYS = frozenset({"releaseId", "reason", "addedAt", "ticket"})


@dataclass
class Generation:
    family: str
    digest: str
    bytes: int = 0
    objects: int = 0
    #: Whether any object but the root is stored; a root alone is a pruned generation's chain link.
    has_members: bool = False
    newest: datetime = _NEVER
    keep: list[str] = field(default_factory=list)

    @property
    def prefix(self) -> str:
        return f"{PREFIX}{self.family}/{self.digest}"


@dataclass
class AuxiliaryItem:
    category: str
    prefix: str
    identity: str
    family: str | None = None
    bytes: int = 0
    objects: int = 0
    newest: datetime = _NEVER
    keep: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class ExplicitPins:
    """Validated contents of ``docs/pins/pins.json`` (the single local retention allowlist)."""

    #: digest (64-hex) -> (family, keep reason)
    generations: dict[str, tuple[str, str]] = field(default_factory=dict)
    #: snapshot_id -> keep reason
    materialized_snapshots: dict[str, str] = field(default_factory=dict)
    #: release_id (64-hex) -> keep reason
    ddk_releases: dict[str, str] = field(default_factory=dict)


def _validate_optional_str_fields(entry: Mapping, fields: tuple[str, ...], *, label: str) -> None:
    for field_name in fields:
        if field_name in entry and not isinstance(entry[field_name], str):
            raise publication.PublicationError(f"Invalid optional string field {field_name!r} in {label}: {entry!r}")


def load_explicit_pins(raw: bytes | None = None, *, path: Path = EXPLICIT_PINS) -> ExplicitPins:
    """Parse and validate ``docs/pins/pins.json`` (``spicy-regs-generation-pins`` v1), failing closed."""
    label = path.name
    if raw is None:
        if path.is_symlink():
            raise publication.PublicationError(f"Explicit retention allowlist must not be a symlink: {path}")
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise publication.PublicationError(f"Explicit retention allowlist is unreadable: {path}") from exc
    try:
        document = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise publication.PublicationError(f"{label} is not valid JSON") from exc
    if (
        not isinstance(document, Mapping)
        or document.get("format") != EXPLICIT_PINS_FORMAT
        or type(document.get("version")) is not int
        or document.get("version") != 1
        or not (set(document) <= _EXPLICIT_PIN_TOP_KEYS)
    ):
        raise publication.PublicationError(f"{label} is not a {EXPLICIT_PINS_FORMAT} v1 document")
    if "description" in document and not isinstance(document["description"], str):
        raise publication.PublicationError(f"{label} 'description' must be a string")

    raw_gens = document.get("generations")
    if isinstance(raw_gens, (str, bytes)) or not isinstance(raw_gens, Sequence):
        raise publication.PublicationError(f"{label} requires a 'generations' list")
    generations: dict[str, tuple[str, str]] = {}
    for entry in raw_gens:
        if not isinstance(entry, Mapping) or not (set(entry) <= _EXPLICIT_GEN_ALLOWED_KEYS):
            raise publication.PublicationError(f"Invalid generation entry in {label}: {entry!r}")
        _validate_optional_str_fields(entry, ("addedAt", "ticket"), label=label)
        family = entry.get("family")
        digest_raw = entry.get("artifactDigest")
        reason = entry.get("reason")
        match = _DIGEST.fullmatch(digest_raw) if isinstance(digest_raw, str) else None
        if (
            not isinstance(family, str)
            or not _NAME.fullmatch(family)
            or match is None
            or not isinstance(reason, str)
            or not reason.strip()
        ):
            raise publication.PublicationError(f"Invalid generation pin in {label}: {entry!r}")
        digest = match[1]
        pin_value = (family, f"explicit pin ({label}: {reason.strip()})")
        if digest in generations and generations[digest] != pin_value:
            raise publication.PublicationError(f"Conflicting duplicate generation pin in {label}: {digest[:12]}")
        generations[digest] = pin_value

    raw_snaps = document.get("materialized_snapshots", ())
    if isinstance(raw_snaps, (str, bytes)) or not isinstance(raw_snaps, Sequence):
        raise publication.PublicationError(f"{label} 'materialized_snapshots' must be a list")
    materialized_snapshots: dict[str, str] = {}
    for entry in raw_snaps:
        if not isinstance(entry, Mapping) or not (set(entry) <= _EXPLICIT_SNAP_ALLOWED_KEYS):
            raise publication.PublicationError(f"Invalid materialized_snapshots entry in {label}: {entry!r}")
        _validate_optional_str_fields(entry, ("addedAt", "ticket"), label=label)
        snap_id = entry.get("snapshotId")
        reason = entry.get("reason")
        if (
            not isinstance(snap_id, str)
            or not _SNAPSHOT_ID.fullmatch(snap_id)
            or not isinstance(reason, str)
            or not reason.strip()
        ):
            raise publication.PublicationError(f"Invalid materialized snapshot pin in {label}: {entry!r}")
        pin_reason = f"explicit pin ({label}: {reason.strip()})"
        if snap_id in materialized_snapshots and materialized_snapshots[snap_id] != pin_reason:
            raise publication.PublicationError(f"Conflicting duplicate snapshot pin in {label}: {snap_id}")
        materialized_snapshots[snap_id] = pin_reason

    raw_ddk = document.get("ddk_releases", ())
    if isinstance(raw_ddk, (str, bytes)) or not isinstance(raw_ddk, Sequence):
        raise publication.PublicationError(f"{label} 'ddk_releases' must be a list")
    ddk_releases: dict[str, str] = {}
    for entry in raw_ddk:
        if not isinstance(entry, Mapping) or not (set(entry) <= _EXPLICIT_DDK_ALLOWED_KEYS):
            raise publication.PublicationError(f"Invalid ddk_releases entry in {label}: {entry!r}")
        _validate_optional_str_fields(entry, ("addedAt", "ticket"), label=label)
        release_id = entry.get("releaseId")
        reason = entry.get("reason")
        if (
            not isinstance(release_id, str)
            or not _HEX64.fullmatch(release_id)
            or not isinstance(reason, str)
            or not reason.strip()
        ):
            raise publication.PublicationError(f"Invalid DDK release pin in {label}: {entry!r}")
        pin_reason = f"explicit pin ({label}: {reason.strip()})"
        if release_id in ddk_releases and ddk_releases[release_id] != pin_reason:
            raise publication.PublicationError(f"Conflicting duplicate DDK release pin in {label}: {release_id[:12]}")
        ddk_releases[release_id] = pin_reason

    return ExplicitPins(
        generations=generations,
        materialized_snapshots=materialized_snapshots,
        ddk_releases=ddk_releases,
    )


def inventory(client, bucket: str) -> tuple[dict[str, Generation], list[str]]:
    """Every generation prefix in the bucket by digest, with its bytes; keys outside the layout come back apart."""
    found: dict[str, Generation] = {}
    stray: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=PREFIX):
        for item in page.get("Contents", ()):
            match = _KEY.match(item["Key"])
            if match is None:
                stray.append(item["Key"])
                continue
            generation = found.setdefault(match[2], Generation(match[1], match[2]))
            if generation.family != match[1]:
                raise publication.PublicationError(f"Generation {match[2][:8]} is stored under two families")
            generation.bytes += item["Size"]
            generation.objects += 1
            generation.has_members |= not item["Key"].endswith(f"/{ROOT}")
            generation.newest = max(generation.newest, item["LastModified"])
    return found, stray


def _inventory_generation_inputs(client, bucket: str) -> tuple[dict[tuple[str, str], AuxiliaryItem], list[str]]:
    """Every ``generation-inputs/<family>/<sha256>`` prefix in the bucket."""
    found: dict[tuple[str, str], AuxiliaryItem] = {}
    stray: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=GENERATION_INPUTS_PREFIX):
        for item in page.get("Contents", ()):
            match = _GENERATION_INPUTS_KEY.match(item["Key"])
            if match is None:
                stray.append(item["Key"])
                continue
            family, digest = match[1], match[2]
            entry = found.setdefault(
                (family, digest),
                AuxiliaryItem(
                    category="generation_inputs",
                    prefix=f"{GENERATION_INPUTS_PREFIX}{family}/{digest}",
                    identity=digest,
                    family=family,
                ),
            )
            entry.bytes += item["Size"]
            entry.objects += 1
            entry.newest = max(entry.newest, item["LastModified"])
    return found, stray


def _inventory_source_evidence_dirs(client, bucket: str) -> tuple[dict[str, AuxiliaryItem], list[str]]:
    """Per-run ``source-evidence/<64-hex>/`` metadata dirs using ``Delimiter='/'`` so ``blobs/`` is never scanned."""
    ev_prefixes: list[tuple[str, str]] = []
    stray: list[str] = []
    protected_top = (f"{SOURCE_EVIDENCE_PREFIX}blobs/", f"{SOURCE_EVIDENCE_PREFIX}indexes/")
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=SOURCE_EVIDENCE_PREFIX, Delimiter="/"
    ):
        for item in page.get("Contents", ()):
            stray.append(item["Key"])
        for common in page.get("CommonPrefixes", ()):
            cp = common["Prefix"]
            if cp in protected_top:
                continue
            match = _SOURCE_EVIDENCE_DIR.fullmatch(cp)
            if match is None:
                stray.append(cp)
                continue
            ev_prefixes.append((match[1], cp))

    def measure(pair: tuple[str, str]) -> AuxiliaryItem:
        digest, cp = pair
        entry = AuxiliaryItem(
            category="source_evidence",
            prefix=cp.rstrip("/"),
            identity=digest,
        )
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=cp):
            for item in page.get("Contents", ()):
                entry.bytes += item["Size"]
                entry.objects += 1
                entry.newest = max(entry.newest, item["LastModified"])
        return entry

    found: dict[str, AuxiliaryItem] = {}
    if len(ev_prefixes) <= 1:
        for pair in ev_prefixes:
            item = measure(pair)
            if item.objects:
                found[item.identity] = item
    else:
        workers = min(_SOURCE_EVIDENCE_LIST_WORKERS, len(ev_prefixes))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for item in pool.map(measure, ev_prefixes):
                if item.objects:
                    found[item.identity] = item
    return found, stray


def _inventory_materialized_snapshots(client, bucket: str) -> tuple[dict[str, AuxiliaryItem], list[str]]:
    """Every ``materialized/rulemaking/snapshots/<snapshot_id>/`` prefix in the bucket."""
    found: dict[str, AuxiliaryItem] = {}
    stray: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=MATERIALIZED_SNAPSHOTS_PREFIX):
        for item in page.get("Contents", ()):
            match = _MATERIALIZED_SNAPSHOT_KEY.match(item["Key"])
            if match is None:
                stray.append(item["Key"])
                continue
            snap_id = match[1]
            entry = found.setdefault(
                snap_id,
                AuxiliaryItem(
                    category="materialized_snapshots",
                    prefix=f"{MATERIALIZED_SNAPSHOTS_PREFIX}{snap_id}",
                    identity=snap_id,
                ),
            )
            entry.bytes += item["Size"]
            entry.objects += 1
            entry.newest = max(entry.newest, item["LastModified"])
    return found, stray


def _inventory_ddk_releases(client, bucket: str) -> tuple[dict[str, AuxiliaryItem], list[str]]:
    """Every ``ddk-catalogs/spicy-regs/releases/<64-hex>/`` prefix in the bucket."""
    found: dict[str, AuxiliaryItem] = {}
    stray: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=DDK_RELEASES_LIST_PREFIX):
        for item in page.get("Contents", ()):
            match = _DDK_RELEASE_KEY.match(item["Key"])
            if match is None:
                stray.append(item["Key"])
                continue
            release_id = match[1]
            entry = found.setdefault(
                release_id,
                AuxiliaryItem(
                    category="ddk_releases",
                    prefix=f"{DDK_RELEASES_LIST_PREFIX}{release_id}",
                    identity=release_id,
                ),
            )
            entry.bytes += item["Size"]
            entry.objects += 1
            entry.newest = max(entry.newest, item["LastModified"])
    return found, stray


def _receipt_archive_document(raw: bytes | None) -> dict:
    document = json.loads(RECEIPT_ARCHIVE.read_bytes() if raw is None else raw)
    if document.get("format") != RECEIPT_ARCHIVE_FORMAT or document.get("version") != 1:
        raise ValueError(f"{RECEIPT_ARCHIVE.name} is not a {RECEIPT_ARCHIVE_FORMAT} v1 document")
    return document


def _validate_receipt_archive_pin(dataset: str, pin: dict) -> None:
    if not isinstance(pin, dict):
        raise ValueError(f"Invalid receipt archive pin for {dataset}: {pin}")
    family = pin.get("family")
    fields = {"family", "publishedAt", "receipts"}
    if "snapshotId" in pin:
        snapshot = pin["snapshotId"]
        valid = (set(pin) == fields | {"snapshotId", "manifestSha256"} and family == "rulemaking"
                 and re.fullmatch(r"snapshot_[0-9a-f]{32}", str(snapshot))
                 and _DIGEST.fullmatch(str(pin["manifestSha256"]))
                 and pin["receipts"] == f"materialized/rulemaking/snapshots/{snapshot}/etl_receipts.parquet")
    else:
        match = _DIGEST.fullmatch(str(pin.get("artifactDigest")))
        valid = (set(pin) == fields | {"artifactDigest"} and match is not None
                 and isinstance(family, str) and _NAME.fullmatch(family)
                 and pin["receipts"] == f"{PREFIX}{family}/{match[1]}/etl_receipts.parquet")
    if not valid:
        raise ValueError(f"Invalid receipt archive pin for {dataset}: {pin}")
    datetime.fromisoformat(pin["publishedAt"])


def receipt_archive_pins(raw: bytes | None = None) -> dict[str, dict]:
    """Historical record of retired receipt archives (unpinned from R2 retention under ss-cn90)."""
    pins = _receipt_archive_document(raw)["archives"]
    for dataset, pin in pins.items():
        _validate_receipt_archive_pin(dataset, pin)
    return pins


def shared_log_archive_pins(raw: bytes | None = None) -> dict[str, dict[str, dict]]:
    """Resolve historical shared-log archive entries by log and family (unpinned under ss-cn90)."""
    from spicy_regs.subject_catalog import shared_receipt_logs

    document = _receipt_archive_document(raw)
    groups = document.get("shared_log_archives", {})
    if not isinstance(groups, dict) or (groups and not groups.keys() <= shared_receipt_logs()):
        raise ValueError("Expected archive evidence for installed shared receipt logs")
    archives = document["archives"]
    resolved = {}
    for dataset, families in groups.items():
        if not isinstance(families, dict) or not families:
            raise ValueError(f"Expected archive evidence by family for {dataset}")
        resolved[dataset] = {}
        for family, reference in families.items():
            if isinstance(reference, str):
                pin = archives.get(reference)
                if pin is None:
                    raise ValueError(f"Unknown receipt archive reference for {dataset}/{family}: {reference}")
            else:
                pin = reference
            _validate_receipt_archive_pin(dataset, pin)
            if pin["family"] != family or "artifactDigest" not in pin:
                raise ValueError(f"Expected a generation for the same family for {dataset}/{family}")
            resolved[dataset][family] = pin
    return resolved


def receipt_archive_never_published(raw: bytes | None = None) -> dict[str, dict]:
    """Retired datasets whose receipts were retired before any R2 publication existed to archive."""
    document = _receipt_archive_document(raw)
    archives = document.get("archives", {})
    entries = document.get("never_published_with_receipts", {})
    if not isinstance(entries, dict):
        raise ValueError("never_published_with_receipts must be a mapping")
    for dataset, entry in entries.items():
        if dataset in archives:
            raise ValueError(f"Retired dataset {dataset} cannot appear in both archives and never_published_with_receipts")
        family = entry.get("family") if isinstance(entry, dict) else None
        reason = entry.get("reason") if isinstance(entry, dict) else None
        if (not isinstance(entry, dict) or set(entry) != {"family", "reason"}
                or not isinstance(family, str) or not _NAME.fullmatch(family)
                or not isinstance(reason, str) or not reason.strip()):
            raise ValueError(f"Invalid never_published_with_receipts entry for {dataset}: {entry}")
    return entries


def docspec_pins(raw: bytes, *, label: str = "DocSpec") -> dict[str, str]:
    """Pinned digests and why each is held; a document outside the stated shape refuses."""
    try:
        document = json.loads(raw)
        if document["format"] != DOCSPEC_PINS_FORMAT or document["version"] != 1:
            raise ValueError("unknown format")
        pins = {}
        for pin in document["pins"]:
            match = _DIGEST.fullmatch(pin["artifactDigest"])
            if match is None or not isinstance(pin["family"], str):
                raise ValueError("invalid pin")
            pins[match[1]] = f"{label} {pin['role']} pin ({pin['cites']})"
    except (ValueError, TypeError, KeyError) as exc:
        raise publication.PublicationError(f"{label} pins are not a docspec-fork-generation-pins v1 document") from exc
    return pins


def archive_pins(raw: bytes) -> dict[str, str]:
    """The Congressional Tech archive's pinned digests (``pins/spicy-generations.json``); another shape refuses.

    The archive writes ``{"version": 1, "generations": [{"family", "digest"}]}``, the generations also as a mapping
    of family to digest, a digest bare or ``sha256:``-prefixed; DocSpec's ``docspec-fork-generation-pins`` v1 is
    accepted too.
    """
    try:
        document = json.loads(raw)
        if not isinstance(document, Mapping) or document.get("version") != 1:
            raise ValueError("unknown version")
        if document.get("format", DOCSPEC_PINS_FORMAT) != DOCSPEC_PINS_FORMAT:
            raise ValueError("unknown format")
        if "pins" in document:
            return docspec_pins(raw, label="Archive")
        entries = document["generations"]
        if isinstance(entries, Mapping):
            entries = [{"family": family, **(target if isinstance(target, Mapping) else {"digest": target})}
                       for family, target in entries.items()]
        if isinstance(entries, (str, bytes)) or not isinstance(entries, Sequence):
            raise ValueError("invalid generations")
        pins: dict[str, str] = {}
        for entry in entries:
            family, digest = entry["family"], entry.get("digest", entry.get("artifactDigest"))
            match = _ARCHIVE_DIGEST.fullmatch(digest) if isinstance(digest, str) else None
            if match is None or not isinstance(family, str) or not family:
                raise ValueError("invalid pin")
            pins[match[1]] = f"Archive {entry.get('role') or 'archive'} pin ({entry.get('cites') or family})"
    except (ValueError, TypeError, KeyError, AttributeError, publication.PublicationError) as exc:
        raise publication.PublicationError("Archive pins are not a spicy-generations v1 document") from exc
    return pins


#: The archive's pin document has two homes; a read that fails at one tries the other.
_ARCHIVE_HOMES = {ARCHIVE_PINS: ARCHIVE_S3_PINS, ARCHIVE_S3_PINS: ARCHIVE_PINS}


def _read_one(source: str, client) -> bytes:
    if source.startswith("s3://"):
        pin_bucket, _, pin_key = source.removeprefix("s3://").partition("/")
        if not pin_key:
            raise publication.PublicationError(f"Invalid S3 pin URI: {source}")
        if client is None:
            from spicy_regs.sources import r2

            client = r2.get_r2_client()
        stored = publication._get_bounded(client, pin_bucket, pin_key)
        if stored is None:
            raise publication.PublicationError(f"Pin document is missing in S3: {source}")
        return stored[0]
    if source.startswith("https://"):
        raw = publication._bounded_get(source, allow_missing=False)
        assert raw is not None
        return raw
    return Path(source).read_bytes()


def _read_pin_source(source: str, *, client=None) -> bytes:
    """Read a pin document from an ``s3://`` URI, an ``https://`` URL, or a local path."""
    from botocore.exceptions import BotoCoreError, ClientError
    import httpx

    try:
        return _read_one(source, client)
    except (publication.PublicationError, httpx.HTTPError, BotoCoreError, ClientError) as exc:
        other = _ARCHIVE_HOMES.get(source)
        if other is None:
            raise
        print(f"{source} unreadable ({exc}); reading {other}", file=sys.stderr)
        return _read_one(other, client)


def _snapshot_inputs(client, bucket: str) -> tuple[str, dict[str, str], dict[str, str]]:
    """The current rulemaking snapshot's id and its source tables' sha256 by table key; empty when none is published."""
    pointer = publication._get_bounded(client, bucket, publication.SNAPSHOT_POINTER)
    if pointer is None:
        return "", {}, {}
    try:
        head = json.loads(pointer[0])
    except (ValueError, TypeError) as exc:
        raise publication.PublicationError(f"Rulemaking pointer {publication.SNAPSHOT_POINTER} is not valid JSON") from exc
    if not isinstance(head, Mapping) or not isinstance(head.get("snapshot_id"), str) or not isinstance(head.get("manifest_key"), str):
        raise publication.PublicationError(f"Rulemaking pointer {publication.SNAPSHOT_POINTER} has invalid shape")
    stored = publication._get_bounded(client, bucket, head["manifest_key"])
    if stored is None:
        raise publication.PublicationError(f"Rulemaking pointer names a missing manifest: {head['manifest_key']}")
    try:
        manifest = json.loads(stored[0])
    except (ValueError, TypeError) as exc:
        raise publication.PublicationError(f"Rulemaking manifest {head['manifest_key']} is not valid JSON") from exc
    inputs = manifest.get("inputs", {})
    sources = inputs.get("sources", {})
    native = {name: value["publication"]["artifactDigest"].removeprefix("sha256:")
              for name, value in inputs.get("native_inputs", {}).items() if "publication" in value}
    return head["snapshot_id"], {key: f"sha256:{value['sha256']}" for key, value in sources.items()}, native


def _snapshot_chain(client, bucket: str, live_snapshot_id: str, snapshots: Mapping[str, AuxiliaryItem]) -> list[str]:
    """Walk ``inputs.previous_snapshot_id`` from ``live_snapshot_id`` across stored snapshots."""
    chain: list[str] = []
    step: str | None = live_snapshot_id
    while step is not None and step in snapshots and step not in chain:
        chain.append(step)
        stored = publication._get_bounded(client, bucket, f"{snapshots[step].prefix}/manifest.json")
        if stored is None:
            break
        try:
            manifest = json.loads(stored[0])
        except (ValueError, TypeError):
            break
        previous = (manifest.get("inputs") or {}).get("previous_snapshot_id") or manifest.get("previous_snapshot_id")
        step = previous if isinstance(previous, str) and previous else None
    return chain


def _extract_ddk_manifest_refs(
    manifest_doc: Mapping, *, release_id: str, reason: str
) -> tuple[dict[str, str], dict[str, str]]:
    """Extract every ``generations/<family>/<sha256>/`` and ``materialized/rulemaking/snapshots/<id>/`` ref."""
    if not isinstance(manifest_doc, Mapping) or manifest_doc.get("release_id") != release_id:
        raise publication.PublicationError(
            f"DDK release manifest release_id disagrees with expected {release_id[:12]}"
        )
    logical_tables = manifest_doc.get("logical_tables")
    if not isinstance(logical_tables, Sequence) or isinstance(logical_tables, (str, bytes)):
        raise publication.PublicationError(
            f"DDK release manifest {release_id[:12]} is missing valid logical_tables"
        )
    kept_generations: dict[str, str] = {}
    kept_snapshots: dict[str, str] = {}
    for table in logical_tables:
        if not isinstance(table, Mapping):
            continue
        members = table.get("members") or ()
        if not isinstance(members, Sequence) or isinstance(members, (str, bytes)):
            continue
        for member in members:
            if not isinstance(member, Mapping):
                continue
            for field_name in ("remote_key", "url", "external_url"):
                value = member.get(field_name)
                if not isinstance(value, str):
                    continue
                match = _KEY.search(value)
                if match is not None:
                    kept_generations[match[2]] = reason
                    break
                snap_match = _MATERIALIZED_SNAPSHOT_KEY.search(value)
                if snap_match is not None:
                    kept_snapshots[snap_match[1]] = reason
                    break
    return kept_generations, kept_snapshots


def _extract_ddk_manifest_generations(manifest_doc: Mapping, *, release_id: str, reason: str) -> dict[str, str]:
    """Extract every ``generations/<family>/<sha256>/`` digest referenced by a DDK release manifest."""
    return _extract_ddk_manifest_refs(manifest_doc, release_id=release_id, reason=reason)[0]


def _read_ddk_release_manifest_refs(
    client,
    bucket: str,
    *,
    manifest_key: str,
    release_id: str,
    reason: str,
    expected_manifest_sha256: str | None = None,
    expected_lock_sha256: str | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Read, verify, and extract kept generation + snapshot refs from one DDK ``release.manifest.json``."""
    stored = publication._get_bounded(client, bucket, manifest_key)
    if stored is None:
        raise publication.PublicationError(
            f"DDK catalog release {release_id[:12]} names a missing manifest: {manifest_key}"
        )
    raw_manifest = stored[0]
    if expected_manifest_sha256 is not None:
        actual_sha = hashlib.sha256(raw_manifest).hexdigest()
        if actual_sha != expected_manifest_sha256:
            raise publication.PublicationError(
                f"DDK release manifest {manifest_key} sha256 {actual_sha[:12]} "
                f"differs from expected {expected_manifest_sha256[:12]}"
            )
    try:
        manifest_doc = json.loads(raw_manifest)
    except (ValueError, TypeError) as exc:
        raise publication.PublicationError(f"DDK release manifest {manifest_key} is not valid JSON") from exc

    if expected_lock_sha256 is not None:
        artifacts = manifest_doc.get("catalog_artifacts") if isinstance(manifest_doc, Mapping) else None
        lock_entry = None
        if isinstance(artifacts, Sequence) and not isinstance(artifacts, (str, bytes)):
            for item in artifacts:
                if isinstance(item, Mapping) and (
                    item.get("name") == "catalog.lock.json"
                    or str(item.get("remote_key", "")).endswith("/catalog.lock.json")
                ):
                    lock_entry = item
                    break
        if lock_entry is None or lock_entry.get("sha256") != expected_lock_sha256:
            raise publication.PublicationError(
                f"DDK release manifest {manifest_key} does not match expected lock_sha256 {expected_lock_sha256[:12]}"
            )
        lock_key = lock_entry.get("remote_key")
        if not isinstance(lock_key, str) or not lock_key:
            raise publication.PublicationError(f"DDK release manifest {manifest_key} lock entry lacks remote_key")
        stored_lock = publication._get_bounded(client, bucket, lock_key)
        if stored_lock is None:
            raise publication.PublicationError(f"DDK release lock object is missing: {lock_key}")
        actual_lock_sha = hashlib.sha256(stored_lock[0]).hexdigest()
        if actual_lock_sha != expected_lock_sha256:
            raise publication.PublicationError(
                f"DDK release lock {lock_key} sha256 {actual_lock_sha[:12]} "
                f"differs from expected {expected_lock_sha256[:12]}"
            )

    return _extract_ddk_manifest_refs(manifest_doc, release_id=release_id, reason=reason)


def _ddk_bridge_refs(
    client,
    bucket: str,
    *,
    pointer_key: str = DDK_BRIDGE_POINTER,
) -> tuple[str | None, str | None, dict[str, str], dict[str, str]]:
    """Live DDK release id, manifest key, generations, and materialized snapshots from ``current.json`` (fail closed)."""
    pointer = publication._get_bounded(client, bucket, pointer_key)
    if pointer is None:
        return None, None, {}, {}
    try:
        head = json.loads(pointer[0])
    except (ValueError, TypeError) as exc:
        raise publication.PublicationError(f"DDK catalog pointer {pointer_key} is not valid JSON") from exc
    if not isinstance(head, Mapping):
        raise publication.PublicationError(f"DDK catalog pointer {pointer_key} must be a JSON object")
    release_id = head.get("release_id")
    if not isinstance(release_id, str) or not _HEX64.fullmatch(release_id):
        raise publication.PublicationError(f"DDK catalog pointer {pointer_key} has invalid release_id: {release_id!r}")
    reason = f"referenced by DDK catalog release {release_id[:12]}"
    if "release_manifest" in head:
        rm = head["release_manifest"]
        if not isinstance(rm, Mapping) or not isinstance(rm.get("remote_key"), str) or not rm["remote_key"]:
            raise publication.PublicationError(f"DDK catalog pointer {pointer_key} has invalid release_manifest")
        expected_sha = rm.get("sha256")
        if not isinstance(expected_sha, str) or not _HEX64.fullmatch(expected_sha):
            raise publication.PublicationError(f"DDK catalog pointer {pointer_key} has invalid or missing manifest sha256")
        gens, snaps = _read_ddk_release_manifest_refs(
            client,
            bucket,
            manifest_key=rm["remote_key"],
            release_id=release_id,
            reason=reason,
            expected_manifest_sha256=expected_sha,
        )
        return release_id, rm["remote_key"], gens, snaps
    gens, snaps = _extract_ddk_manifest_refs(head, release_id=release_id, reason=reason)
    return release_id, None, gens, snaps


def _ddk_bridge_pins(
    client,
    bucket: str,
    *,
    pointer_key: str = DDK_BRIDGE_POINTER,
) -> dict[str, str]:
    """Generations referenced by live ``ddk-catalogs/spicy-regs/current.json``; empty if absent, fail closed if corrupt."""
    return _ddk_bridge_refs(client, bucket, pointer_key=pointer_key)[2]


def ddk_release_lock_refs(
    raw: bytes,
    *,
    client,
    bucket: str,
    catalog_id: str = DDK_BRIDGE_CATALOG_ID,
    release_prefix: str = DDK_BRIDGE_RELEASES_PREFIX,
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Resolve ``ddk-release-lock-pins`` v1 bindings into ``(generations, snapshots, releases)`` keep maps."""
    try:
        document = json.loads(raw)
        if (
            not isinstance(document, Mapping)
            or document.get("format") != DDK_LOCK_PINS_FORMAT
            or document.get("version") != 1
            or not isinstance(document.get("catalogs"), Mapping)
        ):
            raise ValueError("not a ddk-release-lock-pins v1 document")
    except (ValueError, TypeError) as exc:
        raise publication.PublicationError("DDK lock pins are not a ddk-release-lock-pins v1 document") from exc

    kept_gens: dict[str, str] = {}
    kept_snaps: dict[str, str] = {}
    kept_releases: dict[str, str] = {}
    for name, entry in document["catalogs"].items():
        if not isinstance(entry, Mapping):
            raise publication.PublicationError(f"Invalid DDK lock pin catalog entry: {name!r}")
        if entry.get("catalog_id") != catalog_id:
            continue
        bindings: list[tuple[str, Mapping]] = []
        bound = entry.get("bound")
        if not isinstance(bound, Mapping):
            raise publication.PublicationError(f"DDK lock pin catalog {name!r} is missing valid 'bound' entry")
        bindings.append(("bound", bound))
        retained = entry.get("retained", ())
        if isinstance(retained, (str, bytes)) or not isinstance(retained, Sequence):
            raise publication.PublicationError(f"DDK lock pin catalog {name!r} has invalid 'retained' list")
        for item in retained:
            if not isinstance(item, Mapping):
                raise publication.PublicationError(f"DDK lock pin catalog {name!r} has malformed retained entry")
            bindings.append(("retained", item))

        seen_releases: dict[str, tuple[str, str]] = {}
        for role, binding in bindings:
            rel_id = binding.get("release_id")
            man_sha = binding.get("release_manifest_sha256")
            lock_sha = binding.get("lock_sha256")
            if (
                not isinstance(rel_id, str)
                or not _HEX64.fullmatch(rel_id)
                or not isinstance(man_sha, str)
                or not _HEX64.fullmatch(man_sha)
                or not isinstance(lock_sha, str)
                or not _HEX64.fullmatch(lock_sha)
            ):
                raise publication.PublicationError(
                    f"DDK lock pin catalog {name!r} ({role}) requires 64-hex release_id, release_manifest_sha256, lock_sha256"
                )
            prior_digests = seen_releases.get(rel_id)
            if prior_digests is not None:
                if prior_digests != (man_sha, lock_sha):
                    raise publication.PublicationError(
                        f"DDK lock pin catalog {name!r} ({role}) repeats release {rel_id[:12]} "
                        "with conflicting release_manifest_sha256 or lock_sha256"
                    )
                continue
            seen_releases[rel_id] = (man_sha, lock_sha)
            manifest_key = f"{release_prefix.rstrip('/')}/{rel_id}/catalog/release.manifest.json"
            reason = f"DDK release-lock pin ({name} {rel_id[:12]})"
            kept_releases.setdefault(rel_id, reason)
            gens, snaps = _read_ddk_release_manifest_refs(
                client,
                bucket,
                manifest_key=manifest_key,
                release_id=rel_id,
                reason=reason,
                expected_manifest_sha256=man_sha,
                expected_lock_sha256=lock_sha,
            )
            for digest, pin_reason in gens.items():
                kept_gens.setdefault(digest, pin_reason)
            for snap_id, pin_reason in snaps.items():
                kept_snaps.setdefault(snap_id, pin_reason)
    return kept_gens, kept_snaps, kept_releases


def ddk_release_lock_pins(
    raw: bytes,
    *,
    client,
    bucket: str,
    catalog_id: str = DDK_BRIDGE_CATALOG_ID,
    release_prefix: str = DDK_BRIDGE_RELEASES_PREFIX,
) -> dict[str, str]:
    """Resolve ``ddk-release-lock-pins`` v1 bindings (``bound`` + ``retained``) into kept generation digests."""
    return ddk_release_lock_refs(
        raw,
        client=client,
        bucket=bucket,
        catalog_id=catalog_id,
        release_prefix=release_prefix,
    )[0]


def _coerce_explicit_pins(pins: ExplicitPins | Mapping[str, str] | None) -> ExplicitPins:
    if pins is None:
        return ExplicitPins()
    if isinstance(pins, ExplicitPins):
        return pins
    # Convenience mapping {digest: reason} for tests; validates 64-hex digests.
    coerced: dict[str, tuple[str, str]] = {}
    for digest, reason in pins.items():
        clean = digest.removeprefix("sha256:")
        if not _HEX64.fullmatch(clean):
            raise publication.PublicationError(f"Invalid explicit pin digest: {digest!r}")
        coerced[clean] = ("", str(reason))
    return ExplicitPins(generations=coerced)


def _is_safe_auxiliary_prefix(prefix: str) -> bool:
    """Fail-closed check: only allow deletion of validated auxiliary sub-prefixes, never pointers or source-evidence."""
    if not isinstance(prefix, str) or not prefix:
        return False
    if prefix in {publication.INDEX_V2_KEY, publication.SNAPSHOT_POINTER, DDK_BRIDGE_POINTER}:
        return False
    if prefix.startswith(SOURCE_EVIDENCE_PREFIX):
        return False
    return any(pattern.fullmatch(prefix) is not None for pattern in _AUXILIARY_PREFIXES)


def plan(
    client,
    bucket: str,
    *,
    pins: ExplicitPins | Mapping[str, str] | None = None,
    docspec: Mapping[str, str] | None = None,
    archive: Mapping[str, str] | None = None,
    ddk_locks: Mapping[str, str] | None = None,
    ddk_lock_snapshots: Mapping[str, str] | None = None,
    ddk_lock_releases: Mapping[str, str] | None = None,
    now: datetime,
) -> dict:
    """Mark every generation and auxiliary prefix kept or deletable and return a JSON-able plan (deletes nothing)."""
    from rulespec_artifacts import expected_artifact_digest, parse_canonical_json

    explicit = _coerce_explicit_pins(pins)
    docspec_map = dict(docspec or {})
    archive_map = dict(archive or {})
    ddk_lock_map = dict(ddk_locks or {})
    ddk_lock_snap_map = dict(ddk_lock_snapshots or {})
    ddk_lock_rel_map = dict(ddk_lock_releases or {})
    index, etag = publication._stored_index(client, bucket)
    generations, stray = inventory(client, bucket)
    roots: dict[str, dict | None] = {}

    def root(digest: str) -> dict | None:
        """The generation's own root, checked against its digest; ``None`` while it is still uploading."""
        if digest not in roots:
            stored = publication._get_bounded(client, bucket, f"{generations[digest].prefix}/{ROOT}")
            value = None if stored is None else parse_canonical_json(stored[0])
            if value is not None and expected_artifact_digest(value) != f"sha256:{digest}":
                raise publication.PublicationError(f"Root of {generations[digest].prefix} differs from its digest")
            roots[digest] = value
        return roots[digest]

    def keep(digest: str, reason: str) -> bool:
        generation = generations.get(digest)
        if generation is None:
            return False
        first = not generation.keep
        generation.keep.append(reason)
        return first

    #: Table descriptors (with sha256) per chain generation: the index states
    #: the current one's, and each root's readSnapshot the one it replaced.
    described: dict[str, Mapping] = {}
    by_family: dict[str, list[Generation]] = {}
    for generation in generations.values():
        by_family.setdefault(generation.family, []).append(generation)
    for family, members in by_family.items():
        entry = index["families"].get(family)
        if entry is None:
            for generation in sorted(members, key=lambda g: g.newest, reverse=True)[:KEEP_LAST]:
                keep(generation.digest, f"last {KEEP_LAST} by upload time: {family} is not in the index")
            continue
        current = entry["artifactDigest"].removeprefix("sha256:")
        if current not in generations:
            raise publication.PublicationError(f"Current {family} generation {current[:8]} is not in the listing")
        chain: list[str] = []
        step: str | None = current
        described[current] = entry["tables"]
        while step is not None and step in generations and step not in chain:
            chain.append(step)
            replaced = (root(step) or {}).get("spec", {}).get("readSnapshot", {}).get("families", {}).get(family)
            step = replaced["artifactDigest"].removeprefix("sha256:") if replaced else None
            if replaced:
                described.setdefault(replaced["artifactDigest"].removeprefix("sha256:"), replaced["tables"])
        for place, digest in enumerate(chain):
            superseded = generations[chain[place - 1]].newest if place else now
            if place < KEEP_LAST:
                keep(digest, "current" if place == 0 else f"last {KEEP_LAST}: {place} before current")
            elif now - superseded < GRACE:
                keep(digest, f"current until {superseded:%Y-%m-%dT%H:%MZ}, within the {GRACE.seconds // 3600}h grace")
        for generation in members:
            if generation.digest not in chain and generation.newest > generations[current].newest:
                keep(generation.digest, "written after the current generation: a publish may be in flight")

    for digest, (pinned_family, reason) in explicit.generations.items():
        if digest in generations and pinned_family and generations[digest].family != pinned_family:
            raise publication.PublicationError(
                f"Explicit pin {digest[:12]} names family {pinned_family!r}, "
                f"but bucket stores it under {generations[digest].family!r}"
            )
        keep(digest, reason)
    for digest, reason in docspec_map.items():
        keep(digest, reason)
    for digest, reason in archive_map.items():
        keep(digest, reason)
    ddk_bridge_release_id, ddk_bridge_manifest_key, ddk_bridge_map, ddk_bridge_snaps = _ddk_bridge_refs(client, bucket)
    for digest, reason in ddk_bridge_map.items():
        keep(digest, reason)
    for digest, reason in ddk_lock_map.items():
        keep(digest, reason)
    snapshot_id, inputs, native_inputs = _snapshot_inputs(client, bucket)
    for name, digest in native_inputs.items():
        if digest not in generations or not generations[digest].has_members:
            raise publication.PublicationError(f"Native rulemaking input generation is missing: {name}/{digest}")
        keep(digest, f"native input of rulemaking {snapshot_id[:17]} ({name})")
    for key, sha256 in inputs.items():
        for digest, tables in described.items():
            if (tables.get(key) or {}).get("sha256") == sha256:
                keep(digest, f"input of rulemaking {snapshot_id[:17]} ({key})")

    pending = [digest for digest, generation in generations.items() if generation.keep]
    while pending:
        child = generations[pending.pop()]
        for key, parent in ((root(child.digest) or {}).get("spec", {}).get("parents") or {}).items():
            if "artifactDigest" in parent:
                read = parent["artifactDigest"].removeprefix("sha256:")
                if keep(read, f"parent of {child.family}/{child.digest[:8]} ({key})"):
                    pending.append(read)

    # Plan auxiliary prefixes (metadata-only, fail-closed).
    kept_generation_digests = {digest for digest, g in generations.items() if g.keep}
    pinned_digests = (
        set(explicit.generations) | set(docspec_map) | set(archive_map) | set(ddk_bridge_map) | set(ddk_lock_map)
    )

    # 1. generation-inputs/<family>/<sha256>
    gen_inputs, gen_inputs_stray = _inventory_generation_inputs(client, bucket)
    for (family, digest), item in gen_inputs.items():
        gen = generations.get(digest)
        if gen is not None and gen.family == family and gen.keep:
            item.keep.append(f"input proof for kept generation {family}/{digest[:8]}")
        elif digest in pinned_digests:
            item.keep.append(f"input proof for pinned generation {digest[:8]}")
        elif now - item.newest < GRACE:
            item.keep.append(f"within the {GRACE.seconds // 3600}h grace window")

    # 2. source-evidence/<sha256> — STRICTLY REPORT-ONLY / SPARED (ss-cn90).
    # Never placed in delete_auxiliary and never deleted by --prune-auxiliary:
    # live rollups read transitive journal.jsonl pins (rollup-carried-evidence,
    # body_evidence) and standalone publish_evidence() custody dirs referenced
    # only from source-evidence/indexes/. Shared CAS blobs (source-evidence/blobs/)
    # and indexes (source-evidence/indexes/) are never scanned or deleted.
    source_ev_dirs, source_ev_stray = _inventory_source_evidence_dirs(client, bucket)
    referenced_evidence: dict[str, list[str]] = {}
    for digest in sorted(kept_generation_digests):
        gen = generations[digest]
        if not gen.has_members:
            continue
        gen_root = root(digest)
        if gen_root is None:
            continue
        for inp in gen_root.get("inputs") or ():
            if isinstance(inp, Mapping) and inp.get("role") == "source-evidence":
                ev_raw = inp.get("artifactDigest")
                if isinstance(ev_raw, str):
                    ev_match = _DIGEST.fullmatch(ev_raw)
                    if ev_match is not None:
                        referenced_evidence.setdefault(ev_match[1], []).append(f"{gen.family}/{digest[:8]}")
    for ev_digest, item in source_ev_dirs.items():
        if ev_digest in referenced_evidence:
            refs = ", ".join(referenced_evidence[ev_digest][:3])
            suffix = f" (+{len(referenced_evidence[ev_digest]) - 3} more)" if len(referenced_evidence[ev_digest]) > 3 else ""
            item.keep.append(f"source-evidence input of {refs}{suffix}")
        else:
            item.keep.append(
                "report-only: spared until transitive journal.jsonl and source-evidence/indexes/ closure is enforced"
            )

    # 3. materialized/rulemaking/snapshots/<snapshot_id>
    mat_snapshots, mat_stray = _inventory_materialized_snapshots(client, bucket)
    if snapshot_id:
        if _SNAPSHOT_ID.fullmatch(snapshot_id):
            if snapshot_id not in mat_snapshots:
                raise publication.PublicationError(
                    f"Current rulemaking snapshot {snapshot_id} is not in the listing"
                )
            snap_chain = _snapshot_chain(client, bucket, snapshot_id, mat_snapshots)
            kept_in_chain: set[str] = set()
            for place, sid in enumerate(snap_chain):
                superseded = mat_snapshots[snap_chain[place - 1]].newest if place else now
                if place < KEEP_LAST:
                    mat_snapshots[sid].keep.append("current" if place == 0 else f"last {KEEP_LAST}: {place} before current")
                    kept_in_chain.add(sid)
                elif now - superseded < GRACE:
                    mat_snapshots[sid].keep.append(
                        f"current until {superseded:%Y-%m-%dT%H:%MZ}, within the {GRACE.seconds // 3600}h grace"
                    )
                    kept_in_chain.add(sid)
            live_newest = mat_snapshots[snapshot_id].newest
            in_flight_snaps: set[str] = set()
            for sid, item in mat_snapshots.items():
                if sid != snapshot_id and sid not in snap_chain and item.newest > live_newest:
                    item.keep.append("written after the current snapshot: a publish may be in flight")
                    in_flight_snaps.add(sid)
            remaining_slots = max(0, KEEP_LAST - len(kept_in_chain))
            if remaining_slots:
                others = [
                    item
                    for sid, item in mat_snapshots.items()
                    if sid not in kept_in_chain and sid not in in_flight_snaps
                ]
                for item in sorted(others, key=lambda s: s.newest, reverse=True)[:remaining_slots]:
                    item.keep.append(f"last {KEEP_LAST} rollback buffer by upload time")
        else:
            # Valid non-snapshot_* live pointer (e.g. legacy naming): still retain KEEP_LAST snapshot_* rollbacks.
            for item in sorted(mat_snapshots.values(), key=lambda s: s.newest, reverse=True)[:KEEP_LAST]:
                item.keep.append(f"last {KEEP_LAST} by upload time: live pointer uses non-standard snapshot id")
    else:
        for item in sorted(mat_snapshots.values(), key=lambda s: s.newest, reverse=True)[:KEEP_LAST]:
            item.keep.append(f"last {KEEP_LAST} by upload time: no live rulemaking pointer")
    for sid, reason in ddk_bridge_snaps.items():
        if sid in mat_snapshots:
            mat_snapshots[sid].keep.append(reason)
    for sid, reason in ddk_lock_snap_map.items():
        if sid in mat_snapshots:
            mat_snapshots[sid].keep.append(reason)
    for sid, reason in explicit.materialized_snapshots.items():
        if sid in mat_snapshots:
            mat_snapshots[sid].keep.append(reason)
    for item in mat_snapshots.values():
        if not item.keep and now - item.newest < GRACE:
            item.keep.append(f"within the {GRACE.seconds // 3600}h grace window")

    # 4. ddk-catalogs/spicy-regs/releases/<release_id>
    ddk_releases, ddk_stray = _inventory_ddk_releases(client, bucket)
    if ddk_bridge_release_id is not None:
        if (
            ddk_bridge_manifest_key is not None
            and ddk_bridge_manifest_key.startswith(DDK_RELEASES_LIST_PREFIX)
            and ddk_bridge_release_id not in ddk_releases
        ):
            raise publication.PublicationError(
                f"Current DDK bridge release {ddk_bridge_release_id[:12]} is not in the listing"
            )
        in_flight_ddk: set[str] = set()
        if ddk_bridge_release_id in ddk_releases:
            ddk_releases[ddk_bridge_release_id].keep.append("current DDK bridge release")
            live_ddk_newest = ddk_releases[ddk_bridge_release_id].newest
            for rid, item in ddk_releases.items():
                if rid != ddk_bridge_release_id and item.newest > live_ddk_newest:
                    item.keep.append("written after the current DDK release: a publish may be in flight")
                    in_flight_ddk.add(rid)
        other_releases = [
            item
            for rid, item in ddk_releases.items()
            if rid != ddk_bridge_release_id and rid not in in_flight_ddk
        ]
        rollback_slots = max(0, KEEP_LAST - (1 if ddk_bridge_release_id in ddk_releases else 0))
        for item in sorted(other_releases, key=lambda r: r.newest, reverse=True)[:rollback_slots]:
            item.keep.append(f"last {KEEP_LAST} DDK rollback buffer by upload time")
    else:
        for item in sorted(ddk_releases.values(), key=lambda r: r.newest, reverse=True)[:KEEP_LAST]:
            item.keep.append(f"last {KEEP_LAST} by upload time: no live DDK pointer")
    for rid, reason in ddk_lock_rel_map.items():
        if rid in ddk_releases:
            ddk_releases[rid].keep.append(reason)
    for rid, reason in explicit.ddk_releases.items():
        if rid in ddk_releases:
            ddk_releases[rid].keep.append(reason)
    for item in ddk_releases.values():
        if not item.keep and now - item.newest < GRACE:
            item.keep.append(f"within the {GRACE.seconds // 3600}h grace window")

    def _aux_section(items: Iterable[AuxiliaryItem], section_stray: list[str]) -> tuple[dict, list[str]]:
        ordered = sorted(items, key=lambda item: (item.newest, item.prefix), reverse=True)
        kept_items = [item for item in ordered if item.keep]
        del_items = sorted((item for item in ordered if not item.keep), key=lambda item: item.prefix)
        return (
            {
                "totals": {
                    "prefixes": len(ordered),
                    "bytes": sum(item.bytes for item in ordered),
                    "keep_prefixes": len(kept_items),
                    "keep_bytes": sum(item.bytes for item in kept_items),
                    "delete_prefixes": len(del_items),
                    "delete_bytes": sum(item.bytes for item in del_items),
                },
                "stray_keys": section_stray,
                "delete": [item.prefix for item in del_items],
                "items": [
                    {
                        "prefix": item.prefix,
                        "identity": item.identity,
                        **({"family": item.family} if item.family is not None else {}),
                        "bytes": item.bytes,
                        "objects": item.objects,
                        "newest": item.newest.isoformat(),
                        "keep": item.keep,
                    }
                    for item in ordered
                ],
            },
            [item.prefix for item in del_items],
        )

    aux_gen_inputs, del_gen_inputs = _aux_section(gen_inputs.values(), gen_inputs_stray)
    aux_source_ev, del_source_ev = _aux_section(source_ev_dirs.values(), source_ev_stray)
    assert not del_source_ev, "source-evidence/ is strictly report-only and must never be marked for deletion"
    aux_mat_snaps, del_mat_snaps = _aux_section(mat_snapshots.values(), mat_stray)
    aux_ddk_rels, del_ddk_rels = _aux_section(ddk_releases.values(), ddk_stray)
    delete_auxiliary = sorted([*del_gen_inputs, *del_mat_snaps, *del_ddk_rels])

    families: dict[str, dict] = {}
    for generation in sorted(generations.values(), key=lambda g: (g.family, g.newest), reverse=True):
        family = families.setdefault(generation.family, {
            "current": (index["families"].get(generation.family) or {}).get("artifactDigest"), "generations": []})
        family["generations"].append({
            "digest": generation.digest, "bytes": generation.bytes, "objects": generation.objects,
            "newest": generation.newest.isoformat(),
            "keep": generation.keep, "pruned": not generation.has_members,
        })
    pruned = [g for g in generations.values() if not g.has_members]
    kept = [g for g in generations.values() if g.keep and g.has_members]
    deleted = sorted((g for g in generations.values() if not g.keep and g.has_members), key=lambda g: g.prefix)
    keep_materialized = sorted({
        *(item.prefix for item in mat_snapshots.values() if item.keep),
        *(f"{MATERIALIZED_SNAPSHOTS_PREFIX}{sid}" for sid in explicit.materialized_snapshots),
    })
    return {
        "format": PLAN_FORMAT, "version": 1, "planned_at": now.isoformat(), "bucket": bucket,
        "index_etag": etag, "keep_last": KEEP_LAST,
        "totals": {
            "generations": len(generations), "bytes": sum(g.bytes for g in generations.values()),
            "keep_generations": len(kept), "keep_bytes": sum(g.bytes for g in kept),
            "delete_generations": len(deleted), "delete_bytes": sum(g.bytes for g in deleted),
            "pruned_generations": len(pruned), "pruned_bytes": sum(g.bytes for g in pruned),
            "auxiliary_delete_prefixes": len(delete_auxiliary),
            "auxiliary_delete_bytes": (
                aux_gen_inputs["totals"]["delete_bytes"]
                + aux_source_ev["totals"]["delete_bytes"]
                + aux_mat_snaps["totals"]["delete_bytes"]
                + aux_ddk_rels["totals"]["delete_bytes"]
            ),
        },
        "unlisted_explicit_pins": sorted(set(explicit.generations) - set(generations)),
        "unlisted_docspec_pins": sorted(set(docspec_map) - set(generations)),
        "unlisted_archive_pins": sorted(set(archive_map) - set(generations)),
        "unlisted_ddk_pins": sorted((set(ddk_bridge_map) | set(ddk_lock_map)) - set(generations)),
        "keep_materialized_snapshots": keep_materialized,
        "stray_keys": stray,
        "delete": [g.prefix for g in deleted],
        "delete_auxiliary": delete_auxiliary,
        "auxiliary": {
            "generation_inputs": aux_gen_inputs,
            "source_evidence": aux_source_ev,
            "materialized_snapshots": aux_mat_snaps,
            "ddk_releases": aux_ddk_rels,
        },
        "families": dict(sorted(families.items())),
    }


def _delete_prefix_keys(client, bucket: str, prefix: str, *, keep_root: bool) -> None:
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}/")
    keys = sorted(item["Key"] for page in pages for item in page.get("Contents", ()))
    root_key = f"{prefix}/{ROOT}"
    members = [key for key in keys if not (keep_root and key == root_key)]
    for start in range(0, len(members), DELETE_BATCH):
        batch = members[start:start + DELETE_BATCH]
        failed = client.delete_objects(
            Bucket=bucket, Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True}).get("Errors")
        if failed:
            raise publication.PublicationError(f"Deleting {prefix} failed for {len(failed)} objects")


def execute(
    client,
    bucket: str,
    approved: Mapping,
    fresh: Mapping,
    *,
    prune_auxiliary: bool = False,
) -> dict:
    """Delete what both the reviewed plan and a fresh one mark deletable, and store the record of it."""
    if (
        approved.get("format") != PLAN_FORMAT
        or type(approved.get("version")) is not int
        or approved.get("version") != 1
        or approved.get("bucket") != bucket
    ):
        raise publication.PublicationError(f"The approved plan is not a {PLAN_FORMAT} v1 plan for {bucket}")
    doomed = sorted(set(approved["delete"]) & set(fresh["delete"]))
    if any(not _GENERATION_PREFIX.fullmatch(prefix) for prefix in doomed):
        raise publication.PublicationError("Retention can delete only managed generation prefixes")
    approved_aux = set(approved.get("delete_auxiliary", ()))
    fresh_aux = set(fresh.get("delete_auxiliary", ()))
    doomed_aux = sorted(approved_aux & fresh_aux) if prune_auxiliary else []
    if any(not _is_safe_auxiliary_prefix(prefix) for prefix in doomed_aux):
        raise publication.PublicationError("Retention can delete only validated auxiliary prefixes")

    for prefix in doomed:
        _delete_prefix_keys(client, bucket, prefix, keep_root=True)
    for prefix in doomed_aux:
        _delete_prefix_keys(client, bucket, prefix, keep_root=False)

    record = {
        "format": "spicy-regs-generation-retention-record", "version": 1,
        "approved_plan": approved["planned_at"], "fresh_plan": fresh["planned_at"],
        "deleted": doomed, "spared": sorted(set(approved["delete"]) - set(doomed)),
        "deleted_auxiliary": doomed_aux,
        "spared_auxiliary": sorted(approved_aux - set(doomed_aux)) if prune_auxiliary else [],
    }
    client.put_object(Bucket=bucket, Key=f"{RECORDS}{fresh['planned_at']}.json", IfNoneMatch="*",
                      Body=json.dumps(record, indent=2).encode(), ContentType="application/json")
    return record


def summary(record: Mapping) -> list[str]:
    """A per-family table of the plan (plus auxiliary prefixes) for a person to review."""
    gib = 1024 ** 3
    lines = ["| family | generations | keep | keep GiB | delete | delete GiB |", "|---|---:|---:|---:|---:|---:|"]
    for family, entry in record["families"].items():
        held = [g for g in entry["generations"] if g["keep"] and not g.get("pruned")]
        gone = [g for g in entry["generations"] if not g["keep"] and not g.get("pruned")]
        lines.append(f"| {family} | {len(entry['generations'])} | {len(held)} | "
                     f"{sum(g['bytes'] for g in held) / gib:.2f} | {len(gone)} | "
                     f"{sum(g['bytes'] for g in gone) / gib:.2f} |")
    totals = record["totals"]
    lines.append(f"| **all** | {totals['generations']} | {totals['keep_generations']} | "
                 f"{totals['keep_bytes'] / gib:.2f} | {totals['delete_generations']} | "
                 f"{totals['delete_bytes'] / gib:.2f} |")
    auxiliary = record.get("auxiliary")
    if isinstance(auxiliary, Mapping) and any(
        section.get("totals", {}).get("prefixes", 0) for section in auxiliary.values()
    ):
        lines.extend([
            "",
            "| auxiliary prefix | prefixes | keep | keep GiB | delete | delete GiB |",
            "|---|---:|---:|---:|---:|---:|",
        ])
        for name, section in auxiliary.items():
            t = section["totals"]
            lines.append(
                f"| {name} | {t['prefixes']} | {t['keep_prefixes']} | "
                f"{t['keep_bytes'] / gib:.2f} | {t['delete_prefixes']} | {t['delete_bytes'] / gib:.2f} |"
            )
    if totals.get("pruned_generations"):
        lines.append(f"\nPruned generations kept as roots for audit chains: {totals['pruned_generations']} "
                     f"({totals['pruned_bytes'] / 1024 ** 2:.1f} MiB)")
    if record.get("unlisted_explicit_pins"):
        lines.append(f"\nExplicit pins no longer stored: {', '.join(d[:8] for d in record['unlisted_explicit_pins'])}")
    if record["unlisted_docspec_pins"]:
        lines.append(f"\nDocSpec pins no longer stored: {', '.join(d[:8] for d in record['unlisted_docspec_pins'])}")
    if record.get("unlisted_archive_pins"):
        lines.append(f"\nArchive pins no longer stored: {', '.join(d[:8] for d in record['unlisted_archive_pins'])}")
    if record.get("unlisted_ddk_pins"):
        lines.append(f"\nDDK pins no longer stored: {', '.join(d[:8] for d in record['unlisted_ddk_pins'])}")
    if record["stray_keys"]:
        lines.append(f"\nKeys under {PREFIX} outside the generation layout, left alone: {len(record['stray_keys'])}")
    return lines


def main(argv: Sequence[str] | None = None) -> int:
    from spicy_regs.sources import r2

    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--output", type=Path, required=True, help="Write the JSON plan here")
    parser.add_argument(
        "--pins",
        type=Path,
        default=EXPLICIT_PINS,
        help="Explicit spicy-regs-generation-pins v1 allowlist JSON (default: docs/pins/pins.json)",
    )
    parser.add_argument(
        "--docspec-pins",
        default=None,
        help="Optional legacy docspec-fork-generation-pins v1 document (s3:// URI, URL, or path; retired by default)",
    )
    parser.add_argument("--archive-pins", default=ARCHIVE_PINS, help="Archive's pin document, an s3:// URI, a URL, or a path")
    parser.add_argument(
        "--ddk-lock-pins",
        action="append",
        default=[],
        help="Optional ddk-release-lock-pins v1 document (s3:// URI, https:// URL, or local path; repeatable)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Plan only and delete nothing (default when --execute is omitted)")
    parser.add_argument("--execute", type=Path, help="A reviewed plan: delete what it and this fresh plan both mark")
    parser.add_argument(
        "--prune-auxiliary",
        action="store_true",
        help="When used with --execute, also prune validated deletable auxiliary prefixes (generation-inputs, materialized snapshots, DDK releases; source-evidence is strictly report-only)",
    )
    args = parser.parse_args(argv)
    if args.dry_run and args.execute:
        parser.error("--dry-run cannot be combined with --execute")
    if args.prune_auxiliary and not args.execute:
        parser.error("--prune-auxiliary requires --execute")
    bucket = getenv("R2_BUCKET_NAME")
    if not bucket:
        parser.error("R2_BUCKET_NAME is not set")
    explicit = load_explicit_pins(path=args.pins)
    client = r2.get_r2_client()
    docspec_map = (
        docspec_pins(_read_pin_source(args.docspec_pins, client=client))
        if args.docspec_pins is not None
        else {}
    )
    archive_raw = _read_pin_source(args.archive_pins, client=client)
    ddk_locks: dict[str, str] = {}
    ddk_lock_snapshots: dict[str, str] = {}
    ddk_lock_releases: dict[str, str] = {}
    for source in args.ddk_lock_pins:
        lock_raw = _read_pin_source(source, client=client)
        gens, snaps, rels = ddk_release_lock_refs(lock_raw, client=client, bucket=bucket)
        for digest, reason in gens.items():
            ddk_locks.setdefault(digest, reason)
        for snap_id, reason in snaps.items():
            ddk_lock_snapshots.setdefault(snap_id, reason)
        for rel_id, reason in rels.items():
            ddk_lock_releases.setdefault(rel_id, reason)
    record = plan(
        client,
        bucket,
        pins=explicit,
        docspec=docspec_map,
        archive=archive_pins(archive_raw),
        ddk_locks=ddk_locks,
        ddk_lock_snapshots=ddk_lock_snapshots,
        ddk_lock_releases=ddk_lock_releases,
        now=datetime.now(timezone.utc),
    )
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    print("\n".join(summary(record)))
    if args.execute:
        done = execute(
            client,
            bucket,
            json.loads(args.execute.read_text(encoding="utf-8")),
            record,
            prune_auxiliary=args.prune_auxiliary,
        )
        aux_msg = (
            f" Deleted {len(done['deleted_auxiliary'])} auxiliary prefixes "
            f"(spared {len(done['spared_auxiliary'])})."
            if args.prune_auxiliary
            else ""
        )
        print(f"\nDeleted {len(done['deleted'])} generations; spared {len(done['spared'])} the fresh plan keeps."
              f"{aux_msg} Record: {RECORDS}{record['planned_at']}.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
