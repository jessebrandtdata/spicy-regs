"""Fail-closed internal enclave configuration, boundary guards, and keyed HMAC manager.

Compliance & isolation contract (``52 U.S.C. 30111(a)(4)``):
- All derived FEC donor deduplication, keyed address clustering, and bundling
  anomaly outputs stay strictly inside a local, non-published enclave directory.
- ``validate_enclave_path`` fails closed (raises :class:`EnclaveBoundaryError`)
  for ANY URI scheme (``^[a-zA-Z][a-zA-Z0-9+.-]*://``), symlinks or broken
  symlinks (checked BEFORE ``resolve()``), any path inside a git repository/worktree,
  any R2/public publish directory, or any ``spicyentities``/DDK catalog root.
- Every emitted Parquet or JSON artifact carries mandatory
  ``audience = "internal_evidence_only"`` metadata, statutory compliance headers,
  ``0600`` permissions, and passes a fail-closed raw-PII column check.
- The local HMAC-SHA256 enclave key is opened/created with ``os.O_NOFOLLOW``,
  ``fstat``-verified ``0600`` permissions, strictly outside git, and is NEVER
  printed, logged, or embedded into output files.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import hmac
import importlib.metadata as importlib_metadata
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
from typing import Any

import duckdb
from packaging.requirements import Requirement
import pyarrow as pa
import pyarrow.parquet as pq

#: Mandatory audience classification for every enclave output artifact.
ENCLAVE_AUDIENCE = "internal_evidence_only"

#: Version tag for internal FEC analytics enclave artifacts.
ENCLAVE_VERSION = "internal-fec-analytics/1"

#: Explicit 52 U.S.C. 30111(a)(4) internal-research-only compliance header.
STATUTORY_COMPLIANCE_HEADER = (
    "52 U.S.C. 30111(a)(4) — Strictly Internal Non-Published Research Enclave; "
    "Commercial Use, Solicitation, and Public Export Prohibited"
)

#: Default strictly local non-published enclave directory (outside git and R2 publish roots).
DEFAULT_ENCLAVE_ROOT = Path.home() / "Work" / "artifacts" / "spicy-regs-internal-fec-enclave"

#: Default DuckDB memory ceiling for bounded local enclave analytics.
DEFAULT_DUCKDB_MEMORY_LIMIT = "4GB"

#: Default maximum Splink blocking-partition size (prevents O(N^2) blowups).
DEFAULT_MAX_BLOCK_SIZE = 500

#: Minimum enclave HMAC secret key length in bytes (256-bit security).
MIN_ENCLAVE_KEY_BYTES = 32

#: Copyleft / native-bloat packages forbidden inside internal_fec_analytics.
FORBIDDEN_LICENSE_PACKAGES: frozenset[str] = frozenset(
    {
        "leidenalg",
        "igraph",
        "python-igraph",
        "pymupdf",
        "fitz",
        "libpostal",
    }
)

#: Forbidden copyleft license tokens for transitive dependencies of the extra.
FORBIDDEN_LICENSE_TOKENS: tuple[str, ...] = ("GPL", "AGPL", "LGPL", "COPYLEFT", "NON-COMMERCIAL")

#: Path segments forbidden anywhere in an enclave output/key path (case-insensitive).
_FORBIDDEN_PATH_SEGMENTS: frozenset[str] = frozenset(
    {
        "public",
        "public-pack",
        "public_pack",
        "publish",
        "published",
        "r2",
        "r2-publish",
        "r2_publish",
        "r2-upload",
        "r2_upload",
        "generations",
        "spicyentities",
        "spicyentities-cat",
        "spicyentities-public",
        "spicyentities-ledger",
        "lookup-pack",
        "lookup_pack",
        "ddk-public",
        "fec-query",
        "fec_query",
        "fec-research-profiles",
        "fec_research_profiles",
        "export-public",
        "export_public",
        "www",
        "static",
        "site",
        "dist",
    }
)

#: Substring prefixes on path segments that always denote forbidden catalog/publish roots.
_FORBIDDEN_SEGMENT_PREFIXES: tuple[str, ...] = (
    "spicyentities",
    "r2-",
    "r2_",
    "public-",
    "public_",
)

#: Marker files indicating a DDK/SpicyEntities catalog or public publication root.
_FORBIDDEN_MARKER_FILES: tuple[str, ...] = (
    "catalog.lock.json",
    "catalog.ddk.json",
    "publication.v1.json",
    "publication.v2.json",
)

#: Matches ANY URI scheme (s3://, r2://, file://, ftp://, gs://, https://, etc.).
_ANY_URI_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")

#: macOS OS-level root compatibility symlinks that are NOT user-created enclave symlinks.
_OS_ROOT_SYMLINKS: frozenset[str] = frozenset({"/tmp", "/var", "/etc"})

#: Column-name tokens prohibited in emitted enclave Parquet summary/output artifacts.
_FORBIDDEN_PARQUET_PII_TOKENS: tuple[str, ...] = (
    "street",
    "phone",
    "email",
    "ssn",
    "raw_address",
    "canonical_address",
)


class EnclaveBoundaryError(RuntimeError):
    """Raised when an operation violates internal FEC enclave isolation or key-hygiene rules."""


def _check_segments(path_obj: Path, original: str) -> None:
    for part in path_obj.parts:
        low = part.strip().lower()
        if not low or low == "/":
            continue
        if low in _FORBIDDEN_PATH_SEGMENTS:
            raise EnclaveBoundaryError(
                f"Enclave boundary violation: path {original!r} enters forbidden public/catalog segment {part!r}"
            )
        if any(low.startswith(pref) for pref in _FORBIDDEN_SEGMENT_PREFIXES):
            raise EnclaveBoundaryError(
                f"Enclave boundary violation: path {original!r} enters forbidden catalog/publish segment {part!r}"
            )
        if low.endswith(".generations"):
            raise EnclaveBoundaryError(
                f"Enclave boundary violation: path {original!r} targets a catalog generations store ({part!r})"
            )


def _check_no_symlinks_before_resolve(raw_path: Path, original: str) -> None:
    """Fail closed if ``raw_path`` or any user-controlled parent component is a symlink (even broken)."""
    # Anchor relative paths to CWD without resolving symlinks
    anchored = raw_path if raw_path.is_absolute() else Path(os.getcwd()) / raw_path
    # Strip trailing '.' segments without resolving symlinks
    cur = Path(os.path.normpath(str(anchored)))
    for candidate in (cur, *cur.parents):
        cand_str = str(candidate)
        if cand_str in ("/", "") or (sys.platform == "darwin" and cand_str in _OS_ROOT_SYMLINKS):
            continue
        if candidate.is_symlink():
            raise EnclaveBoundaryError(
                f"Enclave boundary violation: symlink component {candidate} is strictly forbidden "
                f"in enclave path {original!r}"
            )


def _check_ancestors(resolved: Path, original: str) -> None:
    candidates = [resolved, *resolved.parents]
    for ancestor in candidates:
        # Git repositories AND git worktrees contain a .git directory or .git file
        git_marker = ancestor / ".git"
        if git_marker.exists() or git_marker.is_symlink():
            raise EnclaveBoundaryError(
                f"Enclave boundary violation: path {original!r} is inside a git repository/worktree ({ancestor})"
            )
        for marker in _FORBIDDEN_MARKER_FILES:
            if (ancestor / marker).exists() or (ancestor / marker).is_symlink():
                raise EnclaveBoundaryError(
                    f"Enclave boundary violation: path {original!r} is inside a catalog/publication root "
                    f"containing {marker!r} ({ancestor})"
                )


def validate_enclave_path(path: str | Path) -> Path:
    """Validate that ``path`` is a strictly local, symlink-free, non-git, non-public enclave path.

    Fails closed by raising :class:`EnclaveBoundaryError` for:
    - ANY URI scheme (``^[a-zA-Z][a-zA-Z0-9+.-]*://``)
    - Any symlink or broken symlink on the target OR intermediate path components (checked BEFORE ``resolve()``)
    - Any path inside a git repository or git worktree (``.git`` file or directory)
    - Any path containing forbidden public/R2/``spicyentities``/publication segments
    - Any path inside a DDK/SpicyEntities catalog or public manifest root
    """
    raw_str = str(path).strip()
    if not raw_str:
        raise EnclaveBoundaryError("Enclave boundary violation: empty path is not permitted")
    if _ANY_URI_SCHEME_RE.match(raw_str):
        raise EnclaveBoundaryError(
            f"Enclave boundary violation: URI {raw_str!r} is strictly forbidden for internal enclave artifacts"
        )

    raw_path = Path(raw_str).expanduser()
    _check_segments(raw_path, raw_str)
    _check_no_symlinks_before_resolve(raw_path, raw_str)

    resolved = raw_path.resolve(strict=False)
    _check_segments(resolved, raw_str)
    _check_ancestors(resolved, raw_str)
    return resolved


def _ensure_private_dir(directory: Path) -> None:
    """Create ``directory`` (and missing parents) and enforce ``0700`` on the leaf dir."""
    validate_enclave_path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    os.chmod(directory, 0o700)


def load_or_create_enclave_key(key_file: str | Path) -> bytes:
    """Load or atomically generate a 256-bit local HMAC key with strict ``0600`` & ``O_NOFOLLOW``.

    Validates the UNRESOLVED key path (rejecting symlinks and broken symlinks BEFORE
    ``resolve()``), creates parent dirs with ``0700``, and opens/creates the key file
    with ``os.O_NOFOLLOW`` + ``os.fstat`` permission checks to eliminate TOCTOU races.
    Key material is NEVER logged or printed.
    """
    raw_input = Path(str(key_file).strip()).expanduser()
    if raw_input.is_symlink():
        raise EnclaveBoundaryError(f"Enclave key file must not be a symlink: {raw_input}")
    validated = validate_enclave_path(key_file)
    if validated.is_symlink():
        raise EnclaveBoundaryError(f"Enclave key file must not be a symlink: {validated}")

    _ensure_private_dir(validated.parent)

    o_nofollow = getattr(os, "O_NOFOLLOW", 0)

    # First attempt atomic creation if file does not exist (O_CREAT | O_EXCL | O_NOFOLLOW)
    if not validated.exists():
        # Double-check dangling symlink before creation
        if validated.is_symlink():
            raise EnclaveBoundaryError(f"Enclave key file must not be a broken symlink: {validated}")
        raw_key = secrets.token_bytes(MIN_ENCLAVE_KEY_BYTES)
        hex_payload = (raw_key.hex() + "\n").encode("ascii")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | o_nofollow
        try:
            fd = os.open(str(validated), flags, 0o600)
        except OSError as exc:
            raise EnclaveBoundaryError(
                f"Refused to create enclave key file {validated}: {exc}"
            ) from exc
        try:
            os.fchmod(fd, 0o600)
            os.write(fd, hex_payload)
        finally:
            os.close(fd)
        return raw_key

    # Open existing file strictly with O_NOFOLLOW and verify mode on the open descriptor
    try:
        fd = os.open(str(validated), os.O_RDONLY | o_nofollow)
    except OSError as exc:
        raise EnclaveBoundaryError(
            f"Refused to open enclave key file {validated} (symlink or unreadable): {exc}"
        ) from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise EnclaveBoundaryError(f"Enclave key path is not a regular file: {validated}")
        if (st.st_mode & 0o077) != 0:
            raise EnclaveBoundaryError(
                f"Enclave key file {validated} has insecure permissions {oct(stat.S_IMODE(st.st_mode))}; "
                "expected strictly 0600"
            )
        with os.fdopen(fd, "rb", closefd=False) as fh:
            raw_text = fh.read().decode("ascii").strip()
    finally:
        os.close(fd)

    try:
        key_bytes = bytes.fromhex(raw_text)
    except ValueError as exc:
        raise EnclaveBoundaryError("Enclave key file contains malformed hex material") from exc
    if len(key_bytes) < MIN_ENCLAVE_KEY_BYTES:
        raise EnclaveBoundaryError(
            f"Enclave key material must be at least {MIN_ENCLAVE_KEY_BYTES} bytes (got {len(key_bytes)})"
        )
    return key_bytes


def compute_address_cluster_key(
    canonical_address: str,
    zip5: str,
    key: bytes,
    *,
    domain_tag: str = "addr-v1",
) -> str:
    """Compute a strictly internal keyed ``HMAC-SHA256`` address cluster key.

    Zero Bloom filters and zero similarity-preserving hashes are ever emitted.
    Raw street addresses are never included in the returned digest.
    """
    if not isinstance(key, (bytes, bytearray)) or len(key) < MIN_ENCLAVE_KEY_BYTES:
        raise EnclaveBoundaryError(
            f"HMAC address cluster key requires a secret of at least {MIN_ENCLAVE_KEY_BYTES} bytes"
        )
    addr = canonical_address.strip().upper()
    z5 = zip5.strip()
    if not addr:
        raise ValueError("canonical_address must be non-empty to compute an address_cluster_key")
    msg = f"{domain_tag}|{z5}|{addr}".encode()
    digest = hmac.new(bytes(key), msg, hashlib.sha256).hexdigest()
    return f"addr_hmac:{digest}"


def assert_no_forbidden_pii_columns(column_names: list[str] | tuple[str, ...]) -> None:
    """Fail closed if any emitted enclave Parquet table contains raw street/phone/email columns."""
    bad = [
        col
        for col in column_names
        if any(tok in col.lower() for tok in _FORBIDDEN_PARQUET_PII_TOKENS)
    ]
    if bad:
        raise EnclaveBoundaryError(
            f"Enclave PII guard: forbidden raw PII columns cannot be written to enclave Parquet: {sorted(bad)}"
        )


@dataclass(frozen=True)
class EnclaveConfig:
    """Validated runtime configuration for the strictly internal FEC analytics enclave."""

    root_dir: Path = field(default_factory=lambda: DEFAULT_ENCLAVE_ROOT)
    key_file: Path | None = None
    duckdb_memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT
    duckdb_temp_dir: Path | None = None
    max_block_size: int = DEFAULT_MAX_BLOCK_SIZE
    audience: str = ENCLAVE_AUDIENCE
    statutory_notice: str = STATUTORY_COMPLIANCE_HEADER

    def __post_init__(self) -> None:
        if self.audience != ENCLAVE_AUDIENCE:
            raise EnclaveBoundaryError(
                f"Enclave audience must strictly be {ENCLAVE_AUDIENCE!r}; got {self.audience!r}"
            )
        if self.max_block_size < 1 or self.max_block_size > DEFAULT_MAX_BLOCK_SIZE:
            raise EnclaveBoundaryError(
                f"max_block_size must be between 1 and {DEFAULT_MAX_BLOCK_SIZE} to prevent O(N^2) blowups; "
                f"got {self.max_block_size}"
            )
        # Validate unresolved paths (rejecting symlinks & broken symlinks BEFORE resolve())
        validated_root = validate_enclave_path(self.root_dir)
        object.__setattr__(self, "root_dir", validated_root)

        resolved_key = (
            validate_enclave_path(self.key_file)
            if self.key_file is not None
            else validate_enclave_path(validated_root / ".enclave_hmac.key")
        )
        object.__setattr__(self, "key_file", resolved_key)

        resolved_tmp = (
            validate_enclave_path(self.duckdb_temp_dir)
            if self.duckdb_temp_dir is not None
            else validate_enclave_path(validated_root / "duckdb_tmp")
        )
        object.__setattr__(self, "duckdb_temp_dir", resolved_tmp)

    def ensure_dirs(self) -> None:
        _ensure_private_dir(self.root_dir)
        assert self.duckdb_temp_dir is not None
        _ensure_private_dir(self.duckdb_temp_dir)

    def output_path(self, relative_or_absolute: str | Path) -> Path:
        """Resolve an output path and enforce that it remains strictly within ``root_dir``."""
        raw_str = str(relative_or_absolute).strip()
        if _ANY_URI_SCHEME_RE.match(raw_str):
            raise EnclaveBoundaryError(
                f"Enclave boundary violation: URI {raw_str!r} is strictly forbidden"
            )
        p = Path(raw_str)
        candidate = p if p.is_absolute() else self.root_dir / p
        validated = validate_enclave_path(candidate)
        try:
            validated.relative_to(self.root_dir)
        except ValueError as exc:
            raise EnclaveBoundaryError(
                f"Enclave output path {validated} escapes configured enclave root {self.root_dir}"
            ) from exc
        return validated

    def load_key(self) -> bytes:
        assert self.key_file is not None
        return load_or_create_enclave_key(self.key_file)

    def open_duckdb(self, *, threads: int | None = None) -> duckdb.DuckDBPyConnection:
        """Open a bounded in-memory DuckDB connection with explicit memory limit and spill dir."""
        self.ensure_dirs()
        assert self.duckdb_temp_dir is not None
        con = duckdb.connect(":memory:")
        mem = self.duckdb_memory_limit.replace("'", "")
        tmp = str(self.duckdb_temp_dir).replace("'", "''")
        con.execute(f"SET memory_limit = '{mem}'")
        con.execute(f"SET temp_directory = '{tmp}'")
        con.execute("SET preserve_insertion_order = false")
        if threads is not None and threads >= 1:
            con.execute(f"SET threads = {int(threads)}")
        return con

    def artifact_metadata_bytes(self, extra: dict[str, str] | None = None) -> dict[bytes, bytes]:
        meta: dict[bytes, bytes] = {
            b"spicy_regs:audience": ENCLAVE_AUDIENCE.encode("utf-8"),
            b"spicy_regs:statutory_notice": self.statutory_notice.encode("utf-8"),
            b"spicy_regs:enclave_version": ENCLAVE_VERSION.encode("utf-8"),
            b"spicy_regs:public_export_prohibited": b"true",
        }
        if extra:
            for k, v in extra.items():
                meta[f"spicy_regs:{k}".encode()] = str(v).encode("utf-8")
        return meta


def write_enclave_parquet(
    table: pa.Table,
    destination: str | Path,
    config: EnclaveConfig,
    *,
    extra_metadata: dict[str, str] | None = None,
    compression: str = "zstd",
) -> Path:
    """Write a Parquet table strictly inside the enclave with mandatory internal-only metadata."""
    assert_no_forbidden_pii_columns(table.column_names)
    dest = config.output_path(destination)
    _ensure_private_dir(dest.parent)
    merged_meta = dict(table.schema.metadata or {})
    merged_meta.update(config.artifact_metadata_bytes(extra_metadata))
    stamped = table.replace_schema_metadata(merged_meta)
    pq.write_table(stamped, dest, compression=compression)
    os.chmod(dest, 0o600)
    return dest


def write_enclave_json(
    payload: dict[str, Any],
    destination: str | Path,
    config: EnclaveConfig,
) -> Path:
    """Write a JSON report strictly inside the enclave with mandatory internal-only headers."""
    dest = config.output_path(destination)
    _ensure_private_dir(dest.parent)
    envelope = {
        "audience": ENCLAVE_AUDIENCE,
        "enclave_version": ENCLAVE_VERSION,
        "statutory_notice": config.statutory_notice,
        "public_export_prohibited": True,
        **payload,
    }
    envelope["audience"] = ENCLAVE_AUDIENCE
    envelope["public_export_prohibited"] = True
    dest.write_text(json.dumps(envelope, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.chmod(dest, 0o600)
    return dest


def audit_internal_fec_extra_licenses(
    root_packages: tuple[str, ...] = ("splink", "usaddress"),
) -> dict[str, dict[str, Any]]:
    """Audit the transitive dependency closure of the ``internal-fec-analytics`` extra.

    Raises :class:`EnclaveBoundaryError` if any forbidden copyleft/bloat package
    or GPL/AGPL/LGPL license appears in the closure.
    """
    seen: dict[str, dict[str, Any]] = {}
    stack = list(root_packages)
    while stack:
        pkg = stack.pop().lower().replace("_", "-")
        if pkg in seen:
            continue
        if pkg in FORBIDDEN_LICENSE_PACKAGES:
            raise EnclaveBoundaryError(f"Forbidden copyleft/bloat package in dependency closure: {pkg!r}")
        dist = importlib_metadata.distribution(pkg)
        meta = dist.metadata
        lic_expr = (meta.get("License-Expression") or meta.get("License") or "").strip()
        classifiers = [c for c in (meta.get_all("Classifier") or []) if "License" in c]
        combined = " ".join([lic_expr, *classifiers]).upper()
        for bad in FORBIDDEN_LICENSE_TOKENS:
            if bad in combined:
                raise EnclaveBoundaryError(
                    f"Forbidden license token {bad!r} detected on package {pkg}=={dist.version}: {combined}"
                )
        seen[pkg] = {
            "version": dist.version,
            "license": lic_expr,
            "classifiers": classifiers,
        }
        for req_str in dist.requires or []:
            req = Requirement(req_str)
            if req.marker and not req.marker.evaluate({"extra": ""}):
                continue
            stack.append(req.name)

    loaded_bad = sorted(mod for mod in FORBIDDEN_LICENSE_PACKAGES if mod in sys.modules)
    if loaded_bad:
        raise EnclaveBoundaryError(f"Forbidden modules loaded in interpreter: {loaded_bad}")
    return seen
