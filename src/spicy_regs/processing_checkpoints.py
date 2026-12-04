"""Store builder-only checkpoint columns in internal sibling Parquet sidecars.

Each public Parquet member keeps a small ``FileMetaData`` footer with zero embedded
checkpoint blobs. Builder-only columns live in an internal sibling sidecar under
``processing_checkpoints/`` inside the generation directory (declared in
``artifact.json`` with ``visibility == "internal"`` and pinned in ``members.json``
under ``role == "checkpoint"``).

For live migration from generations written before sidecar externalization, readers
fall back cleanly to the legacy ``spicy_regs.read_checkpoints.source_columns.v2``
Parquet KV metadata when no sibling sidecar exists.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter

PREFIX = b"spicy_regs.read_checkpoints."
SOURCE_COLUMNS_KEY = PREFIX + b"source_columns.v2"

CHECKPOINT_DIR = "processing_checkpoints"
CHECKPOINT_ROLE = "checkpoint"
CHECKPOINT_VISIBILITY = "internal"
KIND_SOURCE_COLUMNS = "source-columns"
KIND_FILE_CHECKPOINT = "file-checkpoint"
CHECKPOINT_KINDS = frozenset({KIND_SOURCE_COLUMNS, KIND_FILE_CHECKPOINT})
_PARTITION_DIR = re.compile(r"[a-z][a-z0-9_]*=[A-Za-z0-9_.-]+\Z")


@dataclass(frozen=True, slots=True)
class CheckpointMember:
    """One internal checkpoint Parquet file belonging to a generation."""

    object_key: str
    path: Path
    dataset: str
    kind: str
    target: str | None = None


def sidecar_key(member_key: str) -> str:
    """Generation object key for the checkpoint sidecar paired with ``member_key``."""
    parts = member_key.split("/")
    if (
        not member_key
        or not member_key.endswith(".parquet")
        or member_key.startswith("/")
        or "\\" in member_key
        or any(part in {"", ".", ".."} for part in parts)
        or parts[0] == CHECKPOINT_DIR
    ):
        raise ValueError(f"Invalid checkpoint member key: {member_key!r}")
    return f"{CHECKPOINT_DIR}/{member_key}"


def _sidecar_stop_root(table_path: Path) -> tuple[Path, bool]:
    """Return ``(root, partitioned)`` for a single-file or Hive-partitioned Parquet member."""
    cur = table_path.parent
    partitioned = False
    while _PARTITION_DIR.fullmatch(cur.name) and cur.parent != cur:
        partitioned = True
        cur = cur.parent
    if partitioned and cur.parent != cur:
        return cur.parent, True
    return table_path.parent, False


def sidecar_path(table_path: Path) -> Path:
    """Sibling sidecar path for a single-file or Hive-partitioned public Parquet member."""
    root, partitioned = _sidecar_stop_root(table_path)
    if partitioned:
        return root / sidecar_key(table_path.relative_to(root).as_posix())
    return root / CHECKPOINT_DIR / table_path.name


def has_symlink_component(path: Path, *, stop_at: Path) -> bool:
    """Whether ``path`` or any directory strictly beneath ``stop_at`` leading to it is a symlink."""
    cur = path
    while cur != stop_at:
        if cur.is_symlink():
            return True
        if cur.parent == cur:
            return False
        cur = cur.parent
    return False


def file_checkpoint_key(dataset: str) -> str:
    """Generation object key for a processing-only file checkpoint dataset."""
    return sidecar_key(f"{dataset}.parquet")


def file_checkpoint_path(root: Path, dataset: str) -> Path:
    """Path for a processing-only file checkpoint Parquet inside ``root``."""
    return root / file_checkpoint_key(dataset)


def uses_source_columns_checkpoint(dataset: str) -> bool:
    """Whether ``dataset`` stores builder-only columns via ``processing_checkpoints``."""
    from spicy_regs.congress_tables import BILL_TABLES as CONGRESS_BILLS, _checkpoint_columns
    from spicy_regs.legislative_tables import BILL_TABLES as LEGISLATIVE_BILLS, _bill_checkpoint_columns

    if dataset in CONGRESS_BILLS:
        return bool(_checkpoint_columns(dataset))
    if dataset in LEGISLATIVE_BILLS:
        return bool(_bill_checkpoint_columns(dataset))
    return False


def family_may_have_checkpoints(tables: Iterable[str]) -> bool:
    """Whether any table key in ``tables`` belongs to a family that uses internal checkpoint sidecars."""
    from spicy_regs.navigation_read_outcomes import FILE_CHECKPOINTS

    outcome_tables = frozenset(FILE_CHECKPOINTS.values())
    for key in tables:
        name = key.removesuffix(".parquet")
        if name in outcome_tables or uses_source_columns_checkpoint(name):
            return True
    return False


def custom_metadata(path: Path) -> dict[bytes, bytes]:
    return {
        key: value
        for key, value in (pq.read_metadata(path).metadata or {}).items()
        if key != b"ARROW:schema"
    }


def column_schema(columns: Sequence[str], identities: Sequence[pa.Field] = ()) -> pa.Schema:
    return pa.schema([*identities, *(pa.field(name, pa.string()) for name in columns)])


@contextmanager
def column_writer(target: Path, schema: pa.Schema) -> Iterator[pq.ParquetWriter]:
    """Stream checkpoint columns directly to an internal sibling Parquet file atomically."""
    target.parent.mkdir(parents=True, exist_ok=True)
    staged = target.with_name(f".{target.name}.partial")
    try:
        with ParquetWriter(staged, schema, compression="zstd") as checkpoint:
            yield checkpoint
        staged.replace(target)
    except BaseException:
        staged.unlink(missing_ok=True)
        raise


def write_columns(
    destination: Path,
    source: Path,
    columns: Sequence[str],
    identities: Sequence[pa.Field] = (),
    *,
    checkpoint_path: Path | None = None,
) -> Path | None:
    """Store source columns and the native identity in an internal sibling Parquet sidecar."""
    if not columns:
        return None
    target = sidecar_path(destination) if checkpoint_path is None else checkpoint_path
    schema = column_schema(columns, identities)
    with pq.ParquetFile(source) as reader, column_writer(target, schema) as checkpoint:
        present = [name for name in schema.names if name in reader.schema_arrow.names]
        for batch in reader.iter_batches(columns=present, batch_size=64_000):
            arrays = [
                batch[field.name].cast(field.type) if field.name in present else pa.nulls(batch.num_rows, field.type)
                for field in schema
            ]
            checkpoint.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))
    return target


def resolve_checkpoint_path(
    source: pq.ParquetFile,
    *,
    source_path: Path | None = None,
    checkpoint_path: Path | None = None,
) -> Path | None:
    """Return the validated on-disk sidecar path, or ``None`` when legacy embedded KV metadata should be read."""
    embedded = (source.metadata.metadata or {}).get(SOURCE_COLUMNS_KEY)
    if checkpoint_path is not None:
        if CHECKPOINT_DIR in checkpoint_path.parts:
            idx = len(checkpoint_path.parts) - 1 - checkpoint_path.parts[::-1].index(CHECKPOINT_DIR)
            stop_at = Path(*checkpoint_path.parts[:idx]) if idx > 0 else checkpoint_path.parent
            symlinked = has_symlink_component(checkpoint_path, stop_at=stop_at)
        else:
            symlinked = checkpoint_path.is_symlink() or checkpoint_path.parent.is_symlink()
        if symlinked:
            raise ValueError("Selected processing checkpoint sidecar must not be a symlink")
        if embedded is not None:
            raise ValueError("Selected table carries conflicting embedded and sidecar processing checkpoints")
        if not checkpoint_path.is_file():
            raise ValueError("Selected table is missing its processing checkpoint")
        return checkpoint_path
    if source_path is not None:
        candidate = sidecar_path(source_path)
        stop_root, _ = _sidecar_stop_root(source_path)
        if has_symlink_component(candidate, stop_at=stop_root):
            raise ValueError("Selected processing checkpoint sidecar must not be a symlink")
        if candidate.is_file():
            if embedded is not None:
                raise ValueError("Selected table carries conflicting embedded and sidecar processing checkpoints")
            return candidate
    if embedded is not None:
        return None
    raise ValueError("Selected table is missing its processing checkpoint")


def open_checkpoint_file(
    source: pq.ParquetFile,
    *,
    source_path: Path | None = None,
    checkpoint_path: Path | None = None,
) -> pq.ParquetFile:
    """Open the checkpoint Parquet from an explicit/sibling sidecar, or fall back to legacy KV metadata."""
    resolved = resolve_checkpoint_path(source, source_path=source_path, checkpoint_path=checkpoint_path)
    if resolved is not None:
        return pq.ParquetFile(resolved)
    embedded = (source.metadata.metadata or {}).get(SOURCE_COLUMNS_KEY)
    assert embedded is not None
    return pq.ParquetFile(pa.BufferReader(embedded))


def restore_columns(
    source: pq.ParquetFile,
    columns: Sequence[str],
    identities: Sequence[pa.Field],
    rows: Iterable[dict[str, Any]],
    to_source: Callable[[dict[str, Any]], dict[str, Any]],
    *,
    source_path: Path | None = None,
    checkpoint_path: Path | None = None,
) -> Iterator[dict[str, Any]]:
    if not columns:
        yield from map(to_source, rows)
        return
    with open_columns(
        source,
        column_schema(columns, identities),
        source_path=source_path,
        checkpoint_path=checkpoint_path,
    ) as checkpoint:
        if checkpoint.metadata.num_rows != source.metadata.num_rows:
            raise ValueError("Selected processing checkpoint has a different row count")
        saved = (row for batch in checkpoint.iter_batches(batch_size=2_000) for row in batch.to_pylist())
        for row, extra in zip(rows, saved, strict=True):
            if any(row[field.name] is None or row[field.name] != extra[field.name] for field in identities):
                raise ValueError("Selected processing checkpoint row identity differs from its public row")
            yield to_source(row) | {name: extra[name] for name in columns}


def open_columns(
    source: pq.ParquetFile,
    schema: pa.Schema,
    *,
    source_path: Path | None = None,
    checkpoint_path: Path | None = None,
) -> pq.ParquetFile:
    checkpoint = open_checkpoint_file(source, source_path=source_path, checkpoint_path=checkpoint_path)
    if not checkpoint.schema_arrow.equals(schema):
        checkpoint.close()
        raise ValueError("Selected processing checkpoint has unexpected fields")
    return checkpoint
