"""Keep builder-only columns in the same pinned member as their public rows."""

from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

PREFIX = b"spicy_regs.read_checkpoints."
SOURCE_COLUMNS_KEY = PREFIX + b"source_columns.v2"


def custom_metadata(path: Path) -> dict[bytes, bytes]:
    return {key: value for key, value in (pq.read_metadata(path).metadata or {}).items()
            if key != b"ARROW:schema"}


def column_schema(columns: Sequence[str], identities: Sequence[pa.Field] = ()) -> pa.Schema:
    return pa.schema([*identities, *(pa.field(name, pa.string()) for name in columns)])


@contextmanager
def column_writer(writer: pq.ParquetWriter, schema: pa.Schema) -> Iterator[pq.ParquetWriter]:
    with pa.BufferOutputStream() as buffer:
        with pq.ParquetWriter(buffer, schema, compression="zstd") as checkpoint:
            yield checkpoint
        writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: buffer.getvalue().to_pybytes()})


def write_columns(
    writer: pq.ParquetWriter, source: Path, columns: Sequence[str], identities: Sequence[pa.Field] = (),
) -> None:
    """Store source columns and the native identity beside each source row."""
    if not columns:
        return
    schema = column_schema(columns, identities)
    with pq.ParquetFile(source) as reader, column_writer(writer, schema) as checkpoint:
        present = [name for name in schema.names if name in reader.schema_arrow.names]
        for batch in reader.iter_batches(columns=present, batch_size=64_000):
            arrays = [batch[field.name].cast(field.type) if field.name in present
                      else pa.nulls(batch.num_rows, field.type) for field in schema]
            checkpoint.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))


def restore_columns(
    source: pq.ParquetFile,
    columns: Sequence[str],
    identities: Sequence[pa.Field],
    rows: Iterable[dict[str, Any]],
    to_source: Callable[[dict[str, Any]], dict[str, Any]],
) -> Iterator[dict[str, Any]]:
    if not columns:
        yield from map(to_source, rows)
        return
    with open_columns(source, column_schema(columns, identities)) as checkpoint:
        if checkpoint.metadata.num_rows != source.metadata.num_rows:
            raise ValueError("Selected processing checkpoint has a different row count")
        saved = (row for batch in checkpoint.iter_batches(batch_size=2_000) for row in batch.to_pylist())
        for row, extra in zip(rows, saved, strict=True):
            if any(row[field.name] is None or row[field.name] != extra[field.name] for field in identities):
                raise ValueError("Selected processing checkpoint row identity differs from its public row")
            yield to_source(row) | {name: extra[name] for name in columns}


def open_columns(source: pq.ParquetFile, schema: pa.Schema) -> pq.ParquetFile:
    encoded = (source.metadata.metadata or {}).get(SOURCE_COLUMNS_KEY)
    if encoded is None:
        raise ValueError("Selected table is missing its processing checkpoint")
    checkpoint = pq.ParquetFile(pa.BufferReader(encoded))
    if not checkpoint.schema_arrow.equals(schema):
        checkpoint.close()
        raise ValueError("Selected processing checkpoint has unexpected fields")
    return checkpoint
