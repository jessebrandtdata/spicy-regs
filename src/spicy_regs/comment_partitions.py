"""Hash-partitioned Parquet staging for comment rows."""
from __future__ import annotations

from collections import defaultdict
from contextlib import ExitStack
from dataclasses import dataclass
import heapq
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter, write_table

#: Disjoint ``comment_id`` hash buckets for duplicate checks and bounded joins/aggregations (must be a power of two).
HASH_BUCKETS = 32
#: Streaming Arrow record-batch size when writing partitioned Parquet intermediates and outputs directly.
ARROW_BATCH_ROWS = 16_384


def _bucket_mask(buckets: int = HASH_BUCKETS) -> tuple[int, int]:
    if buckets < 1 or (buckets & (buckets - 1)) != 0:
        raise ValueError(f"HASH_BUCKETS must be a positive power of two: {buckets}")
    return buckets, buckets - 1


def _write_partitioned_parquet(
    con,
    target: Path,
    bucket_sql,
    *,
    buckets: int = HASH_BUCKETS,
    batch_size: int = ARROW_BATCH_ROWS,
) -> None:
    """Run ``bucket_sql(bucket, mask)`` across disjoint hash buckets and stream into one ZSTD Parquet file."""
    count, mask = _bucket_mask(buckets)
    writer: pq.ParquetWriter | None = None
    try:
        for bucket in range(count):
            reader = con.execute(bucket_sql(bucket, mask)).to_arrow_reader(batch_size=batch_size)
            if writer is None:
                writer = ParquetWriter(target, reader.schema, compression="zstd")
            for batch in reader:
                if batch.num_rows:
                    writer.write_batch(batch)
            del reader
    finally:
        if writer is not None:
            writer.close()


@dataclass(frozen=True)
class CommentRestoreFile:
    """The undo owner supplies one file. The label is used only for receipt provenance."""

    path: Path
    label: str

    def scan(self, dataset: str, *, positioned: bool = False) -> str:
        if (dataset != "comments" or self.path.name != "restore-source.parquet"
                or not self.path.is_absolute() or any(c in str(self.path) for c in "*?[]{}")):
            raise ValueError("Expected one literal comment restore file")
        return f"read_parquet({_literal(self.path)}, hive_partitioning=false, file_row_number={str(positioned).lower()})"


def _literal(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


_POSITION = "__restore_position"
_BUCKET = "__restore_bucket"
_BATCH = 32


def _partition(con, relation, directory, *, positioned):
    """Scan wide values once, sending each Arrow slice to its comment_id bucket."""
    directory.mkdir()
    _, mask = _bucket_mask()
    fields = f"* EXCLUDE (file_row_number), file_row_number AS {_POSITION}" if positioned else "*"
    cursor = con.execute(f"SELECT {fields}, hash(comment_id) & {mask} AS {_BUCKET} FROM {relation}")
    with cursor.to_arrow_reader(_BATCH) as reader, ExitStack() as files:
        schema = reader.schema
        if (len(schema.names) != len(set(schema.names))
                or schema.names.count(_POSITION) != int(positioned)):
            raise ValueError("Reserved comment partition column")
        payload = schema.remove(len(schema) - 1)
        if not positioned:
            payload = payload.append(pa.field(_POSITION, pa.int64()))
        empty = directory / "empty.parquet"
        write_table(payload.empty_table(), empty)
        writers = {}
        inspected = 0
        for batch in reader:
            indices = defaultdict(list)
            for index, bucket in enumerate(batch.column(-1).to_pylist()):
                indices[bucket].append(index)
            rows = pa.Table.from_batches([batch]).drop([_BUCKET])
            if not positioned:
                rows = rows.append_column(_POSITION, pa.array(range(inspected, inspected + len(batch)), type=pa.int64()))
            for bucket, selection in indices.items():
                if bucket not in writers:
                    writers[bucket] = files.enter_context(ParquetWriter(
                        directory / f"{bucket}.parquet", payload, compression="zstd",
                        use_dictionary=False, write_statistics=False))
                writers[bucket].write_table(rows.take(selection))
            inspected += len(batch)
    return {i: directory / f"{i}.parquet" for i in writers}, empty, inspected


def _ordered_bucket(file, groups):
    for batch in file.iter_batches(batch_size=1, row_groups=groups, use_threads=False):
        yield batch.column(_POSITION)[0].as_py(), batch


def copy_restore_with_receipts(con, restore, prior, schema, target):
    """Join admitted inputs in disjoint buckets, then emit in physical restore-file order."""
    from spicy_regs.etl_bulk import _WRITE_SPLIT_BYTES

    if len(schema.names) != len(set(schema.names)) or {_POSITION, _BUCKET}.intersection(schema.names):
        raise ValueError("Reserved comment join column")
    with TemporaryDirectory(dir=target.parent, prefix="bounded-") as temporary:
        root = Path(temporary)
        left, empty_left, inspected = _partition(con, restore.scan("comments", positioned=True),
                                                  root / "source", positioned=True)
        if inspected != pq.read_metadata(restore.path).num_rows:
            raise ValueError("Incomplete comment restore scan")
        right, empty_right, _ = _partition(con, prior, root / "receipts", positioned=False)

        def join(bucket, mask):
            return (f"SELECT {bucket} AS {_BUCKET}, s.*, r.receipt AS _prior_receipt "
                    f"FROM read_parquet({_literal(left.get(bucket, empty_left))}) s "
                    f"LEFT JOIN read_parquet({_literal(right.get(bucket, empty_right))}) r USING (comment_id) "
                    f"ORDER BY s.{_POSITION}, r.{_POSITION}")

        joined = root / "joined.parquet"
        _write_partitioned_parquet(con, joined, join, batch_size=_BATCH)
        final = root / "ordered.parquet"
        with pq.ParquetFile(joined) as file, ParquetWriter(final, schema, compression="zstd") as out:
            # Each row group came from a single bucket. Merge with one row per active bucket.
            groups = defaultdict(list)
            for i in range(file.num_row_groups):
                stats = file.metadata.row_group(i).column(0).statistics
                if not stats or not stats.has_min_max or stats.min != stats.max:
                    raise ValueError("Mixed comment join bucket")
                groups[stats.min].append(i)
            streams = [_ordered_bucket(file, indices) for indices in groups.values()]
            previous = -1
            buffered, size = [], 0
            for position, batch in heapq.merge(*streams, key=lambda item: item[0]):
                # A repeated position is valid for a one-to-many LEFT JOIN.
                if position < 0 or position not in (previous, previous + 1):
                    raise ValueError("Missing or unordered comment restore position")
                previous = position
                block = batch.select(schema.names)
                if not block.schema.equals(schema):
                    raise ValueError("Unexpected comment join schema")
                buffered.append(block)
                size += block.nbytes
                if size >= _WRITE_SPLIT_BYTES or len(buffered) >= ARROW_BATCH_ROWS:
                    out.write_table(pa.Table.from_batches(buffered).combine_chunks())
                    buffered, size = [], 0
            if previous + 1 != inspected:
                raise ValueError("Incomplete comment restore positions")
            if buffered:
                out.write_table(pa.Table.from_batches(buffered).combine_chunks())
        final.rename(target)
