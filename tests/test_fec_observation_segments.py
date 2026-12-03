"""Bounded Arrow table coalescing tests for ``fec_observation_segments.coalesced_tables``."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.fec_observation_segments import coalesced_tables


def test_small_read_batches_coalesce_to_practical_physical_row_groups(tmp_path):
    schema = pa.schema([("ordinal", pa.int64()), ("value", pa.string())])
    rows = [{"ordinal": i, "value": None if i % 3 == 0 else "é"} for i in range(20_000)]
    source = tmp_path / "segment.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), source)
    legacy, coalesced = tmp_path / "legacy.parquet", tmp_path / "coalesced.parquet"
    with pq.ParquetFile(source) as reader, pq.ParquetWriter(legacy, schema) as writer:
        for batch in reader.iter_batches(batch_size=32, use_threads=False):
            writer.write_batch(batch)
    with pq.ParquetFile(source) as reader, pq.ParquetWriter(coalesced, schema) as writer:
        for held in coalesced_tables(reader.iter_batches(batch_size=32, use_threads=False), schema,
                                     check_resources=lambda: None):
            writer.write_table(held, row_group_size=8192)
    with pq.ParquetFile(legacy) as reader:
        assert reader.metadata.num_row_groups == 625
    with pq.ParquetFile(coalesced) as reader:
        assert reader.metadata.num_row_groups == 3
        assert reader.read().to_pylist() == rows


def test_coalescing_byte_bound_keeps_complete_wide_values():
    schema = pa.schema([("value", pa.string())])
    rows = [{"value": "é" * 1000}, {"value": None}, {"value": "z" * 9000}, {"value": "last"}]
    source = pa.RecordBatch.from_pylist(rows, schema=schema)
    groups = list(coalesced_tables([source], schema, check_resources=lambda: None, max_bytes=4096))
    assert [row for held in groups for row in held.to_pylist()] == rows
    assert all(held.nbytes <= 4096 or held.num_rows == 1 for held in groups)


def test_invalid_coalescing_bound_refuses_before_reading():
    with pytest.raises(ValueError, match="positive integer"):
        list(coalesced_tables([], pa.schema([]), check_resources=lambda: None, row_group_rows=0))
