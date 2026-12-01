"""Carry original detail links through the ordinary native regulations write."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import etl_bulk
from spicy_regs.processing_checkpoints import custom_metadata
from spicy_regs.schemas.regulations_original import SHA256_PATTERN, SOURCE_SHA256


def legacy_schema(schema: pa.Schema) -> pa.Schema:
    return schema.remove(schema.get_field_index(SOURCE_SHA256))


def align_legacy_prior(prior: Path, target: Path, schema: pa.Schema) -> Path:
    """Give the previous declared native shape a null detail link for the upsert."""
    with pq.ParquetFile(prior) as reader:
        if reader.schema_arrow.equals(schema):
            return prior
        if not reader.schema_arrow.equals(legacy_schema(schema)):
            raise ValueError("Selected regulations detail table has unexpected columns")
        with pq.ParquetWriter(target, schema, compression="zstd") as writer:
            writer.add_key_value_metadata(custom_metadata(prior))
            for batch in reader.iter_batches(batch_size=16_000):
                writer.write_batch(batch.append_column(SOURCE_SHA256, pa.nulls(batch.num_rows, pa.string())))
    return target


def carry_detail_links(fresh: Path, prior: Path, schema: pa.Schema, *, identity: str, target: Path) -> Path:
    """Use a prior link only if the entire public row is unchanged and no new link was retained."""
    selected = pq.read_schema(prior)
    if selected.equals(legacy_schema(schema)):
        return fresh
    if not selected.equals(schema):
        raise ValueError("Selected regulations detail table has unexpected columns")
    pointer = f'"{SOURCE_SHA256}"'
    on = " AND ".join(f'new."{name}" IS NOT DISTINCT FROM old."{name}"' for name in schema.names
                      if name != SOURCE_SHA256)
    with etl_bulk.bulk_connection(directory=target.parent, threads=2) as (connection, _):
        # One prior row per identity is necessary even when a new row is null.
        duplicates, invalid, linked = connection.execute(
            f'SELECT count(*) - count(DISTINCT "{identity}"), '
            f'count(*) FILTER (WHERE NOT regexp_full_match({pointer}, ?)), count({pointer}) '
            'FROM read_parquet(?)',
            [SHA256_PATTERN, str(prior)],
        ).fetchone()
        if duplicates or invalid:
            raise ValueError("Selected regulations detail table has repeated identities or invalid source links")
        if not linked or not connection.execute(
            f"SELECT 1 FROM read_parquet(?) WHERE {pointer} IS NULL LIMIT 1", [str(fresh)],
        ).fetchone():
            return fresh
        matched = connection.execute(
            f"SELECT new.* EXCLUDE (file_row_number) REPLACE (coalesce(new.{pointer}, old.{pointer}) AS {pointer}) "
            f"FROM read_parquet(?, file_row_number=true) new LEFT JOIN read_parquet(?) old ON {on} "
            f"AND new.{pointer} IS NULL AND old.{pointer} IS NOT NULL ORDER BY new.file_row_number",
            [str(fresh), str(prior)],
        ).to_arrow_reader(16_000)
        with pq.ParquetWriter(target, pq.read_schema(fresh), compression="zstd") as writer:
            writer.add_key_value_metadata(custom_metadata(fresh))
            for batch in matched:
                writer.write_table(pa.Table.from_batches([batch]).cast(schema), row_group_size=2000)
    if pq.read_metadata(fresh).num_rows != pq.read_metadata(target).num_rows:
        raise ValueError("Regulations source link carry changed the native row count")
    return target
