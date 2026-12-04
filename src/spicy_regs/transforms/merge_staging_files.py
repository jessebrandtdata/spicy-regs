"""Transform: merge per-agency staging Parquet into the deduplicated dataset."""

import os
from pathlib import Path

import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import write_query
from spicy_regs.duckdb_settings import memory_limit as validated_memory_limit

#: Environment override for the merge's DuckDB ``memory_limit`` when no argument is given.
MEMORY_LIMIT_ENV = "SPICY_REGS_MERGE_MEMORY_LIMIT"

#: The ceiling every merge ran under before it was configurable. A source correction over
#: the whole 23.9M-row comments parent needs about 16GB (17 GB peak, 2026-09-23).
DEFAULT_MEMORY_LIMIT = "4GB"


def merge_staging_files(
    staging_dir: Path,
    output_dir: Path,
    data_types_to_merge: list[str],
    schemas: dict[str, dict],
    dedup_keys: dict[str, str],
    *,
    source_correction: bool = False,
    memory_limit: str | None = None,
) -> None:
    """
    Merge staging files into final output using DuckDB streaming.

    Handles schema evolution via ``union_by_name=true`` (missing columns
    become NULL) and deduplicates by primary key, keeping the row with the
    most recent ``modify_date`` per key.  This prevents incremental ETL
    runs from accumulating duplicate rows when the same source JSON is
    re-downloaded with an updated ``modifyDate``.

    schemas:    mapping of data_type name -> {column_name: polars_type}
    dedup_keys: mapping of data_type name -> primary-key column name
                (e.g. ``"dockets": "docket_id"``).  Dedup is by
                (primary key) keeping ``MAX(modify_date)``.

    With ``source_correction=True`` an unreadable file raises instead of being
    skipped, and the merge runs through ``regulations_correction.correction_query``,
    which refuses conflicting identities and unorderable dates before replacing
    the output.

    ``memory_limit`` is DuckDB's ceiling (``"16GB"``); without it the
    ``SPICY_REGS_MERGE_MEMORY_LIMIT`` environment variable, then ``DEFAULT_MEMORY_LIMIT``.
    Over it the merge spills, then fails without replacing the output.
    """
    import duckdb

    limit = validated_memory_limit(
        memory_limit or os.environ.get(MEMORY_LIMIT_ENV) or DEFAULT_MEMORY_LIMIT,
        "memory_limit" if memory_limit else MEMORY_LIMIT_ENV,
    )

    for data_type in data_types_to_merge:
        staging_type_dir = staging_dir / data_type
        output_file = output_dir / f"{data_type}.parquet"

        if not staging_type_dir.exists():
            continue

        staging_files = list(staging_type_dir.glob("*.parquet"))
        if not staging_files:
            continue

        logger.info("Merging {} staging files for {}...", len(staging_files), data_type)

        files_to_merge: list[Path] = []
        if output_file.exists():
            files_to_merge.append(output_file)
        files_to_merge.extend(staging_files)

        # Drop corrupt files so DuckDB doesn't abort the whole merge.
        valid_files: list[Path] = []
        for file_path in files_to_merge:
            try:
                pq.ParquetFile(file_path)
            except Exception as e:
                if source_correction:
                    raise ValueError(f"source correction cannot read {file_path}") from e
                logger.warning(
                    "{}: skipping corrupt file {}: {}",
                    data_type,
                    file_path.name,
                    e,
                )
                continue
            valid_files.append(file_path)

        if not valid_files:
            continue

        target_columns = list(schemas[data_type].keys())
        key_col = dedup_keys.get(data_type)
        if key_col is None:
            raise ValueError(f"merge_staging_files: no dedup key configured for '{data_type}'")
        if key_col not in target_columns or "modify_date" not in target_columns:
            raise ValueError(
                f"merge_staging_files: schema for '{data_type}' must include '{key_col}' and 'modify_date'"
            )

        temp_output = output_dir / f"{data_type}_merged.parquet"

        # Escape single quotes in paths for inline SQL.
        files_sql = ", ".join(f"'{str(p).replace(chr(39), chr(39) * 2)}'" for p in valid_files)
        import polars as pl
        from spicy_regs.native_types import described_schema

        sql_types = dict(described_schema(pl.DataFrame(schema=schemas[data_type]).to_arrow().schema))
        if data_type in {"dockets", "documents", "comments"}:
            from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS

            sql_types = dict(SOURCE_COLUMNS[data_type])
            target_columns = list(sql_types)

        def select_columns(paths):
            present = {name for path in paths for name in pq.ParquetFile(path).schema_arrow.names}
            return ", ".join(
                f'CAST("{c}" AS {sql_types[c]}) AS "{c}"' if c in present
                else f'CAST(NULL AS {sql_types[c]}) AS "{c}"' for c in target_columns
            )

        col_select = select_columns(valid_files)

        # Cluster the output by docket_id so consumers filtering on it (the UI
        # docket page reads documents/dockets with `WHERE docket_id = ?` over
        # HTTP range requests) can prune to a few row groups via the parquet
        # min/max stats instead of scanning the whole file. Without the sort
        # every row group spans the full docket_id range and nothing prunes.
        sort_clause = 'ORDER BY "docket_id"' if "docket_id" in target_columns else ""

        merged_sql = f"""
            SELECT {col_select}
            FROM read_parquet([{files_sql}], union_by_name=true)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY "{key_col}"
                ORDER BY modify_date DESC NULLS LAST
            ) = 1
        """

        spill_dir = output_dir / ".duckdb_tmp"
        spill_dir.mkdir(exist_ok=True)

        con = duckdb.connect()
        try:
            con.execute(f"SET memory_limit='{limit}'")
            con.execute("SET preserve_insertion_order=false")
            con.execute("SET threads=2")
            con.execute(f"SET temp_directory='{spill_dir}'")
            if source_correction:
                from spicy_regs.transforms.regulations_correction import correction_query

                fresh_paths = ", ".join(f"'{str(p).replace(chr(39), chr(39) * 2)}'" for p in staging_files)
                fresh_sql = f"SELECT {select_columns(staging_files)} FROM read_parquet([{fresh_paths}], union_by_name=true)"
                if output_file.exists():
                    present = set(pq.ParquetFile(output_file).schema_arrow.names)
                    prior_columns = ", ".join(
                        f'CAST("{c}" AS {sql_types[c]}) AS "{c}"' if c in present else f'NULL::{sql_types[c]} AS "{c}"'
                        for c in target_columns
                    )
                    escaped = str(output_file).replace("'", "''")
                    prior_sql = f"SELECT {prior_columns} FROM read_parquet('{escaped}')"
                else:
                    prior_sql = f"SELECT {', '.join(f'NULL::{sql_types[c]} AS "{c}"' for c in target_columns)} WHERE false"
                merged_sql = correction_query(
                    con,
                    fresh_sql=fresh_sql,
                    prior_sql=prior_sql,
                    columns=target_columns,
                    key=key_col,
                )
            if data_type == "documents" and output_file.exists():
                # Listing reconciliation is an independent source observation;
                # a document body reread cannot erase its status and observation time.
                status_columns = ("publisher_status", "removed_observed_at")
                held = set(pq.ParquetFile(output_file).schema_arrow.names)
                if set(status_columns) <= held:
                    absent = " AND ".join(f'm."{c}" IS NULL' for c in status_columns)
                    retained = ", ".join(
                        f'CASE WHEN {absent} THEN p."{c}" ELSE m."{c}" END AS "{c}"'
                        for c in status_columns
                    )
                    escaped_prior = str(output_file).replace("'", "''")
                    merged_sql = f'''SELECT m.* REPLACE ({retained}) FROM ({merged_sql}) m
                        LEFT JOIN read_parquet('{escaped_prior}') p USING ("{key_col}")'''
            write_query(con.execute(f"{merged_sql} {sort_clause}"), temp_output, row_group_size=100_000)
        finally:
            con.close()

        temp_output.replace(output_file)

        total_rows = pq.ParquetFile(output_file).metadata.num_rows
        logger.info(
            "{}: merged {:,} deduped rows (key={})",
            data_type,
            total_rows,
            key_col,
        )
