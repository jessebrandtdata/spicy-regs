"""Read an exact native publication date for child rows lacking a date of their own."""

from __future__ import annotations

from collections.abc import Generator
from itertools import repeat
from pathlib import Path

import pyarrow.parquet as pq


# Columns here are publisher-native identities shared by the source and parent.
PARENT_DATES = {
    "court_opinion_texts": ("court_opinion_clusters", ("cluster_id",), "date_filed"),
    "statute_compilation_sections": ("statute_compilations", ("compilation_id", "file_id"), "current_through_date"),
    "law_sections": ("laws", ("law_id",), "approved_date"),
    "lobbying_activities": ("lobbying_filings", ("filing_uuid",), "filing_year"),
}


def parent_dates(table: str, child: Path, parent: Path, limit: int | None) -> Generator[str | None, None, None]:
    """Preserve child row order, reading only selected keys and dates and refusing conflicts."""
    import duckdb

    parent_table, keys, date = PARENT_DATES[table]
    required = {*keys, date}
    if parent_table == "court_opinion_clusters":
        required.add("date_filed_is_approximate")
    files = (
        [parent]
        if parent.is_file()
        else sorted(path for path in parent.rglob("*.parquet") if not path.name.startswith("."))
    )
    if (
        not files
        or not set(keys).issubset(pq.read_schema(child).names)
        or any(not required.issubset(pq.read_schema(path).names) for path in files)
    ):
        yield from repeat(None)
        return
    columns = ", ".join(keys)
    uncertain = (
        " OR date_filed_is_approximate IS DISTINCT FROM FALSE" if parent_table == "court_opinion_clusters" else ""
    )
    # Project the child keys first so a bounded replay does not materialize the
    # parent corpus. Never select arbitrarily among conflicting publisher dates.
    query = f"""
        WITH children AS MATERIALIZED (
            SELECT file_row_number AS ordinal, {columns}
            FROM read_parquet(?, file_row_number=true)
            WHERE file_row_number < ?
        ), dates AS (
            SELECT {columns}, CASE WHEN count(DISTINCT {date})=1
                 AND count_if({date} IS NULL{uncertain})=0 THEN min({date})::VARCHAR END AS native_date
            FROM read_parquet(?, union_by_name=true) SEMI JOIN children USING ({columns})
            GROUP BY {columns}
        )
        SELECT native_date FROM children LEFT JOIN dates USING ({columns}) ORDER BY ordinal
    """
    with duckdb.connect(config={"threads": 1}) as db:
        values = db.execute(query, [str(child), limit if limit is not None else 2**63 - 1, [str(f) for f in files]])
        for batch in values.to_arrow_reader(2048):
            yield from batch.column(0).to_pylist()
