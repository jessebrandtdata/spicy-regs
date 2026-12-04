"""Upsert a fresh native subject table over a prior one without restoring rows.

A nightly that fetches only a window (lobbying's posted-date window, a day's regulatory attribute parts) has the prior
generation's subject table already admitted. :func:`upsert_subjects` merges fresh subjects over the prior table in
DuckDB and Arrow without reading or writing per-row receipts:

Only narrow keys are ever sorted or joined; wide subject rows are gathered by ordinal, one output batch at a time,
each source row group read once per batch. Kept prior rows already sit in ``order_by`` order, so the gather is nearly
sequential.
"""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs import etl_bulk
from spicy_regs.receipt_history import _take_prior_rows

_BATCH = 50_000


class Upserted(NamedTuple):
    """:func:`upsert_subjects`'s output path and row counts."""

    subjects: Path
    kept: int
    replaced: int
    added: int


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class _Gatherer:
    """Rows of the concatenated ``files`` by global ordinal, reading each source row group once per call."""

    def __init__(self, stack: ExitStack, files: Sequence[Path], schema: pa.Schema):
        self.schema, self.handles, self.ends, self.groups = schema, [], [], []
        total = 0
        for path in files:
            handle = stack.enter_context(pq.ParquetFile(path))
            self.handles.append(handle)
            cumulative, held = 0, []
            for index in range(handle.metadata.num_row_groups):
                cumulative += handle.metadata.row_group(index).num_rows
                held.append(cumulative)
            self.groups.append(held)
            total += handle.metadata.num_rows
            self.ends.append(total)

    def take(self, ordinals: list[int]) -> pa.Table:
        table, positions = _take_prior_rows(self.handles, self.ends, self.groups, ordinals, self.schema)
        if positions != list(range(len(ordinals))):
            raise ValueError("native merge gathered a different number of rows than it selected")
        return table.select(self.schema.names).cast(self.schema)


def _gather(con, ordinals: str, files: Sequence[Path], schema: pa.Schema, writer, *, group: int | None = None) -> int:
    """Write, in the order ``ordinals`` (SQL of one column) gives, the rows of the concatenated ``files`` at those ordinals."""
    rows = 0
    with ExitStack() as stack:
        gatherer = _Gatherer(stack, files, schema)
        for batch in con.execute(ordinals).to_arrow_reader(_BATCH):
            writer.write_table(gatherer.take(batch.column(0).to_pylist()), row_group_size=group)
            rows += batch.num_rows
    return rows


def _order(order_by: Sequence[str]) -> str:
    """``"col"``, ``"col ASC"`` or ``"col DESC"`` items as an ORDER BY list (DuckDB's null ordering, as the builders' merge)."""
    items = []
    for item in order_by:
        name, _, direction = item.strip().rpartition(" ")
        if not name or direction.upper() not in {"ASC", "DESC"}:
            name, direction = item.strip(), "ASC"
        items.append((name.strip(), direction.upper()))
    return ", ".join(f"{_q(name)} {direction}" for name, direction in items)


def _order_columns(order_by: Sequence[str]) -> list[str]:
    return [item.strip().rsplit(" ", 1)[0] if item.strip().upper().endswith((" ASC", " DESC")) else item.strip()
            for item in order_by]


def upsert_subjects(
    schema: pa.Schema,
    *,
    identity: Sequence[str],
    fresh: Path,
    prior: Path,
    order_by: Sequence[str],
    subjects: Path,
    replace_scope: tuple[str, Path] | None = None,
) -> Upserted:
    """:func:`native_merge`'s subjects for a table whose receipts are retired (ss-vse3): no receipt is read or written.

    The prior table's rows whose ``identity`` the fresh table does not carry, plus the fresh rows, in ``order_by`` order
    then prior first: the same rows in the same order :func:`native_merge` writes, for identities with no NULL part.
    Identity columns are compared as values, where NULL matches nothing; the receipt route compares their digests,
    where two NULLs match. So a NULL in any identity column, on either side, is refused rather than merged otherwise.
    ``replace_scope`` names complete fetched parents, including those with zero fresh children; all their old
    children retire. ``added`` is the net row change, which can be negative for shrinking child sets.
    Only the narrow keys are sorted; wide rows are gathered by ordinal, as there.
    """
    names = schema.names
    if any(name.startswith("_") for name in names) or not order_by or not set(_order_columns(order_by)) <= set(names):
        raise ValueError("order_by must name subject columns, and subject columns may not start with _")
    for path in (fresh, prior):
        if not pq.read_schema(path).equals(schema):
            raise ValueError(f"{path.name}: the subjects differ from the table's schema")
    lit = etl_bulk._literal
    keys = ", ".join(_q(name) for name in identity)
    columns = ", ".join(_q(c) for c in dict.fromkeys(_order_columns(order_by)))
    with etl_bulk.bulk_connection(Path(subjects).parent) as (con, _):
        con.execute("SET preserve_insertion_order = false")
        for view, path in (("fresh_s", fresh), ("prior_s", prior)):
            con.execute(f"CREATE VIEW {view} AS SELECT {keys}, {columns}, file_row_number AS _o "
                        f"FROM read_parquet({lit(str(path))}, file_row_number = true)")
            nulls = " OR ".join(f"{_q(name)} IS NULL" for name in identity)
            if con.execute(f"SELECT count(*) FILTER (WHERE {nulls}) FROM {view}").fetchone()[0]:
                raise ValueError(f"{view.removesuffix('_s')} subjects have a NULL identity ({', '.join(identity)})")
            if con.execute(f"SELECT count(*) - count(DISTINCT row({keys})) FROM {view}").fetchone()[0]:
                raise ValueError(f"{view.removesuffix('_s')} subjects repeat an identity")
        prior_rows, fresh_rows = (pq.ParquetFile(path).metadata.num_rows for path in (prior, fresh))
        replacement = f"SELECT _o FROM prior_s SEMI JOIN fresh_s USING ({keys})"
        if replace_scope is not None:
            column, parents = replace_scope
            if column not in identity:
                raise ValueError("replacement scope must name an identity column")
            scope = f"read_parquet({lit(str(parents))})"
            if con.execute(f"SELECT count(*) FROM {scope} WHERE {_q(column)} IS NULL").fetchone()[0]:
                raise ValueError("replacement scope has a NULL parent identity")
            replacement += f" UNION SELECT _o FROM prior_s SEMI JOIN {scope} USING ({_q(column)})"
        con.execute(f"CREATE TABLE replaced AS {replacement}")
        replaced = con.execute("SELECT count(*) FROM replaced").fetchone()[0]
        merged = (f"SELECT _so FROM (SELECT 0 AS _src, _o AS _so, {columns} FROM prior_s ANTI JOIN replaced USING (_o) "
                  f"UNION ALL SELECT 1, {prior_rows} + _o, {columns} FROM fresh_s) ORDER BY {_order(order_by)}, _src, _so")
        try:
            with ParquetWriter(subjects, schema, compression="zstd") as out:
                written = _gather(con, merged, [prior, fresh], schema, out)
        except BaseException:
            Path(subjects).unlink(missing_ok=True)
            raise
    if written != prior_rows - replaced + fresh_rows:
        Path(subjects).unlink(missing_ok=True)
        raise ValueError(f"upsert wrote {written:,} rows for {prior_rows - replaced:,} kept and {fresh_rows:,} fresh")
    return Upserted(Path(subjects), prior_rows - replaced, replaced, fresh_rows - replaced)
