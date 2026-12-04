"""Bounded Arrow table coalescing without decoding values or holding wide groups."""

from __future__ import annotations

import pyarrow as pa

from spicy_regs.parquet_layout import row_group_slices


def _bounded_record_batches(batch, *, max_bytes=8 * 1024 * 1024):
    """Limit each Python materialization; a single wide value stays intact."""
    yield from row_group_slices(batch, max(1, batch.num_rows), max_bytes)


def coalesced_tables(batches, schema, *, check_resources, row_group_rows=8192, max_bytes=8 * 1024 * 1024):
    """Coalesce small Arrow views without decoding values or holding wide groups."""
    if type(row_group_rows) is not int or row_group_rows < 1 or type(max_bytes) is not int or max_bytes < 1:
        raise ValueError("Coalescing requires positive integer row and byte bounds")
    buffers, rows, size = [], 0, 0
    for batch in batches:
        check_resources()
        for part in _bounded_record_batches(batch, max_bytes=max_bytes):
            offset = 0
            while offset < part.num_rows:
                count = min(part.num_rows - offset, row_group_rows - rows)
                view = part.slice(offset, count)
                if buffers and size + view.nbytes > max_bytes:
                    yield pa.Table.from_batches(buffers, schema=schema)
                    buffers, rows, size = [], 0, 0
                    continue
                buffers.append(view)
                rows += count
                size += view.nbytes
                offset += count
                if rows == row_group_rows or size >= max_bytes:
                    yield pa.Table.from_batches(buffers, schema=schema)
                    buffers, rows, size = [], 0, 0
    if buffers:
        yield pa.Table.from_batches(buffers, schema=schema)
