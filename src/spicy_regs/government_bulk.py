"""Columnar legacy restoration from historical government source receipts."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import etl_bulk
from spicy_regs.etl_receipts import DatasetPolicy, _unpack
from spicy_regs.native_types import extra_field_checker

_BATCH = 20_000


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def restore_legacy(
    subject: Path,
    receipts: Path,
    destination: Path,
    *,
    dataset: str,
    policy: DatasetPolicy,
    generation_id: str,
    schema: pa.Schema,
) -> int:
    """Write the retained ``raw_record`` of every accepted receipt, in subject order, as ``schema`` rows.

    One admission of the pair, then one scan of the receipts. Equal to the rows ``read_with_receipts`` yields:
    ``subject | raw_record``'s ``raw_record``. A receipt whose text is not the plain shape (all columns, text or NULL,
    spelled as SQL spells them) is decoded by Python; returns how many were. ``receipts`` hold ``dataset``'s only.
    """
    if not all(pa.types.is_string(field.type) for field in schema):
        raise etl_bulk.NotBulkEligible(f"{dataset}: only text source columns are restored here")
    with etl_bulk._validated_bundle({dataset: [subject]}, [receipts], [policy], generation_id=generation_id) as con:
        [(backwards,)] = con.execute(
            "SELECT count(*) FROM (SELECT receipt, lag(receipt) OVER (ORDER BY n) AS p FROM subject_receipts)"
            " WHERE p IS NOT NULL AND receipt <= p"
        ).fetchall()
    if backwards:
        raise etl_bulk.NotBulkEligible(f"{dataset}: accepted receipts are not in subject order")
    names = sorted(schema.names)
    pairs = "$[1][0][1][1]"
    extracted = ", ".join(f"json_extract_string(_pj, '{pairs}[{i}][1][1]') AS {_q(name)}" for i, name in enumerate(names))
    encoded = etl_bulk.record_json_sql((name, pa.string()) for name in names)
    check_fields = extra_field_checker(schema)
    query = f"""
    SELECT {', '.join(_q(n) for n in schema.names)}, _position, _reference, CASE WHEN _reference THEN _pj END AS _processing
    FROM (SELECT *, NOT coalesce(_pj = '["dict",[["raw_record",' || {encoded} || ']]]', false) AS _reference
          FROM (SELECT *, {extracted} FROM restore_batch)) ORDER BY _position"""
    left, position = 0, 0
    expected = pq.ParquetFile(subject).metadata.num_rows
    with etl_bulk.bulk_connection() as (con, _), TemporaryDirectory(dir=Path(destination).parent) as scratch:
        temporary = Path(scratch) / "rows.parquet"
        written = 0
        with pq.ParquetFile(receipts) as source, pq.ParquetWriter(temporary, schema, compression="zstd") as writer:
            for piece in source.iter_batches(batch_size=_BATCH, columns=["outcome", "processing_json"]):
                keep = [o == "accepted" for o in piece.column("outcome").to_pylist()]
                batch = pa.table({
                    "_pj": piece.column("processing_json"),
                    "_position": pa.array(range(position, position + piece.num_rows), pa.int64()),
                }).filter(pa.array(keep))
                position += piece.num_rows
                con.register("restore_batch", batch)
                try:
                    table = con.execute(query).to_arrow_reader(_BATCH).read_all()
                finally:
                    con.unregister("restore_batch")
                flagged = table["_reference"].to_pylist()
                keep = pa.array([not f for f in flagged], pa.bool_())
                rows = table.filter(keep).select(schema.names).cast(schema)
                if any(flagged):
                    decoded = {}
                    for index, text in ((i, t) for i, t in enumerate(table["_processing"].to_pylist()) if flagged[i]):
                        fields = _unpack(json.loads(text))["raw_record"]
                        check_fields(fields)
                        decoded[index] = dict(fields)
                    left += len(decoded)
                    rows = etl_bulk.with_insertions(rows, [not f for f in flagged], decoded)
                if rows.num_rows:
                    writer.write_table(rows)
                    written += rows.num_rows
        if written != expected:
            raise RuntimeError(f"{dataset}: restored {written} of the subject's {expected} rows")
        temporary.replace(destination)
    return left
