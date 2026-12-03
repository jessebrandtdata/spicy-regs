"""Historical Congress receipt restoration for SelectedPriors and coverage_reader."""
from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import congress_bulk, etl_bulk
from spicy_regs.etl_receipts import _unpack, select_receipts, validate_receipt_bundle
from spicy_regs.transforms.parquet_rows import write_rows


def _admit(subjects, receipts, policies, *, generation_id, bulk=True):
    """Bulk proof where it decides; a row fallback is logged (and refused where bulk is required)."""
    return validate_receipt_bundle(subjects, receipts, policies, generation_id=generation_id, bulk=bulk)


def restore_processing_input(
    subject: Path | tuple[Path, ...] | None,
    receipts: Path,
    destination: Path,
    *,
    dataset: str,
    generation_id: str,
    bulk: bool = True,
    validate: bool = True,
    scoped: bool = False,
) -> Path:
    """Restore a Congress input once, preserving its retained footer and row order.

    All-text source columns use the shared SQL decoder even when their subject
    mapping requires Python; non-text retained schemas decode in bounded Arrow
    batches. Complete admission precedes all output; ``validate=False`` is for
    a caller that already admitted this exact pair.
    """
    from spicy_regs.congress_receipts import input_policy, retained_source_rows

    selected = input_policy(dataset, subject)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".congress-read-", dir=destination.parent) as temp:
        chosen = receipts if scoped else select_receipts(receipts, Path(temp) / "receipts.parquet", dataset=dataset)
        paths = () if subject is None else ((subject,) if isinstance(subject, Path) else tuple(subject))
        if validate:
            _admit({dataset: paths}, [chosen], [selected], generation_id=generation_id, bulk=bulk)
        footers = (_unpack(json.loads(text)) for text in congress_bulk.footer_candidates(chosen, dataset=dataset))
        metadata = [data for data in footers if data.get("entry_kind") == "table_metadata"]
        if not metadata or any(row != metadata[0] for row in metadata[1:]):
            raise ValueError("Congress input requires consistent retained source footers")
        schema = pa.ipc.read_schema(pa.BufferReader(metadata[0]["source_schema"]))

        def source_fields(processing, diagnostic):
            data, notes = _unpack(json.loads(processing)), _unpack(json.loads(diagnostic))
            kept = data.get("entry_kind") == "row" and notes.get("reason") != "conversion_refused"
            return data["source_fields"] if kept else None

        if bulk:
            try:
                congress_bulk.restore_input(chosen, destination, dataset=dataset, schema=schema, row_fields=source_fields)
            except etl_bulk.NotBulkEligible as reason:
                etl_bulk.log_row_fallback("congress-restore", reason, dataset=dataset)
                etl_bulk.reference_fallback(reason)
            except etl_bulk.duckdb.Error as error:
                raise etl_bulk.bulk_failure("Congress input restoration failed", error) from error
            return destination

        def admitted_attempts():
            # Admission above (or the selecting caller) checked every receipt.
            # Replaying those same private bytes does not need another index.
            with pq.ParquetFile(chosen) as source:
                for batch in source.iter_batches(batch_size=2000):
                    for row in batch.to_pylist():
                        yield {"processing_fields": _unpack(json.loads(row["processing_json"])),
                               "diagnostics": _unpack(json.loads(row["diagnostic_json"]))}

        return write_rows(retained_source_rows(admitted_attempts(), schema=schema), destination, schema)
