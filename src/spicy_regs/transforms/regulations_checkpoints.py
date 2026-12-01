"""Regulatory retry checkpoints as native Parquet tables (v2) and legacy v1 receipt reader."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.etl_receipts import DatasetPolicy, ReceiptContext, read_attempts, select_receipts, write_dataset
from spicy_regs.parquet_rows import write_rows

CHECKPOINT_FIELDS = {
    "pending_comment_text": (
        "agency_code",
        "docket_id",
        "comment_id",
        "posted_date",
        "phase",
        "reason",
        "source_json",
        "rule_version",
        "attempted_at",
        "attempts",
    ),
    "failed_keys": ("agency", "record_type", "key", "status", "reason", "attempted_at", "attempts"),
}
CHECKPOINT_KEYS = {"pending_comment_text": "comment_id", "failed_keys": "key"}
CHECKPOINT_SCHEMAS = {
    "failed_keys": pa.schema(
        [
            ("agency", pa.string()),
            ("record_type", pa.string()),
            ("key", pa.string()),
            ("status", pa.string()),
            ("reason", pa.string()),
            ("attempted_at", pa.string()),
            ("attempts", pa.int64()),
        ]
    ),
    "pending_comment_text": pa.schema(
        [
            *((name, pa.string()) for name in CHECKPOINT_FIELDS["pending_comment_text"] if name != "attempts"),
            ("attempts", pa.int64()),
        ]
    ),
}


def policy(name: str) -> DatasetPolicy:
    """Native ``regulations-checkpoint-v2`` policy for one regulatory retry checkpoint table."""
    return DatasetPolicy(
        name,
        CHECKPOINT_SCHEMAS[name],
        (CHECKPOINT_KEYS[name],),
        (),
        policy_version="regulations-checkpoint-v2",
        receipt_only=False,
    )


def checkpoint_policy(name):
    return DatasetPolicy(
        name,
        pa.schema([]),
        (),
        (*CHECKPOINT_FIELDS[name], "checkpoint_empty"),
        policy_version="regulations-checkpoint-v1",
        receipt_only=True,
    )


def write_checkpoint_table(name: str, rows: Iterable[Mapping], destination: Path) -> Path:
    """Validate, sort by identity key, and write one checkpoint table as native Parquet."""
    if name not in CHECKPOINT_SCHEMAS:
        raise ValueError(f"Unknown checkpoint dataset: {name}")
    schema = CHECKPOINT_SCHEMAS[name]
    key_field = CHECKPOINT_KEYS[name]
    expected_fields = set(CHECKPOINT_FIELDS[name])
    seen: set[str] = set()
    keyed: list[tuple[str, dict]] = []
    for row in rows:
        if set(row) - expected_fields:
            raise ValueError(f"{name}: unclassified checkpoint fields")
        identity = row.get(key_field)
        if not isinstance(identity, str) or not identity or identity in seen:
            raise ValueError(f"{name}: checkpoint key is missing or repeated")
        for field in schema:
            value = row.get(field.name)
            if value is None:
                continue
            if pa.types.is_integer(field.type):
                if type(value) is not int:
                    raise ValueError(f"{name}.{field.name}: native integer required")
            elif not isinstance(value, str):
                raise ValueError(f"{name}.{field.name}: native string required")
        seen.add(identity)
        keyed.append((identity, {field.name: row.get(field.name) for field in schema}))
    ordered = [record for _, record in sorted(keyed, key=lambda item: item[0])]
    destination.parent.mkdir(parents=True, exist_ok=True)
    return write_rows(ordered, destination, schema)


def read_checkpoint_table(name: str, paths: Sequence[Path] | Path) -> list[dict]:
    """Read and validate one native Parquet checkpoint table."""
    if name not in CHECKPOINT_SCHEMAS:
        raise ValueError(f"Unknown checkpoint dataset: {name}")
    resolved = (paths,) if isinstance(paths, Path) else tuple(paths)
    if len(resolved) != 1:
        raise ValueError(f"{name}: checkpoint selection requires one Parquet file")
    schema = CHECKPOINT_SCHEMAS[name]
    key_field = CHECKPOINT_KEYS[name]
    rows: list[dict] = []
    seen: set[str] = set()
    with pq.ParquetFile(resolved[0]) as parquet:
        if not parquet.schema_arrow.equals(schema, check_metadata=False):
            raise ValueError(f"{name}: checkpoint schema differs from declared policy")
        for batch in parquet.iter_batches(batch_size=2000):
            for row in batch.to_pylist():
                identity = row.get(key_field)
                if not isinstance(identity, str) or not identity or identity in seen:
                    raise ValueError(f"{name}: malformed or repeated checkpoint identity")
                seen.add(identity)
                rows.append(row)
    return rows


def write_checkpoint(name: str, rows, destination: Path, context: ReceiptContext):
    """Preserve active retries or an explicit empty checkpoint, without subjects."""
    declared = checkpoint_policy(name)

    def records():
        seen = set()
        for ordinal, row in enumerate(rows):
            if set(row) - set(CHECKPOINT_FIELDS[name]):
                raise ValueError(f"{name}: unclassified checkpoint fields")
            identity = row.get(CHECKPOINT_KEYS[name])
            if not isinstance(identity, str) or not identity or identity in seen:
                raise ValueError(f"{name}: checkpoint key is missing or repeated")
            seen.add(identity)
            yield {**row, "checkpoint_empty": False}, replace(context, attempt_id=f"{context.attempt_id}:{ordinal}")
        if not seen:
            yield {"checkpoint_empty": True}, replace(context, attempt_id=f"{context.attempt_id}:empty")

    subject, receipt = write_dataset(records(), destination, declared)
    assert subject is None
    return receipt


def read_checkpoint(name: str, receipt: Path, *, generation_id: str):
    """Restore one selected active retry set; an empty marker retires old failures."""
    rows = []
    seen = set()
    empty = False
    with TemporaryDirectory(prefix="checkpoint-read-") as temporary:
        scoped = select_receipts(receipt, Path(temporary) / "receipts.parquet", dataset=name)
        attempts = list(read_attempts([scoped], checkpoint_policy(name), generation_id=generation_id))
    for attempt in attempts:
        if attempt["outcome"] != "observed":
            raise ValueError("Checkpoint contains an unqualified attempt")
        values = dict(attempt["processing_fields"])
        marker = values.pop("checkpoint_empty", None)
        if marker is True:
            if values or empty:
                raise ValueError("Malformed or repeated empty checkpoint")
            empty = True
            continue
        identity = values.get(CHECKPOINT_KEYS[name])
        if marker is not False or not isinstance(identity, str) or not identity or identity in seen:
            raise ValueError("Malformed or repeated checkpoint identity")
        seen.add(identity)
        rows.append(values)
    if empty and rows or not empty and not rows:
        raise ValueError("Checkpoint is ambiguous or has no empty marker")
    return rows
