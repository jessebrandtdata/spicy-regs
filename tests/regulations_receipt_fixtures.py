"""Test-only builders for legacy receipt-era regulatory artifacts and retry checkpoints."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from spicy_regs.etl_receipts import ReceiptContext, combine_receipts, exact_json, selected_subject_policy, write_dataset
from spicy_regs.generations import build_generation
from spicy_regs.transforms.regulations_checkpoints import CHECKPOINT_FIELDS, CHECKPOINT_KEYS, checkpoint_policy
from spicy_regs.transforms.regulations_receipts import (
    ReceiptInput,
    _processor_input,
    _qualified_rows,
    policy,
    write_records,
)
from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS


def read_internal(selected: ReceiptInput) -> Iterable[dict]:
    """Read exact retained processor inputs for historical-readback tests."""
    admitted = selected_subject_policy(policy(selected.dataset), selected.subjects)
    for row in _qualified_rows(selected):
        yield _processor_input(selected.dataset, row, selected=admitted)


def _stamp_subject_metadata(subject: Path, subject_metadata: Mapping[str, str]) -> None:
    source = pq.ParquetFile(subject)
    schema = source.schema_arrow.with_metadata(
        {**(source.schema_arrow.metadata or {}), **{k.encode("utf-8"): v.encode("utf-8") for k, v in subject_metadata.items()}}
    )
    staged = subject.with_name(f".{subject.name}.meta")
    with pq.ParquetWriter(staged, schema, compression="zstd") as writer:
        for index in range(source.metadata.num_row_groups):
            group = source.read_row_group(index).replace_schema_metadata(schema.metadata)
            writer.write_table(group, row_group_size=max(group.num_rows, 1))
    staged.replace(subject)


def write_held_dataset(
    dataset: str,
    source: Path,
    destination: Path,
    *,
    generation_id: str,
    processor: str = "spicy-regs:regulations-native-v1",
    witnesses: Sequence[Mapping] = (),
    include_source_witness: bool = True,
    prior_receipts: Sequence[Path] = (),
    bulk: bool = False,
    validate: bool = True,
    subject_metadata: Mapping[str, str] | None = None,
) -> tuple[Path, Path]:
    """Build a legacy receipted regulatory dataset from held Parquet rows for tests."""
    del bulk
    parquet = pq.ParquetFile(source)
    metadata = {key.decode("utf-8"): value for key, value in (parquet.schema_arrow.metadata or {}).items()}

    def records():
        ordinal = 0
        for batch in parquet.iter_batches(batch_size=2000):
            for row in batch.to_pylist():
                witness = {
                    "source_id": f"retained:{dataset}",
                    "source_uri": None,
                    "sha256": sha256(exact_json(row).encode()).hexdigest(),
                    "locator": ("receipt.values.raw_source_record (canonical exact_json)" if dataset == "comments" else
                                "receipt.values.raw_conversion_inputs (canonical exact_json)"),
                    "body_version": None,
                }
                context = ReceiptContext(
                    generation_id,
                    f"{dataset}:row:{ordinal}",
                    processor,
                    ([witness] if include_source_witness else []) + list(witnesses),
                    {"output_row_ordinal": ordinal} if not include_source_witness else {},
                )
                yield row, context
                ordinal += 1

    input_witness = {
        "source_id": f"retained:{dataset}",
        "source_uri": None,
        "sha256": sha256(exact_json(metadata).encode()).hexdigest(),
        "locator": "receipt.values.input_metadata (canonical exact_json)",
        "body_version": None,
    }
    observed = ReceiptContext(
        generation_id,
        f"{dataset}:input-file",
        processor,
        ([input_witness] if include_source_witness else []) + list(witnesses),
        {"kind": "input_file_metadata", "rows": parquet.metadata.num_rows},
    )
    subject, receipts = write_records(
        dataset, records(), destination, input_metadata=metadata, observation_context=observed,
        validate=validate and not prior_receipts,
    )
    if prior_receipts:
        from spicy_regs.etl_receipts import select_receipts, validate_receipt_bundle
        from spicy_regs.receipt_history import RefusalIdentity, carry_receipt_history
        from spicy_regs.transforms.regulations_shape import IDENTITIES

        with TemporaryDirectory(prefix=".regulatory-carry-", dir=receipts.parent) as temporary:
            work = Path(temporary)
            scoped = [select_receipts(path, work / f"prior-{i}.parquet", dataset=dataset)
                      for i, path in enumerate(prior_receipts)]
            carried = carry_receipt_history(
                receipts, scoped, work / "carried.parquet",
                refusal_identities={dataset: RefusalIdentity(IDENTITIES[dataset], "raw_conversion_inputs")},
            )
            carried.replace(receipts)
        if validate:
            validate_receipt_bundle({dataset: [subject]}, [receipts], [policy(dataset)], generation_id=generation_id)
    if subject_metadata:
        _stamp_subject_metadata(subject, subject_metadata)
    return subject, receipts


def write_v1_checkpoint(name: str, rows: Iterable[Mapping], destination: Path, context: ReceiptContext) -> Path:
    """Build a legacy v1 receipt-era regulatory retry checkpoint for cutover and recovery tests."""
    declared = checkpoint_policy(name)

    def records():
        seen: set[str] = set()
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


def build_local_generation(
    sources: Mapping[str, Path],
    destination: Path,
    *,
    generation_id: str,
    family: str = "regulations",
    publication_status: str = "local-partial",
    witnesses: Sequence[Mapping] = (),
    include_source_witness: bool = True,
    prior_receipts: Mapping[str, Sequence[Path]] | None = None,
):
    """Build a legacy receipted local regulatory generation for historical restore/admission tests."""
    from rulespec_artifacts import publish_directory_no_replace

    if not sources or not set(sources) <= set(SOURCE_COLUMNS):
        raise ValueError("Explicit assigned regulations datasets are required")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="regulations-native-", dir=destination.parent) as temp:
        work = Path(temp)
        subjects = []
        receipts = []
        for name, source in sources.items():
            subject, receipt = write_held_dataset(
                name,
                source,
                work / name,
                generation_id=generation_id,
                witnesses=witnesses,
                include_source_witness=include_source_witness,
                prior_receipts=(prior_receipts or {}).get(name, ()),
                validate=False,
            )
            subjects.append(subject)
            receipts.append(receipt)
        shared = combine_receipts(receipts, work / "etl_receipts.parquet")
        artifact = build_generation(
            work / "generation",
            family=family,
            files=subjects,
            expected_keys=[p.name for p in subjects],
            publication_status=publication_status,
            receipt_path=shared,
            receipt_policies=[policy(n) for n in sources],
            receipt_generation_id=generation_id,
        )
        publish_directory_no_replace(work / "generation", destination)
        return artifact
