"""Test-only builders for legacy receipt-era regulatory artifacts and retry checkpoints."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from spicy_regs.etl_receipts import ReceiptContext, combine_receipts, write_dataset
from spicy_regs.generations import build_generation
from spicy_regs.transforms.regulations_checkpoints import CHECKPOINT_FIELDS, CHECKPOINT_KEYS, checkpoint_policy
from spicy_regs.transforms.regulations_receipts import policy, write_held_dataset
from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS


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
                bulk=True,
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
