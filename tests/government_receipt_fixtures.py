"""Build receipt-era government artifacts for historical-readback tests."""

from __future__ import annotations

import inspect
import json
import re
import shutil
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicy_regs.etl_receipts import (
    RECEIPT_KEY,
    RECEIPT_SCHEMA,
    ReceiptContext,
    combine_receipts,
    failure_receipt,
    observation_receipt,
    open_receipt_writer,
    split_record,
    subject_identity,
)
from spicy_regs.receipt_history import RefusalIdentity, carry_receipt_history, crs_revision_identity_migrations
from spicy_regs.transforms import government_receipts as gr
from spicy_regs.transforms.government_receipts import BUILD_METADATA, POLICIES, _INHERITED, _digest
from spicy_regs.transforms.government_source_shapes import (
    IDENTITY_FIELDS,
    GovernmentShapeError,
    map_subject,
)

_ACTIVE: ContextVar[bool] = ContextVar("government_receipt_fixture", default=False)
REFUSAL_IDENTITIES = {
    dataset: RefusalIdentity(tuple(IDENTITY_FIELDS[dataset]), "raw_record") for dataset in POLICIES
}


def _rows(path: Path):
    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(batch_size=2000):
            yield from batch.to_pylist()


def _empty_observation(dataset: str, digest: str, generation_id: str) -> dict:
    policy = gr.POLICIES[dataset]
    return observation_receipt(
        policy,
        ReceiptContext(
            generation_id,
            dataset + ":empty",
            policy.policy_version,
            [
                {
                    "source_id": "spicy-regs:producer-output:" + dataset,
                    "source_uri": None,
                    "sha256": digest,
                    "locator": None,
                    "body_version": None,
                }
            ],
            {"subject_rows": 0},
        ),
        processing_fields={"raw_record": None},
    )


def attempt(
    dataset: str, raw: dict, ordinal: int, *, generation_id: str, digest: str
) -> tuple[dict | None, dict]:
    """One retained producer row's conversion: its subject (None when refused) and its receipt."""
    policy = gr.POLICIES[dataset]
    witnesses = [
        {
            "source_id": "spicy-regs:producer-output:" + dataset,
            "source_uri": None,
            "sha256": digest,
            "locator": f"row:{ordinal}",
            "body_version": None,
        }
    ]
    mapping_error = None
    subject = None
    try:
        subject = map_subject(dataset, raw, generation_id=generation_id)
        subject_identity(policy, subject)
        if dataset == "crs_reports":
            for column in ("list_witness_json", "detail_witness_json", "detail_attempt_witness_json"):
                if raw.get(column):
                    for witness in json.loads(raw[column]):
                        if not isinstance(witness, dict) or set(witness) != {
                            "source_id", "source_uri", "sha256", "locator", "body_version"
                        }:
                            raise GovernmentShapeError("CRS invalid source witness")
                        if witness not in witnesses:
                            witnesses.append(witness)
    except (GovernmentShapeError, ValueError, TypeError) as error:
        mapping_error = error
    if raw.get("source_capture_sha256") and (
        not isinstance(raw["source_capture_sha256"], str)
        or not re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", raw["source_capture_sha256"])
    ):
        mapping_error = GovernmentShapeError("Invalid retained source capture digest")
    elif raw.get("source_capture_sha256"):
        witnesses.append(
            {
                "source_id": "usaspending:ranking-page",
                "source_uri": None,
                "sha256": raw["source_capture_sha256"],
                "locator": None,
                "body_version": None,
            }
        )
    diagnostics = {"source_qualification": "producer-output; original capture coverage unchanged"}
    if mapping_error is not None or subject is None:
        mapping_error = mapping_error or GovernmentShapeError("No subject")
        context = ReceiptContext(
            generation_id,
            f"{dataset}:{ordinal}",
            policy.policy_version,
            witnesses,
            {**diagnostics, "error_type": type(mapping_error).__name__, "message": str(mapping_error)},
        )
        return None, failure_receipt(policy, context, outcome="refused", raw_fields={"raw_record": raw})
    context = ReceiptContext(generation_id, f"{dataset}:{ordinal}", policy.policy_version, witnesses, diagnostics)
    return split_record(policy, {**subject, "raw_record": raw}, context)


def _write_by_row(retained: Path, subject_path: Path, receipt_path: Path, dataset: str, **context) -> None:
    policy = gr.POLICIES[dataset]
    subjects, receipts, refused = [], [], []
    with (
        pq.ParquetWriter(subject_path, policy.subject_schema, compression="zstd") as subject_writer,
        open_receipt_writer(receipt_path) as receipt_writer,
        TemporaryDirectory(dir=receipt_path.parent) as scratch,
        open_receipt_writer(Path(scratch) / "refused.parquet") as refused_writer,
    ):
        def flush():
            if subjects:
                subject_writer.write_table(pa.Table.from_pylist(subjects, schema=policy.subject_schema))
            if receipts:
                receipt_writer.write_table(pa.Table.from_pylist(receipts, schema=RECEIPT_SCHEMA))
            if refused:
                refused_writer.write_table(pa.Table.from_pylist(refused, schema=RECEIPT_SCHEMA))
            subjects.clear(), receipts.clear(), refused.clear()

        attempted = 0
        for ordinal, raw in enumerate(_rows(retained)):
            attempted += 1
            subject, receipt = attempt(dataset, raw, ordinal, **context)
            if subject is None:
                refused.append(receipt)
            else:
                subjects.append(subject)
                receipts.append(receipt)
            if len(receipts) + len(refused) >= 2000:
                flush()
        if attempted == 0:
            receipts.append(_empty_observation(dataset, context["digest"], context["generation_id"]))
        flush()
        refused_writer.close()
        with pq.ParquetFile(Path(scratch) / "refused.parquet") as late:
            for batch in late.iter_batches(batch_size=2000):
                receipt_writer.write_batch(batch)


def migrate_outputs(
    paths: tuple[Path, ...],
    *,
    generation_id: str | None = None,
    datasets: tuple[str, ...] | None = None,
    evidence=None,
) -> dict[str, Any]:
    """Build receipt-era government subject/receipt pairs for historical tests."""
    if not paths:
        raise ValueError("No government outputs")
    if len({path.parent for path in paths}) != 1:
        raise ValueError("Government family outputs must share a build directory")
    datasets = datasets or tuple(path.stem for path in paths)
    if len(datasets) != len(paths) or len(set(datasets)) != len(datasets):
        raise ValueError("Outputs require distinct declared dataset identities")
    directory = paths[0].parent
    generation_id = generation_id or uuid4().hex
    work = directory / ".government-etl" / generation_id
    if work.exists():
        raise FileExistsError(work)
    work.mkdir(parents=True)
    inputs = directory / ".government-inputs" / generation_id
    inputs.mkdir(parents=True)
    bundles = []
    counts = {}
    for path, dataset in zip(paths, datasets, strict=True):
        policy = gr.POLICIES[dataset]
        retained = inputs / path.name
        shutil.copyfile(path, retained)
        digest = _digest(retained)
        if evidence is not None:
            evidence.retain_file(retained, stage="government-producer-output", dataset=dataset)
        shard = work / dataset
        shard.mkdir()
        subject_path, receipt_path = shard / f"{dataset}.parquet", shard / RECEIPT_KEY
        context = {"generation_id": generation_id, "digest": digest}
        rows = pq.ParquetFile(retained).metadata.num_rows
        _write_by_row(retained, subject_path, receipt_path, dataset, **context)
        with pq.ParquetFile(receipt_path) as receipts:
            refused = sum(
                pc.call_function("sum", [pc.call_function("equal", [batch.column(0), "refused"])]).as_py() or 0
                for batch in receipts.iter_batches(columns=["outcome"])
            )
        if prior := (_INHERITED.get() or {}).get(dataset):
            carry_receipt_history(
                receipt_path,
                [prior],
                shard / "carried.parquet",
                refusal_identities={dataset: REFUSAL_IDENTITIES[dataset]},
                identity_migrations=crs_revision_identity_migrations(
                    policy, lambda raw, dataset=dataset: map_subject(dataset, raw)
                ),
            )
            (shard / "carried.parquet").replace(receipt_path)
        subjects = pq.ParquetFile(subject_path).metadata.num_rows
        bundles.append((path, subject_path, receipt_path))
        counts[dataset] = {"inputs": rows, "subjects": subjects, "refused": refused}
    combined = combine_receipts([bundle[2] for bundle in bundles], work / RECEIPT_KEY)
    if any(value["refused"] for value in counts.values()):
        (work / "refusal-summary.json").write_text(json.dumps(counts, indent=2) + "\n")
        raise GovernmentShapeError(f"Government conversion refused inputs; preserved candidate at {work}")
    for original, subject, _ in bundles:
        staged = original.with_name("." + original.name + ".native")
        shutil.copyfile(subject, staged)
        staged.replace(original)
    receipt_path = directory / RECEIPT_KEY
    shutil.copyfile(combined, receipt_path)
    metadata = {
        "generation_id": generation_id,
        "receipt_path": str(receipt_path.resolve()),
        "receipt_sha256": _digest(receipt_path),
        "subjects": {
            dataset: {"path": str(p.resolve()), "sha256": _digest(p)}
            for dataset, p in zip(datasets, paths, strict=True)
        },
        "counts": counts,
    }
    (directory / BUILD_METADATA).write_text(json.dumps(metadata, indent=2) + "\n")
    shutil.rmtree(work)
    return metadata


def generation_receipt_args(paths: tuple[Path, ...]) -> dict[str, Any]:
    """Arguments forwarded unchanged to the shared generation writer."""
    directory = paths[0].parent
    metadata = json.loads((directory / BUILD_METADATA).read_text())
    for path in paths:
        if metadata["subjects"][path.stem]["sha256"] != _digest(path):
            raise ValueError("Government subject changed after receipt validation")
    receipts = Path(metadata["receipt_path"])
    if _digest(receipts) != metadata["receipt_sha256"]:
        raise ValueError("Government receipts changed after validation")
    return {
        "receipt_path": receipts,
        "receipt_policies": [POLICIES[path.stem] for path in paths],
        "receipt_generation_id": metadata["generation_id"],
    }


def receipt_builder(function=None, *, output_argument: str | None = None, dataset: str | None = None):
    """Adopt actual producers; nested family builders share the outer conversion."""

    def decorate(builder):
        signature = inspect.signature(builder)

        @wraps(builder)
        def build(*args, **kwargs):
            if _ACTIVE.get():
                return builder(*args, **kwargs)
            generation_id = kwargs.pop("receipt_generation_id", None)
            bound = signature.bind(*args, **kwargs)
            owner = bound.arguments.get("self")
            generation_id = generation_id or getattr(owner, "receipt_generation_id", None)
            evidence = bound.arguments.get("evidence") or getattr(owner, "source_evidence", None)
            token = _ACTIVE.set(True)
            inherited_token = _INHERITED.set({})
            try:
                result = builder(*args, **kwargs)
                paths = (
                    (Path(bound.arguments[output_argument]),)
                    if output_argument
                    else result
                    if isinstance(result, tuple)
                    else (result,)
                )
                migrate_outputs(
                    tuple(Path(path) for path in paths),
                    generation_id=generation_id,
                    datasets=(dataset,) if dataset else None,
                    evidence=evidence,
                )
                return result
            finally:
                _ACTIVE.reset(token)
                _INHERITED.reset(inherited_token)

        return build

    return decorate(function) if function is not None else decorate
