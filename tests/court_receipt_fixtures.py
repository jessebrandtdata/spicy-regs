"""Test-only builders for receipt-era court artifacts in historical-readback tests."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.court_receipts import POLICIES
from spicy_regs.court_subjects import REFUSED, SUBJECT_SCHEMAS, normalize_court_row, pdf_failure
from spicy_regs.etl_receipts import (
    RECEIPT_SCHEMA,
    ReceiptContext,
    combine_receipts,
    failure_receipt,
    open_receipt_writer,
    read_with_receipts,
    select_receipts,
    selected_subject_policy,
    split_record,
    validate_receipt_bundle,
    write_dataset,
)


def unretire(monkeypatch, *datasets):
    """Replay behavior from before a historical receipt policy was retired."""
    from spicy_regs import subject_catalog

    old = subject_catalog.retired_receipt_datasets() - set(datasets)
    monkeypatch.setattr(subject_catalog, "retired_receipt_datasets", lambda: old)


def unretire_clusters(monkeypatch):
    """Run court-opinion-clusters under its earlier courts/1 receipt policy for historical readback tests."""
    from spicy_regs import court_receipts, court_subjects, data_dictionary, etl_policy_registry, subject_catalog
    from spicy_regs.policy_migrations import earlier_policy

    earlier = earlier_policy("court_opinion_clusters", "courts/1")
    retired = subject_catalog.retired_receipt_datasets()
    orig_policies = subject_catalog.policies()
    patched_policies = {**orig_policies, "court_opinion_clusters": earlier}
    monkeypatch.setattr(subject_catalog, "retired_receipt_datasets", lambda: retired - {"court_opinion_clusters"})
    monkeypatch.setitem(court_subjects.SUBJECT_SCHEMAS, "court_opinion_clusters", earlier.subject_schema)
    monkeypatch.setitem(court_subjects.POLICY_VERSIONS, "court_opinion_clusters", earlier.policy_version)
    monkeypatch.setitem(court_subjects.RECEIPT_FIELDS, "court_opinion_clusters", tuple(earlier.receipt_fields))
    monkeypatch.setitem(court_receipts.POLICIES, "court_opinion_clusters", earlier)
    monkeypatch.setattr(etl_policy_registry, "installed_policies", lambda: patched_policies)
    monkeypatch.setattr(subject_catalog, "policies", lambda: patched_policies)
    monkeypatch.setattr(data_dictionary, "subject_policies", lambda: patched_policies)


def _mapped(dataset: str, raw: Mapping) -> dict:
    mapped = normalize_court_row(dataset, raw)
    reason = pdf_failure(mapped) if dataset == "court_opinion_pdf_extractions" else None
    if reason:
        raise ValueError(f"Opinion body unavailable: {reason}")
    return mapped


def write_court_rows(
    dataset: str,
    rows: Iterable[Mapping],
    output_dir: Path,
    *,
    witnesses: Sequence[Mapping],
    generation_id: str | None = None,
    processor: str = "spicy_regs/courts/1",
    diagnostics: Mapping | None = None,
    attempt_prefix: str = "row",
) -> Path:
    policy = POLICIES[dataset]
    generation_id = generation_id or uuid4().hex
    output_dir.mkdir(parents=True, exist_ok=True)
    bundle = output_dir / ".court-etl" / uuid4().hex
    bundle.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".court-failures-", dir=output_dir) as temporary:
        failures_path = Path(temporary) / "etl_receipts.parquet"
        with open_receipt_writer(failures_path) as writer:
            failures = []

            def records():
                for ordinal, raw in enumerate(rows):
                    context = ReceiptContext(
                        generation_id,
                        f"{dataset}:{attempt_prefix}:{ordinal}",
                        processor,
                        [dict(w) for w in witnesses],
                        diagnostics or {},
                    )
                    try:
                        mapped = _mapped(dataset, raw)
                        split_record(policy, mapped, context)
                    except REFUSED as error:
                        failed = replace(
                            context,
                            diagnostics={**context.diagnostics, "error_type": type(error).__name__, "error": str(error)},
                        )
                        failures.append(
                            failure_receipt(policy, failed, outcome="refused", raw_fields={"raw_source_record": dict(raw)})
                        )
                    else:
                        yield mapped, context
                if failures:
                    writer.write_table(pa.Table.from_pylist(failures, schema=RECEIPT_SCHEMA))
                writer.close()

            def failure_rows():
                with pq.ParquetFile(failures_path) as parquet:
                    for batch in parquet.iter_batches(batch_size=2000):
                        yield from batch.to_pylist()

            subject, receipt = write_dataset(records(), bundle, policy, failures=failure_rows(), validate=False)
    assert subject is not None
    validate_receipt_bundle({dataset: [subject]}, [receipt], [policy], generation_id=generation_id)
    (bundle / "court-build.json").write_text(json.dumps({"generation_id": generation_id, "dataset": dataset}) + "\n")
    public = output_dir / (dataset + ".parquet")
    pointer = output_dir / ("." + dataset + "." + uuid4().hex + ".partial")
    try:
        pointer.symlink_to(os.path.relpath(subject, output_dir))
        pointer.replace(public)
    finally:
        pointer.unlink(missing_ok=True)
    return public.resolve()


def local_receipt_selection(path: Path) -> tuple[Path, str]:
    bundle = path.resolve().parent
    descriptor = bundle / "court-build.json"
    if not descriptor.exists() or not (bundle / "etl_receipts.parquet").is_file():
        raise ValueError(f"Court subject has no selected receipt bundle: {path}")
    values = json.loads(descriptor.read_text())
    if values["dataset"] != path.resolve().stem:
        raise ValueError("Court receipt bundle names another dataset")
    return bundle / "etl_receipts.parquet", values["generation_id"]


def read_court_rows(
    path: Path, *, dataset: str, receipt_path: Path | None = None, generation_id: str | None = None
) -> Iterable[dict]:
    selected_policy = selected_subject_policy(POLICIES[dataset], [path])
    if receipt_path is None:
        receipt_path, generation_id = local_receipt_selection(path)
    if generation_id is None:
        raise ValueError("Court internal read requires the selected receipt generation")
    with TemporaryDirectory(prefix="court-read-") as temporary:
        selected = select_receipts(receipt_path, Path(temporary) / "etl_receipts.parquet", dataset=dataset)
        yield from read_with_receipts([path], [selected], selected_policy, generation_id=generation_id)


def build_court_generation(
    directory: Path,
    *,
    family: str,
    files: Sequence[Path],
    extra_snapshot_families: Sequence[str] = (),
    **kwargs,
):
    from spicy_regs.generations import build_generation
    from spicy_regs.native_types import described_schema

    selections = [local_receipt_selection(path) for path in files]
    ids = {generation for _, generation in selections}
    assert len(ids) == 1
    out = files[0].parent / ".court-etl" / uuid4().hex
    out.mkdir(parents=True)
    receipt = combine_receipts([path for path, _ in selections], out / "etl_receipts.parquet")
    schemas = {path.stem: described_schema(SUBJECT_SCHEMAS[path.stem]) for path in files}
    return build_generation(
        directory,
        family=family,
        files=files,
        expected_keys=[path.name for path in files],
        schemas=schemas,
        extra_snapshot_families=extra_snapshot_families,
        receipt_path=receipt,
        receipt_policies=[POLICIES[path.stem] for path in files],
        receipt_generation_id=ids.pop(),
        adopt_owned_receipt=True,
        **kwargs,
    )
