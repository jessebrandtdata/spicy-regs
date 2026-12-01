"""Native regulatory file generations and generation-bound retry checkpoints."""

from __future__ import annotations

import os
import shutil

from loguru import logger
import pyarrow.parquet as pq
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.sources import publication, r2
from spicy_regs.selected_generations import SelectedInputs, SelectedDataset, remember_selection
from spicy_regs.transforms.regulations_checkpoints import (
    CHECKPOINT_SCHEMAS,
    read_checkpoint,
    read_checkpoint_table,
    write_checkpoint_table,
)
from spicy_regs.transforms.regulations_receipts import ReceiptInput, materialize_internal


def restore_dataset(root: Path, dataset: str, destination: Path, *, index=None, inputs=None) -> bool:
    """Restore only an explicitly selected native generation, never a loose file."""
    from spicy_regs.subject_catalog import retired_receipt_datasets
    from spicy_regs.transforms.regulations_shape import published_as_source

    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root, prefix='.selected-') as temporary:
        inputs = inputs or SelectedInputs(root, temporary, index=index, public_url=None if index is not None else '')
        selected = inputs.select(dataset)
        if selected is None:
            return False
        if dataset in retired_receipt_datasets():
            published_as_source(dataset, selected.subjects, destination)
            return True
        receipts = selected.required_receipts("the regulatory restore")
        materialize_internal(ReceiptInput(dataset, selected.subjects, receipts, selected.generation_id),
                             destination, bulk=True)
        return True


def _publish(directory, *, inputs, added_tables: frozenset[str] = frozenset()):
    if inputs is None or inputs.index is None:
        raise ValueError('Publication requires the captured native input selection used by this build')
    r2.require_credentials('Regulatory generation publication')
    return publication.publish_generation(
        directory, client=r2.get_r2_client(), bucket=os.getenv('R2_BUCKET_NAME', 'spicy-regs'),
        prior_index=inputs.index, added_tables=added_tables)


def _remember(root, datasets, directory, *, inputs=None, published=None):
    """Select what this write built for the rest of the run, without receipts."""
    selections = []
    for dataset in datasets:
        subject = directory / (dataset + '.parquet')
        selections.append(SelectedDataset(dataset, (subject,) if subject.exists() else (), None, None))
    remember_selection(root, selections)
    if inputs is not None:
        inputs.cache.update({selected.dataset: selected for selected in selections})
        if published is not None:
            from copy import deepcopy
            inputs.index = deepcopy(inputs.index)
            for dataset in datasets:
                # Advance only families this write committed, preserving the
                # prior selections actually read for all other datasets.
                owner = (publication.table_owner(published, dataset + '.parquet') or (None,))[0]
                if owner is None:
                    raise ValueError('Published dataset is absent from its receipt family')
                inputs.index['families'][owner] = published['families'][owner]


def finish_dataset(
    root: Path,
    dataset: str,
    source: Path,
    *,
    publish: bool,
    inputs=None,
):
    """Build and optionally publish one retired-receipts regulatory dataset."""
    from spicy_regs import etl_bulk
    from spicy_regs.regulations_source_pointers import carry_detail_links
    from spicy_regs.schemas.regulations_original import DETAIL_TABLES
    from spicy_regs.subject_catalog import retired_receipt_datasets
    from spicy_regs.transforms.regulations_receipts import CARRY_DATASETS, policy, write_held_dataset
    from spicy_regs.transforms.regulations_shape import _own_metadata

    if dataset not in retired_receipt_datasets():
        raise ValueError(f'{dataset}: ETL receipts must be retired before publishing without receipts')
    if publish and (inputs is None or inputs.index is None):
        raise ValueError('Publication requires the captured native input selection used by this build')
    index = inputs.index if inputs is not None and inputs.index is not None else publication.empty_index()
    owner = publication.table_owner(index, dataset + ".parquet")
    family = owner[0] if owner else dataset.replace("_", "-")
    directory = root / "generations" / uuid4().hex

    declared = policy(dataset)
    kept_metadata = _own_metadata(pq.read_schema(source))
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root, prefix='.retired-write-') as temporary:
        work = Path(temporary)
        subjects, receipts = write_held_dataset(
            dataset, source, work / 'check', generation_id=uuid4().hex,
            bulk=True, validate=False, subject_metadata=kept_metadata or None,
        )
        if dataset not in CARRY_DATASETS:
            _refuse_refusals(dataset, receipts)
        rows = pq.ParquetFile(subjects).metadata.num_rows
        if pq.ParquetFile(source).metadata.num_rows != rows:
            raise ValueError(f'{dataset}: native conversion refused; checkpoint remains unadvanced')
        if declared.identity_fields:
            quoted = [f'"{field}"' for field in declared.identity_fields]
            not_null = " AND ".join(f"{col} IS NOT NULL" for col in quoted)
            key = quoted[0] if len(quoted) == 1 else f"({', '.join(quoted)})"
            with etl_bulk.bulk_connection() as (con, _):
                non_null, distinct = con.execute(
                    f"SELECT COUNT(*), COUNT(DISTINCT {key}) FROM read_parquet({etl_bulk._literal(str(subjects))}) WHERE {not_null}"
                ).fetchone()
            if non_null != rows or distinct != rows:
                raise ValueError(
                    f'{dataset}: identity constraint violated ({rows} rows, {non_null} non-null, {distinct} distinct)'
                )
        if dataset in DETAIL_TABLES:
            selected = inputs or SelectedInputs(root, work / "prior", public_url="")
            if (prior := selected.select(dataset)) is not None:
                if len(prior.subjects) != 1:
                    raise ValueError(f'{dataset}: detail link carry requires one selected member')
                subjects = carry_detail_links(
                    subjects, prior.subjects[0], declared.subject_schema,
                    identity=declared.identity_fields[0], target=work / f'{dataset}.parquet',
                )
        build_generation(
            directory, family=family, files=[subjects], expected_keys=[dataset + ".parquet"],
            schemas={dataset: described_schema(declared.subject_schema)}, publication_status="complete-family",
        )
    return _seal(root, dataset, directory, publish=publish, inputs=inputs)


def _refuse_refusals(dataset: str, receipts: Path) -> None:
    """Stop the write when a receipts file records a refused or failed conversion; the checkpoint stays put."""
    for batch in pq.ParquetFile(receipts).iter_batches(columns=['outcome']):
        if any(value in {'refused', 'error'} for value in batch.column(0).to_pylist()):
            raise ValueError(f'{dataset}: native conversion refused; checkpoint remains unadvanced')


def _seal(root, dataset, directory, *, publish, inputs):
    """Publish (when asked) and remember a built receipts-free generation of one dataset."""
    published = _publish(directory, inputs=inputs) if publish else None
    _remember(root, [dataset], directory, inputs=inputs, published=published)
    shutil.copyfile(directory / (dataset + ".parquet"), root / (dataset + ".parquet"))
    return directory / (dataset + ".parquet")


def finish_attribute_dataset(root: Path, dataset: str, fresh: Path, *, publish: bool, inputs):
    """Upsert the day's attribute rows (``fresh``, in the contract's columns) over the selected native table.

    The day's rows are converted through ``write_held_dataset`` in a scratch directory only to enforce
    refusal checks (without emitting receipts). Rows untouched by the current batch are carried directly
    from the selected prior table via ``upsert_subjects``, and the published generation omits receipts.
    """
    from spicy_regs.native_merge import upsert_subjects
    from spicy_regs.native_types import described_schema
    from spicy_regs.regulations_source_pointers import align_legacy_prior, carry_detail_links, legacy_schema
    from spicy_regs.schemas.regulations_original import DETAIL_TABLES
    from spicy_regs.subject_catalog import retired_receipt_datasets
    from spicy_regs.transforms.regulations_receipts import ATTRIBUTE_DATASETS, policy, write_held_dataset

    if dataset not in ATTRIBUTE_DATASETS:
        raise ValueError('Attribute upsert requires an attribute dataset')
    if dataset not in retired_receipt_datasets():
        raise ValueError(f'{dataset}: ETL receipts must be retired before publishing without receipts')
    if publish and (inputs is None or inputs.index is None):
        raise ValueError('Publication requires the captured native input selection used by this build')
    declared = policy(dataset)
    prior = inputs.select(dataset)
    if prior is None or len(prior.subjects) != 1:
        raise ValueError(f'{dataset}: the selected native table is required to upsert the day\'s rows')
    prior_path = prior.subjects[0]
    selected_schema = pq.read_schema(prior_path)
    if not selected_schema.equals(declared.subject_schema) and not (
        dataset in DETAIL_TABLES and selected_schema.equals(legacy_schema(declared.subject_schema))
    ):
        raise ValueError(f'{dataset}: the selected native table has another schema than its policy; convert it first')
    index = inputs.index if inputs.index is not None else publication.empty_index()
    owner = publication.table_owner(index, dataset + ".parquet")
    family = owner[0] if owner else dataset.replace("_", "-")
    directory = root / "generations" / uuid4().hex
    generation = uuid4().hex
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root, prefix='.attribute-merge-') as temporary:
        work = Path(temporary)
        fresh_subjects, fresh_receipts = write_held_dataset(
            dataset, fresh, work / 'fresh', generation_id=generation, bulk=True, validate=False
        )
        _refuse_refusals(dataset, fresh_receipts)
        if dataset in DETAIL_TABLES:
            fresh_subjects = carry_detail_links(
                fresh_subjects, prior_path, declared.subject_schema,
                identity=declared.identity_fields[0], target=work / "selected-source-links.parquet",
            )
            prior_path = align_legacy_prior(prior_path, work / "legacy-prior.parquet", declared.subject_schema)
        merged = upsert_subjects(declared.subject_schema, identity=declared.identity_fields, fresh=fresh_subjects,
                                 prior=prior_path, order_by=declared.identity_fields, subjects=work / f'{dataset}.parquet')
        logger.info('{}: {:,} rows kept, {:,} replaced, {:,} added', dataset, merged.kept, merged.replaced, merged.added)
        build_generation(
            directory, family=family, files=[merged.subjects], expected_keys=[dataset + ".parquet"],
            schemas={dataset: described_schema(declared.subject_schema)}, publication_status="complete-family")
    return _seal(root, dataset, directory, publish=publish, inputs=inputs)


_CHECKPOINT_TABLES = frozenset(f"{name}.parquet" for name in CHECKPOINT_SCHEMAS)


def restore_checkpoint(root: Path, dataset: str, *, index=None, inputs=None) -> list[dict]:
    if dataset not in CHECKPOINT_SCHEMAS:
        raise ValueError(f"Unknown checkpoint dataset: {dataset}")
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root, prefix='.checkpoint-') as temporary:
        inputs = inputs or SelectedInputs(root, temporary, index=index, public_url=None if index is not None else '')
        selected = inputs.select(dataset)
        if selected is None:
            return []
        if selected.subjects:
            return read_checkpoint_table(dataset, selected.subjects)
        receipts = selected.required_receipts('the checkpoint reader')
        if selected.generation_id is None:
            raise ValueError(f"{dataset}: checkpoint receipt selection lacks a generation id")
        return read_checkpoint(dataset, receipts, generation_id=selected.generation_id)


def finish_checkpoints(root: Path, checkpoints: dict[str, list[dict]], *, publish: bool, inputs=None):
    """Commit complete retry sets together as native Parquet tables without per-row receipts."""
    if publish and (inputs is None or inputs.index is None):
        raise ValueError('Publication requires the captured native input selection used by this build')
    if set(checkpoints) != set(CHECKPOINT_SCHEMAS):
        raise ValueError(f"Complete regulatory checkpoint family requires {sorted(CHECKPOINT_SCHEMAS)}")
    root.mkdir(parents=True, exist_ok=True)
    generation = uuid4().hex
    directory = root / "generations" / generation
    with TemporaryDirectory(dir=root, prefix=".checkpoints-") as temp:
        work = Path(temp)
        failed_keys_path = write_checkpoint_table(
            "failed_keys", checkpoints["failed_keys"], work / "failed_keys.parquet"
        )
        pending_path = write_checkpoint_table(
            "pending_comment_text", checkpoints["pending_comment_text"], work / "pending_comment_text.parquet"
        )
        build_generation(
            directory,
            family="regulatory-checkpoints",
            files=[failed_keys_path, pending_path],
            expected_keys=["failed_keys.parquet", "pending_comment_text.parquet"],
            schemas={name: described_schema(schema) for name, schema in CHECKPOINT_SCHEMAS.items()},
            publication_status="complete-family",
        )
    published = _publish(directory, inputs=inputs, added_tables=_CHECKPOINT_TABLES) if publish else None
    _remember(root, list(checkpoints), directory, inputs=inputs, published=published)
    return directory
