"""Scheduled table writers with exact, selected-generation processing priors.

When a selected generation still carries receipts, the builder restores its
processing fields in private working files.
"""

from __future__ import annotations

import inspect
import os
import json
import shutil
from pathlib import Path
from typing import ClassVar

import pyarrow.parquet as pq

from spicy_regs.congress_subjects import INPUT_COLUMNS as CONGRESS
from spicy_regs.congress_receipts import (
    policy as congress_policy,
    restore_processing_input,
)
from spicy_regs.etl_receipts import (
    combine_receipts, read_with_receipts, select_pinned_receipts, validate_receipt_bundle, selected_subject_policy,
)
from spicy_regs.legislative_documents import field_registry
from spicy_regs.legislative_receipts import (
    FILE_STATES,
    policy as legislative_policy,
    input_policy as legislative_input_policy,
    restore_prior,
)
from spicy_regs.native_types import described_schema
from spicy_regs.phase_log import phase_log
from spicy_regs.policy_migrations import REPLAYS, PriorReplayRequired, dropped_replay_rows, replay_reason
from spicy_regs.navigation_read_outcomes import (
    POLICIES as NAVIGATION_OUTCOME_POLICIES,
    READ_TABLES,
    FILE_CHECKPOINTS,
    FILE_TABLES,
    family_tables,
    write_recorded_outcome_tables,
)
from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS as REGULATIONS
from spicy_regs.transforms.fec_identity_receipts import dataset_policy as fec_policy
from spicy_regs.transforms.fec_identity_context_fields import REGISTRY as FEC
from spicy_regs.transforms.regulations_receipts import (
    BATCH_RESTORE_DATASETS,
    ReceiptInput,
    materialize_internal,
    policy as regulations_policy,
)


def dataset_policy(name):
    if name in CONGRESS:
        return congress_policy(name)
    if name in field_registry():
        return legislative_policy(name)
    if name in REGULATIONS:
        return regulations_policy(name)
    if name in FEC:
        return fec_policy(name)
    raise ValueError(f"No coordinated processing reader for {name}")


class SelectedPriors:
    """Capture one publication index and fetch only its pinned subject/receipt pairs."""

    def __init__(self, directory, *, index=None, public_url=None, root=None, ranged=frozenset(), last_receipts=frozenset()):
        """``ranged`` names the Congress datasets whose receipts may be read by row group (``SelectedInputs.select``):
        another family's soft inputs, each read for its own rows. A family's own priors read many datasets of one
        member, so they fetch it whole once, verify its SHA-256, and then read each dataset's row groups alone."""
        from spicy_regs.selected_generations import SelectedInputs

        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.selected = SelectedInputs(
            root or self.directory, self.directory / "native", index=index, public_url=public_url
        )
        from spicy_regs.congress_subjects import PROMOTED
        from spicy_regs.congress_tables import BILL_TABLES as CONGRESS_BILLS
        from spicy_regs.legislative_tables import BILL_TABLES as LEGISLATIVE_BILLS
        from spicy_regs.subject_catalog import retired_receipt_datasets

        # Restore receipt-era fields once to seed promoted Congress columns, legislative checkpoints,
        # and amendments' checked_through footer (congress_tables).
        bill_priors = CONGRESS_BILLS | LEGISLATIVE_BILLS | FILE_CHECKPOINTS.keys()
        self.last_receipts = (
            frozenset(PROMOTED) | frozenset({"amendments"}) | last_receipts | bill_priors
        ) & retired_receipt_datasets()
        self.ranged = (
            frozenset(ranged) | ((frozenset(PROMOTED) | frozenset({"amendments"})) & self.last_receipts)
        ) & set(CONGRESS)
        self.restored = {}
        self.selections = {}
        self.scoped = {}
        self.processing_members = {}
        #: dataset -> metadata for untouched historical partitions carried directly in native form.
        self.carried_partitions = {}
        #: dataset -> (subjects, scoped receipts, generation, policy version, reason) of a replay-required prior.
        self.replaced = {}

    def select(self, dataset):
        """The selection of ``dataset``, read as this reader reads it (:attr:`ranged`, :attr:`last_receipts`)."""
        from spicy_regs.subject_catalog import retired_receipt_datasets

        if dataset in READ_TABLES and dataset in retired_receipt_datasets():
            if dataset not in self.selected.local:
                outcome = self.selected.select(READ_TABLES[dataset])
                if outcome is not None:
                    return outcome
            return self.selected.select(dataset, last_receipts=True)
        if dataset in FILE_CHECKPOINTS and dataset in self.last_receipts:
            selection = self.selected.select(dataset, last_receipts=True)
            if selection is not None and (selection.checkpoints or selection.receipts is not None):
                return selection
            outcome_table = FILE_CHECKPOINTS[dataset]
            if self.selected.index is not None or outcome_table in self.selected.local:
                outcomes = self.selected.select(outcome_table, last_receipts=True)
                if outcomes is not None and outcomes.receipts is None:
                    return outcomes
            return selection if selection is not None else self.selected.select(outcome_table)
        return self.selected.select(
            dataset, ranged=dataset in self.ranged, last_receipts=dataset in self.last_receipts
        )

    def get(self, dataset):
        if dataset in self.carried_partitions:
            raise ValueError(f"{dataset}: partial partition restore already selected; cannot serve full dataset")
        if dataset in self.restored:
            return self._get(dataset)
        with phase_log("prior-restore", dataset=dataset):
            return self._get(dataset)

    def _get(self, dataset):
        if dataset in self.restored:
            if self.restored[dataset] is not None:
                self.select(dataset)
                self._check_processing(dataset)
            return self.restored[dataset]
        selected_policy = dataset_policy(dataset)
        with phase_log("prior-select", dataset=dataset):
            selection = self.select(dataset)
        if selection is None:
            self.restored[dataset] = None
            return None
        subjects, receipt_path, generation = list(selection.subjects), selection.receipts, selection.generation_id
        if receipt_path is None:
            return self._published(dataset, subjects, checkpoints=selection.checkpoints)
        if dataset in field_registry():
            selected_policy = legislative_input_policy(dataset, subjects)
        directory = self.directory / dataset
        directory.mkdir()
        # A ranged read already wrote exactly this dataset's receipts, in source order, through the same selector.
        # A whole member is pinned, so each dataset reads its own row groups, not all of a family's receipts.
        with phase_log("prior-scope", dataset=dataset, ranged=dataset in self.selected.ranged):
            scoped = (receipt_path if dataset in self.selected.ranged
                      else select_pinned_receipts(receipt_path, directory / "scoped.parquet", dataset=dataset))
        selected_policy = selected_subject_policy(selected_policy, subjects)
        if (reason := replay_reason(selected_policy)) is not None:
            # Never restored or carried: the builder rebuilds these rows from originals, and the rollup retains
            # this exact pair as evidence first (``retain_replaced_priors``).
            self.replaced[dataset] = (tuple(subjects), scoped, generation, selected_policy.policy_version, reason)
            self.restored[dataset] = None
            return None
        # The regulatory restore below admits the pair itself: complete admission in
        # regulations_bulk._materialize_selected, or the full read_with_receipts pass in _qualified_rows.
        if dataset in CONGRESS or dataset in FEC:
            with phase_log("prior-admit", dataset=dataset):
                validate_receipt_bundle({dataset: subjects}, [scoped], [selected_policy], generation_id=generation)
        self.selections[dataset] = (subjects, receipt_path, generation)
        self.scoped[dataset] = scoped
        output = directory / "processing" / (dataset + ".parquet")
        if dataset in CONGRESS:
            output.parent.mkdir(parents=True, exist_ok=True)
            with phase_log("prior-restore-input", dataset=dataset):
                restore_processing_input(
                    tuple(subjects), scoped, output, dataset=dataset, generation_id=generation,
                    bulk=True, validate=False, scoped=True,  # this exact pair was admitted just above
                )
        elif dataset in field_registry():
            with phase_log("prior-scope", dataset=FILE_STATES, owner=dataset):
                files = select_pinned_receipts(receipt_path, directory / "file-receipts.parquet", dataset=FILE_STATES)
            bundle = directory / "legislative"
            bundle.mkdir()
            combine_receipts([scoped, files], bundle / "receipts.parquet")
            relative = []
            for i, subject in enumerate(subjects):
                target = bundle / f"subject-{i}.parquet"
                shutil.copyfile(subject, target)
                relative.append(target.name)
            manifest = dict(
                generation_id=generation,
                datasets=[dataset],
                subjects={dataset: relative},
                receipt_file="receipts.parquet",
                unowned_outputs=[],
                refused_rows={},
            )
            (bundle / "legislative-bundle.json").write_text(json.dumps(manifest))
            with phase_log("prior-restore-input", dataset=dataset):
                output = restore_prior(bundle, directory / "processing")[dataset]
        elif dataset == "fec_committees":
            from spicy_regs.transforms.build_fec_committees import COLUMNS, _SCHEMA
            from spicy_regs.transforms.parquet_rows import write_rows

            def original_rows():
                for row in read_with_receipts(subjects, [scoped], selected_policy, generation_id=generation):
                    original = row["conversion_inputs"]
                    yield {name: original[name] for name in COLUMNS}

            output.parent.mkdir(parents=True, exist_ok=True)
            write_rows(original_rows(), output, _SCHEMA)
        elif dataset == "fec_committee_history":
            import pyarrow as pa
            from spicy_regs.transforms.parquet_rows import write_rows

            # Its builder writes these columns as text and each is a subject column. The mapper converts one of them
            # (cycle) and keeps that original in the receipt, so the rows org-committee-links reads restore exactly.
            columns = FEC[dataset]["input_fields"]

            def stated_rows():
                for row in read_with_receipts(subjects, [scoped], selected_policy, generation_id=generation):
                    originals = row["conversion_inputs"]
                    yield {name: originals.get(name, row[name]) for name in columns}

            output.parent.mkdir(parents=True, exist_ok=True)
            write_rows(stated_rows(), output, pa.schema([(name, pa.string()) for name in columns]))
        elif dataset in FEC:
            raise ValueError(f"No processing reconstruction declared for {dataset}")
        else:
            output.parent.mkdir(parents=True, exist_ok=True)
            with phase_log("prior-restore-input", dataset=dataset):
                materialize_internal(
                    ReceiptInput(dataset, tuple(subjects), scoped, generation), output,
                    bulk=dataset in BATCH_RESTORE_DATASETS, scoped=True,
                )
        self.restored[dataset] = output
        members = tuple(sorted(output.rglob("*.parquet"))) if output.is_dir() else (output,)
        self.processing_members[dataset] = members
        self._check_processing(dataset)
        return output

    def _published(self, dataset, subjects, *, checkpoints=()):
        """A retired dataset's prior: its pinned public table, as its mapper's builders read their input.

        The regulations mapper (``regulations_shape.published_as_source``), the Congress mapper
        (``congress_tables.as_builder_input``, for its ``READABLE`` tables), the FEC identity mapper
        (``fec_tables.published_as_fec_source``, for its ``FEC_PUBLISHED_READABLE`` tables), and the legislative mapper
        (``legislative_tables.as_builder_input``, for its ``READABLE`` tables) read a published table back into
        their builders' shape; any other dataset refuses by name rather than hand a builder a table it would
        misread. Its consumers then wait for such a reader here, or switch first.
        """
        from spicy_regs import legislative_tables
        from spicy_regs.congress_tables import READABLE, as_builder_input
        from spicy_regs.pipelines.rollups.fec_tables import FEC_PUBLISHED_READABLE, published_as_fec_source
        from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS, published_as_source

        if (
            dataset not in SOURCE_COLUMNS
            and dataset not in READABLE
            and dataset not in FEC_PUBLISHED_READABLE
            and dataset not in legislative_tables.READABLE
            and dataset not in FILE_CHECKPOINTS
        ):
            raise ValueError(f"{dataset}: its receipts are retired and its mapper has no reader of the published "
                             "table (SelectedPriors._published); add one before its consumers read it")
        output = self.directory / dataset / "processing" / (dataset + ".parquet")
        output.parent.mkdir(parents=True)
        with phase_log("prior-published-input", dataset=dataset):
            if dataset in FILE_CHECKPOINTS:
                import pyarrow as pa

                from spicy_regs.processing_checkpoints import PREFIX, custom_metadata

                expected = pa.schema([(name, pa.string()) for name in CONGRESS[dataset]])
                if checkpoints:
                    if len(checkpoints) != 1:
                        raise ValueError(f"{dataset}: expected one processing checkpoint sidecar")
                    try:
                        schema = pq.read_schema(checkpoints[0])
                    except pa.ArrowException as error:
                        raise ValueError(f"{dataset}: invalid processing checkpoint sidecar") from error
                    if not schema.equals(expected):
                        raise ValueError(f"{dataset}: processing checkpoint schema differs")
                    shutil.copyfile(checkpoints[0], output)
                else:
                    outcome_schema = NAVIGATION_OUTCOME_POLICIES[FILE_CHECKPOINTS[dataset]].subject_schema
                    if len(subjects) != 1 or not pq.read_schema(subjects[0]).equals(outcome_schema):
                        raise ValueError(f"{dataset}: selected file outcomes have an unexpected schema or member count")
                    if (saved := custom_metadata(subjects[0]).get(PREFIX + dataset.encode())) is None:
                        raise ValueError(f"{dataset}: selected file outcomes lack the processing checkpoint")
                    try:
                        schema = pq.read_schema(pa.BufferReader(saved))
                    except pa.ArrowException as error:
                        raise ValueError(f"{dataset}: invalid embedded processing checkpoint") from error
                    if not schema.equals(expected):
                        raise ValueError(f"{dataset}: embedded processing checkpoint schema differs")
                    output.write_bytes(saved)
            elif dataset in READABLE:
                as_builder_input(dataset, subjects, output, checkpoints=checkpoints)
            elif dataset in FEC_PUBLISHED_READABLE:
                published_as_fec_source(dataset, subjects, output)
            elif dataset in legislative_tables.READABLE:
                file_outcomes: tuple[Path, ...] = ()
                if (
                    subjects
                    and (file_table := legislative_tables.FILE_TABLE_FOR_DATASET.get(dataset)) is not None
                    and not legislative_tables.has_checkpoint_metadata(subjects[0])
                ):
                    outcome_selection = self.selected.select(file_table)
                    if outcome_selection is not None:
                        file_outcomes = outcome_selection.subjects
                # Keep the member layout for builders that merge and carry partitions independently.
                if subjects and subjects[0].name != output.name and any(
                    parent.name == dataset for parent in subjects[0].parents
                ):
                    output = output.with_suffix("")
                    for index, subject in enumerate(subjects):
                        root = next(parent for parent in subject.parents if parent.name == dataset)
                        cp = (checkpoints[index],) if checkpoints else ()
                        legislative_tables.as_builder_input(
                            dataset,
                            [subject],
                            output / subject.relative_to(root),
                            file_outcomes=file_outcomes,
                            checkpoints=cp,
                        )
                else:
                    legislative_tables.as_builder_input(
                        dataset, subjects, output, file_outcomes=file_outcomes, checkpoints=checkpoints
                    )
            else:
                published_as_source(dataset, subjects, output)
        self.selections[dataset] = (subjects, None, None)
        self.restored[dataset] = output
        self.processing_members[dataset] = tuple(sorted(output.rglob("*.parquet"))) if output.is_dir() else (output,)
        self._check_processing(dataset)
        return output

    def _check_processing(self, dataset):
        output = self.restored[dataset]
        members = tuple(sorted(output.rglob("*.parquet"))) if output.is_dir() else (output,)
        if output.is_symlink() or members != self.processing_members[dataset]:
            raise ValueError("Selected restored processing member set changed")
        for path in members:
            self.selected.member_pin(path)

    def _required(self, dataset):
        source = self.get(dataset)
        if dataset in self.replaced:
            _, _, _, version, reason = self.replaced[dataset]
            raise PriorReplayRequired(dataset, version, reason)
        return source

    def _partition_carry_spec(self, dataset, subjects, receipt_path):
        """Return the selected Congress members that can be carried byte for byte."""
        from spicy_regs.bill_source_pointers import published_schema_matches
        from spicy_regs.subject_catalog import retired_receipt_datasets

        if dataset not in field_registry():
            return None
        current_policy = legislative_policy(dataset)
        if current_policy.identity_fields[:1] != ("bill_id",):
            return None
        if receipt_path is not None:
            selected_policy = selected_subject_policy(legislative_input_policy(dataset, subjects), subjects)
            if replay_reason(selected_policy) is not None or selected_policy != current_policy:
                return None
            if dataset in retired_receipt_datasets():
                from spicy_regs.legislative_tables import has_checkpoint_metadata

                # The native section rows already carry everything needed to reconstruct builder inputs.
                if dataset != "bill_sections" or any(has_checkpoint_metadata(path) for path in subjects):
                    return None
        elif dataset != "bill_sections":
            return None
        by_subject = []
        for subject in subjects:
            column, separator, value = subject.parent.name.partition("=")
            if subject.parent.parent.name != dataset or not separator or column != "congress" or not value:
                return None
            if not published_schema_matches(dataset, pq.read_schema(subject), current_policy.subject_schema):
                return None
            by_subject.append((subject, value))
        return ("congress", by_subject) if by_subject else None

    def _carry_published_partitions(self, dataset, restore_subjects, carried_pairs, partitions):
        from spicy_regs import legislative_tables

        selection = self.selected.select(FILE_TABLES["bill-family"], last_receipts=True)
        if selection is None:
            # An offline copy of a table may omit its file outcomes.
            return self._get(dataset)
        carried_members = [path for path, _ in carried_pairs]
        pins = {path: self.selected.member_pin(path) for path in (*restore_subjects, *carried_members)}
        outcomes = legislative_tables.pinned_partition_outcomes(dataset, selection.subjects, pins)
        output = self.directory / dataset / "processing" / dataset
        output.mkdir(parents=True)
        for subject in restore_subjects:
            legislative_tables.as_builder_input(dataset, [subject], output / subject.relative_to(subject.parent.parent))
        self.selections[dataset] = (restore_subjects, None, None)
        self.restored[dataset] = output
        self.processing_members[dataset] = tuple(sorted(output.rglob("*.parquet")))
        self.carried_partitions[dataset] = {
            "members": {path: outcomes[path] for path in carried_members},
            "restore_partitions": partitions,
        }
        self._check_processing(dataset)
        return output

    def _get_partitions(self, dataset, partitions):
        """Restore only ``partitions`` of ``dataset``, leaving untouched partitions in native form."""
        partitions = frozenset(str(value) for value in partitions)
        if dataset in self.restored:
            carried = self.carried_partitions.get(dataset)
            if carried is not None and carried["restore_partitions"] != partitions:
                raise ValueError(f"{dataset}: inconsistent restored partition selection")
            if self.restored[dataset] is not None:
                self.select(dataset)
                self._check_processing(dataset)
            return self.restored[dataset]
        with phase_log("prior-restore", dataset=dataset, partitions=len(partitions)):
            with phase_log("prior-select", dataset=dataset):
                selection = self.select(dataset)
            if selection is None:
                self.restored[dataset] = None
                return None
            subjects, receipt_path, generation = list(selection.subjects), selection.receipts, selection.generation_id
            spec = self._partition_carry_spec(dataset, subjects, receipt_path)
            if spec is None:
                return self._get(dataset)
            partition_column, by_subject = spec
            restore_subjects = [subject for subject, value in by_subject if value in partitions]
            carried_pairs = [(subject, value) for subject, value in by_subject if value not in partitions]
            if not carried_pairs:
                return self._get(dataset)
            from spicy_regs.subject_catalog import retired_receipt_datasets

            if dataset in retired_receipt_datasets():
                return self._carry_published_partitions(dataset, restore_subjects, carried_pairs, partitions)
            import pyarrow as pa
            import pyarrow.compute as pc
            from typing import Any
            from spicy_regs.etl_receipts import decode_exact_json, open_receipt_writer
            from spicy_regs.legislative_receipts import _carried_bill_id_regex

            compute: Any = pc

            directory = self.directory / dataset
            directory.mkdir()
            with phase_log("prior-scope", dataset=dataset, ranged=dataset in self.selected.ranged):
                scoped = (receipt_path if dataset in self.selected.ranged
                          else select_pinned_receipts(receipt_path, directory / "scoped.parquet", dataset=dataset))
            with phase_log("prior-scope", dataset=FILE_STATES, owner=dataset):
                files = select_pinned_receipts(receipt_path, directory / "file-receipts.parquet", dataset=FILE_STATES)

            carried_values = frozenset(value for _, value in carried_pairs)
            carried_pattern = _carried_bill_id_regex(carried_values)
            restore_scoped = directory / "restore-scoped.parquet"
            carried_receipts = directory / "carried-receipts.parquet"
            carried_receipt_count = 0
            with (
                pq.ParquetFile(scoped) as source,
                open_receipt_writer(restore_scoped) as restore_writer,
                open_receipt_writer(carried_receipts) as carried_writer,
            ):
                for batch in source.iter_batches(batch_size=50_000):
                    table = pa.Table.from_batches([batch])
                    accepted = compute.equal(table["outcome"], "accepted")
                    matched = compute.fill_null(
                        compute.match_substring_regex(table["identity_json"], carried_pattern), False
                    )
                    in_carried = compute.and_kleene(accepted, matched)
                    carried_rows = table.filter(in_carried)
                    restore_rows = table.filter(compute.invert(in_carried))
                    if carried_rows.num_rows:
                        carried_receipt_count += carried_rows.num_rows
                        carried_writer.write_table(carried_rows)
                    if restore_rows.num_rows:
                        restore_writer.write_table(restore_rows)

            expected_carried_rows = sum(pq.read_metadata(subject).num_rows for subject, _ in carried_pairs)
            if carried_receipt_count != expected_carried_rows:
                raise ValueError(
                    f"{dataset}: carried partition rows ({expected_carried_rows}) differ from receipts ({carried_receipt_count})"
                )

            restore_files = directory / "restore-file-receipts.parquet"
            carried_file_states: dict[str, dict] = {}
            with pq.ParquetFile(files) as source, open_receipt_writer(restore_files) as restore_file_writer:
                for batch in source.iter_batches(batch_size=2000):
                    keep_indices = []
                    rows_list = batch.to_pylist()
                    for index, receipt in enumerate(rows_list):
                        state = decode_exact_json(receipt["processing_json"])["file_state"]
                        if state["dataset"] != dataset:
                            continue
                        relative = state["relative_path"]
                        if relative is None:
                            raise ValueError(f"{dataset}: cannot carry partitions over an empty-state file receipt")
                        part_col, sep, part_val = Path(relative).parts[0].partition("=")
                        if not sep or part_col != partition_column:
                            raise ValueError(f"{dataset}: unexpected retained file state path {relative!r}")
                        if part_val in carried_values:
                            if relative in carried_file_states:
                                raise ValueError(f"{dataset}: duplicate carried file state {relative!r}")
                            carried_file_states[relative] = {
                                "relative_path": relative,
                                "state": state,
                                "processor": receipt["processor"],
                                "witnesses": receipt["witnesses"],
                            }
                        else:
                            keep_indices.append(index)
                    if keep_indices:
                        restore_file_writer.write_table(pa.Table.from_batches([batch]).take(keep_indices))

            carried_subjects = [subject for subject, _ in carried_pairs]
            expected_carried_files = {
                f"{subject.parent.name}/{subject.name}": pq.read_metadata(subject).num_rows
                for subject in carried_subjects
            }
            actual_carried_files = {rel: info["state"]["rows"] for rel, info in carried_file_states.items()}
            if actual_carried_files != expected_carried_files:
                raise ValueError(f"{dataset}: carried file states differ from carried native partition members")

            self.selections[dataset] = (subjects, receipt_path, generation)
            self.scoped[dataset] = scoped
            output = directory / "processing" / dataset
            if restore_subjects:
                bundle = directory / "legislative"
                bundle.mkdir()
                combine_receipts([restore_scoped, restore_files], bundle / "etl_receipts.parquet")
                relative = []
                for i, subject in enumerate(restore_subjects):
                    target = bundle / f"subject-{i}.parquet"
                    shutil.copyfile(subject, target)
                    relative.append(target.name)
                manifest = dict(
                    generation_id=generation,
                    datasets=[dataset],
                    subjects={dataset: relative},
                    receipt_file="etl_receipts.parquet",
                    unowned_outputs=[],
                    refused_rows={},
                )
                (bundle / "legislative-bundle.json").write_text(json.dumps(manifest))
                with phase_log("prior-restore-input", dataset=dataset):
                    output = restore_prior(bundle, directory / "processing")[dataset]
            else:
                if pq.read_metadata(restore_scoped).num_rows or pq.read_metadata(restore_files).num_rows:
                    raise ValueError(f"{dataset}: prior has active-partition receipts without subject members")
                output.mkdir(parents=True, exist_ok=True)
            self.restored[dataset] = output
            self.processing_members[dataset] = tuple(sorted(output.rglob("*.parquet")))
            self.carried_partitions[dataset] = {
                "subjects": tuple(carried_subjects),
                "receipts": carried_receipts,
                "file_states": [
                    carried_file_states[f"{subject.parent.name}/{subject.name}"] for subject in carried_subjects
                ],
                "partitions": carried_values,
                "restore_partitions": partitions,
                "partition_column": partition_column,
            }
            self._check_processing(dataset)
            return output

    def download(self, key, target):
        source = self._required(key.removesuffix(".parquet"))
        if source is None:
            return False
        if source.is_dir():
            raise ValueError("Partitioned prior requested as one file")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        return True

    def input_provenance(self, dataset):
        """Bind a restored processing input to the selected native subjects and receipts."""
        from spicy_regs.sources import publication, r2

        source = self.get(dataset)
        if source is None:
            return None
        subjects, receipts, generation = self.selections[dataset]

        def pin(path):
            return self.selected.member_pin(path)

        processing = ({"members": [{"key": path.relative_to(source).as_posix(), **pin(path)}
                                    for path in self.processing_members[dataset]]}
                      if source.is_dir() else pin(source))
        binding = {"dataset": dataset, "generationId": generation,
                   "subjects": [pin(path) for path in subjects],
                   "receipts": None if receipts is None else self.selected.receipts_pin(dataset, receipts),
                   "processing": processing}
        if verification := self.selected.receipts_verification(dataset):
            # The parent pin below stays the index's {sha256, byteSize}, the only shape a generation parent admits;
            # this record says that sha256 was not checked against the bytes read.
            binding["receiptsVerified"] = verification
        index = self.selected.index
        key = dataset + ".parquet"
        published = publication.table_pin(index, key) if index is not None and publication.table_owner(index, key) else None
        binding["publication"] = published
        binding["publicationDisposition"] = (
            "local-selection" if index is None else "captured-publication" if published else "no-published-subject"
        )
        if published is not None:
            r2.note_pinned_read(key, published)
        else:
            for ordinal, subject in enumerate(binding["subjects"]):
                r2.note_pinned_read(f"{dataset}/subjects/{ordinal}.parquet", subject)
        if binding["receipts"] is not None:
            r2.note_pinned_read(f"{dataset}/etl_receipts.parquet", binding["receipts"])
        return binding

    def download_members(self, key, target, *, partitions=None):
        dataset = key.removesuffix(".parquet")
        if partitions is not None:
            source = self._get_partitions(dataset, partitions)
            if dataset in self.replaced:
                _, _, _, version, reason = self.replaced[dataset]
                raise PriorReplayRequired(dataset, version, reason)
        else:
            source = self._required(dataset)
        if source is None:
            return ()
        members = sorted(source.rglob("*.parquet")) if source.is_dir() else [source]
        result = []
        for member in members:
            relative = member.relative_to(source) if source.is_dir() else Path(member.name)
            destination = target / source.name / relative if source.is_dir() else target / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(member, destination)
            result.append(destination)
        return tuple(result)


class NativeReceiptLifecycle(RollupPipeline):
    """Prime and build from the same captured native inputs, never convenience copies."""

    output_dir: Path | None
    inputs: ClassVar[tuple[str, ...]]

    def generation_kwargs(self, out_paths):
        built = tuple(getattr(self, "_built_checkpoints", ()))
        return {"checkpoint_members": built} if built else {}

    def _new_receipt_work(self, output_dir, snapshot=None):
        from spicy_regs.legislative_tables import RECEIPT_CHECKPOINT_DATASETS
        from spicy_regs.selected_generations import unique_build_directory

        outputs = self.outputs or (self.output,)
        private = unique_build_directory(output_dir)
        prior = SelectedPriors(
            private / "selected-priors",
            root=self.output_dir or output_dir,
            index=snapshot if os.getenv("R2_PUBLIC_URL") else None,
            # Another family's soft inputs (votes' bill_vote_references); never this family's own priors.
            ranged=frozenset(key.removesuffix(".parquet") for key in self.soft_inputs if key not in outputs),
            last_receipts=RECEIPT_CHECKPOINT_DATASETS.intersection(key.removesuffix(".parquet") for key in outputs),
        )
        return private, prior

    def _receipt_work(self, output_dir):
        selected = getattr(self, "_primed_receipt_work", None)
        self._primed_receipt_work = None
        if selected is not None:
            directory, private, prior = selected
            if directory != output_dir:
                raise ValueError("Primed native inputs belong to a different build directory")
            return private, prior
        return self._new_receipt_work(output_dir)

    def _call_builder(self, prior, work, builder, kwargs):
        """Hand ``builder`` its declared inputs in ``work`` and the selected priors' readers it asks for; run it."""
        for key in self.inputs:
            if not prior.download(key, work / key):
                raise ValueError(f"Required selected processing input unavailable: {key}")
        parameters = inspect.signature(builder).parameters
        if "download_prior" in parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
            kwargs["download_prior"] = prior.download
        if "download_members" in parameters:
            kwargs["download_members"] = prior.download_members
        if "selected_input" in parameters:
            kwargs["selected_input"] = prior.input_provenance
        with phase_log("builder", family=self.name):
            return builder(work, **kwargs)

    def _prime(self, output_dir, snapshot=None):
        from spicy_regs.sources import publication

        private, prior = self._new_receipt_work(output_dir, snapshot)
        parents = {}
        for key in self.inputs:
            dataset = key.removesuffix(".parquet")
            if prior.get(dataset) is None:
                raise ValueError(f"Required selected processing input unavailable: {key}")
            selection = prior.select(dataset)
            index = prior.selected.index
            owner = publication.table_owner(index, key) if index is not None else None
            if self._own(key, owner[0] if owner else None):
                continue
            if owner is not None:
                parents[key] = publication.table_pin(index, key)
            else:
                for ordinal, path in enumerate(selection.subjects):
                    parents[f"{dataset}/subjects/{ordinal}.parquet"] = prior.selected.member_pin(path)
            if selection.receipts is not None:
                parents[f"{dataset}/etl_receipts.parquet"] = prior.selected.member_pin(selection.receipts)
        self._primed_receipt_work = output_dir, private, prior
        return parents

    def retain_replaced_priors(self, prior, paths):
        """Keep each replay-required prior pair in this run's evidence before the new generation replaces it.

        The builder has rebuilt those rows from originals; the exact selected subject and its scoped receipts
        go into the generation's own evidence (content-addressed blobs, uploaded with it), so nothing selected
        is lost when the pointer moves. Each prior identity the rebuild no longer holds is journaled, and more
        than the replay's stated bound refuses the run.
        """
        if not prior.replaced:
            return
        if self.source_evidence is None:
            raise ValueError("A replay-required prior can be replaced only by a family that retains source evidence")
        for dataset, (subjects, scoped, generation, version, reason) in prior.replaced.items():
            replay = REPLAYS.get(dataset)
            rebuilt = next((path for path in paths if path.stem == dataset and not path.is_dir()), None)
            if replay is None or rebuilt is None:
                raise ValueError(f"Replay-required {dataset} has no registered replay output")
            members = [*((path, "subject") for path in subjects), (scoped, "receipts")]
            for ordinal, (path, role) in enumerate(members):
                self.source_evidence.retain_file(
                    path, stage="replaced-prior", dataset=dataset, role=role, ordinal=ordinal,
                    generation_id=generation, policy_version=version, reason=reason,
                )
            dropped = dropped_replay_rows(dataset, dataset_policy(dataset).identity_fields, subjects, rebuilt)
            self.source_evidence.event("replay-dropped-rows", dataset=dataset, generation_id=generation,
                                       count=len(dropped), bound=replay.max_dropped_rows, identities=dropped)
            if len(dropped) > replay.max_dropped_rows:
                raise ValueError(f"Replay of {dataset} drops {len(dropped):,} prior rows, above its bound of "
                                 f"{replay.max_dropped_rows} ({replay.bound_basis}); see the replay-dropped-rows event")


class SubjectTableRollup(NativeReceiptLifecycle):
    """A Congress family whose tables publish no per-row receipts (ss-vse3; its policies are ``receipts_retired``).

    The builder selects each prior through :class:`SelectedPriors` and restores
    fields from receipts when its selected generation still carries them.
    ``congress_tables.to_public`` maps each output to its public table.
    The first cutover run requires an archive pin for the selected generation.
    """

    source_outputs: ClassVar[tuple[str, ...]] = ()

    def __init_subclass__(cls, **kwargs):
        from spicy_regs.subject_catalog import retired_receipt_datasets

        super().__init_subclass__(**kwargs)
        keys = tuple(str(key) for key in (cls.outputs or (cls.output,)))
        cls.source_outputs = keys
        names = tuple(key.removesuffix(".parquet") for key in keys)
        outcomes = family_tables(names)
        if outcomes:
            cls.added_tables = tuple(dict.fromkeys((*cls.added_tables, *(name + ".parquet" for name in outcomes))))
            cls.outputs = keys + tuple(name + ".parquet" for name in outcomes)
        visible_names = {str(key).removesuffix(".parquet") for key in (cls.outputs or (cls.output,))}
        if unretired := sorted(visible_names - retired_receipt_datasets()):
            raise ValueError(f"{cls.__name__}: {unretired} still publish receipts")

    def _prime(self, output_dir, snapshot=None):
        if snapshot is not None:
            from spicy_regs.sources import publication

            publication.require_live_receipt_pins(snapshot, [key.removesuffix(".parquet")
                                                             for key in (self.outputs or (self.output,))])
        return super()._prime(output_dir, snapshot)

    def build_tables(self, output_dir, builder, **kwargs):
        from loguru import logger

        from spicy_regs.congress_tables import _checkpoint_columns, summary, to_public
        from spicy_regs.processing_checkpoints import (
            KIND_SOURCE_COLUMNS,
            CheckpointMember,
            sidecar_key,
            sidecar_path,
        )

        self._built_checkpoints: list[CheckpointMember] = []
        private, prior = self._receipt_work(output_dir)
        work = private / "source-output"
        work.mkdir()
        built = self._call_builder(prior, work, builder, kwargs)
        paths = built if isinstance(built, tuple) else (built,)
        source_keys = self.source_outputs
        if {path.stem for path in paths} != {key.removesuffix(".parquet") for key in source_keys}:
            raise ValueError("Producer outputs differ from the complete classified family")
        visible = []
        for path in paths:
            with phase_log("public-table", dataset=path.stem):
                target = output_dir / path.name
                left_out, shown = to_public(path.stem, path, target)
            if left_out:
                logger.info(summary(path.stem, left_out, shown))
            if _checkpoint_columns(path.stem):
                self._built_checkpoints.append(
                    CheckpointMember(
                        object_key=sidecar_key(path.name),
                        path=sidecar_path(target),
                        dataset=path.stem,
                        kind=KIND_SOURCE_COLUMNS,
                        target=path.name,
                    )
                )
            visible.append(target)
        outcome_names = family_tables(tuple(key.removesuffix(".parquet") for key in source_keys))
        if outcome_names:
            journal = None if self.source_evidence is None else self.source_evidence.artifact_dir / "journal.jsonl"
            with phase_log("write-read-outcomes", tables=len(outcome_names)):
                outcome_subjects = write_recorded_outcome_tables(
                    journal,
                    output_dir,
                    generation_id=self.receipt_generation_id,
                    tables=outcome_names,
                    priors={name: prior.selected.select(name) for name in outcome_names},
                )
            visible.extend(outcome_subjects)
        return tuple(visible) if self.outputs else visible[0]


class LegislativeTableRollup(NativeReceiptLifecycle):
    """A legislative-document family whose tables publish no per-row receipts (ss-vse3; policies ``receipts_retired``).

    The builder uses selected priors and inputs. Each published
    table (and retired read-checkpoint outcome table) is read back as builder input via ``legislative_tables``. Each
    output it writes is mapped directly to its public Parquet table by ``legislative_tables.to_public``, with
    read-outcome and document-file-outcome tables written without ``etl_receipts.parquet`` or
    ``legislative_document_file_states``. A run refuses at its start, before any build work, while
    ``docs/pins/receipt-archive.json`` does not pin the live generation that still lists this family's receipts
    (``publication.require_live_receipt_pins``).
    """

    source_outputs: ClassVar[tuple[str, ...]]
    retired_receipt_datasets: ClassVar[tuple[str, ...]]
    congress_outputs: ClassVar[bool] = False
    source_pointer_datasets: ClassVar[frozenset[str]] = frozenset()

    def __init_subclass__(cls, **kwargs):
        from spicy_regs.subject_catalog import retired_receipt_datasets

        super().__init_subclass__(**kwargs)
        keys = cls.outputs or (cls.output,)
        if any(not isinstance(key, str) for key in keys):
            raise ValueError("Legislative table rollup requires explicit output names")
        cls.source_outputs = tuple(str(key) for key in keys)
        names = tuple(key.removesuffix(".parquet") for key in cls.source_outputs)
        registry = field_registry()
        congress_names = set(CONGRESS) if cls.congress_outputs else set()
        if unknown := sorted(set(names) - set(registry) - congress_names):
            raise ValueError(f"{cls.__name__}: {unknown} are not registered legislative-document datasets")
        processing_only = frozenset(
            name for name in names if name in FILE_CHECKPOINTS or (name in registry and registry[name]["processing_only"])
        )
        outcomes = tuple(READ_TABLES[name] for name in names if name in READ_TABLES)
        family = getattr(cls, "publication_family", None) or cls.name
        if family in FILE_TABLES:
            outcomes += (FILE_TABLES[family],)
        retired_names = tuple(dict.fromkeys((*names, *outcomes)))
        if unretired := sorted(set(retired_names) - retired_receipt_datasets()):
            raise ValueError(f"{cls.__name__}: {unretired} still publish receipts")
        cls.retired_receipt_datasets = retired_names
        cls.receipt_policies = ()
        cls.receipt_only_tables = ()
        cls.added_tables = tuple(dict.fromkeys((*cls.added_tables, *(name + ".parquet" for name in outcomes))))
        visible = tuple(
            key for key in cls.source_outputs if key.removesuffix(".parquet") not in processing_only
        ) + tuple(name + ".parquet" for name in outcomes)
        if cls.outputs or outcomes:
            cls.outputs = visible
        elif visible:
            cls.output = visible[0]

    def generation_schemas(self):
        from spicy_regs.bill_source_pointers import POINTER
        from spicy_regs.congress_subjects import subject_schema as congress_schema
        from spicy_regs.legislative_documents import subject_schema

        schemas = {}
        for key in self.outputs or (self.output,):
            dataset = key.removesuffix(".parquet")
            if dataset in NAVIGATION_OUTCOME_POLICIES:
                schemas[dataset] = described_schema(NAVIGATION_OUTCOME_POLICIES[dataset].subject_schema)
            elif dataset in CONGRESS:
                schemas[dataset] = described_schema(congress_schema(dataset))
            else:
                schemas[dataset] = described_schema(subject_schema(dataset))
            if dataset in self.source_pointer_datasets:
                schemas[dataset] = [*schemas[dataset], (POINTER.name, "VARCHAR")]
        return schemas

    def _prime(self, output_dir, snapshot=None):
        if snapshot is not None:
            from spicy_regs.sources import publication

            publication.require_live_receipt_pins(dict(snapshot), self.retired_receipt_datasets)
        return super()._prime(output_dir, snapshot)

    def _new_receipt_work(self, output_dir, snapshot=None):
        from spicy_regs.sources import publication

        if snapshot is None and (public_url := os.getenv("R2_PUBLIC_URL")):
            snapshot = publication.current_index(public_url)
        if snapshot is not None:
            publication.require_live_receipt_pins(dict(snapshot), self.retired_receipt_datasets)
        return super()._new_receipt_work(output_dir, snapshot)

    def build_tables(self, output_dir, builder, **kwargs):
        from spicy_regs import congress_tables, legislative_tables
        from spicy_regs.bill_source_pointers import retain_pointers
        from spicy_regs.processing_checkpoints import (
            KIND_FILE_CHECKPOINT,
            KIND_SOURCE_COLUMNS,
            CheckpointMember,
            file_checkpoint_key,
            file_checkpoint_path,
            sidecar_key,
            sidecar_path,
        )

        self._built_checkpoints = []
        private, prior = self._receipt_work(output_dir)
        work = private / "source-output"
        work.mkdir()
        candidate = private / "candidate"
        candidate.mkdir()
        built = self._call_builder(prior, work, builder, kwargs)
        paths = built if isinstance(built, tuple) else (built,)
        observed = {path.name if path.is_dir() else path.stem for path in paths}
        if observed != {key.removesuffix(".parquet") for key in self.source_outputs}:
            raise ValueError("Producer outputs differ from the complete classified family")
        self.retain_replaced_priors(prior, paths)
        registry = field_registry()
        family = getattr(self, "publication_family", None) or self.name

        def carry_outcomes(path):
            if family == "print-citations":
                selected = prior.selected.select(path.stem)
                if selected is not None and len(selected.subjects) == 1:
                    legislative_tables.carry_unchanged_outcomes(path, selected.subjects[0])

        def carry_sources(dataset, target):
            if dataset in self.source_pointer_datasets:
                selected = prior.select(dataset)
                retain_pointers(
                    dataset,
                    target,
                    selected.subjects if selected is not None else (),
                    prior_checkpoints=selected.checkpoints if selected is not None else (),
                )

        mapped_subjects: dict[str, list[str]] = {}
        source_outputs: list[tuple[str, Path]] = []
        subjects: list[Path] = []
        checkpoints: dict[str, Path] = {}
        candidate_checkpoints: list[CheckpointMember] = []
        for path in paths:
            dataset = path.name if path.is_dir() else path.stem
            if dataset in FILE_CHECKPOINTS:
                checkpoints[dataset] = path
                continue
            if dataset in CONGRESS:
                target = candidate / path.name
                with phase_log("public-table", dataset=dataset):
                    congress_tables.to_public(dataset, path, target)
                    carry_sources(dataset, target)
                if congress_tables._checkpoint_columns(dataset):
                    candidate_checkpoints.append(
                        CheckpointMember(
                            object_key=sidecar_key(target.name),
                            path=sidecar_path(target),
                            dataset=dataset,
                            kind=KIND_SOURCE_COLUMNS,
                            target=target.name,
                        )
                    )
                subjects.append(target)
                continue
            source_outputs.append((dataset, path))
            if registry[dataset]["processing_only"]:
                mapped_subjects[dataset] = []
            else:
                target = candidate / (dataset if path.is_dir() else f"{dataset}.parquet")
                with phase_log("public-table", dataset=dataset):
                    mapped_subjects[dataset] = legislative_tables.to_public(dataset, path, target)
                    carry_sources(dataset, target)
                if legislative_tables._bill_checkpoint_columns(dataset):
                    if target.is_dir():
                        for rel in mapped_subjects[dataset]:
                            cp_key = sidecar_key(rel)
                            candidate_checkpoints.append(
                                CheckpointMember(
                                    object_key=cp_key,
                                    path=candidate / cp_key,
                                    dataset=dataset,
                                    kind=KIND_SOURCE_COLUMNS,
                                    target=rel,
                                )
                            )
                    else:
                        candidate_checkpoints.append(
                            CheckpointMember(
                                object_key=sidecar_key(target.name),
                                path=sidecar_path(target),
                                dataset=dataset,
                                kind=KIND_SOURCE_COLUMNS,
                                target=target.name,
                            )
                        )
                subjects.append(target)
            if dataset in READ_TABLES:
                outcome_name = READ_TABLES[dataset]
                outcome_target = candidate / f"{outcome_name}.parquet"
                with phase_log("read-outcomes", dataset=outcome_name):
                    if dataset == "document_citation_reads":
                        from spicy_regs.transforms.held_citations import validate_citation_read_continuity

                        selected = prior.selected.select(outcome_name)
                        if selected is not None:
                            validate_citation_read_continuity(
                                prior.get("document_citations"), selected.subjects, path
                            )
                    legislative_tables.write_read_outcomes(
                        dataset, path, outcome_target, generation_id=self.receipt_generation_id
                    )
                carry_outcomes(outcome_target)
                mapped_subjects[outcome_name] = [f"{outcome_name}.parquet"]
                subjects.append(outcome_target)
        if file_table := FILE_TABLES.get(family):
            file_target = candidate / f"{file_table}.parquet"
            with phase_log("file-outcomes", dataset=file_table):
                legislative_tables.write_file_outcomes(
                    file_table,
                    source_outputs,
                    mapped_subjects,
                    candidate,
                    file_target,
                    generation_id=self.receipt_generation_id,
                    checkpoints=checkpoints,
                    carried=prior.carried_partitions,
                )
            carry_outcomes(file_target)
            subjects.append(file_target)
            for cp_dataset in sorted(checkpoints):
                candidate_checkpoints.append(
                    CheckpointMember(
                        object_key=file_checkpoint_key(cp_dataset),
                        path=file_checkpoint_path(candidate, cp_dataset),
                        dataset=cp_dataset,
                        kind=KIND_FILE_CHECKPOINT,
                    )
                )
        if family == "print-citations":
            # Receipt-era inputs have been verified and converted. Keep the
            # original pinned generation and release the temporary copies.
            shutil.rmtree(prior.directory)
        visible: list[Path] = []
        with phase_log("visible-copies", files=len(subjects) + len(candidate_checkpoints)):
            for source in subjects:
                target = output_dir / source.name
                if source.is_dir():
                    if target.exists():
                        previous = private / "previous" / source.name
                        previous.parent.mkdir(parents=True, exist_ok=True)
                        target.rename(previous)
                    shutil.copytree(source, target)
                else:
                    shutil.copyfile(source, target)
                visible.append(target)
            for cp in candidate_checkpoints:
                cp_target = output_dir / cp.object_key
                cp_target.parent.mkdir(parents=True, exist_ok=True)
                staged_cp = cp_target.with_name(f".{cp_target.name}.partial")
                try:
                    shutil.copyfile(cp.path, staged_cp)
                    staged_cp.replace(cp_target)
                except BaseException:
                    staged_cp.unlink(missing_ok=True)
                    raise
                self._built_checkpoints.append(
                    CheckpointMember(
                        object_key=cp.object_key,
                        path=cp_target,
                        dataset=cp.dataset,
                        kind=cp.kind,
                        target=cp.target,
                    )
                )
        return tuple(visible) if self.outputs else visible[0]
