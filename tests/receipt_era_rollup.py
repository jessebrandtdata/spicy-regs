"""Build receipt-era Congress and rollup artifacts for reader tests."""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow.parquet as pq

from spicy_regs import etl_bulk
from spicy_regs.congress_receipts import (
    ACQUISITION_POLICY,
    PROCESSOR,
    CongressInput,
    _digest,
    has_unmatched_failures,
    policy,
    write_congress_dataset,
)
from spicy_regs.congress_subjects import INPUT_COLUMNS
from spicy_regs.etl_receipts import (
    DatasetPolicy,
    RECEIPT_SCHEMA,
    ReceiptContext,
    combine_receipts,
    failure_receipt,
    observation_receipt,
    read_with_receipts,
    select_receipts,
    selected_subject_policy,
    validate_receipt_bundle,
    write_dataset,
)
from spicy_regs.legislative_documents import field_registry
from spicy_regs.legislative_receipts import FILE_POLICY, policy as legislative_policy
from spicy_regs.native_types import described_schema
from spicy_regs.navigation_read_outcomes import (
    DETAIL_TABLES,
    FILE_TABLES,
    HOUSE_TABLE,
    POLICIES as NAVIGATION_OUTCOME_POLICIES,
    READ_TABLES,
    _house_communication_key,
    family_tables,
    recorded_rows,
)
from spicy_regs.phase_log import phase_log
from spicy_regs.pipelines.rollups.subject_receipts import NativeReceiptLifecycle, dataset_policy
from spicy_regs.transforms.parquet_rows import write_rows
from spicy_regs.transforms.regulations_receipts import write_held_dataset
from tests.legislative_receipt_fixtures import write_legislative_outputs


def _build_events(directory: Path, generation_id: str, builder: str, evidence, error=None):
    """Copy the already-scrubbed source journal into shared receipt observations.

    This is a receipt dataset label, never another subject table. Refusals,
    captured inputs, parser versions and incomplete responses keep their exact
    journal objects. A top-level failure still raises after this local record.
    """
    event = {
        "builder": builder,
        "outcome": "error" if error else "built",
        "error_type": type(error).__name__ if error else None,
    }
    invocation = directory / "build-event.json"
    invocation.write_text(json.dumps(event, sort_keys=True) + "\n")
    journal = directory / "source-journal.jsonl"
    if evidence is not None:
        shutil.copyfile(evidence.artifact_dir / "journal.jsonl", journal)

    def records():
        files = [(invocation, "build_event")]
        if journal.exists():
            files.append((journal, "capture_event"))
        for path, field_name in files:
            digest = _digest(path)
            with path.open() as stream:
                for line, raw in enumerate(stream):
                    context = ReceiptContext(
                        generation_id,
                        f"{field_name}:{line}",
                        PROCESSOR,
                        [
                            {
                                "source_id": field_name,
                                "source_uri": None,
                                "sha256": digest,
                                "locator": f"line:{line + 1}",
                                "body_version": None,
                            }
                        ],
                    )
                    fields = {field_name: json.loads(raw)}
                    if field_name == "build_event" and error is not None:
                        yield failure_receipt(ACQUISITION_POLICY, context, outcome="error", raw_fields=fields)
                    else:
                        yield observation_receipt(ACQUISITION_POLICY, context, processing_fields=fields)

    return write_rows(records(), directory / "acquisition-receipts.parquet", RECEIPT_SCHEMA)


@dataclass
class ReceiptEraCongressBuild:
    """A local build selection passed to an existing Congress producer.

    Empty inputs explicitly mean cold start. No unselected remote prior is read.
    Cross-family inputs must be supplied by their owner in an explicitly admitted
    private working shape until the integration reader registry is available.
    """

    generation_id: str
    inputs: Mapping[str, CongressInput] = field(default_factory=dict)
    witnesses: Sequence[Mapping[str, Any]] = ()
    receipt_path: Path | None = field(default=None, init=False)
    policies: tuple[DatasetPolicy, ...] = field(default=(), init=False)
    unclassified_outputs: tuple[Path, ...] = field(default=(), init=False)
    source_evidence: Any = field(default=None, init=False)
    completed: bool = field(default=False, init=False)
    fresh_refusals: bool = field(default=False, init=False)

    def run(self, builder: Callable, output_dir: Path, **kwargs):
        import inspect

        self.completed = False
        self.fresh_refusals = False
        if (
            not self.generation_id
            or self.generation_id in {".", ".."}
            or Path(self.generation_id).name != self.generation_id
        ):
            raise ValueError("A local build needs a plain generation identity")
        directory = output_dir / self.generation_id
        directory.mkdir(parents=True, exist_ok=False)
        work = directory / "processing"
        work.mkdir()
        for name, selected in self.inputs.items():
            selected.materialize(name, work / (name + ".parquet"))

        def download(key: str, destination: Path) -> bool:
            name = Path(key).stem
            selected = self.inputs.get(name)
            if selected is None:
                return False
            selected.materialize(name, destination)
            return True

        parameters = inspect.signature(builder).parameters
        options = dict(kwargs)
        if "download_prior" in parameters:
            options["download_prior"] = download
        if "download_members" in parameters:

            def download_members(key, destination):
                name = Path(key).stem
                selected = self.inputs.get(name)
                if selected is None:
                    return ()
                destination.mkdir(parents=True, exist_ok=True)
                return (selected.materialize(name, destination / key),)

            options["download_members"] = download_members
        self.source_evidence = options.get("evidence")
        try:
            built = builder(work, **options)
        except Exception as error:
            events = _build_events(
                directory,
                self.generation_id,
                getattr(builder, "__name__", type(builder).__name__),
                self.source_evidence,
                error,
            )
            self.receipt_path = combine_receipts([events], directory / "etl_receipts.parquet")
            self.policies = (ACQUISITION_POLICY,)
            raise
        paths = built if isinstance(built, tuple) else (built,)
        subjects, receipts, policies, untouched = [], [], [], []
        for source in paths:
            dataset = source.stem
            if dataset not in INPUT_COLUMNS:
                untouched.append(source)
                continue
            subject, receipt = write_congress_dataset(
                source,
                directory / "datasets" / dataset,
                dataset=dataset,
                generation_id=self.generation_id,
                witnesses=self.witnesses,
                prior=self.inputs.get(dataset),
                on_fresh_failure=lambda: setattr(self, "fresh_refusals", True),
            )
            if subject is not None:
                subjects.append(subject)
            receipts.append(receipt)
            policies.append(policy(dataset))
        if not receipts:
            raise ValueError("Builder emitted no owned Congress datasets")
        receipts.append(
            _build_events(
                directory,
                self.generation_id,
                getattr(builder, "__name__", type(builder).__name__),
                self.source_evidence,
            )
        )
        policies.append(ACQUISITION_POLICY)
        self.receipt_path = combine_receipts(receipts, directory / "etl_receipts.parquet")
        self.policies = tuple(policies)
        self.unclassified_outputs = tuple(untouched)
        validate_receipt_bundle(
            {p.dataset: [s for s in subjects if s.stem == p.dataset] for p in policies},
            [self.receipt_path],
            policies,
            generation_id=self.generation_id,
        )
        # Other family outputs remain exact; complete-family admission below
        # refuses them until their owner supplies policies and receipts.
        result = tuple(subjects) + tuple(untouched)
        self.completed = True
        return result if isinstance(built, tuple) else result[0]

    def admit(self, directory: Path, *, family: str, subjects: Sequence[Path]):
        from spicy_regs.generations import build_generation

        if self.unclassified_outputs:
            raise ValueError("Complete family awaits policies and receipts for sibling outputs")
        if not self.completed or self.receipt_path is None:
            raise ValueError("No completed Congress build to admit")
        if self.fresh_refusals or has_unmatched_failures(self.receipt_path, {name: [held.receipts] for name, held in self.inputs.items()}):
            raise ValueError("Conversion refusals require review before complete generation admission")
        return build_generation(
            directory,
            family=family,
            files=subjects,
            expected_keys=[path.name for path in subjects],
            receipt_path=self.receipt_path,
            receipt_policies=self.policies,
            receipt_generation_id=self.generation_id,
            inputs=self.source_evidence.inputs() if self.source_evidence is not None else (),
        )


def write_recorded_outcomes(journal, directory, *, generation_id, tables, priors=None):
    """Write bounded observed status tables with original events in their receipts."""
    tables = tuple(tables)
    rows = {name: [] for name in tables}
    for name, selection in (priors or {}).items():
        if name not in rows or selection is None:
            continue
        with selection.receipts.open("rb") as stream:
            prior_digest = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
        prior_policy = selected_subject_policy(NAVIGATION_OUTCOME_POLICIES[name], selection.subjects)
        # The selected receipts are the family's one shared member: its rows for other datasets have no policy here.
        with TemporaryDirectory(prefix="outcomes-scoped-") as scratch:
            scoped = select_receipts(selection.receipts, Path(scratch) / "receipts.parquet", dataset=name)
            for recorded in read_with_receipts(selection.subjects, [scoped], prior_policy,
                                                generation_id=selection.generation_id):
                if name in (HOUSE_TABLE, DETAIL_TABLES["house_communications"]):
                    event = recorded["recorded_event"]
                    identity = event.get("source_identity") or event
                    identity = event | identity
                    recorded.update(_house_communication_key(identity))
                context = ReceiptContext(generation_id,
                    "inherited:" + recorded["generation_id"] + ":" + recorded["attempt_id"],
                    "navigation-read-outcomes/1", [{"source_id": "selected-outcomes", "source_uri": None,
                        "sha256": prior_digest,
                        "locator": recorded["attempt_id"], "body_version": None}])
                rows[name].append((recorded, context))
    digest = None
    if journal is not None and journal.exists():
        digest = "sha256:" + hashlib.sha256(journal.read_bytes()).hexdigest()
        for dataset, row, event in recorded_rows(journal, generation_id=generation_id):
            if dataset in rows:
                context = ReceiptContext(generation_id, row["attempt_id"], "navigation-read-outcomes/1",
                    [{"source_id": "source-journal", "source_uri": None, "sha256": digest,
                      "locator": row["attempt_id"], "body_version": None}])
                rows[dataset].append((row | {"recorded_event": event}, context))
    subjects, receipts = [], []
    for name in tables:
        subject, receipt = write_dataset(rows[name], directory / name, NAVIGATION_OUTCOME_POLICIES[name])
        subjects.append(subject)
        receipts.append(receipt)
    return subjects, receipts


class ReceiptEraRollup(NativeReceiptLifecycle):
    """Build the historical family shape for selected-prior and admission tests."""

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        keys = cls.outputs or (cls.output,)
        cls.source_outputs = keys
        if any(not isinstance(key, str) for key in keys):
            raise ValueError("Receipt rollup requires explicit output names")
        names = tuple(str(key).removesuffix(".parquet") for key in keys)
        policies = [dataset_policy(name) for name in names]
        outcomes = family_tables(names)
        outcomes += tuple(READ_TABLES[name] for name in names if name in READ_TABLES)
        family = getattr(cls, "publication_family", None) or cls.name
        if any(name in field_registry() for name in names) and family in FILE_TABLES:
            outcomes += (FILE_TABLES[family],)
        policies.extend(NAVIGATION_OUTCOME_POLICIES[name] for name in outcomes)
        cls.added_tables = tuple(dict.fromkeys((*cls.added_tables, *(name + ".parquet" for name in outcomes))))
        if any(name in field_registry() for name in names):
            policies.append(FILE_POLICY)
        if any(name in INPUT_COLUMNS for name in names):
            policies.append(ACQUISITION_POLICY)
        cls.receipt_policies = tuple(policies)
        cls.receipt_only_tables = tuple(
            p.dataset + ".parquet" for p in policies if p.receipt_only and p.dataset in names
        )
        visible = tuple(key for key in keys if key not in cls.receipt_only_tables) + tuple(name + ".parquet" for name in outcomes)
        if cls.outputs or outcomes:
            cls.outputs = visible
        elif visible:
            cls.output = visible[0]

    def generation_schemas(self):
        return {p.dataset: described_schema(p.subject_schema) for p in self.receipt_policies if not p.receipt_only}

    def build_receipts(self, output_dir, builder, **kwargs):
        from spicy_regs.selected_generations import remember_selection, SelectedDataset

        private, prior = self._receipt_work(output_dir)
        work = private / "source-output"
        work.mkdir()
        candidate = private / "candidate"
        candidate.mkdir()
        try:
            built = self._call_builder(prior, work, builder, kwargs)
        except Exception as error:
            if any(p.dataset == ACQUISITION_POLICY.dataset for p in self.receipt_policies):
                _build_events(candidate, self.receipt_generation_id, builder.__name__, self.source_evidence, error)
            raise
        paths = built if isinstance(built, tuple) else (built,)
        self.retain_replaced_priors(prior, paths)
        observed = {path.name if path.is_dir() else path.stem for path in paths}
        if observed != {key.removesuffix(".parquet") for key in self.source_outputs}:
            raise ValueError("Producer outputs differ from the complete classified family")
        receipts, subjects, legislative = [], [], []
        fresh_failure_datasets = []
        for path in paths:
            dataset = path.name if path.is_dir() else path.stem
            if dataset in field_registry():
                legislative.append(path)
                continue
            destination = private / "datasets" / dataset
            if dataset in INPUT_COLUMNS:
                selection = prior.selections.get(dataset)
                # The prior's receipts as scoped when selected, so the writer never rescans the family's member.
                held = None if selection is None else CongressInput(tuple(selection[0]), prior.scoped[dataset],
                                                                    selection[2])
                with phase_log("write-dataset", dataset=dataset, writer="congress"):
                    subject, receipt = write_congress_dataset(
                        path, destination, dataset=dataset, generation_id=self.receipt_generation_id, prior=held,
                        bulk=True, on_fresh_failure=lambda: fresh_failure_datasets.append(dataset),
                        validate=False,  # the prior was admitted when selected; the new pair is admitted with its generation
                    )
            else:
                etl_bulk.log_row_eligibility(
                    "regulatory write", dataset=dataset, rows=pq.ParquetFile(path).metadata.num_rows,
                    reason="bulk not requested by subject receipt rollup",
                )
                with phase_log("write-dataset", dataset=dataset, writer="held"):
                    subject, receipt = write_held_dataset(
                        dataset, path, destination, generation_id=self.receipt_generation_id
                    )
            receipts.append(receipt)
            if subject is not None:
                target = candidate / subject.name
                shutil.copyfile(subject, target)
                subjects.append(target)
        if legislative:
            bundle = private / "legislative-bundle"
            with phase_log("write-legislative", datasets=len(legislative)):
                manifest = write_legislative_outputs(
                    legislative,
                    bundle,
                    generation_id=self.receipt_generation_id,
                    prior_receipts=list(dict.fromkeys(v[1] for v in prior.selections.values() if v[1] is not None)),
                    replayed=frozenset(prior.replaced),
                    file_outcomes_table=FILE_TABLES.get(getattr(self, "publication_family", None) or self.name),
                    carried_partitions=prior.carried_partitions or None,
                    validate=False,  # the completed generation admits these exact bytes once
                )
            if manifest["unowned_outputs"] or any(manifest["fresh_refused_rows"].values()):
                raise ValueError("Legislative output conversion refused")
            receipts.append(bundle / "etl_receipts.parquet")
            for name, members in manifest["subjects"].items():
                if legislative_policy(name).receipt_only:
                    continue
                if (bundle / name).is_dir():
                    target = candidate / name
                    shutil.copytree(bundle / name, target)
                else:
                    target = candidate / (name + ".parquet")
                    shutil.copyfile(bundle / members[0], target)
                subjects.append(target)
            for name, members in manifest.get("outcome_subjects", {}).items():
                target = candidate / (name + ".parquet")
                shutil.copyfile(bundle / members[0], target)
                subjects.append(target)
        if any(p.dataset == ACQUISITION_POLICY.dataset for p in self.receipt_policies):
            with phase_log("write-acquisition-events"):
                receipts.append(
                    _build_events(candidate, self.receipt_generation_id, builder.__name__, self.source_evidence)
                )
        outcome_names = family_tables(tuple(key.removesuffix(".parquet") for key in self.source_outputs))
        if outcome_names:
            journal = None if self.source_evidence is None else self.source_evidence.artifact_dir / "journal.jsonl"
            with phase_log("write-read-outcomes", tables=len(outcome_names)):
                outcome_subjects, outcome_receipts = write_recorded_outcomes(
                    journal, private / "read-outcomes", generation_id=self.receipt_generation_id, tables=outcome_names,
                    priors={name: prior.selected.select(name) for name in outcome_names})
            receipts.extend(outcome_receipts)
            for source in outcome_subjects:
                target = candidate / source.name
                shutil.copyfile(source, target)
                subjects.append(target)
        with phase_log("combine-receipts", shards=len(receipts)):
            combined = combine_receipts(receipts, candidate / "etl_receipts.parquet")
        with phase_log("unmatched-failures"):
            unmatched = has_unmatched_failures(
                combined, {name: [selection[1]] for name, selection in prior.selections.items()
                           if selection[1] is not None})  # a retired parent has no receipts to match
        if fresh_failure_datasets or unmatched:
            raise ValueError("Subject conversion refused; retained receipts require review")
        by_dataset = {p.dataset: [] for p in self.receipt_policies}
        for path in subjects:
            by_dataset[path.name if path.is_dir() else path.stem] = (
                sorted(path.rglob("*.parquet")) if path.is_dir() else [path]
            )
        # ``_defer_native_selection`` is set only by ``_run_tables``, whose ``build_generation`` admits this same pair
        # (every policy, every subject member) before anything is visible or selected. That admission is the one
        # validation; outside a run, ``remember_selection`` below pins "admitted members", so validate here.
        if not getattr(self, "_defer_native_selection", False):
            with phase_log("admission", family=self.name):
                validate_receipt_bundle(by_dataset, [combined], self.receipt_policies,
                                        generation_id=self.receipt_generation_id)
        # Private files are final here; the copies below make them visible.
        with phase_log("visible-copies", files=len(subjects)):
            visible = []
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
            shutil.copyfile(combined, output_dir / "etl_receipts.parquet")
        if not getattr(self, "_defer_native_selection", False):
            remember_selection(
                self.output_dir or output_dir,
                [
                    SelectedDataset(
                        policy.dataset, tuple(by_dataset[policy.dataset]), combined, self.receipt_generation_id
                    )
                    for policy in self.receipt_policies
                ],
            )
        return tuple(visible) if self.outputs else visible[0]
