"""Build receipt-era legislative bundles for historical reader and cutover tests."""

from __future__ import annotations

import hashlib
import inspect
import json
import shutil
from collections.abc import Callable, Collection, Mapping, Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.etl_receipts import (
    open_receipt_writer,
    ReceiptContext,
    combine_receipts,
    failure_receipt,
    split_record,
    validate_receipt_bundle,
    write_dataset,
)
from spicy_regs.legislative_documents import LegislativeShapeError, field_registry
from spicy_regs.phase_log import phase_log
from spicy_regs.navigation_read_outcomes import POLICIES as OUTCOME_POLICIES, READ_TABLES, checkpoint_rows, file_rows
from spicy_regs import legislative_receipts
from spicy_regs.legislative_receipts import (
    FILE_POLICY, FILE_STATES, RAW, _carried_bill_id_regex, _rows, restore_prior,
)


def _processor(dataset: str) -> str:
    if dataset == "native_legal_references":
        return "legislative-documents/5"
    if dataset in {"hearing_transcripts", "native_legal_reference_reads"}:
        return "legislative-documents/4"
    if dataset == "bill_publisher_summaries":
        return "legislative-documents/3"
    if dataset == "senate_expenditures":
        return "legislative-documents/2"
    # The citation routing namespace is now retained on main rows.
    return "legislative-documents/3" if dataset == "document_citations" else "legislative-documents/1"


def mapped_record(dataset: str, row: Mapping[str, Any]) -> dict:
    subject = legislative_receipts.map_subject(dataset, row)
    return (subject or {}) | {RAW: dict(row)}


def split_source_row(dataset: str, row: Mapping[str, Any], context: ReceiptContext) -> tuple[dict | None, dict]:
    """A refused native conversion retains the entire exact input and its witness."""
    try:
        mapped = mapped_record(dataset, row)
    except LegislativeShapeError as error:
        from dataclasses import replace

        failed_context = replace(context, diagnostics=dict(context.diagnostics) | {"conversion_error": str(error)})
        return None, failure_receipt(legislative_receipts.policy(dataset), failed_context, outcome="refused", raw_fields={RAW: dict(row)})
    return split_record(legislative_receipts.policy(dataset), mapped, context)


def _sha(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _members(path: Path) -> list[Path]:
    return sorted(path.rglob("*.parquet")) if path.is_dir() else [path]


def _partition_value(relative: Path, column: str) -> str:
    """Return ``<value>`` from a partitioned member's ``<column>=<value>/...`` path."""
    head = relative.parts[0] if len(relative.parts) > 1 else ""
    name, separator, value = head.partition("=")
    if not separator or name != column or not value:
        raise ValueError(f"Partitioned member path does not begin with {column}=<value>: {relative}")
    return value


def write_legislative_outputs(
    outputs: Sequence[Path],
    destination: Path,
    *,
    generation_id: str,
    source_witnesses: Sequence[Mapping] = (),
    prior_receipts: Sequence[Path] = (),
    replayed: Collection[str] = (),
    file_outcomes_table: str | None = None,
    carried_partitions: Mapping[str, Mapping[str, Any]] | None = None,
    validate: bool = True,
    bulk: bool = True,
) -> dict:
    """Create a new local bundle from explicit producer outputs, preserving partitions.

    Non-owned outputs are returned as dependency paths, never reclassified.
    Source files remain untouched and must remain retained with the build.
    """
    destination = Path(destination)
    if destination.exists():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    carried_map = dict(carried_partitions or {})
    manifest: dict[str, Any] = {
        "generation_id": generation_id,
        "subjects": {},
        "datasets": [],
        "source_outputs": {},
        "unowned_outputs": [],
        "refused_rows": {},
        "receipt_file": "etl_receipts.parquet",
        "outcome_subjects": {},
    }
    with TemporaryDirectory(prefix=".legislative-", dir=destination.parent) as temporary:
        stage = Path(temporary) / "bundle"
        stage.mkdir()
        receipt_shards, carried_receipt_shards, states = [], [], []
        excluded_carried: dict[str, tuple[str, int]] = {}
        for output in outputs:
            output = Path(output)
            dataset = output.name if output.is_dir() else output.stem
            if dataset not in field_registry():
                manifest["unowned_outputs"].append(str(output.resolve()))
                continue
            if dataset in manifest["datasets"]:
                raise ValueError(f"Repeated dataset output: {dataset}")
            carried = carried_map.get(dataset)
            if carried is not None and dataset in replayed:
                raise ValueError(f"{dataset}: cannot carry partitions of a replayed dataset")
            manifest["datasets"].append(dataset)
            dataset_started = monotonic()
            manifest["subjects"][dataset] = []
            manifest["source_outputs"][dataset] = str(output.resolve())
            manifest["refused_rows"][dataset] = 0
            members = _members(output)
            carried_subjects = tuple(carried["subjects"]) if carried is not None else ()
            if output.is_dir() and not members and not carried_subjects:
                # An empty partitioned table has no physical member. Its receipt
                # records successful emptiness, without inventing a partition key.
                from spicy_regs.etl_receipts import exact_json

                state = {"dataset": dataset, "relative_path": None, "partitioned": True, "rows": 0}
                witness = {
                    "source_id": dataset,
                    "source_uri": None,
                    "sha256": "sha256:" + hashlib.sha256(exact_json(state).encode()).hexdigest(),
                    "locator": "receipt.values.file_state",
                    "body_version": None,
                }
                states.append(
                    (
                        {"file_state": state},
                        ReceiptContext(generation_id, f"{dataset}/empty", _processor(dataset), [witness]),
                    )
                )
                (stage / dataset).mkdir()
            if carried is not None:
                if not output.is_dir():
                    raise ValueError(f"{dataset}: carried partitions require a partitioned directory output")
                partition_column = carried["partition_column"]
                carried_values = frozenset(carried["partitions"])
                for member in members:
                    relative_path = member.relative_to(output)
                    if _partition_value(relative_path, partition_column) in carried_values:
                        raise ValueError(
                            f"{dataset}: rebuilt output overlaps carried partition {_partition_value(relative_path, partition_column)}"
                        )
                entries: list[tuple[str, str, Path, Mapping[str, Any] | None]] = [
                    ("rebuilt", member.relative_to(output).as_posix(), member, None) for member in members
                ]
                for subject_path, info in zip(carried_subjects, carried["file_states"], strict=True):
                    entries.append(("carried", info["relative_path"], Path(subject_path), info))
                entries.sort(key=lambda item: item[1])
                seen_relatives = [item[1] for item in entries]
                if len(set(seen_relatives)) != len(seen_relatives):
                    raise ValueError(f"{dataset}: duplicate member path across carried and rebuilt partitions")
                carried_receipt_path = Path(carried["receipts"])
                carried_receipt_shards.append(carried_receipt_path)
                excluded_carried[dataset] = (
                    _carried_bill_id_regex(carried_values),
                    pq.read_metadata(carried_receipt_path).num_rows,
                )
            else:
                entries = [
                    (
                        "rebuilt",
                        member.relative_to(output).as_posix() if output.is_dir() and member.is_relative_to(output) else member.name,
                        member,
                        None,
                    )
                    for member in members
                ]
            for member_index, (kind, relative, member, carried_info) in enumerate(entries):
                if kind == "carried":
                    assert carried_info is not None
                    expected_schema = legislative_receipts.policy(dataset).subject_schema
                    if not pq.read_schema(member).equals(expected_schema):
                        raise ValueError(f"{dataset}: carried partition schema differs from current policy")
                    if pq.read_metadata(member).num_rows != carried_info["state"]["rows"]:
                        raise ValueError(f"{dataset}: carried partition row count differs from retained file state")
                    final_relative = f"{dataset}/{relative}"
                    target = stage / final_relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(member, target)
                    manifest["subjects"][dataset].append(final_relative)
                    from spicy_regs.etl_receipts import public_witnesses

                    states.append(
                        (
                            {"file_state": carried_info["state"]},
                            ReceiptContext(
                                generation_id,
                                f"{dataset}/member/{member_index}",
                                carried_info["processor"],
                                public_witnesses(carried_info["witnesses"]),
                            ),
                        )
                    )
                    continue
                digest = _sha(member)
                retained_member = destination / member.relative_to(stage) if member.is_relative_to(stage) else member
                witness = {
                    "source_id": dataset,
                    "source_uri": None,
                    "sha256": digest,
                    "locator": None,
                    "body_version": None,
                }
                member_context = ReceiptContext(
                    generation_id,
                    f"{dataset}/member/{member_index}",
                    _processor(dataset),
                    [witness, *source_witnesses],
                )
                with pq.ParquetFile(member) as source:
                    file_state = {
                        "dataset": dataset,
                        "relative_path": relative,
                        "partitioned": output.is_dir(),
                        "schema": source.schema_arrow.serialize().to_pybytes(),
                        "metadata": list((source.metadata.metadata or {}).items()),
                        "sha256": digest,
                        "source_path": str(retained_member.resolve()),
                        "rows": source.metadata.num_rows,
                    }
                states.append(({"file_state": file_state}, member_context))
                failures = []

                def row_context(row_index):
                    return ReceiptContext(generation_id, f"{dataset}/{member_index}/{row_index}",
                                          _processor(dataset), [dict(witness, locator=f"row:{row_index}"), *source_witnesses])

                def records():
                    for row_index, row in enumerate(_rows(member)):
                        context = row_context(row_index)
                        try:
                            mapped = mapped_record(dataset, row)
                        except LegislativeShapeError as error:
                            from dataclasses import replace

                            failed = replace(context, diagnostics={"conversion_error": str(error)})
                            failures.append(
                                failure_receipt(legislative_receipts.policy(dataset), failed, outcome="refused", raw_fields={RAW: row})
                            )
                            manifest["refused_rows"][dataset] += 1
                            continue
                        yield mapped, context

                shard_dir = stage / ".shards" / dataset / str(member_index)
                from spicy_regs import congress_bulk, etl_bulk

                selected = legislative_receipts.policy(dataset)
                if bulk and congress_bulk.mapped_eligible(pq.read_schema(member), selected):
                    shard_dir.mkdir(parents=True)
                    subject_path, receipts = shard_dir / f"{dataset}.parquet", shard_dir / "etl_receipts.parquet"
                    def mapper(raw):
                        converted = mapped_record(dataset, raw)
                        return None if selected.receipt_only else {name: converted[name] for name in selected.subject_schema.names}
                    def attempt(raw, ordinal):
                        result = split_source_row(dataset, raw, row_context(ordinal))
                        if result[1]["outcome"] == "refused":
                            manifest["refused_rows"][dataset] += 1
                        return result
                    routed = congress_bulk.write_mapped_bundle(
                        member, subject_path, receipts, policy=selected, generation_id=generation_id,
                        processor=_processor(dataset), mapper=mapper, row_attempt=attempt, processing_field=RAW,
                        attempt_prefix=f"{dataset}/{member_index}/", witness=witness, witnesses=source_witnesses,
                        locator_prefix="row:", refusals_last=True,
                    )
                    if routed:
                        logger.warning("legislative-write route=bulk dataset={} row_decisions={}", dataset, routed)
                    subject = None if selected.receipt_only else subject_path
                else:
                    if bulk:
                        etl_bulk.log_row_fallback("legislative-write", etl_bulk.NotBulkEligible("source value types have no proven SQL spelling"),
                                                  dataset=dataset, rows=pq.ParquetFile(member).metadata.num_rows)
                    subject, receipts = write_dataset(records(), shard_dir, selected, failures=failures, validate=False)
                receipt_shards.append(receipts)
                if subject is not None:
                    final_relative = f"{dataset}/{relative}" if output.is_dir() else f"{dataset}.parquet"
                    target = stage / final_relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(subject, target)
                    manifest["subjects"][dataset].append(final_relative)
            if dataset in READ_TABLES:
                name = READ_TABLES[dataset]
                checkpoint_digest = _sha(output)
                def recorded_checkpoints():
                    for ordinal, (_, row, raw) in enumerate(checkpoint_rows(dataset, output, generation_id=generation_id)):
                        yield row | {"recorded_event": raw}, ReceiptContext(generation_id,
                            f"{dataset}/checkpoint/{ordinal}", "navigation-read-outcomes/1",
                            [{"source_id": dataset, "source_uri": None, "sha256": checkpoint_digest,
                              "locator": f"row:{ordinal}", "body_version": None}])
                subject, receipts = write_dataset(recorded_checkpoints(), stage / ".outcomes" / name,
                                                   OUTCOME_POLICIES[name], validate=False)
                if subject is None:
                    raise ValueError(f"Main read-outcome policy has no subject: {name}")
                shutil.copyfile(subject, stage / f"{name}.parquet")
                receipt_shards.append(receipts)
                manifest["outcome_subjects"][name] = [f"{name}.parquet"]
            logger.info("receipt-phase write-legislative-dataset dataset={} members={} seconds={:.1f} status=ok",
                        dataset, len(entries), monotonic() - dataset_started)
        if not manifest["datasets"]:
            raise ValueError("No owned legislative producer outputs selected")
        with phase_log("write-file-states", files=len(states)):
            _, state_receipts = write_dataset(states, stage / ".shards" / FILE_STATES, FILE_POLICY, validate=False)
        receipt_shards.append(state_receipts)
        if file_outcomes_table is not None:
            selected_policy = OUTCOME_POLICIES[file_outcomes_table]
            mapped = manifest["subjects"] | manifest["outcome_subjects"]
            subject, receipts = write_dataset(
                ((row | {"recorded_event": raw}, context) for row, raw, context in
                 file_rows(states, mapped, stage, generation_id=generation_id)),
                stage / ".outcomes" / file_outcomes_table, selected_policy, validate=False)
            if subject is None:
                raise ValueError(f"Main file-outcome policy has no subject: {file_outcomes_table}")
            shutil.copyfile(subject, stage / f"{file_outcomes_table}.parquet")
            receipt_shards.append(receipts)
            manifest["outcome_subjects"][file_outcomes_table] = [f"{file_outcomes_table}.parquet"]
        with phase_log("combine-legislative-receipts", shards=len(receipt_shards)):
            combine_receipts(receipt_shards, stage / manifest["receipt_file"])
        manifest["fresh_refused_rows"] = dict(manifest["refused_rows"])
        if excluded_carried and not prior_receipts:
            raise ValueError("Carried partitions require prior_receipts")
        if prior_receipts:
            # Carry once over the complete dataset, including all partitions. A
            # shard cannot decide whether another shard resolved a prior refusal.
            import pyarrow.compute as pc
            import pyarrow.dataset as ds
            compute: Any = pc
            from spicy_regs.receipt_history import (
                RefusalIdentity, carry_receipt_history, crs_revision_identity_migrations,
            )

            # A replayed dataset's prior was replay-required (policy_migrations): its rows were rebuilt from
            # originals, so its receipts are not carried and no new receipt cites them as a predecessor.
            active = [name for name in (*manifest["datasets"], *manifest["outcome_subjects"], FILE_STATES)
                      if name not in replayed]
            excluded_counts = dict.fromkeys(excluded_carried, 0)
            with phase_log("scope-legislative-prior", priors=len(prior_receipts)):
                scoped = stage / ".shards" / "selected-prior.parquet"
                with open_receipt_writer(scoped) as writer:
                    for path in prior_receipts:
                        with pq.ParquetFile(path) as previous:
                            for batch in previous.iter_batches(batch_size=50_000):
                                scoped_rows = pa.Table.from_batches([batch]).filter(ds.field("dataset").isin(active))
                                if scoped_rows.filter(
                                    (ds.field("dataset") == "bill_publisher_summaries") &
                                    (ds.field("policy_version") != legislative_receipts.policy("bill_publisher_summaries").policy_version)
                                ).num_rows:
                                    raise ValueError("CRS summary prior uses an incompatible clock policy; replay retained originals")
                                for carried_dataset, (pattern, _) in excluded_carried.items():
                                    mask = (
                                        (ds.field("dataset") == carried_dataset)
                                        & (ds.field("outcome") == "accepted")
                                    )
                                    candidates = scoped_rows.filter(mask)
                                    if candidates.num_rows:
                                        in_carried = compute.fill_null(
                                            compute.match_substring_regex(candidates["identity_json"], pattern), False
                                        )
                                        matched = candidates.filter(in_carried).num_rows
                                        if matched:
                                            excluded_counts[carried_dataset] += matched
                                            keep_mask = compute.invert(
                                                compute.and_kleene(
                                                    compute.and_kleene(
                                                        compute.equal(scoped_rows["dataset"], carried_dataset),
                                                        compute.equal(scoped_rows["outcome"], "accepted"),
                                                    ),
                                                    compute.fill_null(
                                                        compute.match_substring_regex(scoped_rows["identity_json"], pattern),
                                                        False,
                                                    ),
                                                )
                                            )
                                            scoped_rows = scoped_rows.filter(keep_mask)
                                if scoped_rows.num_rows:
                                    writer.write_table(scoped_rows)
            for carried_dataset, (_, expected_count) in excluded_carried.items():
                if excluded_counts[carried_dataset] != expected_count:
                    raise ValueError(
                        f"{carried_dataset}: carried receipt count {expected_count} differs from prior rows {excluded_counts[carried_dataset]}"
                    )
            identities, migrations = {}, {}
            for name in manifest["datasets"]:
                current_policy = legislative_receipts.policy(name)
                keys = current_policy.identity_fields
                migrations.update(crs_revision_identity_migrations(
                    current_policy, lambda raw, name=name: legislative_receipts.map_subject(name, raw)))
                raw_names = {field["name"] for field in field_registry()[name]["fields"]}
                if keys and set(keys) <= raw_names:
                    identities[name] = RefusalIdentity(keys, RAW)
            receipt_path = stage / manifest["receipt_file"]
            carry_receipt_history(receipt_path, [scoped], receipt_path, refusal_identities=identities,
                                  identity_migrations=migrations)
            if carried_receipt_shards:
                with phase_log("append-carried-receipts", shards=len(carried_receipt_shards)):
                    combined_carried = stage / ".shards" / "combined-with-carried.parquet"
                    combine_receipts([receipt_path, *carried_receipt_shards], combined_carried)
                    combined_carried.replace(receipt_path)
            with phase_log("count-legislative-refusals", datasets=len(manifest["datasets"])):
                held = ds.dataset(receipt_path, format="parquet")
                for name in manifest["datasets"]:
                    manifest["refused_rows"][name] = held.count_rows(
                        filter=(ds.field("dataset") == name) & (ds.field("outcome") == "refused"))
        if validate:
            with phase_log("legislative-admission"):
                validate_receipt_bundle(
                    {name: [stage / f for f in paths] for name, paths in
                     (manifest["subjects"] | manifest["outcome_subjects"]).items()} | {FILE_STATES: []},
                    [stage / manifest["receipt_file"]],
                    [legislative_receipts.policy(n) for n in manifest["datasets"]] + [FILE_POLICY] +
                    [OUTCOME_POLICIES[n] for n in manifest["outcome_subjects"]],
                    generation_id=generation_id,
                )
        # Staging shards are private duplicates; the admitted bundle has one shared receipt member.
        shutil.rmtree(stage / ".shards")
        if (stage / ".outcomes").exists():
            shutil.rmtree(stage / ".outcomes")
        (stage / "legislative-bundle.json").write_text(json.dumps(manifest, indent=2) + "\n")
        from rulespec_artifacts import publish_directory_no_replace

        publish_directory_no_replace(stage, destination)
    return manifest


def build_with_receipts(
    builder: Callable[..., Path | tuple[Path, ...]],
    source_directory: Path,
    destination: Path,
    *,
    generation_id: str,
    prior_bundle: Path | None = None,
    builder_kwargs: Mapping[str, Any] | None = None,
    source_witnesses: Sequence[Mapping] = (),
) -> dict:
    """Run an actual family producer with verified priors, then split its outputs.

    Callers supply retained/injected source readers for local-only builds.
    Download fallback is deliberately disabled: a missing pinned prior refuses
    source qualification through the producer's existing initial-build behavior.
    """
    source_directory.mkdir(parents=True, exist_ok=False)
    kwargs = dict(builder_kwargs or {})
    if {"download_prior", "download_members"} & set(kwargs):
        raise ValueError("Receipt builds select priors through prior_bundle only")
    if prior_bundle is not None:
        prior_manifest = json.loads((prior_bundle / "legislative-bundle.json").read_text())
        if prior_manifest["unowned_outputs"]:
            raise ValueError(
                "Mixed-owner producer requires the integrated family prior; owned-only rows cannot qualify it"
            )
    priors = {} if prior_bundle is None else restore_prior(prior_bundle, source_directory / ".verified-prior")

    def download_prior(key: str, target: Path) -> bool:
        name = key.removesuffix(".parquet")
        if name not in priors:
            return False
        source = priors[name]
        if source.is_dir():
            raise ValueError("Partitioned prior requested as a single file")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        return True

    def download_members(key: str, target: Path) -> list[Path]:
        source = priors.get(key.removesuffix(".parquet"))
        if source is None:
            return []
        target.mkdir(parents=True, exist_ok=True)
        result = []
        for member in _members(source):
            relative = member.relative_to(source) if source.is_dir() else Path(member.name)
            output = target / relative
            output.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(member, output)
            result.append(output)
        return result

    if "download_members" in inspect.signature(builder).parameters:
        kwargs["download_members"] = download_members
    built = builder(source_directory, download_prior=download_prior, **kwargs)
    return write_legislative_outputs(
        built if isinstance(built, tuple) else (built,),
        destination,
        generation_id=generation_id,
        source_witnesses=source_witnesses,
        prior_receipts=() if prior_bundle is None else (prior_bundle / "etl_receipts.parquet",),
    )


def admit_bundle(bundle: Path, destination: Path, *, family: str = "legislative-documents"):
    """Qualify a local scoped generation through the shared admission path.

    Global publication combines other owners' policies and regenerates serving
    declarations. This artifact records local-partial status explicitly.
    """
    from spicy_regs.generations import build_generation, verify_generation
    from spicy_regs.native_types import described_schema

    manifest = json.loads((bundle / "legislative-bundle.json").read_text())
    files, partitions = [], {}
    for dataset, members in manifest["subjects"].items():
        if legislative_receipts.policy(dataset).receipt_only:
            continue
        if members and members[0].startswith(dataset + "/"):
            files.append(bundle / dataset)
            partitions[dataset + ".parquet"] = tuple(p.split("=", 1)[0] for p in Path(members[0]).parts[1:-1])
        else:
            files.append(bundle / f"{dataset}.parquet")
    for members in manifest.get("outcome_subjects", {}).values():
        files.extend(bundle / path for path in members)
    policies = ([legislative_receipts.policy(n) for n in manifest["datasets"]] + [FILE_POLICY] +
                [OUTCOME_POLICIES[n] for n in manifest.get("outcome_subjects", {})])
    artifact = build_generation(
        destination,
        family=family,
        files=files,
        expected_keys=tuple(p.dataset + ".parquet" for p in policies if not p.receipt_only),
        schemas={p.dataset: described_schema(p.subject_schema) for p in policies if not p.receipt_only},
        partitioned=partitions,
        publication_status="local-partial",
        receipt_path=bundle / manifest["receipt_file"],
        receipt_policies=policies,
        receipt_generation_id=manifest["generation_id"],
    )
    verify_generation(destination, expected_pin=artifact.pin)
    return artifact
