"""Read legislative subjects and file state from historical receipt bundles."""

from __future__ import annotations

import itertools
import json
from collections.abc import Collection, Iterable, Sequence
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.etl_receipts import DatasetPolicy, select_receipts
from spicy_regs.legislative_documents import (
    field_registry,
    map_subject,
    recorded_subject,
    subject_schema,
)
from spicy_regs.govinfo_revisions import DATED_TABLES
from spicy_regs.transforms.parquet_rows import write_rows
from spicy_regs.navigation_read_outcomes import POLICIES as OUTCOME_POLICIES


RAW = "raw_source_row"
FILE_STATES = "legislative_document_file_states"
FILE_POLICY = DatasetPolicy(FILE_STATES, pa.schema([]), (), ("file_state",), receipt_only=True)


def policy(dataset: str) -> DatasetPolicy:
    spec = field_registry()[dataset]
    return DatasetPolicy(
        dataset,
        subject_schema(dataset),
        () if spec["processing_only"] else tuple(spec["identity_fields"]),
        (RAW,),
        # committee_reports/2 moves per-letter columns to committee_report_cbo_letters (ss-uep5).
        # Summary /3 retains both source clocks and schema context. Earlier readers dropped
        # the legacy summary clock, so only a replay of retained originals can qualify it.
        # GovInfo /3 defines dated keys for fresh builds; no implicit prior-key migration.
        # Senate /2 preserves funding designations as source strings, including X and 0509.
        # native_legal_references/3 adds release-point usc_title/usc_section_key
        # candidate keys for selected-target-lookup/2 (ss-xpyk); /4 appends /004
        # character-offset spans and rendition_span_start/end (ss-tdf4) while
        # keeping /1, /2 and /3 priors readable. native_legal_reference_reads/3
        # adds text_rendition/text_offset_unit/text_rendition_sha256 (ss-tdf4).
        policy_version=(
            "legislative-documents/4"
            if dataset in {"hearing_transcripts", "native_legal_references"}
            else "legislative-documents/3"
            if dataset in DATED_TABLES
            or dataset in {"bill_publisher_summaries", "native_legal_reference_reads"}
            else "legislative-documents/2"
            if dataset in {"document_citations", "bill_versions", "senate_expenditures"}
            else "legislative-documents/1"
        ),
        receipt_only=spec["processing_only"],
    )


def input_policy(dataset: str, subjects: Sequence[Path]) -> DatasetPolicy:
    """Read only an exact current or declared earlier subject shape.

    An earlier native read scope had no subject files. Its unchanged observed
    receipts remain readable, then the next writer creates a main scope row.
    """
    from spicy_regs.etl_receipts import selected_subject_policy

    current = policy(dataset)
    return selected_subject_policy(current, subjects)


def _rows(path: Path) -> Iterable[dict]:
    # Do not infer Hive partition values: the stored source spelling is evidence.
    with pq.ParquetFile(path) as source:
        for batch in source.iter_batches(batch_size=2000):
            yield from batch.to_pylist()


def _carried_bill_id_regex(partitions: Collection[str]) -> str:
    """Match ``exact_json`` ``identity_json`` whose first identity field ``bill_id`` starts with one of ``partitions``."""
    import re

    escaped = "|".join(re.escape(value) for value in sorted(partitions))
    return rf'^\["list",\[\["list",\[\["str","bill_id"\],\["str","(?:{escaped})-'


def _processing_rows(receipts: Path, dataset_policy: DatasetPolicy, generation_id: str) -> Iterable[dict]:
    """Replay observations from a pair already admitted by ``restore_prior``."""
    from spicy_regs.etl_receipts import decode_exact_json

    for receipt in _rows(receipts):
        if receipt["outcome"] == "observed":
            yield decode_exact_json(receipt["processing_json"])


def retained_source_rows(dataset, dataset_policy, records):
    """Restore the source spelling using the same mapping and ambiguity checks."""
    if dataset == "senate_expenditures":
        from spicy_regs.etl_receipts import receipt_policies

        if dataset_policy.descriptor() not in [p.descriptor() for p in receipt_policies(policy(dataset))]:
            raise ValueError("Selected Senate funding policy differs from its exact declaration")
    seen = set()
    for record in records:
        raw = record[RAW]
        if dataset_policy.receipt_only:
            map_subject(dataset, raw)
            identity = tuple(raw[k] for k in field_registry()[dataset]["identity_fields"])
            if identity in seen:
                raise ValueError("Ambiguous selected processing scope")
            seen.add(identity)
        elif recorded_subject(dataset, raw, record, policy_version=dataset_policy.policy_version) != {
            k: v for k, v in record.items() if k != RAW
        }:
            raise ValueError("Retained conversion input disagrees with its native subject")
        yield raw


def _bulk_source_rows(con, dataset, selected_policy, subjects, states, start, receipts):
    """Decode ordered source batches, retaining the mapper's complete reproduction check."""
    from spicy_regs import etl_bulk
    from spicy_regs.etl_receipts import decode_exact_json
    import pyarrow.dataset as ds

    schemas = [pa.ipc.read_schema(pa.BufferReader(state["schema"])) for state in states if state["relative_path"] is not None]
    if not schemas:
        return iter(())
    schema = schemas[0]
    if not all(all(pa.types.is_string(field.type) for field in item) and item.equals(schema) for item in schemas):
        raise etl_bulk.NotBulkEligible("Legislative retained source schemas require the exact row decoder")
    names = sorted(schema.names)
    # Share the JSON parse across names, type tags and values, as Congress restore does.
    paths = [f"$[1][0][1][1][{i}]{suffix}" for i in range(len(names)) for suffix in ("[0]", "[1][0]", "[1][1]")]
    values = "json_extract_string(processing_json, [" + ", ".join(etl_bulk._literal(path) for path in paths) + "])"
    plain = " AND ".join([
        "json_array_length(processing_json, '$[1]') = 1",
        "json_extract_string(processing_json, '$[1][0][0]') = 'raw_source_row'",
        "json_extract_string(processing_json, '$[1][0][1][0]') = 'dict'",
        f"json_array_length(processing_json, '$[1][0][1][1]') = {len(names)}",
        *[f"_source_values[{3 * i + 1}] = {etl_bulk._literal(name)}" for i, name in enumerate(names)],
        *[f"_source_values[{3 * i + 2}] IN ('str','null')" for i in range(len(names))],
    ])
    columns = ", ".join(f'_source_values[{3 * names.index(field.name) + 3}] AS "{field.name}"' for field in schema)
    query = f"""WITH extracted AS MATERIALIZED (
        SELECT *, {values} AS _source_values FROM legislative_restore_batch)
        SELECT {columns}, _selected_subject,
            CASE WHEN NOT coalesce({plain}, false) THEN processing_json END AS _raw_reference
        FROM extracted ORDER BY _held_ordinal"""

    def source_batches():
        if selected_policy.receipt_only:
            # This file is already selected and admitted. Preserve its physical observed-row order.
            with pq.ParquetFile(receipts) as source:
                position = 0
                for batch in source.iter_batches(batch_size=2000, columns=["outcome", "processing_json"]):
                    etl_bulk.checkpoint()
                    table = pa.Table.from_batches([batch]).filter(ds.field("outcome") == "observed").select(["processing_json"])
                    yield table.append_column("_selected_subject", pa.nulls(table.num_rows)).append_column(
                        "_held_ordinal", pa.arange(position, position + table.num_rows))
                    position += table.num_rows
            return
        offset = start
        fields = ", ".join(f'"{field.name}" := held."{field.name}"' for field in selected_policy.subject_schema)
        joined = f"""SELECT struct_pack({fields}) AS _selected_subject, r.processing_json, held._held_ordinal
            FROM legislative_restore_subjects held
            JOIN (SELECT * FROM subject_receipts WHERE n >= ? AND n < ?) m ON m.n=held._held_ordinal
            JOIN receipts r ON r.n=m.receipt ORDER BY held._held_ordinal"""
        for path in subjects:
            with pq.ParquetFile(path) as source:
                for batch in source.iter_batches(batch_size=2000):
                    etl_bulk.checkpoint()
                    held = pa.Table.from_batches([batch]).append_column("_held_ordinal", pa.arange(offset, offset + batch.num_rows))
                    con.register("legislative_restore_subjects", held)
                    try:
                        # Finish this bounded join before starting another statement on the same connection.
                        restored = con.execute(joined, [offset, offset + batch.num_rows]).to_arrow_table()
                    finally:
                        con.unregister("legislative_restore_subjects")
                    if restored.num_rows != batch.num_rows:
                        raise ValueError("Receipt replay did not reconstruct every legislative source batch")
                    yield restored
                    offset += batch.num_rows

    def records():
        for source in source_batches():
            for batch in source.to_batches(max_chunksize=2000):
                # Slice the retained JSON too: narrow subjects can carry large original source text.
                # One row and Arrow backing buffers can exceed this logical-byte bound.
                for piece in etl_bulk._insert_batches(batch):
                    con.register("legislative_restore_batch", piece)
                    try:
                        table = con.execute(query).to_arrow_table()
                    finally:
                        con.unregister("legislative_restore_batch")
                    raws = table.select(schema.names).to_pylist()
                    for raw, subject, reference in zip(raws, table['_selected_subject'].to_pylist(), table['_raw_reference'].to_pylist(), strict=True):
                        if reference is not None:
                            raw = decode_exact_json(reference)[RAW]
                        yield (subject or {}) | {RAW: raw}

    return retained_source_rows(dataset, selected_policy, records())


def restore_prior(bundle: Path, destination: Path, *, bulk: bool = True) -> dict[str, Path]:
    """Rebuild exact source-owner inputs after one complete pair admission.

    Partition states and source-to-subject reproduction remain mandatory. A
    receipt generation may be older than its selected publication generation.
    """
    from spicy_regs import etl_bulk

    bundle = Path(bundle)
    manifest = json.loads((bundle / "legislative-bundle.json").read_text())
    if any(manifest.get("fresh_refused_rows", manifest["refused_rows"]).values()):
        raise ValueError("A bundle with conversion refusals cannot qualify an incremental prior")
    destination.mkdir(parents=True, exist_ok=False)
    generation = manifest["generation_id"]
    with TemporaryDirectory(prefix=".receipt-select-", dir=destination) as temp, ExitStack() as stack:
        selected = Path(temp)
        receipts = bundle / manifest["receipt_file"]
        selected_policies = {n: input_policy(n, [bundle / p for p in manifest["subjects"][n]]) for n in manifest["datasets"]}
        subject_paths = {n: [bundle / p for p in paths] for n, paths in (manifest["subjects"] | manifest.get("outcome_subjects", {})).items()} | {FILE_STATES: []}
        policies = list(selected_policies.values()) + [FILE_POLICY] + [OUTCOME_POLICIES[n] for n in manifest.get("outcome_subjects", {})]
        con = None
        if bulk:
            try:
                con = stack.enter_context(etl_bulk._validated_bundle(subject_paths, [receipts], policies,
                    generation_id=generation, retain_processing=True))
            except etl_bulk.NotBulkEligible as error:
                etl_bulk.log_row_fallback("legislative-restore", error, dataset=",".join(manifest["datasets"]))
                etl_bulk.reference_fallback(error)
        row_con = None
        if con is None:
            import sqlite3
            from spicy_regs import etl_receipts

            # Keep the reference reader's admitted index for replay rather than
            # loading and validating the same receipts again for each dataset.
            row_con = sqlite3.connect(str(selected / "reference.db"))
            stack.callback(row_con.close)
            registered = etl_receipts._bundle_policies(subject_paths, [receipts], policies)
            etl_receipts._load_receipts(row_con, [receipts], registered, generation)
            for _ in etl_receipts._match_subjects(row_con, subject_paths, registered):
                pass
        starts, offset = {}, 0
        for name, paths in subject_paths.items():
            starts[name] = offset
            offset += sum(pq.read_metadata(path).num_rows for path in paths)
        file_receipts = select_receipts(receipts, selected / "files.parquet", dataset=FILE_STATES)
        file_states = [r["file_state"] for r in _processing_rows(file_receipts, FILE_POLICY, generation)]
        outputs = {}
        for dataset in manifest["datasets"]:
            dataset_policy = selected_policies[dataset]
            dataset_receipts = select_receipts(receipts, selected / f"{dataset}.parquet", dataset=dataset)
            states = [state for state in file_states if state["dataset"] == dataset]
            if not states or len({state["relative_path"] for state in states}) != len(states):
                raise ValueError("Missing or duplicate retained source file state")
            expected = None
            if con is not None:
                try:
                    expected = _bulk_source_rows(con, dataset, dataset_policy, subject_paths[dataset], states, starts[dataset], dataset_receipts)
                except etl_bulk.NotBulkEligible as error:
                    etl_bulk.log_row_fallback("legislative-decode", error, dataset=dataset)
                    etl_bulk.reference_fallback(error)
            if expected is None:
                if dataset_policy.receipt_only:
                    records = _processing_rows(dataset_receipts, dataset_policy, generation)
                elif con is not None:
                    records = etl_bulk._replay_admitted_subjects(con, subject_paths[dataset], dataset_policy, start=starts[dataset])
                else:
                    assert row_con is not None
                    row_con.execute("UPDATE receipts SET used=0 WHERE dataset=?", [dataset])
                    records = (subject | processing for subject, processing in etl_receipts._match_subjects(
                        row_con, {dataset: subject_paths[dataset]}, {dataset: dataset_policy}))
                expected = retained_source_rows(dataset, dataset_policy, records)
            expected = iter(expected)
            for state in states:
                if state["relative_path"] is None:
                    if len(states) != 1 or not state["partitioned"] or state["rows"] != 0:
                        raise ValueError("Invalid empty partitioned source state")
                    target = destination / dataset
                    target.mkdir(parents=True)
                    outputs[dataset] = target
                    continue
                relative = Path(dataset) / state["relative_path"] if state["partitioned"] else Path(f"{dataset}.parquet")
                if relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("Invalid retained member path")
                target = destination / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                schema = pa.ipc.read_schema(pa.BufferReader(state["schema"]))
                write_rows(itertools.islice(expected, state["rows"]), target, schema)
                if pq.read_metadata(target).num_rows != state["rows"]:
                    raise ValueError("Missing raw inputs for retained source file")
                outputs[dataset] = destination / dataset if state["partitioned"] else target
            if next(expected, None) is not None:
                raise ValueError("Extra prior receipt inputs without retained source rows")
        return outputs
