"""Legislative-document tables without per-row receipts (ss-vse3): builder rows to public tables, and back.

The legislative builders write and merge all-VARCHAR rows in their spicy-docs contract shape; the public
table is those rows mapped by ``legislative_documents.map_subject``. A family whose installed policies are
marked ``receipts_retired`` maps its outputs here and writes no ``etl_receipts.parquet`` and no
``legislative_document_file_states`` receipts, while continuing to publish its read-outcome and
document-file-outcome tables cleanly.

- :func:`to_public` refuses the whole table on any row ``map_subject`` refuses or on any duplicate or null
  identity, preserves non-checkpoint custom Parquet KV metadata on the published Parquet file, and writes
  builder-only checkpoint columns to internal sibling Parquet sidecars under ``processing_checkpoints/``.
- :func:`as_builder_input` reads published tables of :data:`READABLE` back into the builder's all-VARCHAR
  shape, preserving custom Parquet KV metadata (falling back on the first receipts-free night to
  ``source_metadata`` retained in the family's public ``*_document_file_outcomes`` table when the prior
  public table predated KV preservation). For retired ``receipt_only`` read-checkpoint datasets such as
  ``committee_report_reads``, it projects the builder's checkpoint columns from the published outcome table
  (``committee_report_read_outcomes``).
"""

from __future__ import annotations

import base64
import hashlib
import json
import shutil
import zlib
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from decimal import Decimal
from functools import cache, lru_cache
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING, Any

from spicy_regs.citation_sources import check_citation_key
from spicy_regs.legislative_documents import (
    LegislativeShapeError,
    _key,
    body_version_id,
    duckdb_schema,
    field_registry,
    map_subject,
    printing_id,
    subject_schema,
)

if TYPE_CHECKING:
    import pyarrow as pa

#: Public read-outcome tables corresponding to retired processing-only read tables.
#: Mirrors ``navigation_read_outcomes.READ_TABLES`` without importing pyarrow in MCP serving.
_READ_TABLES: Mapping[str, str] = {
    "committee_report_reads": "committee_report_read_outcomes",
    "document_citation_reads": "document_citation_read_outcomes",
}

PRINT_SUBJECTS = frozenset({
    "house_activity_reports", "budget_volumes", "bill_committee_actions", "document_citations",
})

BILL_TABLES = frozenset({
    "bill_publisher_summaries", "bill_versions", "bill_sections", "section_diffs", "section_diff_items",
    "financial_changes", "section_classifications", "bill_summaries", "diff_summaries", "cbo_cost_estimates",
})

#: Retired legislative datasets whose published tables read back cleanly as builder inputs.
READABLE: frozenset[str] = frozenset({
    "laws",
    "law_code_sections",
    "table3_records",
    "law_sections",
    "senate_expenditures",
    "native_legal_references",
    "native_legal_reference_reads",
    "committee_reports",
    "report_sections",
    "hearing_transcripts",
    "hearing_bill_links",
    "committee_report_cbo_letters",
    "committee_report_reads",
    "document_citation_reads",
}) | BILL_TABLES | PRINT_SUBJECTS

#: Datasets whose pre-retirement live Parquet files lacked Parquet KV metadata because the receipt writer
#: recorded ``source_metadata`` in the family's public ``*_document_file_outcomes`` table instead.
FILE_TABLE_FOR_DATASET: Mapping[str, str] = {
    "table3_records": "laws_document_file_outcomes",
    "senate_expenditures": "senate_expenditures_document_file_outcomes",
    **dict.fromkeys(PRINT_SUBJECTS, "print_citations_document_file_outcomes"),
}

# These builders seed their checkpoints from processing columns held only in receipt-era priors.
RECEIPT_CHECKPOINT_DATASETS = frozenset({"laws", "law_sections", "hearing_transcripts"}) | PRINT_SUBJECTS

#: Bounded batch size matching ``legislative_receipts`` (keeps wide text tables such as ``hearing_transcripts`` small).
_BATCH = 2_000
_PRINT_CONTEXT = b"spicy_regs.print_source_context.v1."
_PRINT_CONTEXT_MAX_BYTES = 16 * 1024 * 1024


@cache
def _print_context_fields(dataset: str) -> tuple[str, ...]:
    if dataset not in PRINT_SUBJECTS:
        return ()
    return tuple(f["name"] for f in field_registry()[dataset]["fields"] if f["decision"] == "move-to-receipt")


def _sha(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _custom_metadata(path: Path) -> dict[bytes, bytes]:
    from spicy_regs.processing_checkpoints import SOURCE_COLUMNS_KEY, custom_metadata

    return {
        k: v
        for k, v in custom_metadata(path).items()
        if not k.startswith(_PRINT_CONTEXT) and k != SOURCE_COLUMNS_KEY
    }


def has_checkpoint_metadata(path: Path) -> bool:
    """Whether ``path`` already carries ``spicy_regs.read_checkpoints.*`` Parquet KV metadata."""
    from spicy_regs.processing_checkpoints import PREFIX, custom_metadata

    return any(key.startswith(PREFIX) for key in custom_metadata(path))


def _file_outcome_metadata(dataset: str, file_outcomes: Sequence[Path]) -> dict[bytes, bytes]:
    """Recover non-Arrow custom Parquet KV metadata recorded in ``*_document_file_outcomes``."""
    import pyarrow.parquet as pq

    recovered: dict[bytes, bytes] = {}
    for outcome_path in file_outcomes:
        with pq.ParquetFile(outcome_path) as reader:
            for batch in reader.iter_batches(columns=["source_dataset", "source_metadata"]):
                for row in batch.to_pylist():
                    if row.get("source_dataset") != dataset:
                        continue
                    for entry in row.get("source_metadata") or ():
                        key = base64.b64decode(entry["key_base64"])
                        if key == b"ARROW:schema":
                            continue
                        recovered[key] = base64.b64decode(entry["value_base64"])
    return recovered


def _source_rows(path: Path):
    import pyarrow.parquet as pq

    # Do not infer Hive partition values: the stored source spelling is evidence.
    with pq.ParquetFile(path) as reader:
        for batch in reader.iter_batches(batch_size=_BATCH):
            yield from batch.to_pylist()


@cache
def _bill_checkpoint_columns(dataset: str) -> tuple[str, ...]:
    if dataset not in BILL_TABLES or dataset == "bill_sections":
        return ()
    # Printing keys do not spell their original source. These JSON fields also
    # carry values (e.g. CBO restatement URLs) the native shape does not keep.
    return tuple(
        field["name"] for field in field_registry()[dataset]["fields"]
        if field["target"] is None or field["decision"] == "stable-key"
        or field["name"] in {"restatements_json", "financial_from_amounts_json", "financial_to_amounts_json"}
    )


@lru_cache(maxsize=4096)
def _section_source(bill_id: str, version_code: str, key: str) -> str:
    from spicy_docs.schemas.bill_version_tables import BILL_VERSION_SOURCES

    source = next((name for name in BILL_VERSION_SOURCES
                   if printing_id(bill_id, version_code, name) == key), None)
    if source is None:
        raise ValueError("bill_sections: printing identity does not match a declared source")
    return source


def _section_processing_fields(row: Mapping[str, Any]) -> dict[str, str | None]:
    """Invert the section producer's source key, duplicate path and body digest."""
    from spicy_docs.schemas.tables import digest, joined

    source = _section_source(row["bill_id"], row["version_code"], row["printing_id"])
    path = row["match_path"]
    if path is not None and any(not isinstance(part, str) for part in path):
        raise ValueError("bill_sections: match path contains a non-text element")
    body_digest = digest(row["body"])
    if body_version_id(body_digest) != row["body_version_id"]:
        raise ValueError("bill_sections: body digest differs from its published identity")
    return {"source": source, "match_path": None if path is None else joined(path), "body_sha256": body_digest}


def _write_print_context(writer, fields, rows, group):
    # The unchanged public schema omits evidence such as page, rendition and
    # rule version. Keep just the omitted columns, tied to this row group by
    # the same immutable Parquet member, without a second set of row identities.
    if fields:
        values = [[row.get(name) for row in rows] for name in fields]
        encoded = json.dumps(values, separators=(",", ":"), ensure_ascii=False).encode()
        if len(encoded) > _PRINT_CONTEXT_MAX_BYTES:
            raise ValueError("Print source context exceeds its row-group byte limit")
        writer.add_key_value_metadata({_PRINT_CONTEXT + str(group).encode(): base64.b64encode(zlib.compress(encoded))})


def _write_mapped_member(
    dataset: str,
    source: Path,
    destination: Path,
    *,
    schema: pa.Schema,
    identity_fields: tuple[str, ...],
    seen: set[tuple[Any, ...]],
    ordinal_start: int = 0,
    checkpoint_path: Path | None = None,
) -> int:
    import pyarrow as pa
    from spicy_regs.processing_checkpoints import column_schema, sidecar_path
    from spicy_regs.parquet_layout import ParquetWriter, row_group_slices

    metadata = _custom_metadata(source)
    out_schema = schema.with_metadata(metadata) if metadata else schema
    destination.parent.mkdir(parents=True, exist_ok=True)
    staged = destination.with_name(f".{destination.name}.partial")
    ordinal = ordinal_start
    batch_rows: list[dict[str, Any]] = []
    checkpoint_rows: list[dict[str, Any]] = []
    columns = _bill_checkpoint_columns(dataset)
    checkpoint_schema = column_schema(columns, [schema.field(name) for name in identity_fields])
    cp_target = (sidecar_path(destination) if checkpoint_path is None else checkpoint_path) if columns else None
    cp_staged = cp_target.with_name(f".{cp_target.name}.partial") if cp_target is not None else None
    if cp_target is not None:
        cp_target.parent.mkdir(parents=True, exist_ok=True)
    fields = _print_context_fields(dataset)
    context: list[Mapping[str, Any]] = []
    court_keys: dict[str, str] = {}
    group = 0

    def flush(writer, checkpoint):
        nonlocal group
        offset = 0
        for part in row_group_slices(pa.Table.from_pylist(batch_rows, schema=out_schema)):
            if fields:
                _write_print_context(writer, fields, context[offset:offset + part.num_rows], group)
                group += 1
                offset += part.num_rows
            writer.write_table(part)
        context.clear()
        batch_rows.clear()
        if checkpoint is not None:
            checkpoint.write_table(pa.Table.from_pylist(checkpoint_rows, schema=checkpoint_schema))
            checkpoint_rows.clear()
    try:
        with (
            ParquetWriter(staged, out_schema, compression="zstd") as writer,
            (
                ParquetWriter(cp_staged, checkpoint_schema, compression="zstd")
                if cp_staged is not None
                else nullcontext()
            ) as checkpoint,
        ):
            for raw in _source_rows(source):
                try:
                    mapped = map_subject(dataset, raw)
                except (LegislativeShapeError, ValueError, TypeError, OverflowError, pa.ArrowException) as error:
                    raise ValueError(
                        f"{dataset}: the mapping refuses source row {ordinal} ({type(error).__name__}: {error}); "
                        "nothing is published"
                    ) from None
                if mapped is None:
                    raise ValueError(f"{dataset}: source row {ordinal} produced no subject; nothing is published")
                if dataset == "document_citations" and raw.get("document_kind") == "court_opinion_derived_pdf":
                    check_citation_key(court_keys, mapped["document_key"], raw["document_key"])
                identity = tuple(mapped[key] for key in identity_fields)
                if any(value is None or value == "" for value in identity):
                    raise ValueError(
                        f"{dataset}: source row {ordinal} has an empty identity {', '.join(identity_fields)}; "
                        "nothing is published"
                    )
                if identity in seen:
                    raise ValueError(
                        f"{dataset}: duplicate identity at source row {ordinal}; nothing is published"
                    )
                seen.add(identity)
                if dataset == "bill_sections":
                    if any(raw.get(name) != value for name, value in _section_processing_fields(mapped).items()):
                        raise ValueError(f"{dataset}: source row {ordinal} loses processing fields on publication")
                if checkpoint is not None:
                    checkpoint_rows.append(
                        {key: mapped[key] for key in identity_fields} | {name: raw.get(name) for name in columns}
                    )
                batch_rows.append(mapped)
                if fields:
                    context.append(raw)
                ordinal += 1
                if len(batch_rows) >= _BATCH:
                    flush(writer, checkpoint)
            if batch_rows:
                flush(writer, checkpoint)
        if cp_target is not None and cp_staged is not None:
            cp_staged.replace(cp_target)
        staged.replace(destination)
    except BaseException:
        staged.unlink(missing_ok=True)
        if cp_staged is not None:
            cp_staged.unlink(missing_ok=True)
        raise
    return ordinal


def to_public(dataset: str, source: Path, destination: Path) -> list[str]:
    """Write ``dataset``'s public Parquet table (or partitioned directory) from ``source``, preserving KV metadata.

    Enforces ``legislative_documents.map_subject`` and non-null unique identity across every member.
    Returns the list of relative member paths matching the ``stage`` layout expected by
    :func:`write_file_outcomes`.
    """
    spec = field_registry()[dataset]
    if spec["processing_only"]:
        raise ValueError(f"{dataset}: processing-only dataset has no public subject table")
    schema = subject_schema(dataset)
    identity_fields = tuple(spec["identity_fields"])
    seen: set[tuple[Any, ...]] = set()
    if source.is_dir():
        from spicy_regs.processing_checkpoints import CHECKPOINT_DIR

        members = sorted(source.rglob("*.parquet"))
        staged_dir = destination.with_name(f".{destination.name}.partial")
        has_cp = bool(_bill_checkpoint_columns(dataset))
        staged_cp_dir = destination.parent / CHECKPOINT_DIR / f".{dataset}.partial" if has_cp else None
        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True)
        if staged_cp_dir is not None:
            shutil.rmtree(staged_cp_dir, ignore_errors=True)
            staged_cp_dir.mkdir(parents=True)
        written: list[str] = []
        ordinal = 0
        try:
            for member in members:
                relative = member.relative_to(source)
                member_key = f"{dataset}/{relative.as_posix()}"
                cp_target = (staged_cp_dir / relative) if staged_cp_dir is not None else None
                ordinal = _write_mapped_member(
                    dataset,
                    member,
                    staged_dir / relative,
                    schema=schema,
                    identity_fields=identity_fields,
                    seen=seen,
                    ordinal_start=ordinal,
                    checkpoint_path=cp_target,
                )
                written.append(member_key)
            if staged_cp_dir is not None:
                cp_final_dir = destination.parent / CHECKPOINT_DIR / dataset
                if cp_final_dir.exists():
                    shutil.rmtree(cp_final_dir)
                staged_cp_dir.replace(cp_final_dir)
            if destination.exists():
                shutil.rmtree(destination)
            staged_dir.replace(destination)
        except BaseException:
            shutil.rmtree(staged_dir, ignore_errors=True)
            if staged_cp_dir is not None:
                shutil.rmtree(staged_cp_dir, ignore_errors=True)
            raise
        return written
    _write_mapped_member(
        dataset,
        source,
        destination,
        schema=schema,
        identity_fields=identity_fields,
        seen=seen,
    )
    return [destination.name]


def write_read_outcomes(dataset: str, source: Path, destination: Path, *, generation_id: str) -> Path:
    """Write the public read-outcome table for ``dataset`` (e.g. ``committee_report_read_outcomes``) without receipts."""
    import pyarrow as pa
    from spicy_regs.navigation_read_outcomes import POLICIES as OUTCOME_POLICIES, READ_TABLES, checkpoint_rows
    from spicy_regs.parquet_layout import ParquetWriter

    table_name = READ_TABLES[dataset]
    outcome_policy = OUTCOME_POLICIES[table_name]
    schema = outcome_policy.subject_schema
    identity_fields = tuple(outcome_policy.identity_fields)
    destination.parent.mkdir(parents=True, exist_ok=True)
    staged = destination.with_name(f".{destination.name}.partial")
    seen: set[tuple[Any, ...]] = set()
    batch_rows: list[dict[str, Any]] = []
    ordinal = 0
    try:
        with ParquetWriter(staged, schema, compression="zstd") as writer:
            court_keys: dict[str, str] = {}
            for _, row, raw in checkpoint_rows(dataset, source, generation_id=generation_id):
                if dataset == "document_citation_reads" and raw.get("document_kind") == "court_opinion_derived_pdf":
                    check_citation_key(court_keys, row["document_key"], raw["document_key"])
                identity = tuple(row.get(key) for key in identity_fields)
                if any(value is None or value == "" for value in identity):
                    raise ValueError(
                        f"{table_name}: row {ordinal} lacks identity {', '.join(identity_fields)}"
                    )
                if identity in seen:
                    raise ValueError(f"{table_name}: duplicate identity at row {ordinal}")
                seen.add(identity)
                batch_rows.append(row)
                ordinal += 1
                if len(batch_rows) >= _BATCH:
                    writer.write_table(pa.Table.from_pylist(batch_rows, schema=schema))
                    batch_rows.clear()
            if batch_rows:
                writer.write_table(pa.Table.from_pylist(batch_rows, schema=schema))
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    staged.replace(destination)
    return destination


def write_file_outcomes(
    table_name: str,
    source_outputs: Sequence[tuple[str, Path]],
    mapped_subjects: Mapping[str, Sequence[str]],
    stage: Path,
    destination: Path,
    *,
    generation_id: str,
    checkpoints: Mapping[str, Path] | None = None,
    carried: Mapping[str, Any] | None = None,
) -> Path:
    """Write ``*_document_file_outcomes.parquet`` directly from producer outputs and mapped native tables."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from spicy_regs.etl_receipts import exact_json
    from spicy_regs.navigation_read_outcomes import FILE_POLICIES, READ_TABLES
    from spicy_regs.processing_checkpoints import file_checkpoint_path
    from spicy_regs.parquet_layout import ParquetWriter

    outcome_policy = FILE_POLICIES[table_name]
    schema = outcome_policy.subject_schema
    rows: list[dict[str, Any]] = []
    accounted: dict[str, set[str]] = {}
    carried = carried or {}
    for dataset, output in source_outputs:
        members = sorted(output.rglob("*.parquet")) if output.is_dir() else [output]
        subject_members = list(mapped_subjects.get(dataset, ()))
        if output.is_dir() and not members:
            if dataset in carried:
                continue
            if subject_members:
                raise ValueError(f"{table_name}: empty state has an invented physical member for {dataset}")
            state = {"dataset": dataset, "relative_path": None, "partitioned": True, "rows": 0}
            state_digest = "sha256:" + hashlib.sha256(exact_json(state).encode()).hexdigest()
            rows.append({
                "generation_id": generation_id,
                "source_dataset": dataset,
                "member_ordinal": 0,
                "relative_path": None,
                "partitioned": True,
                "row_count": 0,
                "state": "successful-empty-partition",
                "original_byte_sha256": None,
                "state_witness_sha256": state_digest,
                "source_schema": None,
                "source_metadata": None,
                "native_members": [],
            })
            continue
        native_dataset = READ_TABLES.get(dataset, dataset)
        mapped_members = list(mapped_subjects.get(native_dataset, subject_members))
        if not mapped_members and (native_dataset != dataset or not field_registry()[dataset]["processing_only"]):
            raise ValueError(f"{table_name}: missing native member mapping for {dataset}")
        for ordinal, member in enumerate(members):
            relative = member.relative_to(output).as_posix() if output.is_dir() else member.name
            if Path(relative).is_absolute() or ".." in Path(relative).parts:
                raise ValueError(f"{table_name}: producer member mapping requires a relative path: {relative}")
            expected = f"{native_dataset}/{relative}" if output.is_dir() else f"{native_dataset}.parquet"
            if mapped_members and (mapped_members.count(expected) != 1 or ordinal >= len(mapped_members)):
                raise ValueError(f"{table_name}: missing or duplicate native member mapping for {expected}")
            with pq.ParquetFile(member) as source:
                row_count = source.metadata.num_rows
                source_schema = [
                    {"name": f.name, "type": str(f.type), "nullable": f.nullable}
                    for f in source.schema_arrow
                ]
                source_metadata = [
                    {
                        "key_base64": base64.b64encode(k).decode(),
                        "value_base64": base64.b64encode(v).decode(),
                    }
                    for k, v in (source.metadata.metadata or {}).items()
                ]
            native_path = stage / expected
            if mapped_members:
                if pq.read_metadata(native_path).num_rows != row_count:
                    raise ValueError(f"{table_name}: native member row count differs from original for {expected}")
                matched = [{
                    "relative_path": expected,
                    "sha256": _sha(native_path),
                    "byte_size": native_path.stat().st_size,
                    "row_count": row_count,
                }]
                accounted.setdefault(native_dataset, set()).add(expected)
            else:
                matched = []
            rows.append({
                "generation_id": generation_id,
                "source_dataset": dataset,
                "member_ordinal": ordinal,
                "relative_path": relative,
                "partitioned": output.is_dir(),
                "row_count": row_count,
                "state": "converted-member" if matched else "retained-processing-member",
                "original_byte_sha256": _sha(member),
                "state_witness_sha256": None,
                "source_schema": source_schema,
                "source_metadata": source_metadata,
                "native_members": matched,
            })
    for native_dataset, members_set in accounted.items():
        expected_list = list(mapped_subjects.get(native_dataset, ()))
        if members_set != set(expected_list) or len(members_set) != len(expected_list):
            raise ValueError(f"{table_name}: unmatched or duplicate native member mapping for {native_dataset}")
    for dataset, entry in carried.items():
        # Untouched public members and their original source witnesses travel together.
        rows.extend(_carry_file_outcomes(dataset, entry, stage, generation_id, rows))
    destination.parent.mkdir(parents=True, exist_ok=True)
    staged = destination.with_name(f".{destination.name}.partial")
    staged_checkpoints: list[tuple[Path, Path]] = []
    try:
        table = pa.Table.from_pylist(rows, schema=schema) if rows else schema.empty_table()
        with ParquetWriter(staged, schema, compression="zstd") as writer:
            writer.write_table(table)
        for name, path in (checkpoints or {}).items():
            cp_target = file_checkpoint_path(destination.parent, name)
            cp_target.parent.mkdir(parents=True, exist_ok=True)
            cp_staged = cp_target.with_name(f".{cp_target.name}.partial")
            shutil.copyfile(path, cp_staged)
            staged_checkpoints.append((cp_staged, cp_target))
        for cp_staged, cp_target in staged_checkpoints:
            cp_staged.replace(cp_target)
        staged.replace(destination)
    except BaseException:
        staged.unlink(missing_ok=True)
        for cp_staged, _ in staged_checkpoints:
            cp_staged.unlink(missing_ok=True)
        raise
    return destination


def pinned_partition_outcomes(dataset, outcomes, member_pins):
    """Bind both active and carried section members to their selected file outcomes."""
    import pyarrow.parquet as pq
    from spicy_regs.navigation_read_outcomes import FILE_POLICIES

    held = {}
    for path in outcomes:
        if not pq.read_schema(path).equals(FILE_POLICIES["bill_family_document_file_outcomes"].subject_schema):
            raise ValueError(f"{dataset}: selected file outcomes have an unexpected schema")
        for row in _source_rows(path):
            if row["source_dataset"] == dataset:
                if row["relative_path"] in held:
                    raise ValueError(f"{dataset}: duplicate prior file outcome for {row['relative_path']}")
                held[row["relative_path"]] = row
    matched = {}
    for member, pin in member_pins.items():
        relative = member.relative_to(member.parent.parent).as_posix()
        path = f"{dataset}/{relative}"
        old = held.get(relative)
        if old is None or len(old["native_members"]) != 1:
            raise ValueError(f"{dataset}: missing or conflicting prior file outcome for {relative}")
        native = old["native_members"][0]
        if (native["relative_path"], native["sha256"], native["byte_size"], native["row_count"]) != (
            path, pin["sha256"], pin["byteSize"], pq.read_metadata(member).num_rows
        ) or native["row_count"] != old["row_count"]:
            raise ValueError(f"{dataset}: selected member differs from its prior file outcome")
        matched[member] = old
    return matched


def _carry_file_outcomes(dataset, entry, stage, generation_id, rows):
    import pyarrow.parquet as pq
    from spicy_regs.bill_source_pointers import DESCRIPTIONS, POINTER, write_pointers

    transferred = []
    active = {row["relative_path"] for row in rows if row["source_dataset"] == dataset}
    for member, old in entry["members"].items():
        if old["relative_path"] in active:
            raise ValueError(f"{dataset}: rebuilt output overlaps carried member {old['relative_path']}")
        destination = stage / old["native_members"][0]["relative_path"]
        destination.parent.mkdir(parents=True, exist_ok=True)
        if dataset in DESCRIPTIONS and POINTER.name not in pq.read_schema(member).names:
            write_pointers(dataset, member, destination)
            native = old["native_members"][0]
            updated = {**native, "sha256": _sha(destination), "byte_size": destination.stat().st_size}
            transferred.append({**old, "generation_id": generation_id, "native_members": [updated]})
        else:
            shutil.copyfile(member, destination)
            transferred.append({**old, "generation_id": generation_id})
    for ordinal, row in enumerate(sorted(
        [row for row in rows if row["source_dataset"] == dataset] + transferred, key=lambda row: row["relative_path"]
    )):
        row["member_ordinal"] = ordinal
    return transferred


def carry_unchanged_outcomes(candidate: Path, prior: Path) -> None:
    """Keep the previous generation's outcome identities when the observations agree."""
    import pyarrow.parquet as pq

    schema = pq.read_schema(candidate)
    columns = [name for name in schema.names if name != "generation_id"]
    if (schema.equals(pq.read_schema(prior))
            and pq.read_table(candidate, columns=columns).equals(pq.read_table(prior, columns=columns))):
        shutil.copyfile(prior, candidate)


@cache
def _hearing_link_rule_names() -> tuple[str, ...]:
    from spicy_docs.interpretation.hearing_bill_links import HEARING_BILL_LINK_RULES

    return tuple(rule.name for rule in HEARING_BILL_LINK_RULES)


def _invert_link_source(package_id: Any, bill_id: Any, link_id: Any) -> str | None:
    if link_id is None:
        return None
    if isinstance(package_id, str) and package_id and isinstance(bill_id, str) and bill_id:
        for rule_name in _hearing_link_rule_names():
            if _key("hearing-link", [package_id, bill_id, rule_name]) == link_id:
                return rule_name
    if isinstance(link_id, str):
        return link_id
    raise ValueError(f"hearing_bill_links.link_id: unexpected {type(link_id).__name__}")


def _strip_candidate_ordinals(candidates: Any) -> Any:
    if candidates is None:
        return None
    cleaned = []
    for candidate in candidates:
        if candidate is None:
            cleaned.append(None)
            continue
        item = {k: v for k, v in candidate.items() if k != "candidate_ordinal"}
        if item.get("candidate_keys") is not None:
            item["candidate_keys"] = [
                None if inner is None else {k: v for k, v in inner.items() if k != "target_key_ordinal"}
                for inner in item["candidate_keys"]
            ]
        cleaned.append(item)
    return cleaned


def _format_amounts(amounts: Any) -> Any:
    if amounts is None:
        return None
    return [
        None
        if cell is None
        else [
            None
            if entry is None
            else {
                "amount": format(entry["amount"], "f")
                if isinstance(entry.get("amount"), Decimal)
                else entry.get("amount"),
                "text": entry.get("text"),
            }
            for entry in cell
        ]
        for cell in amounts
    ]


@cache
def _derived_sources(dataset: str) -> dict[str, tuple[tuple[str, str], ...]]:
    spec = field_registry()[dataset]
    grouped: dict[str, list[tuple[str, str]]] = {}
    for target_col, info in spec.get("derived_fields", {}).items():
        if "property" in info:
            grouped.setdefault(info["from"], []).append((info["property"], target_col))
    return {source_col: tuple(pairs) for source_col, pairs in grouped.items()}


def _source_row(dataset: str, row: Mapping[str, Any]) -> dict[str, str | None]:
    def json_column(value: object) -> str:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)

    spec = field_registry()[dataset]
    derived_by_source = _derived_sources(dataset)
    result = _section_processing_fields(row) if dataset == "bill_sections" else {}
    for field in spec["fields"]:
        name = field["name"]
        target = field["target"]
        decision = field["decision"]
        if name in result or name in _bill_checkpoint_columns(dataset):
            continue
        if target is None:
            if pairs := derived_by_source.get(name):
                synthesized = {prop: row[col] for prop, col in pairs if row.get(col) is not None}
                result[name] = json_column(synthesized) if synthesized else None
            else:
                result[name] = None
            continue
        value = row.get(target)
        if value is None:
            result[name] = None
            continue
        if decision == "keep":
            if not isinstance(value, str):
                raise ValueError(f"{dataset}.{name}: unexpected {type(value).__name__} in text column")
            result[name] = value
        elif decision == "flatten":
            if type(value) is bool:
                result[name] = "true" if value else "false"
            elif type(value) is int or isinstance(value, Decimal):
                result[name] = str(value)
            elif isinstance(value, str):
                result[name] = value
            else:
                raise ValueError(f"{dataset}.{name}: unexpected {type(value).__name__} in flattened column")
        elif decision == "native-list":
            if name in {"match_path", "billstatus_action_code"}:
                result[name] = "\x1f".join(value)
            elif name == "target_candidates_json":
                result[name] = json_column(_strip_candidate_ordinals(value))
            elif name == "amounts_json":
                result[name] = json_column(_format_amounts(value))
            else:
                result[name] = json_column(value)
        elif decision == "stable-key":
            if name in {"text_sha256", "input_sha256"}:
                if not isinstance(value, str):
                    raise ValueError(f"{dataset}.{name}: unexpected {type(value).__name__} in body_version_id")
                result[name] = value.removeprefix("body:")
            elif name == "link_source":
                result[name] = _invert_link_source(row.get("package_id"), row.get("bill_id"), value)
            else:
                raise ValueError(f"{dataset}.{name}: no published-table inverse declared for stable-key")
        else:
            raise ValueError(f"{dataset}.{name}: unsupported decision {decision!r}")
    return result


def _parquet_top_level_schema(con, path: str) -> tuple[tuple[str, str, bool], ...]:
    """Return ``(column_name, duckdb_type, nullable)`` for top-level Parquet columns via DuckDB."""
    described = [(row[0], row[1]) for row in con.execute(
        "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [path]
    ).fetchall()]
    schema_rows = con.execute(
        "SELECT name, repetition_type, num_children FROM parquet_schema(?)", [path]
    ).fetchall()
    nullability: list[tuple[str, bool]] = []
    if schema_rows:
        stack = [int(schema_rows[0][2] or 0)]
        for col_name, rep, n_children in schema_rows[1:]:
            while stack and stack[-1] == 0:
                stack.pop()
            if not stack:
                break
            depth = len(stack)
            stack[-1] -= 1
            if depth == 1:
                nullability.append((col_name, rep != "REQUIRED"))
            if n_children:
                stack.append(int(n_children))
    if len(nullability) != len(described):
        return ()
    result = []
    for (name, dtype), (n2, nullable) in zip(described, nullability, strict=True):
        if name != n2:
            return ()
        result.append((name, dtype, nullable))
    return tuple(result)


def iter_source_batches(dataset: str, tables: Sequence[Path]):
    """Read bounded builder rows from verified public subjects or read outcomes using DuckDB."""
    import duckdb
    from spicy_regs.runtime_bounds import bounded_connection, checkpoint

    spec = field_registry()[dataset]
    fields = _print_context_fields(dataset)
    read_table = _READ_TABLES.get(dataset)
    keys = spec["identity_fields"]
    seen = set()
    with duckdb.connect(config={"threads": 2, "allow_persistent_secrets": False}) as con, bounded_connection(con):
        con.execute("SET preserve_insertion_order=true")
        for path in tables:
            path_str = str(path)
            if read_table:
                columns = [field["name"] for field in spec["fields"]]
                is_citation_read = dataset == "document_citation_reads"
                projected = [*columns, "body_version_id"] if is_citation_read else columns
                actual_cols = [row[0] for row in con.execute(
                    "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [path_str]
                ).fetchall()]
                if missing := sorted(set(projected) - set(actual_cols)):
                    raise ValueError(f"{read_table} lacks required columns: {', '.join(missing)}")
                select_cols = ", ".join('"' + col.replace('"', '""') + '"' for col in projected)
                cursor = con.execute(
                    f"SELECT {select_cols} FROM read_parquet(?, hive_partitioning=false)", [path_str]
                )
                while batch := cursor.fetchmany(_BATCH):
                    checkpoint()
                    rows = []
                    for values in batch:
                        raw = dict(zip(projected, values, strict=True))
                        if is_citation_read and raw.pop("body_version_id") != body_version_id(raw["text_sha256"]):
                            raise ValueError(f"{read_table}: body key differs from the recorded text digest")
                        row = {name: None if value is None else str(value) for name, value in raw.items()}
                        identity = tuple(row[name] for name in keys)
                        if not all(identity):
                            raise ValueError(f"{read_table} row lacks {', '.join(keys)}")
                        if identity in seen:
                            raise ValueError(f"{read_table} repeats {identity}")
                        seen.add(identity)
                        rows.append(row)
                    yield rows
                continue
            if fields and _parquet_top_level_schema(con, path_str) != duckdb_schema(dataset):
                raise ValueError(f"{dataset}: selected public table differs from its declared schema")
            file_meta = con.execute(
                "SELECT num_rows, num_row_groups FROM parquet_file_metadata(?)", [path_str]
            ).fetchone()
            assert file_meta is not None
            num_rows, num_row_groups = int(file_meta[0]), int(file_meta[1])
            metadata = {
                bytes(k): b"" if v is None else bytes(v)
                for k, v in con.execute("SELECT key, value FROM parquet_kv_metadata(?)", [path_str]).fetchall()
            }
            context = {key: value for key, value in metadata.items() if key.startswith(_PRINT_CONTEXT)}
            col_names = [row[0] for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [path_str]
            ).fetchall()]
            if not context:
                if fields and num_rows:
                    raise ValueError(f"{dataset}: incomplete print source context")
                cursor = con.execute("SELECT * FROM read_parquet(?, hive_partitioning=false)", [path_str])
                while batch := cursor.fetchmany(_BATCH):
                    checkpoint()
                    yield [_source_row(dataset, dict(zip(col_names, values, strict=True))) for values in batch]
                continue
            group_keys = [_PRINT_CONTEXT + str(group).encode() for group in range(num_row_groups)]
            if not fields or context.keys() != set(group_keys):
                raise ValueError(f"{dataset}: incomplete print source context")
            group_counts = dict(con.execute(
                "SELECT DISTINCT row_group_id, row_group_num_rows FROM parquet_metadata(?) ORDER BY row_group_id",
                [path_str],
            ).fetchall())
            cursor = con.execute("SELECT * FROM read_parquet(?, hive_partitioning=false)", [path_str])
            for group, key in enumerate(group_keys):
                checkpoint()
                decoder = zlib.decompressobj()
                raw_bytes = decoder.decompress(base64.b64decode(context[key], validate=True), _PRINT_CONTEXT_MAX_BYTES + 1)
                if len(raw_bytes) > _PRINT_CONTEXT_MAX_BYTES or not decoder.eof or decoder.unused_data:
                    raise ValueError(f"{dataset}: invalid print source context")
                values = json.loads(raw_bytes)
                row_count = int(group_counts.get(group, 0))
                if (not isinstance(values, list) or len(values) != len(fields)
                        or any(not isinstance(col, list) or len(col) != row_count
                               or any(value is not None and not isinstance(value, str) for value in col)
                               for col in values)):
                    raise ValueError(f"{dataset}: print source context differs from its row group")
                additions = iter(zip(*values, strict=True))
                remaining = row_count
                while remaining > 0:
                    batch = cursor.fetchmany(min(_BATCH, remaining))
                    if not batch:
                        raise ValueError(f"{dataset}: print source context differs from its row group")
                    checkpoint()
                    rows = []
                    for row_vals in batch:
                        row = dict(zip(col_names, row_vals, strict=True))
                        rows.append(_source_row(dataset, row) | dict(zip(fields, next(additions), strict=True)))
                    yield rows
                    remaining -= len(batch)


def as_builder_input(
    dataset: str,
    tables: Sequence[Path],
    destination: Path,
    *,
    file_outcomes: Sequence[Path] = (),
    checkpoints: Sequence[Path] = (),
) -> Path:
    """Write ``dataset``'s published ``tables`` back into the builder's all-VARCHAR input shape.

    Preserves custom Parquet KV metadata from the published table, falling back to ``source_metadata`` in
    ``file_outcomes`` when the published table predates KV metadata preservation (first receipts-free run).
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from spicy_regs.bill_source_pointers import DESCRIPTIONS, published_schema_matches
    from spicy_regs.processing_checkpoints import PREFIX, SOURCE_COLUMNS_KEY, restore_columns
    from spicy_regs.parquet_layout import ParquetWriter

    if dataset not in READABLE:
        raise ValueError(f"{dataset}: no reader of its published table as builder input (legislative_tables.READABLE)")
    if checkpoints and len(checkpoints) != len(tables):
        raise ValueError(f"{dataset}: checkpoint member count differs from table member count")
    spec = field_registry()[dataset]
    columns = tuple(field["name"] for field in spec["fields"])
    if dataset in BILL_TABLES:
        from spicy_docs.schemas import TABLE_CONTRACTS

        columns = TABLE_CONTRACTS[dataset].columns
    if dataset in DESCRIPTIONS:
        for table in tables:
            if not published_schema_matches(dataset, pq.read_schema(table), subject_schema(dataset)):
                raise ValueError(f"{dataset}: published table schema differs for {table.name}")
    base_schema = pa.schema([(name, pa.string()) for name in columns])
    metadata = _custom_metadata(tables[0]) if tables else {}
    metadata.pop(SOURCE_COLUMNS_KEY, None)
    if not any(k.startswith(PREFIX) for k in metadata) and file_outcomes:
        metadata = {**_file_outcome_metadata(dataset, file_outcomes), **metadata}
    schema = base_schema.with_metadata(metadata) if metadata else base_schema
    destination.parent.mkdir(parents=True, exist_ok=True)
    staged = destination.with_name(f".{destination.name}.partial")
    try:
        with ParquetWriter(staged, schema, compression="zstd") as writer:
            if bill_columns := _bill_checkpoint_columns(dataset):
                for index, table_path in enumerate(tables):
                    cp_path = checkpoints[index] if checkpoints else None
                    with pq.ParquetFile(table_path) as reader:
                        rows = (row for batch in reader.iter_batches(batch_size=_BATCH) for row in batch.to_pylist())
                        keys = tuple(reader.schema_arrow.field(name) for name in spec["identity_fields"])
                        restored = restore_columns(
                            reader,
                            bill_columns,
                            keys,
                            rows,
                            lambda row: _source_row(dataset, row),
                            source_path=table_path,
                            checkpoint_path=cp_path,
                        )
                        while piece := list(islice(restored, _BATCH)):
                            writer.write_table(pa.Table.from_pylist(piece, schema=schema))
            else:
                for rows in iter_source_batches(dataset, tables):
                    writer.write_table(pa.Table.from_pylist(rows, schema=schema))
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    staged.replace(destination)
    return destination
