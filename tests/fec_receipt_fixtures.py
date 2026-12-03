"""Test-only builders for receipt-era FEC artifacts used by MCP and adapter tests."""

from __future__ import annotations

import base64
from contextlib import ExitStack
from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.etl_receipts import (
    RECEIPT_SCHEMA,
    DatasetPolicy,
    ReceiptContext,
    failure_receipt,
    open_receipt_writer,
    read_with_receipts,
    selected_subject_policy,
    split_record,
    validate_receipt_bundle,
    write_dataset,
)
from spicy_regs.transforms.fec_identity_context_fields import VERSION, normalize_record
from spicy_regs.transforms.fec_identity_receipts import dataset_policy as identity_policy
from spicy_regs.transforms.fec_native_subjects import FIELD_RULES, prepare_subject
from spicy_regs.transforms.fec_subject_receipts import (
    _CONVERSIONS,
    _INPUT_COLUMNS,
    dataset_policy as subject_policy,
)

WITNESS = {
    "source_id": "held-input",
    "source_uri": None,
    "sha256": "sha256:" + "a" * 64,
    "locator": None,
    "body_version": None,
}

SOURCE_NAMESPACE_TABLES = frozenset(
    "fec_account_transfers fec_allocated_disbursements fec_allocation_bases fec_api_response_controls "
    "fec_bundled_contributions fec_candidate_api_observations fec_committee_master_observations "
    "fec_committee_observations fec_communication_costs fec_contribution_aggregates "
    "fec_coordinated_party_expenditures fec_debts fec_disbursements fec_electioneering_communications "
    "fec_filing_links fec_filing_report_observations fec_filing_text_observations fec_filings "
    "fec_inaugural_donations fec_independent_expenditures fec_intercommittee_transactions fec_legal_matters "
    "fec_loan_guarantors fec_loan_terms fec_loans fec_lobbyist_registrations "
    "fec_postgres_committee_history_observations fec_quality_notices fec_receipts "
    "fec_registration_statements fec_reported_financial_summaries".split()
)
AMOUNT_STATUS_TABLES = frozenset(
    "fec_communication_costs fec_historical_ie_statistics fec_inaugural_donations fec_legal_events "
    "fec_receipts".split()
)
RETURNED = {"source_namespace": SOURCE_NAMESPACE_TABLES, "amount_status": AMOUNT_STATUS_TABLES}


def returned_columns(table: str) -> tuple[str, ...]:
    return tuple(column for column, tables in RETURNED.items() if table in tables)


def declared_schema(table: str) -> pa.Schema:
    from spicy_regs.fec_receipt_adapter import processing_declarations

    return pa.ipc.read_schema(pa.BufferReader(base64.b64decode(processing_declarations()[table]["arrow_schema"])))


def context(row, ordinal):
    witness = dict(source_id="source", source_uri=None, sha256="sha256:" + "a" * 64, locator=None, body_version=None)
    return ReceiptContext("generation-a", str(ordinal), "test-fec", [witness, witness])


def source_row() -> dict:
    return dict(
        record_id="sha256:" + "b" * 64,
        identity_version="fec-typed-observation/1",
        mapping_version="fec-bulk-individual-receipt/1",
        value_mapping_version="fec-exact-financial-values/2",
        mapping_status="mapped",
        source_authority="official-fec",
        source_namespace="fec-bulk-individual-contributions",
        source_representation_role="snapshot",
        correction_operation="none",
        current_record_status="unqualified",
        amount=Decimal("123456789.123456789"),
        amount_status="exact",
        currency="USD",
        memo_indicator="",
        transaction_type="15",
    )


def mapped_record(table: str, row: dict, policy: DatasetPolicy, *, ordinal=None) -> dict:
    subject, processing = prepare_subject(table, row)
    values = {} if subject is None else {n: subject.get(n) for n in policy.subject_schema.names}
    if "filing_association_status" in values:
        values["filing_association_status"] = "not_evaluated"
    if FIELD_RULES[table].get("observation_control"):
        if type(ordinal) is not int or ordinal < 0:
            raise ValueError("Public FEC control requires its generation-scoped observation ordinal")
        values["observation_ordinal"] = ordinal
    return {**values, _CONVERSIONS: processing, _INPUT_COLUMNS: list(row)}


def write_fec_subjects(
    rows,
    directory: Path,
    *,
    table: str,
    input_schema: pa.Schema,
    generation_id: str,
    context_for,
    batch_size: int = 2000,
    current_header_for=None,
):
    policy = subject_policy(table, input_schema)
    directory = Path(directory)
    directory.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=directory.parent, prefix=".fec-failures-") as temp:
        failures_path = Path(temp) / "failures.jsonl"

        def records():
            with failures_path.open("x", encoding="utf-8") as failed:
                for ordinal, row in enumerate(rows):
                    ctx = context_for(row, ordinal)
                    try:
                        mapped = mapped_record(table, row, policy, ordinal=ordinal)
                        if current_header_for is not None:
                            current = current_header_for(row, ordinal)
                            current_mapped = mapped_record(table, current, policy, ordinal=ordinal)
                            for name in policy.subject_schema.names:
                                value = current_mapped[name]
                                if mapped[name] != value:
                                    mapped[_CONVERSIONS][name] = row.get(name)
                                    mapped[name] = value
                        split_record(policy, mapped, ctx)
                    except (ValueError, TypeError, pa.ArrowException) as error:
                        ctx = replace(ctx, diagnostics={**ctx.diagnostics, "conversion_error": str(error)})
                        receipt = failure_receipt(
                            policy,
                            ctx,
                            outcome="refused",
                            raw_fields={_CONVERSIONS: dict(row), _INPUT_COLUMNS: list(row)},
                        )
                        failed.write(json.dumps(receipt, ensure_ascii=False) + "\n")
                        continue
                    yield mapped, ctx

        def failures():
            with failures_path.open(encoding="utf-8") as stream:
                for line in stream:
                    yield json.loads(line)

        paths = write_dataset(
            records(), directory, policy, failures=failures(), batch_size=batch_size, generation_id=generation_id
        )
    return paths, policy


def read_fec_with_receipts(subject_paths, receipt_paths, policy, *, generation_id):
    admitted = selected_subject_policy(policy, subject_paths)
    for row in read_with_receipts(subject_paths, receipt_paths, admitted, generation_id=generation_id):
        conversion = row[_CONVERSIONS]
        yield {name: conversion[name] if name in conversion else row[name] for name in row[_INPUT_COLUMNS]}


def _witnesses_for(row, evidence, input_witness):
    witnesses = [dict(input_witness)]
    if row.get("source_sha256"):
        witnesses.append(
            dict(
                source_id=row.get("source_record_id") or row.get("record_id") or row.get("collection_id"),
                source_uri=row.get("source_url"),
                sha256=row["source_sha256"],
                locator=row.get("source_locator_json") or row.get("source_context_pointer"),
                body_version=None,
            )
        )
    for link in evidence:
        witnesses.append(
            dict(
                source_id=link.get("source_record_id") or link.get("collection_id"),
                source_uri=None,
                sha256=link.get("witness_sha256"),
                locator=json.dumps(link, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                body_version=link.get("witness_generation_pin"),
            )
        )
    return witnesses


class IdentityReceiptWriter:
    """Minimal test-only receipt writer for archived FEC identity fixtures."""

    def __init__(self, output_dir, *, generation_id, tables, attempt_offset=0):
        self.output_dir = Path(output_dir)
        self.generation_id = generation_id
        self.attempt_offset = attempt_offset
        self.policies = {name: identity_policy(name) for name in tables}
        self.counts = {name: 0 for name in self.policies}
        self.attempts = 0
        self.table_attempts = {name: 0 for name in self.policies}
        self._stack = ExitStack()

    def __enter__(self):
        self.output_dir.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._stack.enter_context(TemporaryDirectory(prefix=".fec-identity-", dir=self.output_dir.parent))
        self.stage = Path(temporary) / "tables"
        self.stage.mkdir()
        self.subject_writers = {
            name: self._stack.enter_context(
                pq.ParquetWriter(self.stage / (name + ".parquet"), policy.subject_schema, compression="zstd")
            )
            for name, policy in self.policies.items()
            if not policy.receipt_only
        }
        self.receipt_writer = self._stack.enter_context(open_receipt_writer(self.stage / "etl_receipts.parquet"))
        self.buffers = {name: [] for name in self.subject_writers}
        self.receipts = []
        return self

    def emit(self, table, row, *, input_witness, evidence=(), source_input=None, outcome=None, diagnostic=None,
             observation_ordinal=None, native_filing_subject=None):
        policy = self.policies[table]
        ordinal = self.table_attempts[table] if observation_ordinal is None else observation_ordinal
        self.table_attempts[table] += 1
        mapped = normalize_record(table, row, source_input=source_input, observation_ordinal=ordinal)
        if native_filing_subject is not None:
            mapped.update(native_filing_subject)
        if table == "fec_committees":
            mapped["conversion_inputs"] = dict(row)
        self.attempts += 1
        diagnostics = dict(mapped["conversion_diagnostics"])
        if diagnostic is not None:
            diagnostics["mapping"] = diagnostic
        ctx = ReceiptContext(
            self.generation_id,
            f"{table}/{self.attempt_offset + self.attempts}",
            VERSION,
            _witnesses_for(mapped, evidence, input_witness),
            diagnostics,
        )
        if outcome is not None:
            subject, receipt = None, failure_receipt(policy, ctx, outcome=outcome, raw_fields=mapped)
        else:
            subject, receipt = split_record(policy, mapped, ctx)
        if subject is not None:
            self.buffers[table].append(subject)
            self.counts[table] += 1
        self.receipts.append(receipt)
        return subject, receipt

    def __exit__(self, kind, error, traceback):
        try:
            if kind is None:
                for name, rows in self.buffers.items():
                    if rows:
                        self.subject_writers[name].write_table(
                            pa.Table.from_pylist(rows, schema=self.policies[name].subject_schema)
                        )
                if self.receipts:
                    self.receipt_writer.write_table(pa.Table.from_pylist(self.receipts, schema=RECEIPT_SCHEMA))
                for writer in self.subject_writers.values():
                    writer.close()
                self.receipt_writer.close()
                subjects = {
                    name: [] if policy.receipt_only else [self.stage / (name + ".parquet")]
                    for name, policy in self.policies.items()
                }
                validate_receipt_bundle(
                    subjects,
                    [self.stage / "etl_receipts.parquet"],
                    list(self.policies.values()),
                    generation_id=self.generation_id,
                )
                (self.stage / "identity-context.json").write_text(
                    json.dumps(
                        {
                            "generation_id": self.generation_id,
                            "policies": [p.descriptor() for p in self.policies.values()],
                            "subject_rows": self.counts,
                            "receipt_rows": pq.ParquetFile(self.stage / "etl_receipts.parquet").metadata.num_rows,
                        },
                        indent=2,
                    )
                    + "\n"
                )
                from rulespec_artifacts import publish_directory_no_replace

                publish_directory_no_replace(self.stage, self.output_dir)
        finally:
            self._stack.close()
        return False
