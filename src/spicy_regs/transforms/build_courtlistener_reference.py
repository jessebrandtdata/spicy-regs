"""Build the 19 receipts-free CourtListener small-reference Parquet tables (pinned 2026-09-30).

Streams each retained bzip2-compressed PostgreSQL CSV export (``ESCAPE '\\'``) through
``spicy_docs.sources.courtlistener.local.CourtListenerLocalDump``, validates exact headers and
strict typed projections in DuckDB, writes one unpartitioned zstd Parquet file per dataset,
and verifies primary-key uniqueness and exact Arrow schema parity before atomic rename.

Explicitly refuses the four 65-118 B stub CSV exports declared in
``spicy_docs.sources.courtlistener.reference_pack.SKIPPED_STUB_DATASETS``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
import hashlib
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter

FAMILY = "courtlistener-reference"
DEFAULT_DUMP_DATE = "2026-09-30"
ROW_GROUP_SIZE = 100_000
DEFAULT_PIECE_BYTES = 32 << 20
DEFAULT_PARSE_WORKERS = 4
DEFAULT_DECOMPRESSION_THREADS = 4
#: Defensive compressed archive cap (largest 2026-09-30 small-reference export is 34.9 MiB).
DEFAULT_MAX_COMPRESSED_BYTES = 128 << 20
#: Defensive decompressed CSV cap (largest 2026-09-30 small-reference export is 322.9 MB).
DEFAULT_MAX_DECOMPRESSED_BYTES = 1 << 30
DUCKDB_MEMORY_LIMIT = "2GB"

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

#: Four 65-118 B stub CSVs explicitly skipped in the 2026-09-30 reference pack (mirrors spicy-docs).
SKIPPED_STUB_DATASETS: frozenset[str] = frozenset(
    {
        "search_opinioncluster_non_participating_judges",
        "court-appeals-to",
        "people-db-retention-events",
        "people_db_race",
    }
)


@dataclass(frozen=True, slots=True)
class ColumnMapping:
    """One output column mapped from a CourtListener source CSV column."""

    name: str
    source: str
    dtype: pa.DataType
    nullable: bool = True


@dataclass(frozen=True, slots=True)
class ReferenceTableSpec:
    """Declarative mapping from one CourtListener small-reference CSV export to one Parquet table."""

    dataset: str
    table: str
    primary_key: str
    columns: tuple[ColumnMapping, ...]
    #: True when the CSV's first column (``id``) is non-numeric (e.g. ``courts.id`` alphabetic slugs).
    #: ``CourtListenerLocalDump`` splits multi-piece ``escape='\\'`` exports on ``\n"<digit>``, which
    #: assumes numeric first-column IDs; non-numeric tables must decode inside a single unsplit piece.
    requires_single_piece: bool = False

    @property
    def output(self) -> str:
        return f"{self.table}.parquet"

    @property
    def source_columns(self) -> tuple[str, ...]:
        return tuple(col.source for col in self.columns)

    @property
    def schema(self) -> pa.Schema:
        return pa.schema(
            [
                *((col.name, col.dtype) for col in self.columns),
                ("dump_date", pa.string()),
                ("source_sha256", pa.string()),
            ]
        )


def _s(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.string(), nullable=nullable)


def _b(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.bool_(), nullable=nullable)


def _i(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.int64(), nullable=nullable)


def _f(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.float64(), nullable=nullable)


#: Exact 19 small-reference table specifications aligned with the 2026-09-30 CourtListener S3 bulk exports.
TABLE_SPECS: tuple[ReferenceTableSpec, ...] = (
    ReferenceTableSpec(
        dataset="courts",
        table="court_courts",
        primary_key="court_id",
        requires_single_piece=True,
        columns=(
            _s("court_id", "id", nullable=False),
            _i("pacer_court_id"),
            _b("pacer_has_rss_feed"),
            _s("pacer_rss_entry_types"),
            _s("date_last_pacer_contact"),
            _s("fjc_court_id"),
            _s("date_modified", nullable=False),
            _b("in_use", nullable=False),
            _b("has_opinion_scraper", nullable=False),
            _b("has_oral_argument_scraper", nullable=False),
            _f("position", nullable=False),
            _s("citation_string"),
            _s("short_name"),
            _s("full_name"),
            _s("url"),
            _s("start_date"),
            _s("end_date"),
            _s("jurisdiction"),
            _s("notes"),
            _s("parent_court_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="courthouses",
        table="court_courthouses",
        primary_key="courthouse_id",
        columns=(
            _s("courthouse_id", "id", nullable=False),
            _b("court_seat"),
            _s("building_name"),
            _s("address1"),
            _s("address2"),
            _s("city"),
            _s("county"),
            _s("state"),
            _s("zip_code"),
            _s("country_code"),
            _s("court_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-people",
        table="court_people",
        primary_key="person_id",
        columns=(
            _s("person_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("date_completed"),
            _s("fjc_id"),
            _s("slug"),
            _s("name_first"),
            _s("name_middle"),
            _s("name_last"),
            _s("name_suffix"),
            _s("date_dob"),
            _s("date_granularity_dob"),
            _s("date_dod"),
            _s("date_granularity_dod"),
            _s("dob_city"),
            _s("dob_state"),
            _s("dob_country"),
            _s("dod_city"),
            _s("dod_state"),
            _s("dod_country"),
            _s("gender"),
            _s("religion"),
            _f("ftm_total_received"),
            _s("ftm_eid"),
            _b("has_photo", nullable=False),
            _s("is_alias_of_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-positions",
        table="court_people_positions",
        primary_key="position_id",
        columns=(
            _s("position_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("position_type"),
            _s("job_title"),
            _i("sector"),
            _s("organization_name"),
            _s("location_city"),
            _s("location_state"),
            _s("date_nominated"),
            _s("date_elected"),
            _s("date_recess_appointment"),
            _s("date_referred_to_judicial_committee"),
            _s("date_judicial_committee_action"),
            _s("judicial_committee_action"),
            _s("date_hearing"),
            _s("date_confirmation"),
            _s("date_start"),
            _s("date_granularity_start"),
            _s("date_termination"),
            _s("termination_reason"),
            _s("date_granularity_termination"),
            _s("date_retirement"),
            _s("nomination_process"),
            _s("vote_type"),
            _b("voice_vote"),
            _i("votes_yes"),
            _i("votes_no"),
            _f("votes_yes_percent"),
            _f("votes_no_percent"),
            _s("how_selected"),
            _b("has_inferred_values", nullable=False),
            _s("appointer_id"),
            _s("court_id"),
            _s("person_id"),
            _s("predecessor_id"),
            _s("school_id"),
            _s("supervisor_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-educations",
        table="court_people_educations",
        primary_key="education_id",
        columns=(
            _s("education_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("degree_level"),
            _s("degree_detail"),
            _i("degree_year"),
            _s("person_id"),
            _s("school_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-schools",
        table="court_people_schools",
        primary_key="school_id",
        columns=(
            _s("school_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("name"),
            _s("ein"),
            _s("is_alias_of_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-political-affiliations",
        table="court_people_political_affiliations",
        primary_key="political_affiliation_id",
        columns=(
            _s("political_affiliation_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("political_party"),
            _s("source"),
            _s("date_start"),
            _s("date_granularity_start"),
            _s("date_end"),
            _s("date_granularity_end"),
            _s("person_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-races",
        table="court_people_races",
        primary_key="person_race_id",
        columns=(
            _s("person_race_id", "id", nullable=False),
            _s("person_id", nullable=False),
            _s("race_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="search_opinioncluster_panel",
        table="court_opinion_cluster_panels",
        primary_key="panel_id",
        columns=(
            _s("panel_id", "id", nullable=False),
            _s("cluster_id", "opinioncluster_id", nullable=False),
            _s("person_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="originating-court-information",
        table="court_originating_court_information",
        primary_key="originating_court_info_id",
        columns=(
            _s("originating_court_info_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("docket_number"),
            _s("assigned_to_str"),
            _s("ordering_judge_str"),
            _s("court_reporter"),
            _s("date_disposed"),
            _s("date_filed"),
            _s("date_judgment"),
            _s("date_judgment_eod"),
            _s("date_filed_noa"),
            _s("date_received_coa"),
            _s("assigned_to_id"),
            _s("ordering_judge_id"),
            _s("docket_number_raw"),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures",
        table="court_financial_disclosures",
        primary_key="financial_disclosure_id",
        columns=(
            _s("financial_disclosure_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _i("year", nullable=False),
            _s("download_filepath"),
            _s("filepath"),
            _s("thumbnail"),
            _i("thumbnail_status", nullable=False),
            _i("page_count", nullable=False),
            _s("sha1"),
            _i("report_type", nullable=False),
            _b("is_amended"),
            _s("addendum_content_raw"),
            _b("addendum_redacted", nullable=False),
            _b("has_been_extracted", nullable=False),
            _s("person_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosure-investments",
        table="court_financial_disclosure_investments",
        primary_key="investment_id",
        columns=(
            _s("investment_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _i("page_number", nullable=False),
            _s("description"),
            _b("redacted", nullable=False),
            _s("income_during_reporting_period_code"),
            _s("income_during_reporting_period_type"),
            _s("gross_value_code"),
            _s("gross_value_method"),
            _s("transaction_during_reporting_period"),
            _s("transaction_date_raw"),
            _s("transaction_date"),
            _s("transaction_value_code"),
            _s("transaction_gain_code"),
            _s("transaction_partner"),
            _b("has_inferred_values", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-agreements",
        table="court_financial_disclosure_agreements",
        primary_key="agreement_id",
        columns=(
            _s("agreement_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("date_raw"),
            _s("parties_and_terms"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-debts",
        table="court_financial_disclosure_debts",
        primary_key="debt_id",
        columns=(
            _s("debt_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("creditor_name"),
            _s("description"),
            _s("value_code"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-gifts",
        table="court_financial_disclosure_gifts",
        primary_key="gift_id",
        columns=(
            _s("gift_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("source"),
            _s("description"),
            _s("value"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-non-investment-income",
        table="court_financial_disclosure_non_investment_income",
        primary_key="non_investment_income_id",
        columns=(
            _s("non_investment_income_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("date_raw"),
            _s("source_type"),
            _s("income_amount"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-positions",
        table="court_financial_disclosure_positions",
        primary_key="disclosure_position_id",
        columns=(
            _s("disclosure_position_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("position"),
            _s("organization_name"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-reimbursements",
        table="court_financial_disclosure_reimbursements",
        primary_key="reimbursement_id",
        columns=(
            _s("reimbursement_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("source"),
            _s("date_raw"),
            _s("location"),
            _s("purpose"),
            _s("items_paid_or_provided"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-spousal-income",
        table="court_financial_disclosure_spousal_income",
        primary_key="spousal_income_id",
        columns=(
            _s("spousal_income_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("source_type"),
            _s("date_raw"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
)

SPECS_BY_DATASET: Mapping[str, ReferenceTableSpec] = {spec.dataset: spec for spec in TABLE_SPECS}
SPECS_BY_TABLE: Mapping[str, ReferenceTableSpec] = {spec.table: spec for spec in TABLE_SPECS}
TABLES: tuple[str, ...] = tuple(spec.table for spec in TABLE_SPECS)
SCHEMAS: dict[str, pa.Schema] = {spec.table: spec.schema for spec in TABLE_SPECS}


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _validation_and_transform_sql(spec: ReferenceTableSpec) -> tuple[str, tuple[tuple[str, str], ...], str]:
    """Generate fail-closed DuckDB validation checks and typed projection SQL for ``spec``."""
    checks: list[str] = []
    messages: list[tuple[str, str]] = []
    selects: list[str] = []

    for col in spec.columns:
        src = _q(col.source)
        dst = _q(col.name)
        if col.name == spec.primary_key:
            label = f"bad_pk_{col.name}"
            checks.append(f"COUNT(*) FILTER (WHERE {src} IS NULL OR {src} = '') AS {label}")
            messages.append((label, f"primary key {col.name} ({col.source}) must be non-null and non-empty"))
        elif not col.nullable:
            label = f"null_{col.name}"
            checks.append(f"COUNT(*) FILTER (WHERE {src} IS NULL) AS {label}")
            messages.append((label, f"{col.name} ({col.source}) is NOT NULL in source schema"))

        if pa.types.is_boolean(col.dtype):
            label = f"bad_bool_{col.name}"
            checks.append(f"COUNT(*) FILTER (WHERE {src} IS NOT NULL AND {src} NOT IN ('t', 'f')) AS {label}")
            messages.append((label, f"{col.name} must be canonical PostgreSQL boolean 't', 'f', or NULL"))
            selects.append(f"(CASE WHEN {src} = 't' THEN TRUE WHEN {src} = 'f' THEN FALSE ELSE NULL END)::BOOLEAN AS {dst}")
        elif pa.types.is_integer(col.dtype):
            label = f"bad_int_{col.name}"
            checks.append(
                f"COUNT(*) FILTER (WHERE {src} IS NOT NULL AND (NOT regexp_full_match({src}, '-?[0-9]+') "
                f"OR TRY_CAST({src} AS BIGINT) IS NULL)) AS {label}"
            )
            messages.append((label, f"{col.name} must be NULL or valid BIGINT integer"))
            selects.append(f"TRY_CAST({src} AS BIGINT) AS {dst}")
        elif pa.types.is_floating(col.dtype):
            label = f"bad_float_{col.name}"
            checks.append(
                f"COUNT(*) FILTER (WHERE {src} IS NOT NULL AND (TRY_CAST({src} AS DOUBLE) IS NULL "
                f"OR NOT isfinite(TRY_CAST({src} AS DOUBLE)))) AS {label}"
            )
            messages.append((label, f"{col.name} must be NULL or finite DOUBLE"))
            selects.append(f"TRY_CAST({src} AS DOUBLE) AS {dst}")
        else:
            selects.append(f"{src}::VARCHAR AS {dst}")

    selects.append("?::VARCHAR AS dump_date")
    selects.append("?::VARCHAR AS source_sha256")
    validation_sql = "SELECT " + ", ".join(checks) + " FROM _batch"
    transform_sql = "SELECT " + ", ".join(selects) + " FROM _batch"
    return validation_sql, tuple(messages), transform_sql


def _flush_buffer(
    writer: pq.ParquetWriter,
    buffered: list[pa.Table],
    *,
    flush_all: bool,
) -> list[pa.Table]:
    if not buffered:
        return []
    combined = buffered[0] if len(buffered) == 1 else pa.concat_tables(buffered)
    if flush_all:
        if combined.num_rows > 0:
            writer.write_table(combined, row_group_size=ROW_GROUP_SIZE)
        return []
    offset = 0
    total = combined.num_rows
    while total - offset >= ROW_GROUP_SIZE:
        writer.write_table(combined.slice(offset, ROW_GROUP_SIZE), row_group_size=ROW_GROUP_SIZE)
        offset += ROW_GROUP_SIZE
    return [combined.slice(offset)] if offset < total else []


def _verify_unique_pk(parquet_path: Path, pk_col: str, expected_rows: int, *, temp_dir: Path, table: str) -> None:
    with duckdb.connect() as con:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
        con.execute("SET threads = 4")
        con.execute("SET preserve_insertion_order = false")
        escaped_temp = str(temp_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{escaped_temp}'")
        row = con.execute(
            f"SELECT COUNT(*)::BIGINT, COUNT(DISTINCT {_q(pk_col)})::BIGINT FROM read_parquet(?)",
            [str(parquet_path)],
        ).fetchone()
    if row is None:
        raise ValueError(f"{table}: post-write PK verification returned no rows")
    total_rows, distinct_ids = int(row[0]), int(row[1])
    if total_rows != expected_rows:
        raise ValueError(f"{table}: written Parquet row count ({total_rows}) differs from decoded ({expected_rows})")
    if distinct_ids != total_rows:
        raise ValueError(f"{table}: duplicate {pk_col} values detected ({total_rows} rows vs {distinct_ids} distinct)")


def build_reference_table(
    dataset: str,
    local_file: Path,
    output_dir: Path,
    *,
    dump_date: str = DEFAULT_DUMP_DATE,
    source_sha256: str | None = None,
    piece_bytes: int = DEFAULT_PIECE_BYTES,
    parse_workers: int = DEFAULT_PARSE_WORKERS,
    decompression_threads: int = DEFAULT_DECOMPRESSION_THREADS,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_BYTES,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> tuple[Path, dict[str, Any]]:
    """Build one typed, receipts-free CourtListener reference Parquet table from its retained ``.csv.bz2``."""
    if dataset in SKIPPED_STUB_DATASETS:
        raise ValueError(f"CourtListener stub dataset {dataset!r} is explicitly excluded and cannot be built")
    spec = SPECS_BY_DATASET.get(dataset)
    if spec is None:
        raise ValueError(f"Unknown CourtListener small-reference dataset {dataset!r}")
    if type(max_compressed_bytes) is not int or max_compressed_bytes <= 0:
        raise ValueError(f"max_compressed_bytes must be a positive integer, got {max_compressed_bytes!r}")
    if type(max_decompressed_bytes) is not int or max_decompressed_bytes <= 0:
        raise ValueError(f"max_decompressed_bytes must be a positive integer, got {max_decompressed_bytes!r}")

    source_path = Path(local_file)
    if source_path.is_symlink() or not source_path.is_file():
        raise ValueError(f"{spec.table}: retained export must be a regular file: {source_path}")
    compressed_bytes = source_path.stat().st_size
    if compressed_bytes == 0:
        raise ValueError(f"{spec.table}: retained export is empty: {source_path}")
    if compressed_bytes > max_compressed_bytes:
        raise ValueError(
            f"{spec.table}: compressed export ({compressed_bytes:,} B) exceeds "
            f"max_compressed_bytes ({max_compressed_bytes:,} B)"
        )
    if not isinstance(dump_date, str) or not _ISO_DATE_RE.fullmatch(dump_date):
        raise ValueError(f"dump_date must be ISO YYYY-MM-DD, got {dump_date!r}")
    date.fromisoformat(dump_date)
    if source_sha256 is not None and (not isinstance(source_sha256, str) or not _SHA256_RE.fullmatch(source_sha256)):
        raise ValueError("source_sha256 must be canonical sha256:<64 hex>")

    observed_sha256 = _file_sha256(source_path)
    if source_sha256 is not None and source_sha256 != observed_sha256:
        raise ValueError(f"{spec.table}: export SHA-256 {observed_sha256} differs from expected {source_sha256}")

    from spicy_docs.sources.courtlistener.local import CourtListenerLocalDump

    dest_dir = Path(output_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    out_path = dest_dir / spec.output
    tmp_path = dest_dir / f".{spec.output}.{uuid4().hex}.tmp"

    validation_sql, guard_messages, transform_sql = _validation_and_transform_sql(spec)
    schema = spec.schema
    written_rows = 0
    effective_piece_bytes = piece_bytes if spec.requires_single_piece else min(piece_bytes, max_decompressed_bytes)

    try:
        with TemporaryDirectory(dir=dest_dir, prefix=f".cl-ref-{spec.table}-") as work_dir:
            work_root = Path(work_dir)
            pieces_dir = work_root / "pieces"
            pieces_dir.mkdir()
            spill_dir = work_root / "duckdb-temp"
            spill_dir.mkdir()

            dump = CourtListenerLocalDump(
                source_path,
                piece_bytes=effective_piece_bytes,
                parse_workers=parse_workers,
                decompression_threads=decompression_threads,
                work_dir=pieces_dir,
                escape="\\",
            )

            with duckdb.connect() as con:
                con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
                con.execute(f"SET threads = {max(1, min(4, int(parse_workers)))}")
                escaped_spill = str(spill_dir).replace("'", "''")
                con.execute(f"SET temp_directory = '{escaped_spill}'")

                header_checked = False
                buffered: list[pa.Table] = []
                buffered_rows = 0
                with ParquetWriter(tmp_path, schema, compression="zstd") as writer:
                    for batch_index, batch in enumerate(dump.iter_batches()):
                        if dump.decompressed_bytes > max_decompressed_bytes:
                            raise ValueError(
                                f"{spec.table}: decompressed export ({dump.decompressed_bytes:,} B) exceeds "
                                f"max_decompressed_bytes ({max_decompressed_bytes:,} B)"
                            )
                        if spec.requires_single_piece and (
                            dump.pieces > 1 or dump.decompressed_bytes >= effective_piece_bytes
                        ):
                            raise ValueError(
                                f"{spec.table}: alphabetic primary key requires single-piece non-split decoding "
                                f"(decompressed {dump.decompressed_bytes:,} B across {dump.pieces} piece(s) with "
                                f"piece_bytes={effective_piece_bytes:,})"
                            )
                        if not header_checked:
                            if tuple(dump.header) != spec.source_columns or tuple(batch.schema.names) != spec.source_columns:
                                raise ValueError(
                                    f"{spec.table}: header differs from expected {len(spec.source_columns)} columns: "
                                    f"expected {spec.source_columns}, got {tuple(dump.header)}"
                                )
                            header_checked = True
                        if batch.num_rows == 0:
                            continue

                        con.register("_batch", batch)
                        try:
                            check_row = con.execute(validation_sql).fetchone()
                            if check_row is None:
                                raise ValueError(f"{spec.table} batch {batch_index}: validation returned no row")
                            for offset, (label, message) in enumerate(guard_messages):
                                bad_count = int(check_row[offset])
                                if bad_count:
                                    raise ValueError(
                                        f"{spec.table} batch {batch_index} failed {label} ({bad_count} row(s)): {message}"
                                    )
                            typed_table = con.execute(transform_sql, [dump_date, observed_sha256]).to_arrow_table()
                        finally:
                            con.unregister("_batch")

                        if not typed_table.schema.equals(schema):
                            typed_table = typed_table.cast(schema)

                        written_rows += typed_table.num_rows
                        buffered.append(typed_table)
                        buffered_rows += typed_table.num_rows
                        if buffered_rows >= ROW_GROUP_SIZE:
                            buffered = _flush_buffer(writer, buffered, flush_all=False)
                            buffered_rows = sum(tbl.num_rows for tbl in buffered)

                    if not header_checked and tuple(dump.header) != spec.source_columns:
                        raise ValueError(
                            f"{spec.table}: header differs from expected {len(spec.source_columns)} columns: "
                            f"expected {spec.source_columns}, got {tuple(dump.header)}"
                        )
                    _flush_buffer(writer, buffered, flush_all=True)

            if not dump.completed:
                raise ValueError(f"{spec.table}: CourtListenerLocalDump did not reach completed=True")
            if dump.decompressed_bytes > max_decompressed_bytes:
                raise ValueError(
                    f"{spec.table}: decompressed export ({dump.decompressed_bytes:,} B) exceeds "
                    f"max_decompressed_bytes ({max_decompressed_bytes:,} B)"
                )
            if written_rows != dump.rows:
                raise ValueError(f"{spec.table}: written row count ({written_rows}) differs from dump.rows ({dump.rows})")
            if written_rows == 0:
                raise ValueError(f"{spec.table}: export contains zero data rows")
            if spec.requires_single_piece and (
                dump.pieces != 1 or dump.decompressed_bytes >= effective_piece_bytes
            ):
                raise ValueError(
                    f"{spec.table}: alphabetic primary key requires single-piece non-split decoding "
                    f"(decompressed {dump.decompressed_bytes:,} B across {dump.pieces} piece(s) with "
                    f"piece_bytes={effective_piece_bytes:,})"
                )

            actual_schema = pq.read_schema(tmp_path)
            if not actual_schema.equals(schema):
                raise ValueError(f"{spec.table}: written Parquet schema differs from declared SCHEMA: {actual_schema}")

            _verify_unique_pk(tmp_path, spec.primary_key, written_rows, temp_dir=spill_dir, table=spec.table)

        tmp_path.replace(out_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    stats: dict[str, Any] = {
        "dataset": spec.dataset,
        "table": spec.table,
        "rows": written_rows,
        "decompressed_bytes": dump.decompressed_bytes,
        "dump_date": dump_date,
        "source_sha256": observed_sha256,
        "output_bytes": out_path.stat().st_size,
    }
    return out_path, stats


def build_courtlistener_reference_tables(
    inputs_by_dataset: Mapping[str, Path],
    output_dir: Path,
    *,
    dump_date: str = DEFAULT_DUMP_DATE,
    expected_sha256s: Mapping[str, str] | None = None,
    datasets: Sequence[str] | None = None,
    piece_bytes: int = DEFAULT_PIECE_BYTES,
    parse_workers: int = DEFAULT_PARSE_WORKERS,
    decompression_threads: int = DEFAULT_DECOMPRESSION_THREADS,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_BYTES,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> tuple[list[Path], dict[str, dict[str, Any]]]:
    """Build all 19 CourtListener small-reference tables atomically into ``output_dir``."""
    selected = tuple(spec.dataset for spec in TABLE_SPECS) if datasets is None else tuple(datasets)
    for ds in selected:
        if ds in SKIPPED_STUB_DATASETS:
            raise ValueError(f"CourtListener stub dataset {ds!r} is explicitly excluded and cannot be built")
        if ds not in SPECS_BY_DATASET:
            raise ValueError(f"Unknown CourtListener small-reference dataset {ds!r}")
    if any(ds in SKIPPED_STUB_DATASETS for ds in inputs_by_dataset):
        present_stubs = sorted(set(inputs_by_dataset) & SKIPPED_STUB_DATASETS)
        raise ValueError(f"CourtListener stub dataset(s) explicitly excluded: {', '.join(present_stubs)}")
    if missing := [ds for ds in selected if ds not in inputs_by_dataset]:
        raise ValueError(f"CourtListener reference build missing input file(s): {', '.join(missing)}")

    paths: list[Path] = []
    stats_by_table: dict[str, dict[str, Any]] = {}
    for ds in selected:
        expected_sha = None if expected_sha256s is None else expected_sha256s.get(ds)
        out_path, table_stats = build_reference_table(
            ds,
            inputs_by_dataset[ds],
            output_dir,
            dump_date=dump_date,
            source_sha256=expected_sha,
            piece_bytes=piece_bytes,
            parse_workers=parse_workers,
            decompression_threads=decompression_threads,
            max_compressed_bytes=max_compressed_bytes,
            max_decompressed_bytes=max_decompressed_bytes,
        )
        paths.append(out_path)
        stats_by_table[table_stats["table"]] = table_stats
    return paths, stats_by_table
