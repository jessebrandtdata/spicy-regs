"""FEC conduit/earmark deduplication, individual filtering, and effective-cycle derivation.

Follows ``spicy_regs.fec_financial_rules.POLICY_VERSION`` (``fec-financial-meaning/3``):
- Separates ActBlue (``C00401224``), WinRed (``C00694323``), and conduit earmarks
  (``15E`` / ``24T``, ``memo_indicator = 'X'``, ``conduit_name``, and EARMARK
  ``memo_text`` patterns) so earmarked dollars are NEVER double-counted.
- Filters strictly to individual donors (``entity_type = 'IND'`` on electronic
  filings; ``contributor_type = 'IND'`` on bulk filings).
- Drops ``amount IS NULL OR amount <= 0`` (``$0`` sub-dollar micro-donations plus
  negative refunds/chargebacks/redesignations).
- Derives ``effective_cycle`` cleanly from ``transaction_date`` whenever
  ``source_cycle IS NULL`` (100% of electronic Schedule A rows).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import re
from typing import Literal

import duckdb

from spicy_regs.fec_financial_rules import POLICY_VERSION as FEC_FINANCIAL_POLICY_VERSION

#: Canonical FEC conduit committee IDs (ActBlue, WinRed).
ACTBLUE_COMMITTEE_ID = "C00401224"
WINRED_COMMITTEE_ID = "C00694323"
CONDUIT_COMMITTEE_IDS: frozenset[str] = frozenset({ACTBLUE_COMMITTEE_ID, WINRED_COMMITTEE_ID})

#: FEC transaction codes representing conduit earmarked receipts and transfers out.
CONDUIT_EARMARK_RECEIPT_TYPES: frozenset[str] = frozenset({"15E"})
CONDUIT_TRANSFER_OUT_TYPES: frozenset[str] = frozenset({"24T"})

#: Regex matching EARMARK / ActBlue / WinRed conduit annotations in memo_text.
EARMARK_MEMO_REGEX = r"(?i)(earmark|actblue|winred|conduit|via\s+actblue|via\s+winred)"

#: Regex matching refund/chargeback/void/redesignation annotations in memo_text.
REFUND_OR_REDESIGNATION_MEMO_REGEX = r"(?i)\b(chargeback|refund|void(?:ed)?|nsf|bounced|redesignat(?:ion|ed))\b"

#: First two-year FEC election cycle ending year.
FIRST_FEC_CYCLE = 1976


@dataclass(frozen=True)
class ConduitDedupeStats:
    """Auditable disposition counts from :func:`dedupe_and_filter_fec_receipts`."""

    mode: Literal["electronic", "bulk"]
    policy_version: str
    total_input_rows: int
    excluded_non_individual: int
    excluded_nonpositive_amount: int
    excluded_memo_x: int
    excluded_conduit_passthrough: int
    excluded_refund_or_redesignation_text: int
    kept_rows: int
    kept_conduit_earmark_rows: int
    kept_direct_rows: int
    derived_cycle_rows: int


def derive_effective_cycle(
    source_cycle: int | None,
    transaction_date: date | datetime | str | None,
) -> int | None:
    """Return a valid even-year FEC election cycle, deriving from ``transaction_date`` if missing."""
    if source_cycle is not None and isinstance(source_cycle, int) and source_cycle >= FIRST_FEC_CYCLE:
        return source_cycle if source_cycle % 2 == 0 else source_cycle + 1
    if transaction_date is None:
        return None
    year: int | None = None
    if isinstance(transaction_date, (date, datetime)):
        year = transaction_date.year
    elif isinstance(transaction_date, str):
        cleaned = transaction_date.strip()
        m = re.match(r"^(\d{4})[-/]", cleaned)
        if m:
            year = int(m.group(1))
        elif re.fullmatch(r"\d{8}", cleaned):
            # Support both YYYYMMDD and MMDDYYYY
            prefix = int(cleaned[:4])
            year = prefix if 1975 <= prefix <= 2100 else int(cleaned[4:])
    if year is None or year < 1975 or year > 2100:
        return None
    return year if year % 2 == 0 else year + 1


def clean_fec_text(raw: str | None) -> str:
    """Strip surrounding quotes and whitespace from legacy ``.fec`` string fields (e.g. ``'\"  \"'``)."""
    if raw is None:
        return ""
    s = raw.strip()
    while len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        s = s[1:-1].strip()
    if s == '"':
        return ""
    return s


def _table_columns(con: duckdb.DuckDBPyConnection, relation_sql: str) -> set[str]:
    rows = con.execute(f"DESCRIBE SELECT * FROM {relation_sql}").fetchall()
    return {str(r[0]) for r in rows}


def _col_or_null(cols: set[str], name: str, cast_type: str = "VARCHAR") -> str:
    if name in cols:
        return f'"{name}"'
    return f"NULL::{cast_type}"


def dedupe_and_filter_fec_receipts(
    con: duckdb.DuckDBPyConnection,
    source_relation: str,
    *,
    mode: Literal["electronic", "bulk"],
    output_table: str = "fec_deduped_receipts",
    exclude_memo_x: bool = True,
    exclude_conduit_committee_earmarks: bool = True,
    exclude_refund_or_redesignation_text: bool = True,
) -> ConduitDedupeStats:
    """Filter and deduplicate FEC Schedule A or bulk individual receipts inside DuckDB.

    Executes completely inside DuckDB SQL (streaming / bounded memory) and creates
    ``output_table`` with normalized donor fields, ``effective_cycle``,
    ``is_conduit_earmark``, and ``conduit_channel``.
    """
    if mode not in ("electronic", "bulk"):
        raise ValueError(f"Unsupported mode {mode!r}; expected 'electronic' or 'bulk'")

    cols = _table_columns(con, source_relation)

    c_record_id = _col_or_null(cols, "record_id")
    c_cmte = _col_or_null(cols, "reporting_committee_id")
    c_entity_type = _col_or_null(cols, "entity_type")
    c_contrib_type = _col_or_null(cols, "contributor_type")
    c_amount = _col_or_null(cols, "amount", "DOUBLE")
    c_tx_date = _col_or_null(cols, "transaction_date", "DATE")
    c_src_cycle = _col_or_null(cols, "source_cycle", "INTEGER")
    c_tx_type = _col_or_null(cols, "transaction_type")
    c_tx_code = _col_or_null(cols, "transaction_code")
    c_memo_ind = _col_or_null(cols, "memo_indicator")
    c_memo_text = _col_or_null(cols, "memo_text")
    c_conduit_name = _col_or_null(cols, "conduit_name")
    c_other_id = _col_or_null(cols, "other_native_id")
    c_form_type = _col_or_null(cols, "form_type")
    c_tx_id = _col_or_null(cols, "transaction_id")
    c_name = _col_or_null(cols, "contributor_name")
    c_last = _col_or_null(cols, "contributor_last_name")
    c_first = _col_or_null(cols, "contributor_first_name")
    c_middle = _col_or_null(cols, "contributor_middle_name")
    c_suffix = _col_or_null(cols, "contributor_suffix")
    c_street1 = _col_or_null(cols, "contributor_street1")
    c_street2 = _col_or_null(cols, "contributor_street2")
    c_city = _col_or_null(cols, "contributor_city")
    c_state = _col_or_null(cols, "contributor_state")
    c_zip = _col_or_null(cols, "contributor_zip")
    c_employer = _col_or_null(cols, "employer")
    c_occupation = _col_or_null(cols, "occupation")

    ind_col = c_entity_type if mode == "electronic" else c_contrib_type
    conduit_ids_sql = ", ".join(f"'{cid}'" for cid in sorted(CONDUIT_COMMITTEE_IDS))

    # Helper SQL expression stripping legacy .fec doubled/surrounding quotes & whitespace
    def _clean(expr: str) -> str:
        return f"trim(both '\"' from trim(coalesce(CAST({expr} AS VARCHAR), '')))"

    staged_view = f"_staged_{output_table}"
    con.execute(
        f"""
        CREATE OR REPLACE TEMP VIEW {staged_view} AS
        WITH raw_clean AS (
            SELECT
                coalesce(CAST({c_record_id} AS VARCHAR), CAST(row_number() OVER () AS VARCHAR)) AS record_id,
                upper(trim(coalesce(CAST({c_cmte} AS VARCHAR), ''))) AS reporting_committee_id,
                upper(trim(coalesce(CAST({ind_col} AS VARCHAR), ''))) AS donor_entity_type,
                TRY_CAST({c_amount} AS DOUBLE) AS amount_usd,
                TRY_CAST({c_tx_date} AS DATE) AS transaction_date,
                TRY_CAST({c_src_cycle} AS INTEGER) AS source_cycle,
                upper(trim(coalesce(
                    NULLIF(trim(coalesce(CAST({c_tx_type} AS VARCHAR), '')), ''),
                    trim(coalesce(CAST({c_tx_code} AS VARCHAR), ''))
                ))) AS effective_tx_type,
                upper(trim(coalesce(CAST({c_memo_ind} AS VARCHAR), ''))) AS memo_indicator_clean,
                trim({_clean(c_memo_text)}) AS memo_text_clean,
                trim({_clean(c_conduit_name)}) AS conduit_name_clean,
                upper(trim(coalesce(CAST({c_other_id} AS VARCHAR), ''))) AS other_native_id_clean,
                upper(trim(coalesce(CAST({c_form_type} AS VARCHAR), ''))) AS form_type_clean,
                trim(coalesce(CAST({c_tx_id} AS VARCHAR), '')) AS transaction_id_clean,
                trim({_clean(c_name)}) AS contributor_name_clean,
                trim({_clean(c_last)}) AS contributor_last_clean,
                trim({_clean(c_first)}) AS contributor_first_clean,
                trim({_clean(c_middle)}) AS contributor_middle_clean,
                trim({_clean(c_suffix)}) AS contributor_suffix_clean,
                trim({_clean(c_street1)}) AS street1_clean,
                trim({_clean(c_street2)}) AS street2_clean,
                upper(trim({_clean(c_city)})) AS contributor_city_clean,
                upper(trim({_clean(c_state)})) AS contributor_state_clean,
                left(regexp_replace(coalesce(CAST({c_zip} AS VARCHAR), ''), '[^0-9]', '', 'g'), 5) AS zip5,
                upper(trim({_clean(c_employer)})) AS employer_raw_clean,
                upper(trim({_clean(c_occupation)})) AS occupation_raw_clean
            FROM {source_relation}
        ),
        classified AS (
            SELECT
                *,
                (donor_entity_type = 'IND') AS _is_ind,
                (amount_usd IS NOT NULL AND amount_usd > 0.0) AS _is_pos_amount,
                (memo_indicator_clean = 'X') AS _is_memo_x,
                (
                    effective_tx_type = '24T'
                    OR (
                        {str(exclude_conduit_committee_earmarks).upper()}
                        AND reporting_committee_id IN ({conduit_ids_sql})
                        AND (
                            effective_tx_type IN ('15E', '24T')
                            OR conduit_name_clean != ''
                            OR other_native_id_clean != ''
                            OR regexp_matches(memo_text_clean, '(?i)earmark')
                        )
                    )
                ) AS _is_conduit_passthrough,
                (
                    {str(exclude_refund_or_redesignation_text).upper()}
                    AND regexp_matches(memo_text_clean, '{REFUND_OR_REDESIGNATION_MEMO_REGEX}')
                ) AS _is_refund_or_redesig_txt,
                (
                    effective_tx_type = '15E'
                    OR conduit_name_clean != ''
                    OR other_native_id_clean IN ({conduit_ids_sql})
                    OR regexp_matches(memo_text_clean, '{EARMARK_MEMO_REGEX}')
                ) AS is_conduit_earmark,
                CASE
                    WHEN other_native_id_clean = '{ACTBLUE_COMMITTEE_ID}'
                         OR lower(conduit_name_clean) LIKE '%actblue%'
                         OR lower(memo_text_clean) LIKE '%actblue%'
                        THEN 'actblue'
                    WHEN other_native_id_clean = '{WINRED_COMMITTEE_ID}'
                         OR lower(conduit_name_clean) LIKE '%winred%'
                         OR lower(memo_text_clean) LIKE '%winred%'
                        THEN 'winred'
                    WHEN effective_tx_type = '15E'
                         OR conduit_name_clean != ''
                         OR regexp_matches(memo_text_clean, '{EARMARK_MEMO_REGEX}')
                        THEN 'other_conduit'
                    ELSE 'direct'
                END AS conduit_channel,
                CASE
                    WHEN source_cycle IS NOT NULL AND source_cycle >= {FIRST_FEC_CYCLE}
                        THEN CASE WHEN source_cycle % 2 = 0 THEN source_cycle ELSE source_cycle + 1 END
                    WHEN transaction_date IS NOT NULL
                         AND year(transaction_date) BETWEEN 1975 AND 2100
                        THEN CASE WHEN year(transaction_date) % 2 = 0 THEN year(transaction_date) ELSE year(transaction_date) + 1 END
                    ELSE NULL::INTEGER
                END AS effective_cycle
            FROM raw_clean
        )
        SELECT
            *,
            CASE
                WHEN NOT _is_ind THEN 'excluded_non_individual'
                WHEN NOT _is_pos_amount THEN 'excluded_nonpositive_amount'
                WHEN {str(exclude_memo_x).upper()} AND _is_memo_x THEN 'excluded_memo_x'
                WHEN _is_conduit_passthrough THEN 'excluded_conduit_passthrough'
                WHEN _is_refund_or_redesig_txt THEN 'excluded_refund_or_redesignation_text'
                ELSE 'kept'
            END AS dedupe_disposition
        FROM classified
        """
    )

    # Materialize clean kept table with normalized donor names (supporting split & legacy LAST, FIRST names)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {output_table} AS
        WITH kept_base AS (
            SELECT
                record_id,
                reporting_committee_id,
                amount_usd,
                transaction_date,
                source_cycle,
                effective_cycle,
                effective_tx_type AS transaction_type,
                form_type_clean AS form_type,
                transaction_id_clean AS transaction_id,
                is_conduit_earmark,
                conduit_channel,
                conduit_name_clean AS conduit_name,
                CASE
                    WHEN contributor_last_clean != '' THEN contributor_last_clean
                    WHEN strpos(contributor_name_clean, ',') > 0
                        THEN trim(split_part(contributor_name_clean, ',', 1))
                    ELSE trim(regexp_extract(contributor_name_clean, '([^\\s]+)$', 1))
                END AS _raw_last,
                CASE
                    WHEN contributor_first_clean != '' THEN contributor_first_clean
                    WHEN strpos(contributor_name_clean, ',') > 0
                        THEN trim(split_part(trim(split_part(contributor_name_clean, ',', 2)), ' ', 1))
                    ELSE trim(split_part(contributor_name_clean, ' ', 1))
                END AS _raw_first,
                contributor_middle_clean AS raw_middle,
                contributor_suffix_clean AS raw_suffix,
                street1_clean AS street1_raw,
                street2_clean AS street2_raw,
                contributor_city_clean AS contributor_city,
                contributor_state_clean AS contributor_state,
                zip5,
                employer_raw_clean AS employer_raw,
                occupation_raw_clean AS occupation_raw
            FROM {staged_view}
            WHERE dedupe_disposition = 'kept'
        )
        SELECT
            record_id,
            reporting_committee_id,
            amount_usd,
            transaction_date,
            source_cycle,
            effective_cycle,
            transaction_type,
            form_type,
            transaction_id,
            is_conduit_earmark,
            conduit_channel,
            conduit_name,
            trim(regexp_replace(upper(_raw_last), '[^A-Z0-9\\- ]', ' ', 'g')) AS norm_last,
            trim(regexp_replace(upper(split_part(_raw_first, ' ', 1)), '[^A-Z0-9]', '', 'g')) AS norm_first,
            upper(trim(raw_suffix)) AS norm_suffix,
            street1_raw,
            street2_raw,
            contributor_city,
            contributor_state,
            zip5,
            employer_raw,
            trim(regexp_replace(regexp_replace(employer_raw, '[^A-Z0-9 ]', ' ', 'g'), '\\s+', ' ', 'g')) AS norm_employer,
            occupation_raw,
            '{FEC_FINANCIAL_POLICY_VERSION}' AS fec_policy_version
        FROM kept_base
        """
    )

    stats_row = con.execute(
        f"""
        SELECT
            count(*) AS total_input_rows,
            count(*) FILTER (WHERE dedupe_disposition = 'excluded_non_individual') AS excl_non_ind,
            count(*) FILTER (WHERE dedupe_disposition = 'excluded_nonpositive_amount') AS excl_nonpos,
            count(*) FILTER (WHERE dedupe_disposition = 'excluded_memo_x') AS excl_memo_x,
            count(*) FILTER (WHERE dedupe_disposition = 'excluded_conduit_passthrough') AS excl_conduit,
            count(*) FILTER (WHERE dedupe_disposition = 'excluded_refund_or_redesignation_text') AS excl_refund_txt,
            count(*) FILTER (WHERE dedupe_disposition = 'kept') AS kept_rows,
            count(*) FILTER (WHERE dedupe_disposition = 'kept' AND is_conduit_earmark) AS kept_earmark,
            count(*) FILTER (WHERE dedupe_disposition = 'kept' AND NOT is_conduit_earmark) AS kept_direct,
            count(*) FILTER (WHERE dedupe_disposition = 'kept' AND source_cycle IS NULL AND effective_cycle IS NOT NULL) AS derived_cycle
        FROM {staged_view}
        """
    ).fetchone()
    assert stats_row is not None
    con.execute(f"DROP VIEW IF EXISTS {staged_view}")

    return ConduitDedupeStats(
        mode=mode,
        policy_version=FEC_FINANCIAL_POLICY_VERSION,
        total_input_rows=int(stats_row[0]),
        excluded_non_individual=int(stats_row[1]),
        excluded_nonpositive_amount=int(stats_row[2]),
        excluded_memo_x=int(stats_row[3]),
        excluded_conduit_passthrough=int(stats_row[4]),
        excluded_refund_or_redesignation_text=int(stats_row[5]),
        kept_rows=int(stats_row[6]),
        kept_conduit_earmark_rows=int(stats_row[7]),
        kept_direct_rows=int(stats_row[8]),
        derived_cycle_rows=int(stats_row[9]),
    )
