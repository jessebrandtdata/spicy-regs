"""FEC conduit/earmark deduplication, individual filtering, and effective-cycle derivation.

Follows ``spicy_regs.fec_financial_rules.POLICY_VERSION`` (``fec-financial-meaning/3``):
- Enforces snapshot-only rows (``source_representation_role = 'snapshot'`` and
  ``correction_operation = 'none'`` when those columns are present).
- Restricts electronic filings strictly to individual receipt schedules
  (``SA11AI``, ``SA11A1`` — excluding ``F65`` 48-hour notices, ``SA12`` JFC
  transfers, and non-individual schedules) and deduplicates amended electronic
  filings by retaining only the latest filing per ``(reporting_committee_id,
  transaction_id)``.
- Separates ActBlue (``C00401224``), WinRed (``C00694323``), and conduit earmarks
  (``15E`` / ``24T``, ``memo_indicator = 'X'``, ``conduit_name``, ``other_native_id``,
  and EARMARK ``memo_text`` patterns) so earmarked dollars are NEVER double-counted,
  while classifying direct ``15`` tips to ActBlue/WinRed honestly as ``direct``.
- Excludes bulk refund/intermediary transaction types (``22Y``, ``20Y``, ``20R``,
  ``22Z``, ``24I``) and ``amount <= 0`` (``$0`` sub-dollar + negative refunds),
  without erasing cap-proximate parent contributions carrying redesignation notes.
- Parses split, comma-delimited (``LAST, FIRST``), and caret-delimited
  (``LAST^FIRST^MIDDLE^PREFIX^SUFFIX``) contributor names cleanly.
- Derives ``effective_cycle`` cleanly from ``transaction_date`` whenever
  ``source_cycle IS NULL`` (100% of electronic Schedule A rows), bounded to
  ``1976..2100``.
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

#: Electronic Schedule A form types representing individual itemized contributions.
ELECTRONIC_INDIVIDUAL_RECEIPT_FORMS: frozenset[str] = frozenset({"SA11AI", "SA11A1"})

#: FEC transaction codes representing conduit earmarked receipts and transfers out.
CONDUIT_EARMARK_RECEIPT_TYPES: frozenset[str] = frozenset({"15E"})
CONDUIT_TRANSFER_OUT_TYPES: frozenset[str] = frozenset({"24T"})

#: Bulk refund / conduit-intermediary transaction types excluded even when positive-signed.
EXCLUDED_REFUND_OR_INTERMEDIARY_TX_TYPES: frozenset[str] = frozenset(
    {"22Y", "20Y", "20R", "22Z", "24I"}
)

#: Regex matching EARMARK / ActBlue / WinRed conduit annotations on recipient committee memos.
EARMARK_MEMO_REGEX = r"(?i)(earmark|actblue|winred|conduit|via\s+actblue|via\s+winred)"

#: Regex matching explicit chargeback/refund/void/NSF annotations (NEVER redesignations!).
REFUND_OR_CHARGEBACK_MEMO_REGEX = r"(?i)\b(chargeback|refund|void(?:ed)?|nsf|bounced)\b"

#: Valid FEC two-year election cycle bounds.
FIRST_FEC_CYCLE = 1976
MAX_FEC_CYCLE = 2100


@dataclass(frozen=True)
class ConduitDedupeStats:
    """Auditable disposition counts from :func:`dedupe_and_filter_fec_receipts`."""

    mode: Literal["electronic", "bulk"]
    policy_version: str
    total_input_rows: int
    excluded_non_snapshot: int
    excluded_non_receipt_schedule: int
    excluded_non_individual: int
    excluded_nonpositive_amount: int
    excluded_memo_x: int
    excluded_conduit_passthrough: int
    excluded_refund_or_intermediary_tx_type: int
    excluded_refund_or_chargeback_text: int
    excluded_amended_duplicate: int
    kept_rows: int
    kept_conduit_earmark_rows: int
    kept_direct_rows: int
    derived_cycle_rows: int


def derive_effective_cycle(
    source_cycle: int | None,
    transaction_date: date | datetime | str | None,
) -> int | None:
    """Return a valid even-year FEC election cycle in ``1976..2100``, deriving from date if needed."""
    if (
        source_cycle is not None
        and isinstance(source_cycle, int)
        and not isinstance(source_cycle, bool)
        and FIRST_FEC_CYCLE <= source_cycle <= MAX_FEC_CYCLE
    ):
        derived = source_cycle if source_cycle % 2 == 0 else source_cycle + 1
        return derived if derived <= MAX_FEC_CYCLE else None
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
            prefix = int(cleaned[:4])
            year = prefix if 1975 <= prefix <= MAX_FEC_CYCLE else int(cleaned[4:])
    if year is None or year < 1975 or year > MAX_FEC_CYCLE:
        return None
    cycle = year if year % 2 == 0 else year + 1
    return cycle if cycle <= MAX_FEC_CYCLE else None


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
    exclude_refund_or_chargeback_text: bool = True,
    deduplicate_amended_filings: bool = True,
) -> ConduitDedupeStats:
    """Filter and deduplicate FEC Schedule A or bulk individual receipts inside DuckDB.

    Executes completely inside DuckDB SQL (streaming / bounded memory) and creates
    ``output_table`` with normalized donor fields, ``effective_cycle``,
    ``is_conduit_earmark``, and ``conduit_channel``.
    """
    if mode not in ("electronic", "bulk"):
        raise ValueError(f"Unsupported mode {mode!r}; expected 'electronic' or 'bulk'")

    cols = _table_columns(con, source_relation)
    has_rep_role = "source_representation_role" in cols
    has_corr_op = "correction_operation" in cols
    has_form_type = "form_type" in cols

    c_record_id = _col_or_null(cols, "record_id")
    c_cmte = _col_or_null(cols, "reporting_committee_id")
    c_entity_type = _col_or_null(cols, "entity_type")
    c_contrib_type = _col_or_null(cols, "contributor_type")
    c_rep_role = _col_or_null(cols, "source_representation_role")
    c_corr_op = _col_or_null(cols, "correction_operation")
    c_collection_id = _col_or_null(cols, "collection_id")
    c_filing_header_id = _col_or_null(cols, "filing_header_record_id")
    c_amount = _col_or_null(cols, "amount", "DOUBLE")
    c_tx_date = _col_or_null(cols, "transaction_date", "DATE")
    c_src_cycle = _col_or_null(cols, "source_cycle", "INTEGER")
    c_tx_type = _col_or_null(cols, "transaction_type")
    c_tx_code = _col_or_null(cols, "transaction_code")
    c_memo_ind = _col_or_null(cols, "memo_indicator")
    c_memo_text = _col_or_null(cols, "memo_text")
    c_purpose = _col_or_null(cols, "purpose")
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
    elec_forms_sql = ", ".join(f"'{ft}'" for ft in sorted(ELECTRONIC_INDIVIDUAL_RECEIPT_FORMS))
    excl_tx_types_sql = ", ".join(f"'{tt}'" for tt in sorted(EXCLUDED_REFUND_OR_INTERMEDIARY_TX_TYPES))

    # Strip legacy .fec doubled/surrounding quotes & whitespace consistently on ALL string fields
    def _clean(expr: str) -> str:
        return f"trim(both '\"' from trim(coalesce(CAST({expr} AS VARCHAR), '')))"

    snapshot_check_sql = (
        f"""(
            ({str(not has_rep_role).upper()} OR rep_role_clean IN ('', 'snapshot'))
            AND ({str(not has_corr_op).upper()} OR corr_op_clean IN ('', 'none'))
        )"""
    )
    schedule_check_sql = (
        f"({str(mode != 'electronic' or not has_form_type).upper()} OR form_type_clean = '' OR form_type_clean IN ({elec_forms_sql}))"
    )

    pre_view = f"_pre_{output_table}"
    con.execute(
        f"""
        CREATE OR REPLACE TEMP VIEW {pre_view} AS
        WITH raw_clean AS (
            SELECT
                coalesce(NULLIF(trim({_clean(c_record_id)}), ''), CAST(row_number() OVER () AS VARCHAR)) AS record_id,
                upper(trim({_clean(c_cmte)})) AS reporting_committee_id,
                upper(trim({_clean(ind_col)})) AS donor_entity_type,
                lower(trim({_clean(c_rep_role)})) AS rep_role_clean,
                lower(trim({_clean(c_corr_op)})) AS corr_op_clean,
                trim({_clean(c_collection_id)}) AS collection_id_clean,
                trim({_clean(c_filing_header_id)}) AS filing_header_record_id_clean,
                TRY_CAST({c_amount} AS DOUBLE) AS amount_usd,
                TRY_CAST({c_tx_date} AS DATE) AS transaction_date,
                TRY_CAST({c_src_cycle} AS INTEGER) AS source_cycle,
                upper(trim(coalesce(
                    NULLIF(trim({_clean(c_tx_type)}), ''),
                    trim({_clean(c_tx_code)})
                ))) AS effective_tx_type,
                upper(trim({_clean(c_memo_ind)})) AS memo_indicator_clean,
                trim({_clean(c_memo_text)}) AS memo_text_clean,
                trim({_clean(c_purpose)}) AS purpose_clean,
                trim({_clean(c_conduit_name)}) AS conduit_name_clean,
                upper(trim({_clean(c_other_id)})) AS other_native_id_clean,
                upper(trim({_clean(c_form_type)})) AS form_type_clean,
                trim({_clean(c_tx_id)}) AS transaction_id_clean,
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
                {snapshot_check_sql} AS _is_snapshot,
                {schedule_check_sql} AS _is_receipt_schedule,
                (donor_entity_type = 'IND') AS _is_ind,
                (amount_usd IS NOT NULL AND amount_usd > 0.0) AS _is_pos_amount,
                (memo_indicator_clean = 'X') AS _is_memo_x,
                (effective_tx_type IN ({excl_tx_types_sql})) AS _is_refund_or_intermed_tx,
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
                            OR regexp_matches(purpose_clean, '(?i)earmark')
                        )
                    )
                ) AS _is_conduit_passthrough,
                (
                    {str(exclude_refund_or_chargeback_text).upper()}
                    AND (
                        regexp_matches(memo_text_clean, '{REFUND_OR_CHARGEBACK_MEMO_REGEX}')
                        OR regexp_matches(purpose_clean, '{REFUND_OR_CHARGEBACK_MEMO_REGEX}')
                    )
                ) AS _is_refund_or_cb_txt,
                -- Direct tips TO ActBlue/WinRed (reporting_committee_id IN conduits, non-passthrough) are direct, NOT earmarks!
                CASE
                    WHEN reporting_committee_id IN ({conduit_ids_sql}) THEN FALSE
                    ELSE (
                        effective_tx_type = '15E'
                        OR conduit_name_clean != ''
                        OR other_native_id_clean IN ({conduit_ids_sql})
                        OR regexp_matches(memo_text_clean, '{EARMARK_MEMO_REGEX}')
                        OR regexp_matches(purpose_clean, '{EARMARK_MEMO_REGEX}')
                    )
                END AS is_conduit_earmark,
                CASE
                    WHEN reporting_committee_id IN ({conduit_ids_sql}) THEN 'direct'
                    WHEN other_native_id_clean = '{ACTBLUE_COMMITTEE_ID}'
                         OR lower(conduit_name_clean) LIKE '%actblue%'
                         OR lower(memo_text_clean) LIKE '%actblue%'
                         OR lower(purpose_clean) LIKE '%actblue%'
                        THEN 'actblue'
                    WHEN other_native_id_clean = '{WINRED_COMMITTEE_ID}'
                         OR lower(conduit_name_clean) LIKE '%winred%'
                         OR lower(memo_text_clean) LIKE '%winred%'
                         OR lower(purpose_clean) LIKE '%winred%'
                        THEN 'winred'
                    WHEN effective_tx_type = '15E'
                         OR conduit_name_clean != ''
                         OR regexp_matches(memo_text_clean, '{EARMARK_MEMO_REGEX}')
                         OR regexp_matches(purpose_clean, '{EARMARK_MEMO_REGEX}')
                        THEN 'other_conduit'
                    ELSE 'direct'
                END AS conduit_channel,
                CASE
                    WHEN source_cycle IS NOT NULL AND source_cycle BETWEEN {FIRST_FEC_CYCLE} AND {MAX_FEC_CYCLE}
                        THEN CASE
                            WHEN source_cycle % 2 = 0 THEN source_cycle
                            WHEN source_cycle + 1 <= {MAX_FEC_CYCLE} THEN source_cycle + 1
                            ELSE NULL::INTEGER
                        END
                    WHEN transaction_date IS NOT NULL
                         AND year(transaction_date) BETWEEN 1975 AND {MAX_FEC_CYCLE}
                        THEN CASE
                            WHEN year(transaction_date) % 2 = 0 THEN year(transaction_date)
                            WHEN year(transaction_date) + 1 <= {MAX_FEC_CYCLE} THEN year(transaction_date) + 1
                            ELSE NULL::INTEGER
                        END
                    ELSE NULL::INTEGER
                END AS effective_cycle
            FROM raw_clean
        )
        SELECT
            *,
            CASE
                WHEN NOT _is_snapshot THEN 'excluded_non_snapshot'
                WHEN NOT _is_receipt_schedule THEN 'excluded_non_receipt_schedule'
                WHEN NOT _is_ind THEN 'excluded_non_individual'
                WHEN NOT _is_pos_amount THEN 'excluded_nonpositive_amount'
                WHEN {str(exclude_memo_x).upper()} AND _is_memo_x THEN 'excluded_memo_x'
                WHEN _is_conduit_passthrough THEN 'excluded_conduit_passthrough'
                WHEN _is_refund_or_intermed_tx THEN 'excluded_refund_or_intermediary_tx_type'
                WHEN _is_refund_or_cb_txt THEN 'excluded_refund_or_chargeback_text'
                ELSE 'candidate'
            END AS _pre_disposition
        FROM classified
        """
    )

    # Compute pre-amendment disposition counts in one cheap streaming scan (NO window sort!)
    pre_stats_row = con.execute(
        f"""
        SELECT
            count(*) AS total_input_rows,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_non_snapshot') AS excl_non_snap,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_non_receipt_schedule') AS excl_non_sched,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_non_individual') AS excl_non_ind,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_nonpositive_amount') AS excl_nonpos,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_memo_x') AS excl_memo_x,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_conduit_passthrough') AS excl_conduit,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_refund_or_intermediary_tx_type') AS excl_ref_tx,
            count(*) FILTER (WHERE _pre_disposition = 'excluded_refund_or_chargeback_text') AS excl_ref_txt,
            count(*) FILTER (WHERE _pre_disposition = 'candidate') AS candidate_rows
        FROM {pre_view}
        """
    ).fetchone()
    assert pre_stats_row is not None

    # Materialize clean kept table with a SINGLE window-sort pass over candidate rows only!
    amend_filter_sql = (
        """
        amend_ranked AS (
            SELECT
                *,
                CASE
                    WHEN transaction_id_clean != ''
                        THEN row_number() OVER (
                            PARTITION BY reporting_committee_id, transaction_id_clean
                            ORDER BY
                                TRY_CAST(regexp_extract(collection_id_clean, '-([0-9]+)$', 1) AS BIGINT) DESC NULLS LAST,
                                collection_id_clean DESC,
                                filing_header_record_id_clean DESC,
                                record_id DESC
                        )
                    ELSE 1
                END AS _amend_rn
            FROM {pre_view}
            WHERE _pre_disposition = 'candidate'
        ),
        kept_base AS (
        """
        if (mode == "electronic" and deduplicate_amended_filings)
        else """
        amend_ranked AS (
            SELECT *, 1 AS _amend_rn FROM {pre_view} WHERE _pre_disposition = 'candidate'
        ),
        kept_base AS (
        """
    ).format(pre_view=pre_view)

    con.execute(
        f"""
        CREATE OR REPLACE TABLE {output_table} AS
        WITH {amend_filter_sql}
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
                    WHEN strpos(contributor_last_clean, '^') > 0
                        THEN trim(split_part(contributor_last_clean, '^', 1))
                    WHEN contributor_last_clean != '' THEN contributor_last_clean
                    WHEN strpos(contributor_name_clean, '^') > 0
                        THEN trim(split_part(contributor_name_clean, '^', 1))
                    WHEN strpos(contributor_name_clean, ',') > 0
                        THEN trim(split_part(contributor_name_clean, ',', 1))
                    ELSE trim(regexp_extract(contributor_name_clean, '([^\\s]+)$', 1))
                END AS _raw_last,
                CASE
                    WHEN strpos(contributor_last_clean, '^') > 0
                        THEN trim(split_part(contributor_last_clean, '^', 2))
                    WHEN contributor_first_clean != '' THEN contributor_first_clean
                    WHEN strpos(contributor_name_clean, '^') > 0
                        THEN trim(split_part(contributor_name_clean, '^', 2))
                    WHEN strpos(contributor_name_clean, ',') > 0
                        THEN trim(split_part(trim(split_part(contributor_name_clean, ',', 2)), ' ', 1))
                    ELSE trim(split_part(contributor_name_clean, ' ', 1))
                END AS _raw_first,
                CASE
                    WHEN contributor_middle_clean != '' THEN contributor_middle_clean
                    WHEN strpos(contributor_name_clean, '^') > 0
                        THEN trim(split_part(contributor_name_clean, '^', 3))
                    ELSE ''
                END AS raw_middle,
                CASE
                    WHEN contributor_suffix_clean != '' THEN contributor_suffix_clean
                    WHEN strpos(contributor_last_clean, '^') > 0
                        THEN trim(split_part(contributor_last_clean, '^', 5))
                    WHEN strpos(contributor_name_clean, '^') > 0
                        THEN trim(split_part(contributor_name_clean, '^', 5))
                    ELSE ''
                END AS raw_suffix,
                street1_clean AS street1_raw,
                street2_clean AS street2_raw,
                contributor_city_clean AS contributor_city,
                contributor_state_clean AS contributor_state,
                zip5,
                employer_raw_clean AS employer_raw,
                occupation_raw_clean AS occupation_raw
            FROM amend_ranked
            WHERE _amend_rn = 1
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
            upper(trim(regexp_replace(raw_suffix, '[^A-Za-z0-9]', '', 'g'))) AS norm_suffix,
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

    kept_stats_row = con.execute(
        f"""
        SELECT
            count(*) AS kept_rows,
            count(*) FILTER (WHERE is_conduit_earmark) AS kept_earmark,
            count(*) FILTER (WHERE NOT is_conduit_earmark) AS kept_direct,
            count(*) FILTER (WHERE source_cycle IS NULL AND effective_cycle IS NOT NULL) AS derived_cycle
        FROM {output_table}
        """
    ).fetchone()
    assert kept_stats_row is not None
    con.execute(f"DROP VIEW IF EXISTS {pre_view}")

    candidate_rows = int(pre_stats_row[9])
    kept_rows = int(kept_stats_row[0])
    excl_amend = max(0, candidate_rows - kept_rows)

    return ConduitDedupeStats(
        mode=mode,
        policy_version=FEC_FINANCIAL_POLICY_VERSION,
        total_input_rows=int(pre_stats_row[0]),
        excluded_non_snapshot=int(pre_stats_row[1]),
        excluded_non_receipt_schedule=int(pre_stats_row[2]),
        excluded_non_individual=int(pre_stats_row[3]),
        excluded_nonpositive_amount=int(pre_stats_row[4]),
        excluded_memo_x=int(pre_stats_row[5]),
        excluded_conduit_passthrough=int(pre_stats_row[6]),
        excluded_refund_or_intermediary_tx_type=int(pre_stats_row[7]),
        excluded_refund_or_chargeback_text=int(pre_stats_row[8]),
        excluded_amended_duplicate=excl_amend,
        kept_rows=kept_rows,
        kept_conduit_earmark_rows=int(kept_stats_row[1]),
        kept_direct_rows=int(kept_stats_row[2]),
        derived_cycle_rows=int(kept_stats_row[3]),
    )
