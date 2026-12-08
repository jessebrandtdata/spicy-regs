"""Pre-checked recurring micro-donation ("Dark Defaults") cadence detector.

Implements the ``PNAS 2023`` Dark Defaults defense: benign weekly (``7d ± 1d``),
biweekly (``14d ± 1d``), and monthly (``28d–32d``, covering ``30d ± 1d`` plus
calendar month lengths) pre-checked recurring contribution streams with identical
normalized donor, recipient committee/conduit, and identical dollar amount
(``>= 3`` occurrences) are explicitly flagged so they NEVER trigger structuring
or smurfing false positives.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

#: Canonical recurring interval windows in days (min_days, max_days).
CADENCE_WINDOWS: dict[str, tuple[int, int]] = {
    "weekly": (6, 8),       # 7d +/- 1d
    "biweekly": (13, 15),   # 14d +/- 1d
    "monthly": (27, 32),    # 30d +/- 1d plus 28/29/31-day calendar months
}

#: Minimum contiguous occurrences required to classify a recurring dark-default chain.
DEFAULT_MIN_OCCURRENCES = 3

#: Default maximum per-gift dollar amount considered a micro/small recurring dark default.
DEFAULT_MAX_RECURRING_AMOUNT_USD = 500.0


@dataclass(frozen=True)
class DarkDefaultStats:
    """Summary counts from :func:`flag_dark_default_recurring_series`."""

    total_rows: int
    flagged_recurring_rows: int
    weekly_rows: int
    biweekly_rows: int
    monthly_rows: int
    distinct_recurring_series: int


def flag_dark_default_recurring_series(
    con: duckdb.DuckDBPyConnection,
    input_table: str,
    *,
    output_table: str = "fec_with_dark_default_flags",
    min_occurrences: int = DEFAULT_MIN_OCCURRENCES,
    max_recurring_amount_usd: float | None = DEFAULT_MAX_RECURRING_AMOUNT_USD,
    include_street_in_donor_key: bool = False,
) -> DarkDefaultStats:
    """Detect and flag weekly/biweekly/monthly recurring donation chains inside DuckDB.

    For each normalized ``(donor_key, reporting_committee_id, conduit_channel, amount_cents)``
    series ordered by ``transaction_date``:
    - Computes inter-donation gaps in days (ignoring same-day duplicate timestamps
      by collapsing to distinct transaction dates per series before interval detection,
      then joining flags back to all rows on those dates).
    - Identifies contiguous runs of ``weekly`` (6–8d), ``biweekly`` (13–15d), or
      ``monthly`` (27–32d) gaps covering ``>= min_occurrences`` (default 3) dates.
    - Optionally restricts flagging to amounts ``<= max_recurring_amount_usd``
      (default ``$500``) so statutory-cap structuring cannot masquerade as a
      small-dollar recurring dark default.
    """
    if min_occurrences < 3:
        raise ValueError("min_occurrences must be >= 3 to confirm a periodic recurring series")

    cols = {str(r[0]) for r in con.execute(f"DESCRIBE SELECT * FROM {input_table}").fetchall()}
    if include_street_in_donor_key and "canonical_street" in cols:
        donor_key_expr = (
            "coalesce(norm_last, '') || '|' || coalesce(norm_first, '') || '|' "
            "|| coalesce(zip5, '') || '|' || coalesce(canonical_street, '')"
        )
    elif include_street_in_donor_key and "street1_raw" in cols:
        donor_key_expr = (
            "coalesce(norm_last, '') || '|' || coalesce(norm_first, '') || '|' "
            "|| coalesce(zip5, '') || '|' || upper(trim(coalesce(street1_raw, '')))"
        )
    else:
        donor_key_expr = "coalesce(norm_last, '') || '|' || coalesce(norm_first, '') || '|' || coalesce(zip5, '')"

    w_lo, w_hi = CADENCE_WINDOWS["weekly"]
    b_lo, b_hi = CADENCE_WINDOWS["biweekly"]
    m_lo, m_hi = CADENCE_WINDOWS["monthly"]
    amount_cap_sql = (
        f"AND amount_usd <= {float(max_recurring_amount_usd)}"
        if max_recurring_amount_usd is not None
        else ""
    )

    con.execute(
        f"""
        CREATE OR REPLACE TABLE {output_table} AS
        WITH base AS (
            SELECT
                *,
                {donor_key_expr} AS _dd_donor_key,
                CAST(round(amount_usd * 100.0) AS BIGINT) AS _dd_amount_cents
            FROM {input_table}
        ),
        series_dates AS (
            SELECT DISTINCT
                _dd_donor_key,
                reporting_committee_id,
                conduit_channel,
                _dd_amount_cents,
                transaction_date
            FROM base
            WHERE transaction_date IS NOT NULL
              AND norm_last IS NOT NULL AND norm_last != ''
              AND _dd_amount_cents > 0
              {amount_cap_sql}
        ),
        gaps AS (
            SELECT
                *,
                date_diff(
                    'day',
                    lag(transaction_date) OVER (
                        PARTITION BY _dd_donor_key, reporting_committee_id, conduit_channel, _dd_amount_cents
                        ORDER BY transaction_date
                    ),
                    transaction_date
                ) AS prev_gap
            FROM series_dates
        ),
        cadence_steps AS (
            SELECT
                *,
                CASE
                    WHEN prev_gap BETWEEN {w_lo} AND {w_hi} THEN 'weekly'
                    WHEN prev_gap BETWEEN {b_lo} AND {b_hi} THEN 'biweekly'
                    WHEN prev_gap BETWEEN {m_lo} AND {m_hi} THEN 'monthly'
                    ELSE NULL
                END AS step_cadence
            FROM gaps
        ),
        -- Mark run boundaries whenever cadence changes or is NULL
        run_breaks AS (
            SELECT
                *,
                CASE
                    WHEN step_cadence IS NULL THEN 1
                    WHEN step_cadence IS DISTINCT FROM lag(step_cadence) OVER (
                        PARTITION BY _dd_donor_key, reporting_committee_id, conduit_channel, _dd_amount_cents
                        ORDER BY transaction_date
                    ) THEN 1
                    ELSE 0
                END AS is_break
            FROM cadence_steps
        ),
        run_ids AS (
            SELECT
                *,
                sum(is_break) OVER (
                    PARTITION BY _dd_donor_key, reporting_committee_id, conduit_channel, _dd_amount_cents
                    ORDER BY transaction_date
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS run_id
            FROM run_breaks
        ),
        -- A run of k matching intervals covers k + 1 dates (including the anchor date right before the first step)
        run_counts AS (
            SELECT
                _dd_donor_key,
                reporting_committee_id,
                conduit_channel,
                _dd_amount_cents,
                run_id,
                step_cadence,
                count(*) AS interval_count,
                min(transaction_date) AS first_step_date
            FROM run_ids
            WHERE step_cadence IS NOT NULL
            GROUP BY 1, 2, 3, 4, 5, 6
            HAVING count(*) >= {min_occurrences - 1}
        ),
        flagged_step_dates AS (
            SELECT
                r._dd_donor_key,
                r.reporting_committee_id,
                r.conduit_channel,
                r._dd_amount_cents,
                r.transaction_date,
                rc.step_cadence AS recurring_cadence,
                CAST(rc.interval_count + 1 AS INTEGER) AS recurring_run_length
            FROM run_ids r
            JOIN run_counts rc
              ON r._dd_donor_key = rc._dd_donor_key
             AND r.reporting_committee_id = rc.reporting_committee_id
             AND r.conduit_channel = rc.conduit_channel
             AND r._dd_amount_cents = rc._dd_amount_cents
             AND r.run_id = rc.run_id
             AND r.step_cadence = rc.step_cadence
        ),
        -- Also flag the initial anchor date immediately preceding first_step_date
        flagged_anchor_dates AS (
            SELECT
                g._dd_donor_key,
                g.reporting_committee_id,
                g.conduit_channel,
                g._dd_amount_cents,
                (g.transaction_date - CAST(g.prev_gap AS INTEGER)) AS transaction_date,
                rc.step_cadence AS recurring_cadence,
                CAST(rc.interval_count + 1 AS INTEGER) AS recurring_run_length
            FROM gaps g
            JOIN run_counts rc
              ON g._dd_donor_key = rc._dd_donor_key
             AND g.reporting_committee_id = rc.reporting_committee_id
             AND g.conduit_channel = rc.conduit_channel
             AND g._dd_amount_cents = rc._dd_amount_cents
             AND g.transaction_date = rc.first_step_date
        ),
        all_flagged_dates AS (
            SELECT
                _dd_donor_key,
                reporting_committee_id,
                conduit_channel,
                _dd_amount_cents,
                transaction_date,
                arg_max(recurring_cadence, recurring_run_length) AS recurring_cadence,
                max(recurring_run_length) AS recurring_run_length
            FROM (
                SELECT * FROM flagged_step_dates
                UNION ALL
                SELECT * FROM flagged_anchor_dates
            )
            GROUP BY 1, 2, 3, 4, 5
        )
        SELECT
            b.* EXCLUDE (_dd_donor_key, _dd_amount_cents),
            (f.transaction_date IS NOT NULL) AS is_dark_default_recurring,
            f.recurring_cadence,
            coalesce(f.recurring_run_length, 0) AS recurring_run_length
        FROM base b
        LEFT JOIN all_flagged_dates f
          ON b._dd_donor_key = f._dd_donor_key
         AND b.reporting_committee_id = f.reporting_committee_id
         AND b.conduit_channel = f.conduit_channel
         AND b._dd_amount_cents = f._dd_amount_cents
         AND b.transaction_date = f.transaction_date
        """
    )

    row = con.execute(
        f"""
        SELECT
            count(*) AS total_rows,
            count(*) FILTER (WHERE is_dark_default_recurring) AS flagged,
            count(*) FILTER (WHERE recurring_cadence = 'weekly') AS weekly,
            count(*) FILTER (WHERE recurring_cadence = 'biweekly') AS biweekly,
            count(*) FILTER (WHERE recurring_cadence = 'monthly') AS monthly,
            count(DISTINCT CASE
                WHEN is_dark_default_recurring THEN
                    coalesce(norm_last, '') || '|' || coalesce(norm_first, '') || '|'
                    || coalesce(zip5, '') || '|' || reporting_committee_id || '|'
                    || CAST(round(amount_usd * 100.0) AS VARCHAR)
            END) AS distinct_series
        FROM {output_table}
        """
    ).fetchone()
    assert row is not None
    return DarkDefaultStats(
        total_rows=int(row[0]),
        flagged_recurring_rows=int(row[1]),
        weekly_rows=int(row[2]),
        biweekly_rows=int(row[3]),
        monthly_rows=int(row[4]),
        distinct_recurring_series=int(row[5]),
    )
