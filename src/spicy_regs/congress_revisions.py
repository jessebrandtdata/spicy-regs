"""Congress metadata revision keys, canonical digests, and explicit current-row selection.

Implements the ``docs/relationship-views.md`` revision rules for the three
Congress metadata tables retaining update history:

- ``amendments`` keyed ``(amendment_id, update_date, source_revision_sha256)``
- ``nominations`` keyed ``(congress, citation, update_date, source_revision_sha256)``
- ``treaties`` keyed ``(congress_received, number, suffix, update_date, source_revision_sha256)``

Instant parsing/comparison delegates directly to :func:`spicy_regs.govinfo_revisions.revision_instant`.
Kept free of ``spicy-docs`` imports so Explorer, relationship views, and MCP
scorecard consumers can import it in slim serving environments.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any

from spicy_regs.govinfo_revisions import revision_instant

DATED_CONGRESS_TABLES: tuple[str, ...] = ("amendments", "nominations", "treaties")

LOGICAL_IDENTITIES: dict[str, tuple[str, ...]] = {
    "amendments": ("amendment_id",),
    "nominations": ("congress", "citation"),
    "treaties": ("congress_received", "number", "suffix"),
}

REVISION_IDENTITIES: dict[str, tuple[str, ...]] = {
    table: (*keys, "update_date", "source_revision_sha256")
    for table, keys in LOGICAL_IDENTITIES.items()
}

REQUIRED_REVISION_COLUMNS: tuple[str, ...] = (
    "update_date",
    "list_update_date",
    "detail_update_date",
    "detail_read",
    "source_revision_sha256",
)

REBUILD_INSTRUCTIONS = "rebuild from selected originals instead of reading pre-revision priors"
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_INSTANT_SQL_REGEX = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$"
)
_REVISION_META_COLUMNS = frozenset(REQUIRED_REVISION_COLUMNS)

#: Derived non-list columns recomputed post-merge (e.g., ``_rederive_civilian``)
#: that may differ legitimately between a held prior row and a freshly shaped list row.
REDERIVED_REVISION_COLUMNS: dict[str, frozenset[str]] = {
    "nominations": frozenset({"nomination_id", "is_civilian"}),
}

#: Builder-only processing columns dropped by ``congress_tables.to_public`` and
#: restored as ``None`` by ``congress_tables.as_builder_input``.
UNPERSISTED_REVISION_COLUMNS: dict[str, frozenset[str]] = {
    "amendments": frozenset({"url"}),
    "nominations": frozenset({"url"}),
    "treaties": frozenset({"actions_url", "package_id_rule", "url"}),
}


def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def validate_revision_instant(value: Any, *, field: str = "update_date", table: str | None = None) -> datetime:
    """Validate and parse a zoned ISO-8601 instant, raising ``ValueError`` with context if unusable."""
    prefix = f"{table}: " if table else ""
    try:
        return revision_instant(value)
    except ValueError as error:
        raise ValueError(f"{prefix}invalid or missing {field} ({error})") from error


def validate_optional_instant(value: Any, *, field: str, table: str | None = None) -> datetime | None:
    """Validate an optional timestamp column: ``None`` is absent, any other value must be a valid instant."""
    if value is None:
        return None
    return validate_revision_instant(value, field=field, table=table)


def effective_update_date(list_update_date: Any, detail_update_date: Any, *, table: str) -> str:
    """Effective publisher date: greatest valid instant across native list and detail timestamps."""
    list_dt = validate_revision_instant(list_update_date, field="list_update_date", table=table)
    detail_dt = validate_optional_instant(detail_update_date, field="detail_update_date", table=table)
    if detail_dt is not None and detail_dt > list_dt:
        return str(detail_update_date)
    return str(list_update_date)


def validate_digest(value: Any, *, table: str | None = None) -> str:
    """Validate ``source_revision_sha256`` as ``sha256:<64hex>``."""
    prefix = f"{table}: " if table else ""
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise ValueError(f"{prefix}missing or malformed source_revision_sha256 ({REBUILD_INSTRUCTIONS})")
    return value


def validate_detail_read(value: Any, *, table: str | None = None) -> str:
    """Validate explicit ``detail_read`` state (``'true'`` or ``'false'``)."""
    prefix = f"{table}: " if table else ""
    if not isinstance(value, str) or value not in ("true", "false"):
        raise ValueError(f"{prefix}missing or invalid detail_read ({REBUILD_INSTRUCTIONS})")
    return value


def _canonical_bytes(payload: Any) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode(
        "utf-8"
    )


def _sha256_role(role: str, payload: Any) -> str:
    return "sha256:" + hashlib.sha256(_canonical_bytes({"role": role, "payload": payload})).hexdigest()


def list_record_sha256(table: str, list_record: Mapping[str, Any]) -> str:
    """Canonical SHA-256 for a list-only observation of ``table`` (key-order & formatting independent)."""
    roles = {
        "amendments": "amendment_list",
        "nominations": "nomination_list",
        "treaties": "treaty_list",
    }
    if table not in roles:
        raise ValueError(f"Unsupported revision table: {table!r}")
    return _sha256_role(roles[table], dict(list_record))


def _resolve_list_digest(
    table: str,
    *,
    list_record: Mapping[str, Any] | None = None,
    list_sha256: str | None = None,
) -> str:
    if list_record is not None:
        return list_record_sha256(table, list_record)
    if list_sha256 is not None:
        return validate_digest(list_sha256, table=table)
    raise ValueError(f"{table}: revision digest requires either list_record or list_sha256")


def _relationship_part(records: Any) -> dict[str, Any]:
    if records is None:
        return {"state": "unread", "records": None}
    items = [dict(item) for item in records]
    return {"state": "stated" if items else "stated-empty", "records": items}


def revision_sha256(
    table: str,
    *,
    list_record: Mapping[str, Any] | None = None,
    list_sha256: str | None = None,
    detail_record: Mapping[str, Any] | None = None,
) -> str:
    """Deterministic revision digest from role-labelled canonical inputs.

    List-only rows hash directly to ``list_record_sha256`` so resuming detail
    capture from a stored list-only prior yields the exact same combined digest
    as reading list and detail together in a single run. When a retained
    detail-only record has no list observation (e.g., an unlisted split-parent
    nomination), ``list_record`` and ``list_sha256`` may both be ``None`` ONLY
    when ``detail_record`` is supplied (hashing ``"list": None`` honestly).
    """
    if detail_record is None:
        return _resolve_list_digest(table, list_record=list_record, list_sha256=list_sha256)
    list_digest: str | None = None
    if list_record is not None or list_sha256 is not None:
        list_digest = _resolve_list_digest(table, list_record=list_record, list_sha256=list_sha256)
    if table == "amendments":
        return _sha256_role("amendment_revision", {"list": list_digest, "detail": dict(detail_record)})
    if table == "treaties":
        return _sha256_role("treaty_revision", {"list": list_digest, "detail": dict(detail_record)})
    if table == "nominations":
        detail_core = {
            k: v for k, v in detail_record.items() if k not in ("committee_records", "hearing_records")
        }
        payload = {
            "list": list_digest,
            "detail": detail_core,
            "committees": _relationship_part(detail_record.get("committee_records")),
            "hearings": _relationship_part(detail_record.get("hearing_records")),
        }
        return _sha256_role("nomination_revision", payload)
    raise ValueError(f"Unsupported revision table: {table!r}")


def require_revision_schema(table: str, columns: Sequence[str] | set[str] | frozenset[str]) -> None:
    """Refuse incompatible pre-revision schemas explicitly with rebuild instructions."""
    if table not in REVISION_IDENTITIES:
        return
    present = set(columns)
    required = set(REVISION_IDENTITIES[table]) | set(REQUIRED_REVISION_COLUMNS)
    missing = sorted(required - present)
    if missing:
        raise ValueError(
            f"{table}: incompatible pre-revision prior schema (predates its promoted columns; "
            f"missing {missing}); {REBUILD_INSTRUCTIONS}"
        )


def logical_key_for_row(table: str, row: Mapping[str, Any]) -> tuple[str, ...]:
    """Extract and validate non-NULL logical identity tuple for ``table``."""
    keys = LOGICAL_IDENTITIES[table]
    values: list[str] = []
    for col in keys:
        val = row.get(col)
        if val is None:
            raise ValueError(f"{table}: row missing logical identity {col!r}")
        values.append(str(val))
    return tuple(values)


def validate_revision_row(
    table: str,
    row: Mapping[str, Any],
    *,
    require_full_schema: bool = True,
) -> datetime:
    """Validate logical identity, revision instant, digest, and optional list/detail metadata."""
    logical_key_for_row(table, row)
    instant = validate_revision_instant(row.get("update_date"), field="update_date", table=table)
    validate_digest(row.get("source_revision_sha256"), table=table)
    if require_full_schema:
        validate_optional_instant(row.get("list_update_date"), field="list_update_date", table=table)
        validate_optional_instant(row.get("detail_update_date"), field="detail_update_date", table=table)
        validate_detail_read(row.get("detail_read"), table=table)
    return instant


def _coerce_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        low = value.strip().lower()
        if low == "true":
            return True
        if low == "false":
            return False
    return None


def _normalize_revision_value(table: str | None, col: str, value: Any) -> Any:
    """Normalize lossy ``to_public`` -> ``as_builder_input`` projections to their persisted semantics."""
    if value is None or table is None:
        return value
    if (table, col) == ("nominations", "nomination_type_json") and isinstance(value, str):
        try:
            obj = json.loads(value)
        except ValueError:
            return value
        if isinstance(obj, dict):
            civ = _coerce_bool(obj.get("isCivilian"))
            mil = _coerce_bool(obj.get("isMilitary"))
            if civ is None and mil is not None:
                civ = not mil
            return None if (civ is None and mil is None) else (civ, mil)
    if (table, col) == ("treaties", "parts_json") and isinstance(value, str):
        try:
            obj = json.loads(value)
        except ValueError:
            return value
        if isinstance(obj, dict):
            count = obj.get("count")
            if count is None:
                return None
            try:
                return int(count)
            except (TypeError, ValueError):
                return count
    return value


def _compatible_non_null_fields(
    baseline: Mapping[str, Any],
    candidate: Mapping[str, Any],
    *,
    table: str | None = None,
    ignore_columns: set[str] | frozenset[str] = frozenset(),
    allow_missing_in_candidate: set[str] | frozenset[str] = frozenset(),
) -> bool:
    skip = _REVISION_META_COLUMNS | set(ignore_columns)
    for col, raw_prior in baseline.items():
        if col in skip:
            continue
        prior_val = _normalize_revision_value(table, col, raw_prior)
        if prior_val is None:
            continue
        cand_raw = candidate.get(col)
        if cand_raw is None and col in allow_missing_in_candidate:
            continue
        cand_val = _normalize_revision_value(table, col, cand_raw)
        if cand_val != prior_val:
            return False
    return True


def compatible_list_to_detail_completion(
    table: str,
    prior_row: Mapping[str, Any],
    candidate_row: Mapping[str, Any],
    *,
    ignore_columns: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """Whether ``candidate_row`` cleanly completes list-only ``prior_row`` at unchanged effective date."""
    if logical_key_for_row(table, prior_row) != logical_key_for_row(table, candidate_row):
        return False
    if prior_row.get("detail_read") != "false" or candidate_row.get("detail_read") != "true":
        return False
    if validate_revision_instant(prior_row.get("update_date"), table=table) != validate_revision_instant(
        candidate_row.get("update_date"), table=table
    ):
        return False
    prior_list_ts = prior_row.get("list_update_date")
    cand_list_ts = candidate_row.get("list_update_date")
    if prior_list_ts is None or cand_list_ts is None:
        return False
    if validate_revision_instant(prior_list_ts, field="list_update_date", table=table) != validate_revision_instant(
        cand_list_ts, field="list_update_date", table=table
    ):
        return False
    return _compatible_non_null_fields(
        prior_row,
        candidate_row,
        table=table,
        ignore_columns=REDERIVED_REVISION_COLUMNS.get(table, frozenset()) | set(ignore_columns),
    )


def compatible_list_observation(
    table: str,
    held_row: Mapping[str, Any],
    list_row: Mapping[str, Any],
) -> bool:
    """Whether a re-walked list row agrees with ``held_row`` at the same ``list_update_date``."""
    if logical_key_for_row(table, held_row) != logical_key_for_row(table, list_row):
        return False
    if held_row.get("detail_read") == "false":
        return held_row.get("source_revision_sha256") == list_row.get("source_revision_sha256")
    unpersisted = UNPERSISTED_REVISION_COLUMNS.get(table, frozenset())
    # For a detail-read row whose detail did not carry a newer updateDate than the list,
    # non-NULL list fields must agree with held_row (preventing silent same-date list mutation).
    list_dt = validate_optional_instant(held_row.get("list_update_date"), field="list_update_date", table=table)
    detail_dt = validate_optional_instant(held_row.get("detail_update_date"), field="detail_update_date", table=table)
    if detail_dt is None or list_dt is None or detail_dt <= list_dt:
        return _compatible_non_null_fields(
            list_row,
            held_row,
            table=table,
            ignore_columns=REDERIVED_REVISION_COLUMNS.get(table, frozenset()),
            allow_missing_in_candidate=unpersisted,
        )
    # Detail carried a strictly newer timestamp and may legitimately supersede overlapping fields;
    # list-only fields such as url/description/latestAction must still remain consistent.
    list_only_fields = {
        "amendments": ("url", "description", "latest_action_date", "latest_action_text"),
        "nominations": ("url",),
        "treaties": ("url",),
    }[table]
    for col in list_only_fields:
        list_val = _normalize_revision_value(table, col, list_row.get(col))
        if list_val is None:
            continue
        held_raw = held_row.get(col)
        if held_raw is None and col in unpersisted:
            continue
        if _normalize_revision_value(table, col, held_raw) != list_val:
            return False
    return True


def compatible_cross_instant_stub_completion(
    table: str,
    stub_row: Mapping[str, Any],
    detail_row: Mapping[str, Any],
    *,
    ignore_columns: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """Whether ``detail_row`` cleanly completes list-only ``stub_row`` at a strictly newer detail timestamp.

    Congress.gov commonly stamps ``/detail`` one second or more after ``/list``
    (e.g., ``list_update_date=T``, ``detail_update_date=T+1s``). Unlike same-instant
    completion, this checks every non-null shaped column of ``stub_row`` against
    ``detail_row`` AND requires bidirectional equality on ``latest_action_date`` /
    ``latest_action_text`` for ``amendments`` and ``nominations`` so a genuine
    ``None -> non-None`` or advancing ``latestAction`` revision at a frozen list
    timestamp never erases an earlier stub.
    """
    if logical_key_for_row(table, stub_row) != logical_key_for_row(table, detail_row):
        return False
    if stub_row.get("detail_read") != "false" or detail_row.get("detail_read") != "true":
        return False
    stub_list_ts = stub_row.get("list_update_date")
    detail_list_ts = detail_row.get("list_update_date")
    if stub_list_ts is None or detail_list_ts is None:
        return False
    if validate_revision_instant(stub_list_ts, field="list_update_date", table=table) != validate_revision_instant(
        detail_list_ts, field="list_update_date", table=table
    ):
        return False
    stub_eff_dt = validate_revision_instant(stub_row.get("update_date"), table=table)
    detail_eff_dt = validate_revision_instant(detail_row.get("update_date"), table=table)
    if detail_eff_dt <= stub_eff_dt:
        return False
    skip = (
        REDERIVED_REVISION_COLUMNS.get(table, frozenset())
        | UNPERSISTED_REVISION_COLUMNS.get(table, frozenset())
        | set(ignore_columns)
    )
    if not _compatible_non_null_fields(stub_row, detail_row, table=table, ignore_columns=skip):
        return False
    if table in ("amendments", "nominations"):
        if (stub_row.get("latest_action_date"), stub_row.get("latest_action_text")) != (
            detail_row.get("latest_action_date"),
            detail_row.get("latest_action_text"),
        ):
            return False
    return True


def is_frozen_amendment_latest_action_advance(
    held_row: Mapping[str, Any],
    list_row: Mapping[str, Any],
) -> bool:
    """Whether ``list_row`` differs from ``held_row`` ONLY via a non-regressing ``latestAction`` update.

    Congress.gov occasionally updates an amendment's ``latestAction`` on ``/v3/amendment/{congress}``
    without advancing the list record's ``updateDate`` while ``/v3/amendment/{congress}/{type}/{number}``
    detail does advance its ``updateDate``. Only allow probing ``/detail`` when every other non-meta
    list column matches (with bidirectional equality on list-only ``description``, and on all
    persisted non-``latestAction`` columns when ``held_row`` is list-only), ``latestAction`` is
    not silently cleared, and ``latest_action_date`` does not move backwards.
    """
    if logical_key_for_row("amendments", held_row) != logical_key_for_row("amendments", list_row):
        return False
    unpersisted = UNPERSISTED_REVISION_COLUMNS["amendments"]
    ignore_latest = frozenset({"latest_action_date", "latest_action_text"})
    if not _compatible_non_null_fields(
        list_row,
        held_row,
        table="amendments",
        ignore_columns=ignore_latest,
        allow_missing_in_candidate=unpersisted,
    ):
        return False
    # Never allow silently clearing list-only ``description`` (or any persisted column on a list-only held row).
    if held_row.get("description") != list_row.get("description"):
        return False
    if held_row.get("detail_read") == "false":
        skip = _REVISION_META_COLUMNS | ignore_latest | unpersisted
        for col in set(held_row) | set(list_row):
            if col in skip:
                continue
            if _normalize_revision_value("amendments", col, held_row.get(col)) != _normalize_revision_value(
                "amendments", col, list_row.get(col)
            ):
                return False
    old_date = held_row.get("latest_action_date")
    old_text = held_row.get("latest_action_text")
    new_date = list_row.get("latest_action_date")
    new_text = list_row.get("latest_action_text")
    if (old_date, old_text) == (new_date, new_text):
        return False
    if old_date is not None and new_date is None:
        return False
    if new_date is None and new_text is None:
        return False
    if old_date is not None and new_date is not None and str(new_date) < str(old_date):
        return False
    return True


def select_current_rows(
    rows: Iterable[Mapping[str, Any]],
    table: str,
    *,
    require_full_schema: bool = True,
) -> dict[tuple[str, ...], dict[str, Any]]:
    """Select one explicit current row per logical key for ``table``.

    Rules (``docs/relationship-views.md``):
    - Validate every row's ``update_date`` (and ``source_revision_sha256``) before selection.
    - Greatest valid instant wins per logical key.
    - Identical repeated rows coalesce cleanly.
    - A compatible list-to-detail completion at the same effective date resolves to the detail row.
    - Any incompatible same-date content conflict at the greatest instant raises ``ValueError``
      explicitly without picking a winner by hash or arrival order.
    """
    best: dict[tuple[str, ...], tuple[datetime, list[dict[str, Any]]]] = {}
    for raw in rows:
        row = dict(raw)
        key = logical_key_for_row(table, row)
        instant = validate_revision_row(table, row, require_full_schema=require_full_schema)
        entry = best.get(key)
        if entry is None or instant > entry[0]:
            best[key] = (instant, [row])
        elif instant == entry[0]:
            entry[1].append(row)

    selected: dict[tuple[str, ...], dict[str, Any]] = {}
    for key, (instant, candidates) in best.items():
        if len(candidates) == 1:
            selected[key] = candidates[0]
            continue
        winner = candidates[0]
        for other in candidates[1:]:
            if other == winner:
                continue
            if compatible_list_to_detail_completion(table, winner, other):
                winner = other
                continue
            if compatible_list_to_detail_completion(table, other, winner):
                continue
            raise ValueError(
                f"{table}: conflicting same-date current revisions for {key} at {winner.get('update_date')} "
                f"({instant.isoformat()}); refusing arbitrary tie-break"
            )
        selected[key] = winner
    return selected


def needs_current_selection(table: str, rows: Iterable[Mapping[str, Any]]) -> bool:
    """Whether ``rows`` carries revision metadata or duplicate logical keys needing explicit current selection."""
    seen: set[tuple[str, ...]] = set()
    keys = LOGICAL_IDENTITIES[table]
    for row in rows:
        if any(row.get(col) is not None for col in REQUIRED_REVISION_COLUMNS):
            return True
        if all(row.get(col) is not None for col in keys):
            lkey = tuple(str(row[col]) for col in keys)
            if lkey in seen:
                return True
            seen.add(lkey)
    return False


def current_source_relation_sql(
    table: str,
    logical_keys: Sequence[str],
    *,
    has_digest: bool = True,
) -> str:
    """Return a DuckDB subquery selecting one explicit current row per logical key.

    Enforces valid zoned ISO-8601 ``update_date`` (and ``source_revision_sha256`` when present)
    across all rows, selects the greatest instant per logical key, and raises via
    DuckDB ``error(...)`` if any logical key has conflicting rows at its greatest instant.
    """
    if not logical_keys:
        raise ValueError(f"{table}: current selection requires logical keys")
    tbl = _quoted(table)
    key_cols = ", ".join(_quoted(col) for col in logical_keys)
    join_cond = " AND ".join(f"c.{_quoted(col)} IS NOT DISTINCT FROM m.{_quoted(col)}" for col in logical_keys)
    bad_date_msg = _sql_literal(
        f"{table}: revision requires a valid ISO-8601 update_date with timezone"
    )
    conflict_msg = _sql_literal(
        f"{table}: conflicting same-date current revisions; refusing arbitrary selection"
    )
    regex_sql = _sql_literal(_INSTANT_SQL_REGEX)
    bad_digest_clause = ""
    if has_digest:
        bad_digest_msg = _sql_literal(f"{table}: revision requires a valid source_revision_sha256")
        bad_digest_clause = (
            f"\n      AND CASE\n"
            f"        WHEN source_revision_sha256 IS NULL\n"
            f"          OR NOT regexp_full_match(source_revision_sha256, '^sha256:[0-9a-f]{{64}}$')\n"
            f"        THEN CAST(error({bad_digest_msg}) AS BOOLEAN)\n"
            f"        ELSE TRUE\n"
            f"      END"
        )
    return f"""WITH _checked AS (
    SELECT *, TRY_CAST(update_date AS TIMESTAMPTZ) AS _rev_ts
    FROM {tbl}
    WHERE CASE
        WHEN update_date IS NULL
          OR NOT regexp_full_match(update_date, {regex_sql})
          OR TRY_CAST(update_date AS TIMESTAMPTZ) IS NULL
        THEN CAST(error({bad_date_msg}) AS BOOLEAN)
        ELSE TRUE
    END{bad_digest_clause}
),
_max_ts AS (
    SELECT {key_cols}, max(_rev_ts) AS _max_rev_ts
    FROM _checked
    GROUP BY {key_cols}
),
_at_max AS (
    SELECT DISTINCT c.*
    FROM _checked c
    JOIN _max_ts m ON {join_cond} AND c._rev_ts = m._max_rev_ts
),
_counted AS (
    SELECT *, count(*) OVER (PARTITION BY {key_cols}) AS _tie_count
    FROM _at_max
)
SELECT * EXCLUDE (_rev_ts, _tie_count)
FROM _counted
WHERE CASE
    WHEN _tie_count > 1 THEN CAST(error({conflict_msg}) AS BOOLEAN)
    ELSE TRUE
END"""
