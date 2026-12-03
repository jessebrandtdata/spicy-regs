"""Transform: build ``amendments.parquet`` from the Congress.gov amendment route.

Retains dated revision history at grain
``(amendment_id, update_date, source_revision_sha256)`` where ``update_date`` is
the greatest valid zoned ISO-8601 instant between the native list timestamp
(``list_update_date``) and optional detail timestamp (``detail_update_date``),
and ``source_revision_sha256`` is a role-labelled canonical SHA-256 Merkle
digest of the list payload and (when read) detail payload.

Incremental by per-Congress ``update_date`` watermark (across explicit current
rows, not stale historical ones): the window starts at the prior watermark minus
a short overlap and runs forward at most :data:`MAX_WINDOW_DAYS`.

The list is read with ``CongressListingReader.pooled``, while a callback captures
every distinct ``(amendment_id, list_update_date, list_sha256)`` list revision
observed across walks and passes so older revisions are retained rather than
dropped by the pool's current-only collapse. Older list revisions stay list-only
(``detail_read="false"``) and never apply current ``/detail`` state; current
revisions read ``/detail`` up to ``max_details`` per run. Isolated persistent
HTTP 5xx detail bugs are recorded in :data:`DETAIL_REFUSED_KEY` with a 7-day
cooldown so healthy siblings still update while HTTP 429 and broad 5xx outages
fail closed. Pre-revision priors are refused explicitly before fetching or
modifying data.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger
from spicy_docs.reading.paged_json import PagedJsonBudget
from spicy_docs.schemas.congress_activity_tables import shape_amendment
from spicy_docs.sources.congress.listing import (
    LIST_ROUTES,
    MAX_LIMIT,
    CongressListingReader,
    list_route_url,
)
from spicy_docs.transport.credentials import scrub_credential
from spicy_docs.transport.http import RetryableHTTPStatusError

from spicy_regs.congress_revisions import (
    REQUIRED_REVISION_COLUMNS,
    compatible_list_observation,
    effective_update_date,
    is_frozen_amendment_latest_action_advance,
    list_record_sha256,
    require_revision_schema,
    revision_sha256,
    select_current_rows,
    validate_revision_instant,
)
from spicy_regs.congress_subjects import IDENTITIES, INPUT_COLUMNS
from spicy_regs.env_values import date_env
from spicy_regs.phase_log import annotate
from spicy_regs.sources import r2
from spicy_regs.sources.congress_bills import API_KEY_ENV_VARS, _resolve_api_key, list_identity
from spicy_regs.transforms.congress_scope import congresses_from_env
from spicy_regs.transforms.congress_walk import ListingSource
from spicy_regs.transforms.table_merge import merge_table, prior_scratch_path

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence

NAME = "amendments"
OUTPUT = "amendments.parquet"


BUDGET = PagedJsonBudget(
    max_requests=5,  # measured retry bound: see fork-execution-2026-09-21/retry-measurement-2026-09-22
    max_page_bytes=8 * 1024 * 1024,
    timeout_seconds=60.0,
    # Every amendment in the window costs one detail request; api.data.gov allows 5,000 an
    # hour per key, so a full Congress (7,066 in the 119th) paces under that bound.
    min_request_interval_seconds=0.75,
)

#: Pages per walk of one Congress. The 119th declared 7,095 amendments on
#: 2026-09-23, 32 pages at the smallest page a pooled walk asks for (223), so
#: 100 is ~3x headroom; a Congress past it refuses at the page bound rather
#: than being cut.
MAX_PAGES = 100

#: Re-ask this many days before the stored watermark, so an amendment updated
#: after the previous run's cutoff is still picked up.
OVERLAP_DAYS = 3

#: Largest span one run will ask for, so a deep backfill converges over
#: successive runs instead of timing out and persisting nothing.
MAX_WINDOW_DAYS = 90

#: Parquet KV_METADATA key retaining the checked-through window upper bound per
#: Congress, so quiet prior Congresses advance past ``watermark + MAX_WINDOW_DAYS``.
CHECKED_THROUGH_KEY = "spicy_regs.amendments.checked_through.v1"

#: Parquet KV_METADATA key retaining individual amendment detail routes that returned
#: persistent server-side HTTP 5xx (e.g., Congress.gov ``MemberTerm DoesNotExist`` on
#: 112/samdt/3339), so isolated upstream bugs do not block healthy siblings.
DETAIL_REFUSED_KEY = "spicy_regs.amendments.detail_refused.v1"

#: Days before re-probing a previously 5xx-refused amendment whose ``update_date`` is unchanged.
DETAIL_REFUSAL_COOLDOWN_DAYS = 7

#: Circuit breaker: if more than this many distinct amendments fail with 5xx in one run,
#: treat it as an upstream outage and fail closed.
MAX_DETAIL_REFUSALS_PER_RUN = 25


@dataclass(frozen=True)
class _PriorState:
    current_by_id: dict[str, dict[str, Any]]
    by_id_list_dt: dict[tuple[str, datetime], list[dict[str, Any]]]
    watermarks: dict[str, date]


def _load_prior_state(prior_file: Path) -> _PriorState:
    """Validate prior schema/revisions and derive current rows, held list instants, and watermarks."""
    import pyarrow.parquet as pq

    table = pq.read_table(prior_file)
    require_revision_schema(NAME, table.schema.names)
    prior_rows = table.to_pylist()
    current_pairs = select_current_rows(prior_rows, NAME, require_full_schema=True)
    current_by_id = {key[0]: row for key, row in current_pairs.items()}

    by_id_list_dt: dict[tuple[str, datetime], list[dict[str, Any]]] = {}
    watermarks: dict[str, date] = {}
    for row in prior_rows:
        amendment_id = str(row["amendment_id"])
        list_ts = row.get("list_update_date") or row.get("update_date")
        list_dt = validate_revision_instant(list_ts, field="list_update_date", table=NAME)
        by_id_list_dt.setdefault((amendment_id, list_dt), []).append(row)

    for revs in by_id_list_dt.values():
        revs.sort(
            key=lambda r: (
                validate_revision_instant(r["update_date"], table=NAME),
                1 if r.get("detail_read") == "true" else 0,
            ),
            reverse=True,
        )

    for row in current_by_id.values():
        congress = row.get("congress")
        if congress is None:
            continue
        instant = validate_revision_instant(row["update_date"], table=NAME)
        day = instant.astimezone(timezone.utc).date()
        ckey = str(congress)
        prev = watermarks.get(ckey)
        watermarks[ckey] = day if prev is None or day > prev else prev

    return _PriorState(
        current_by_id=current_by_id,
        by_id_list_dt=by_id_list_dt,
        watermarks=watermarks,
    )


def _prior_checked_through(prior_file: Path) -> dict[str, date]:
    """Per-Congress checked-through upper-bound dates from ``prior_file`` metadata."""
    if not prior_file.exists():
        return {}
    import pyarrow.parquet as pq

    raw = (pq.read_metadata(prior_file).metadata or {}).get(CHECKED_THROUGH_KEY.encode())
    if raw is None:
        return {}
    try:
        loaded = json.loads(raw, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
    except (ValueError, UnicodeDecodeError):
        logger.warning("Amendments: invalid {} metadata in {}; ignoring", CHECKED_THROUGH_KEY, prior_file.name)
        return {}
    if not isinstance(loaded, dict):
        logger.warning("Amendments: unexpected {} metadata shape in {}; ignoring", CHECKED_THROUGH_KEY, prior_file.name)
        return {}
    checked: dict[str, date] = {}
    for congress, stamp in loaded.items():
        try:
            checked[str(int(str(congress)))] = date.fromisoformat(str(stamp)[:10])
        except ValueError:
            continue
    return checked


def _prior_detail_refused(prior_file: Path) -> dict[str, dict[str, Any]]:
    """Per-amendment upstream 5xx refusal records from ``prior_file`` metadata."""
    if not prior_file.exists():
        return {}
    import pyarrow.parquet as pq

    raw = (pq.read_metadata(prior_file).metadata or {}).get(DETAIL_REFUSED_KEY.encode())
    if raw is None:
        return {}
    try:
        loaded = json.loads(raw, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
    except (ValueError, UnicodeDecodeError):
        logger.warning("Amendments: invalid {} metadata in {}; ignoring", DETAIL_REFUSED_KEY, prior_file.name)
        return {}
    if not isinstance(loaded, dict):
        logger.warning("Amendments: unexpected {} metadata shape in {}; ignoring", DETAIL_REFUSED_KEY, prior_file.name)
        return {}
    refused: dict[str, dict[str, Any]] = {}
    for key, entry in loaded.items():
        if isinstance(key, str) and isinstance(entry, dict):
            refused[key] = dict(entry)
    return refused


def _checked_through_metadata(
    prior_file: Path | None,
    checked_through: Mapping[str, date],
    detail_refused: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, str]:
    """Encode ``checked_through`` (and ``detail_refused``) for ``merge_table``."""
    import pyarrow.parquet as pq

    metadata = {} if prior_file is None or not prior_file.exists() else pq.read_metadata(prior_file).metadata or {}
    drop = {b"ARROW:schema", CHECKED_THROUGH_KEY.encode(), DETAIL_REFUSED_KEY.encode()}
    result = {
        key.decode(): value.decode()
        for key, value in metadata.items()
        if key not in drop
    }
    result[CHECKED_THROUGH_KEY] = json.dumps(
        {str(key): value.isoformat() for key, value in sorted(checked_through.items())},
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    if detail_refused:
        result[DETAIL_REFUSED_KEY] = json.dumps(
            {str(key): dict(value) for key, value in sorted(detail_refused.items())},
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    return result


def _refusal_key(record: Mapping[str, Any]) -> str:
    return f"{record.get('congress')}:{str(record.get('type') or '').lower()}:{record.get('number')}"


def _is_refusal_in_cooldown(entry: Mapping[str, Any] | None, stamp: str | None, today: date) -> bool:
    if not isinstance(entry, Mapping):
        return False
    if entry.get("update_date") != stamp:
        return False
    observed_raw = entry.get("observed_at")
    if not isinstance(observed_raw, str):
        return False
    try:
        observed = date.fromisoformat(observed_raw[:10])
    except ValueError:
        return False
    return 0 <= (today - observed).days < DETAIL_REFUSAL_COOLDOWN_DAYS


def _is_server_5xx_error(error: RetryableHTTPStatusError) -> int | None:
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int) and 500 <= status < 600:
        return status
    return None


def max_details_from_env(var: str = "AMENDMENTS_MAX_DETAILS") -> int | None:
    """Optional per-run detail request cap from ``AMENDMENTS_MAX_DETAILS``."""
    raw = os.environ.get(var, "").strip()
    if not raw:
        return None
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{var} must be a non-negative integer, got {raw!r}") from exc
    if value < 0:
        raise ValueError(f"{var} must be a non-negative integer, got {raw!r}")
    return value


def _amendment_id(record: Mapping[str, Any]) -> str:
    shaped_id = shape_amendment(record).get("amendment_id")
    if not shaped_id:
        raise ValueError(f"Amendments: record missing congress/type/number identity: {record!r}")
    return str(shaped_id)


def _stub_from_prior(row: Mapping[str, Any]) -> dict[str, Any]:
    """Reconstruct minimal list fields needed for detail overlay of an unenriched prior."""
    congress_raw = row["congress"]
    latest_date = row.get("latest_action_date")
    latest_text = row.get("latest_action_text")
    return {
        "congress": int(congress_raw) if str(congress_raw).isdecimal() else congress_raw,
        "type": str(row["amendment_type"]).upper(),
        "number": str(row["amendment_number"]),
        "purpose": row.get("purpose"),
        "description": row.get("description"),
        "proposedDate": row.get("proposed_date"),
        "submittedDate": row.get("submitted_date"),
        "chamber": row.get("chamber"),
        "updateDate": row.get("list_update_date") or row["update_date"],
        "latestAction": (
            {"actionDate": latest_date, "text": latest_text}
            if latest_date is not None or latest_text is not None
            else None
        ),
        "url": row.get("url"),
    }


def _instant(day: date | None, *, end: bool = False) -> str | None:
    """The route takes an instant, not a date."""
    if day is None:
        return None
    return datetime.combine(day, datetime.max.time() if end else datetime.min.time()).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_detail(reader: ListingSource, record: Mapping[str, Any]) -> dict[str, Any]:
    """Fetch the detail record for ``record``. Refuses empty/multi-record answers."""
    route = LIST_ROUTES["amendment-detail"]
    url = list_route_url(
        route,
        congress=int(record["congress"]),
        amendment_type=str(record["type"]).lower(),
        number=int(record["number"]),
    )
    details = [detail for page in reader.records(route, url, max_pages=1) for detail in page.records]
    if len(details) != 1:
        raise RuntimeError(f"Amendments: detail for {url} answered {len(details)} records")
    return dict(details[0])


def _shape_revision_row(
    list_record: Mapping[str, Any],
    *,
    list_digest: str,
    detail_record: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    list_ts = list_record["updateDate"]
    validate_revision_instant(list_ts, field="list_update_date", table=NAME)
    detail_ts: str | None = None
    if detail_record is not None and "updateDate" in detail_record:
        raw_detail_ts = detail_record["updateDate"]
        validate_revision_instant(raw_detail_ts, field="detail_update_date", table=NAME)
        detail_ts = str(raw_detail_ts)
    merged = {**list_record, **detail_record} if detail_record is not None else dict(list_record)
    row = shape_amendment(merged)
    if list_record.get("url") is not None and row.get("url") is None:
        row["url"] = str(list_record["url"])
    row["update_date"] = effective_update_date(list_ts, detail_ts, table=NAME)
    row["list_update_date"] = str(list_ts)
    row["detail_update_date"] = detail_ts
    row["detail_read"] = "true" if detail_record is not None else "false"
    row["source_revision_sha256"] = revision_sha256(
        NAME,
        list_sha256=list_digest,
        detail_record=detail_record,
    )
    return row


@dataclass(frozen=True)
class _DetailCandidate:
    list_dt: datetime
    amendment_id: str
    list_record: dict[str, Any]
    list_digest: str
    held_rev: dict[str, Any] | None
    from_list: bool
    has_enriched_prior: bool
    deferred_historical_rows: tuple[dict[str, Any], ...] = ()
    frozen_list_probe: bool = False
    min_detail_dt: datetime | None = None


def build_amendments(
    output_dir: Path,
    *,
    reader: CongressListingReader | None = None,
    since: date | None = None,
    until: date | None = None,
    max_details: int | None = None,
    download_prior: Callable[[str, Path], bool] = r2.download,
    evidence: CaptureEvidence | None = None,
) -> Path:
    """Build ``amendments.parquet`` for the scoped Congresses, retaining revision history."""
    prior_file = prior_scratch_path(output_dir, NAME)
    # Fail fast on incompatible local prior before checking credentials or making network calls.
    prior_state: _PriorState | None = _load_prior_state(prior_file) if prior_file.exists() else None
    have_prior = prior_state is not None

    if reader is None:
        api_key = _resolve_api_key()
        if not api_key:
            raise RuntimeError(f"Amendments need an api.data.gov key (set one of {', '.join(API_KEY_ENV_VARS)})")
        if evidence is not None:
            evidence.credential = api_key
        reader = CongressListingReader(
            budget=BUDGET,
            api_key=api_key,
            transport=None if evidence is None else evidence.transport(stage="amendment-response", max_bytes=BUDGET.max_page_bytes),
        )

    if not have_prior and download_prior(OUTPUT, prior_file):
        have_prior = True
        prior_state = _load_prior_state(prior_file)

    explicit_since = since or date_env("AMENDMENTS_SINCE")
    explicit_until = until or date_env("AMENDMENTS_UNTIL")
    if max_details is None:
        max_details = max_details_from_env()
    if explicit_since is not None and explicit_until is not None and explicit_until < explicit_since:
        raise ValueError(f"AMENDMENTS_UNTIL {explicit_until} precedes since {explicit_since}")

    congresses = congresses_from_env()
    route = LIST_ROUTES["amendment"]
    last_since: date | None = explicit_since
    last_until: date | None = explicit_until

    today = date.today()
    checked_through = _prior_checked_through(prior_file) if have_prior else {}
    watermarks = prior_state.watermarks if explicit_since is None and prior_state is not None else {}
    updated_checked_through = dict(checked_through)
    detail_refused = _prior_detail_refused(prior_file) if have_prior else {}
    prior_refused_keys = frozenset(detail_refused)
    scrub_secret = str(getattr(reader, "api_key", None) or getattr(evidence, "credential", None) or "")
    run_refusals: list[tuple[str, int, str]] = []
    skipped_cooldown: list[str] = []
    last_5xx_error: RetryableHTTPStatusError | None = None
    detail_attempted = 0
    detail_succeeded = 0

    # Capture every distinct (amendment_id, list_instant, list_digest) seen across walks & passes
    # so CongressListingReader.pooled's current-only pool never discards older list revisions.
    captured_by_id: dict[str, dict[datetime, dict[str, dict[str, Any]]]] = {}

    def _capture_version(record: Mapping[str, Any]) -> datetime:
        raw_stamp = record["updateDate"]
        instant = validate_revision_instant(raw_stamp, field="list_update_date", table=NAME)
        aid = _amendment_id(record)
        digest = list_record_sha256(NAME, record)
        by_dt = captured_by_id.setdefault(aid, {})
        by_digest = by_dt.setdefault(instant, {})
        by_digest.setdefault(digest, dict(record))
        return instant

    for congress in congresses:
        congress_key = str(int(congress))
        congress_since = explicit_since
        congress_until = explicit_until
        if congress_since is None and have_prior:
            watermark = watermarks.get(congress_key)
            prior_checked = checked_through.get(congress_key)
            anchor = max((d for d in (watermark, prior_checked) if d is not None), default=None)
            congress_since = (anchor - timedelta(days=OVERLAP_DAYS)) if anchor else None
        if congress_since is not None:
            if congress_until is not None and congress_until < congress_since:
                raise ValueError(f"AMENDMENTS_UNTIL {congress_until} precedes since {congress_since}")
            congress_until = min(congress_until or today, congress_since + timedelta(days=MAX_WINDOW_DAYS))
        last_since, last_until = congress_since, congress_until
        logger.info(
            "Amendments: Congress {} — fetching amendments updated {} through {}",
            congress,
            congress_since or "the beginning",
            congress_until or "now",
        )
        url = list_route_url(
            route,
            congress=congress,
            limit=MAX_LIMIT,
            sort="updateDate desc",
            from_datetime=_instant(congress_since),
            to_datetime=_instant(congress_until, end=True),
        )
        pooled = reader.pooled(route, url, key=list_identity, version=_capture_version, max_pages=MAX_PAGES)
        if explicit_since is None:
            window_end = congress_until or today
            previous = updated_checked_through.get(congress_key)
            updated_checked_through[congress_key] = window_end if previous is None else max(previous, window_end)
        logger.info(
            "Amendments: Congress {} — {:,} amendments in window, in {} walk(s)",
            congress,
            len(pooled.records),
            pooled.passes,
        )

    rows: list[dict[str, Any]] = []
    candidates: list[_DetailCandidate] = []
    seen_ids: set[str] = set()

    revision_meta_cols = frozenset(REQUIRED_REVISION_COLUMNS)
    for amendment_id, by_dt in captured_by_id.items():
        seen_ids.add(amendment_id)
        collapsed_by_dt: dict[datetime, tuple[str, dict[str, Any]]] = {}
        for list_dt, by_digest in by_dt.items():
            items = list(by_digest.items())
            winner_digest, winner_rec = items[0]
            if len(items) > 1:
                winner_row = _shape_revision_row(winner_rec, list_digest=winner_digest)
                for cand_digest, cand_rec in items[1:]:
                    cand_row = _shape_revision_row(cand_rec, list_digest=cand_digest)
                    fact_cols = (set(winner_row) | set(cand_row)) - revision_meta_cols
                    if all(winner_row.get(col) == cand_row.get(col) for col in fact_cols):
                        continue
                    if is_frozen_amendment_latest_action_advance(winner_row, cand_row):
                        winner_digest, winner_rec, winner_row = cand_digest, cand_rec, cand_row
                        continue
                    if is_frozen_amendment_latest_action_advance(cand_row, winner_row):
                        continue
                    raise ValueError(
                        f"Amendments: conflicting same-date list revisions for {amendment_id} "
                        f"at {cand_rec['updateDate']}"
                    )
            collapsed_by_dt[list_dt] = (winner_digest, winner_rec)
        prior_current = prior_state.current_by_id.get(amendment_id) if prior_state is not None else None
        prior_current_dt = (
            validate_revision_instant(prior_current["update_date"], table=NAME)
            if prior_current is not None
            else None
        )
        has_enriched_prior = prior_current is not None and prior_current.get("detail_read") == "true"
        max_listed_dt = max(collapsed_by_dt)
        pending_intermediate_rows: list[dict[str, Any]] = []

        for list_dt, (list_digest, list_record) in sorted(collapsed_by_dt.items()):
            held_revs = (
                prior_state.by_id_list_dt.get((amendment_id, list_dt), [])
                if prior_state is not None
                else []
            )
            held_rev: dict[str, Any] | None = None
            frozen_list_probe = False
            min_detail_dt: datetime | None = None

            if held_revs:
                list_only_row = _shape_revision_row(list_record, list_digest=list_digest)
                matched_rev = next(
                    (rev for rev in held_revs if compatible_list_observation(NAME, rev, list_only_row)),
                    None,
                )
                if matched_rev is not None:
                    held_rev = matched_rev
                else:
                    newest_held = held_revs[0]
                    if not is_frozen_amendment_latest_action_advance(newest_held, list_only_row):
                        raise ValueError(
                            f"Amendments: conflicting same-date list revision for {amendment_id} "
                            f"at {list_record['updateDate']}"
                        )
                    newest_held_dt = validate_revision_instant(newest_held["update_date"], table=NAME)
                    # If a strictly newer current revision already covers or supersedes this latestAction,
                    # or a strictly newer list_dt was observed in this run, skip cleanly without re-probing.
                    if prior_current is not None and prior_current_dt is not None and prior_current_dt > newest_held_dt:
                        cur_la_date = prior_current.get("latest_action_date")
                        cur_la_text = prior_current.get("latest_action_text")
                        new_la_date = list_only_row.get("latest_action_date")
                        new_la_text = list_only_row.get("latest_action_text")
                        if (cur_la_date, cur_la_text) == (new_la_date, new_la_text) or (
                            cur_la_date is not None
                            and new_la_date is not None
                            and str(cur_la_date) > str(new_la_date)
                        ):
                            continue
                    if list_dt < max_listed_dt:
                        continue
                    held_rev = newest_held
                    frozen_list_probe = True
                    min_detail_dt = (
                        max(newest_held_dt, prior_current_dt)
                        if prior_current_dt is not None
                        else newest_held_dt
                    )

            is_historical = (
                list_dt < max_listed_dt
                or (not frozen_list_probe and prior_current_dt is not None and list_dt < prior_current_dt)
            )
            if is_historical:
                # Older list revisions stay list-only and never apply current /detail.
                # For an already-enriched key, defer intermediate revisions strictly newer than
                # prior_current_dt until max_listed_dt detail succeeds so a refusal/skip/deferral
                # cannot shadow the enriched current revision with a detail_read='false' row.
                if held_rev is None:
                    hist_row = _shape_revision_row(list_record, list_digest=list_digest)
                    if has_enriched_prior and prior_current_dt is not None and list_dt > prior_current_dt:
                        pending_intermediate_rows.append(hist_row)
                    else:
                        rows.append(hist_row)
                continue

            # Current list revision: already detail-read at this list instant -> reuse held state.
            if not frozen_list_probe and held_rev is not None and held_rev.get("detail_read") == "true":
                rows.extend(pending_intermediate_rows)
                continue

            candidates.append(
                _DetailCandidate(
                    list_dt=list_dt,
                    amendment_id=amendment_id,
                    list_record=list_record,
                    list_digest=list_digest,
                    held_rev=held_rev,
                    from_list=True,
                    has_enriched_prior=has_enriched_prior,
                    deferred_historical_rows=tuple(pending_intermediate_rows),
                    frozen_list_probe=frozen_list_probe,
                    min_detail_dt=min_detail_dt,
                )
            )

    if prior_state is not None:
        scoped_congresses = {str(int(c)) for c in congresses}
        for amendment_id, prior_row in prior_state.current_by_id.items():
            if amendment_id in seen_ids:
                continue
            if str(prior_row.get("congress") or "") not in scoped_congresses:
                continue
            if prior_row.get("detail_read") != "false":
                continue
            list_dt = validate_revision_instant(
                prior_row.get("list_update_date") or prior_row["update_date"],
                field="list_update_date",
                table=NAME,
            )
            candidates.append(
                _DetailCandidate(
                    list_dt=list_dt,
                    amendment_id=amendment_id,
                    list_record=_stub_from_prior(prior_row),
                    list_digest=str(prior_row["source_revision_sha256"]),
                    held_rev=prior_row,
                    from_list=False,
                    has_enriched_prior=False,
                )
            )

    candidates.sort(key=lambda item: (item.list_dt, item.amendment_id), reverse=True)
    detail_budget_used = 0
    for candidate in candidates:
        rkey = _refusal_key(candidate.list_record)
        stamp = candidate.list_record.get("updateDate")
        keep_list_row_on_refusal = (
            candidate.from_list
            and candidate.held_rev is None
            and not candidate.has_enriched_prior
            and not candidate.frozen_list_probe
        )
        if max_details is not None and detail_budget_used >= max_details:
            if keep_list_row_on_refusal:
                # Deferred by max_details: store list-only revision so subsequent runs drain its detail,
                # without shadowing an already-enriched prior current revision.
                rows.append(_shape_revision_row(candidate.list_record, list_digest=candidate.list_digest))
            continue
        if _is_refusal_in_cooldown(detail_refused.get(rkey), stamp, today):
            skipped_cooldown.append(rkey)
            if keep_list_row_on_refusal:
                rows.append(_shape_revision_row(candidate.list_record, list_digest=candidate.list_digest))
            continue
        detail_attempted += 1
        try:
            detail_record = _read_detail(reader, candidate.list_record)
        except RetryableHTTPStatusError as exc:
            status_code = _is_server_5xx_error(exc)
            if status_code is None:
                raise
            scrubbed = scrub_credential(str(exc), scrub_secret)
            last_5xx_error = exc
            run_refusals.append((rkey, status_code, scrubbed))
            detail_refused[rkey] = {
                "update_date": stamp,
                "status_code": status_code,
                "observed_at": today.isoformat(),
            }
            logger.warning(
                "Amendments: detail route returned persistent HTTP {} for {} (preserving sibling progress): {}",
                status_code,
                rkey,
                scrubbed,
            )
            if evidence is not None:
                evidence.refusal(exc, stage="amendment-detail")
                evidence.event(
                    "amendment-detail-refusal",
                    amendment_key=rkey,
                    congress=str(candidate.list_record.get("congress") or ""),
                    amendment_type=str(candidate.list_record.get("type") or "").lower(),
                    amendment_number=str(candidate.list_record.get("number") or ""),
                    status_code=status_code,
                    update_date=stamp,
                    message=scrubbed[:300],
                )
            if len(run_refusals) > MAX_DETAIL_REFUSALS_PER_RUN:
                raise
            if keep_list_row_on_refusal:
                rows.append(_shape_revision_row(candidate.list_record, list_digest=candidate.list_digest))
            detail_budget_used += 1
            continue
        detail_row = _shape_revision_row(
            candidate.list_record,
            list_digest=candidate.list_digest,
            detail_record=detail_record,
        )
        if candidate.frozen_list_probe:
            assert candidate.min_detail_dt is not None
            new_eff_dt = validate_revision_instant(detail_row["update_date"], table=NAME)
            if new_eff_dt <= candidate.min_detail_dt:
                raise ValueError(
                    f"Amendments: conflicting same-date list revision for {candidate.amendment_id} "
                    f"at {candidate.list_record['updateDate']} "
                    f"(detail updateDate {detail_row['update_date']} did not advance past "
                    f"{candidate.min_detail_dt.isoformat()})"
                )
        detail_succeeded += 1
        detail_refused.pop(rkey, None)
        rows.extend(candidate.deferred_historical_rows)
        rows.append(detail_row)
        detail_budget_used += 1

    if (
        detail_attempted > 0
        and detail_succeeded == 0
        and last_5xx_error is not None
        and any(rkey not in prior_refused_keys for rkey, _, _ in run_refusals)
    ):
        raise last_5xx_error

    if run_refusals or skipped_cooldown:
        refused_ids = [rkey for rkey, _, _ in run_refusals]
        annotate(
            "warning",
            "Amendments: upstream detail HTTP 5xx refusals",
            f"Preserved prior/list rows for {len(refused_ids)} refused "
            f"({', '.join(refused_ids[:15]) or 'none'}) and {len(skipped_cooldown)} cooldown-deferred "
            f"({', '.join(skipped_cooldown[:15]) or 'none'}) amendment detail route(s) while updating "
            f"{detail_succeeded:,} healthy sibling(s).",
        )

    logger.info("Amendments: {:,} rows this run", len(rows))
    if evidence is not None:
        evidence.event(
            "amendment-selection",
            since=None if last_since is None else last_since.isoformat(),
            until=None if last_until is None else last_until.isoformat(),
            rows=len(rows),
            detail_succeeded=detail_succeeded,
            detail_refused=len(run_refusals),
            detail_cooldown_skipped=len(skipped_cooldown),
        )
    metadata = _checked_through_metadata(
        prior_file if have_prior else None, updated_checked_through, detail_refused
    )
    return merge_table(
        output_dir,
        name=NAME,
        columns=INPUT_COLUMNS[NAME],
        identity=IDENTITIES[NAME],
        version_column="update_date",
        rows=rows,
        remote_key=OUTPUT,
        prior_present=have_prior,
        download_prior=download_prior,
        parquet_metadata=metadata,
    )
