"""Transform: build ``amendments.parquet`` from the Congress.gov amendment route.

One row per amendment, keyed on its *own* publisher identity —
``(congress, amendment_type, amendment_number)`` — not on the bill it amends.
An amendment can amend another amendment, so the amended bill and amended
amendment stay as foreign-key columns rather than serving as the key.

``status`` is deliberately absent from the contract: BillTrax hardcoded it to
``"Proposed"`` for every row, which is a field that never carried information.

Incremental by an ``update_date`` watermark: the window starts
at the prior published table's max ``update_date`` minus a short overlap and
runs forward at most :data:`MAX_WINDOW_DAYS`, so a steady-state run asks for
the last few days rather than re-walking every amendment of the Congress. The
route honours ``fromDateTime``/``toDateTime``, so the bound is the server's,
not a client-side filter over a full walk. With no prior table the window is
open and the run is a full backfill. ``AMENDMENTS_SINCE``/``AMENDMENTS_UNTIL``
drive a chunk explicitly.

The list is read with ``CongressListingReader.pooled``. A single offset walk
sorted by ``updateDate`` repeats about as many records as it skips, so its row
count still equals the declared count: on 2026-09-23 the 119th Congress walk
returned its declared 7,066 rows but only 7,013 distinct amendments, and the
published table was 52 short. Whole walks, alternating order and page size, are
pooled by the amendment's identity (the newest ``updateDate`` kept) until one
is clean or the pool holds exactly the declared count; one walk of each order
reached all 7,066.

Each amendment's list record is overlaid with its detail record, which alone
states the sponsor and the amended bill or amendment: one paced detail request
per amendment in the window.

Needs an api.data.gov key, resolved from the environment by the same helper
the existing Congress.gov ingest uses. A keyless run raises rather than
publishing a truncated table.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
from operator import itemgetter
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

from spicy_regs.env_values import date_env
from spicy_regs.phase_log import annotate
from spicy_regs.sources import r2
from spicy_regs.sources.congress_bills import API_KEY_ENV_VARS, _resolve_api_key, list_identity
from spicy_regs.transforms.congress_scope import congresses_from_env
from spicy_regs.transforms.congress_walk import ListingSource
from spicy_regs.transforms.table_merge import merge_contract_table, prior_scratch_path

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


def _prior_watermarks(prior_file: Path) -> dict[str, date]:
    """Largest ``update_date`` per Congress in the prior table, in one scan; empty when absent."""
    if not prior_file.exists():
        return {}
    import duckdb

    marks = {}
    for congress, stamp in duckdb.sql(
        f"SELECT congress, max(update_date) FROM read_parquet('{prior_file}') GROUP BY congress"
    ).fetchall():
        try:
            marks[str(congress)] = date.fromisoformat(str(stamp)[:10])
        except ValueError:
            continue
    return marks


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
    """Encode ``checked_through`` (and ``detail_refused``) for ``merge_contract_table``."""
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


def _refusal_key(key: tuple[str, str, str]) -> str:
    return f"{key[0]}:{key[1]}:{key[2]}"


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


def _amendment_key(record: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(record["congress"]),
        str(record["type"]).lower(),
        str(record["number"]),
    )


def _held_amendment_state(
    prior_file: Path, congresses: Sequence[int]
) -> tuple[set[tuple[str, str, str, str | None]], list[dict[str, Any]]]:
    """Return ``(enriched_at_stamp, unenriched_records)`` from ``prior_file`` for ``congresses``."""
    if not prior_file.exists() or not congresses:
        return set(), []
    import pyarrow.parquet as pq

    scoped = {str(int(c)) for c in congresses}
    enriched: set[tuple[str, str, str, str | None]] = set()
    unenriched: list[dict[str, Any]] = []
    for row in pq.read_table(prior_file).to_pylist():
        congress = str(row.get("congress") or "")
        if congress not in scoped:
            continue
        key = (congress, str(row.get("amendment_type") or "").lower(), str(row.get("amendment_number") or ""))
        stamp = row.get("update_date")
        has_detail = any(
            row.get(col) is not None
            for col in ("sponsor_bioguide_id", "sponsor_full_name", "amended_bill_id", "amended_amendment_id")
        )
        if has_detail:
            enriched.add((*key, stamp))
        else:
            latest_date = row.get("latest_action_date")
            latest_text = row.get("latest_action_text")
            unenriched.append(
                {
                    "congress": int(congress) if congress.isdecimal() else congress,
                    "type": key[1].upper(),
                    "number": key[2],
                    "purpose": row.get("purpose"),
                    "description": row.get("description"),
                    "proposedDate": row.get("proposed_date"),
                    "submittedDate": row.get("submitted_date"),
                    "chamber": row.get("chamber"),
                    "updateDate": stamp,
                    "latestAction": (
                        {"actionDate": latest_date, "text": latest_text}
                        if latest_date is not None or latest_text is not None
                        else None
                    ),
                    "url": row.get("url"),
                }
            )
    return enriched, unenriched


def _instant(day: date | None, *, end: bool = False) -> str | None:
    """The route takes an instant, not a date."""
    if day is None:
        return None
    return datetime.combine(day, datetime.max.time() if end else datetime.min.time()).strftime("%Y-%m-%dT%H:%M:%SZ")


def _with_detail(reader: ListingSource, record: dict) -> dict:
    """The list record overlaid with its detail record.

    The list route states no sponsors and no amended bill or amendment; the detail route
    states them and omits ``latestAction`` and ``description``, which the list states
    (measured 2026-09-23), so each keeps what the other lacks. A detail that answers
    nothing refuses the run rather than publishing a row without its sponsor.
    """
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
    return {**record, **details[0]}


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
    """Build ``amendments.parquet`` for the scoped Congresses, incrementally."""
    if reader is None:
        api_key = _resolve_api_key()
        if not api_key:
            raise RuntimeError(f"Amendments need an api.data.gov key (set one of {', '.join(API_KEY_ENV_VARS)})")
        if evidence is not None:
            evidence.credential = api_key
        reader = CongressListingReader(
            budget=BUDGET, api_key=api_key,
            transport=None if evidence is None else evidence.transport(stage="amendment-response", max_bytes=BUDGET.max_page_bytes),
        )

    # 1. The prior table, to the path the merge below reuses in place.
    prior_file = prior_scratch_path(output_dir, NAME)
    have_prior = prior_file.exists() or download_prior(OUTPUT, prior_file)

    # 2. The window: explicit since/until when set, or per-Congress watermark
    # from the prior table minus an overlap, forward at most one catch-up span.
    explicit_since = since or date_env("AMENDMENTS_SINCE")
    explicit_until = until or date_env("AMENDMENTS_UNTIL")
    if max_details is None:
        max_details = max_details_from_env()
    if explicit_since is not None and explicit_until is not None and explicit_until < explicit_since:
        raise ValueError(f"AMENDMENTS_UNTIL {explicit_until} precedes since {explicit_since}")

    congresses = congresses_from_env()
    route = LIST_ROUTES["amendment"]
    rows: list[dict] = []
    listed_records: dict[tuple[str, str, str], dict[str, Any]] = {}
    last_since: date | None = explicit_since
    last_until: date | None = explicit_until

    today = date.today()
    checked_through = _prior_checked_through(prior_file) if have_prior else {}
    watermarks = _prior_watermarks(prior_file) if explicit_since is None and have_prior else {}
    updated_checked_through = dict(checked_through)
    detail_refused = _prior_detail_refused(prior_file) if have_prior else {}
    prior_refused_keys = frozenset(detail_refused)
    enriched, unenriched_prior = _held_amendment_state(prior_file, congresses) if have_prior else (set(), [])
    enriched_keys = {k[:3] for k in enriched}
    scrub_secret = str(getattr(reader, "api_key", None) or getattr(evidence, "credential", None) or "")
    run_refusals: list[tuple[str, int, str]] = []
    skipped_cooldown: list[str] = []
    last_5xx_error: RetryableHTTPStatusError | None = None
    detail_attempted = 0
    detail_succeeded = 0

    def _enrich_or_record_5xx(
        key: tuple[str, str, str], record: dict[str, Any], *, keep_list_row_on_refusal: bool
    ) -> None:
        nonlocal detail_attempted, detail_succeeded, last_5xx_error
        rkey = _refusal_key(key)
        detail_attempted += 1
        try:
            enriched_row = _with_detail(reader, dict(record))
        except RetryableHTTPStatusError as exc:
            status_code = _is_server_5xx_error(exc)
            if status_code is None:
                raise
            scrubbed = scrub_credential(str(exc), scrub_secret)
            last_5xx_error = exc
            run_refusals.append((rkey, status_code, scrubbed))
            detail_refused[rkey] = {
                "update_date": record.get("updateDate"),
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
                    congress=key[0],
                    amendment_type=key[1],
                    amendment_number=key[2],
                    status_code=status_code,
                    update_date=record.get("updateDate"),
                    message=scrubbed[:300],
                )
            if len(run_refusals) > MAX_DETAIL_REFUSALS_PER_RUN:
                raise
            if keep_list_row_on_refusal:
                rows.append(shape_amendment(dict(record)))
            return
        detail_succeeded += 1
        detail_refused.pop(rkey, None)
        rows.append(shape_amendment(enriched_row))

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
        pooled = reader.pooled(route, url, key=list_identity, version=itemgetter("updateDate"), max_pages=MAX_PAGES)
        if max_details is None:
            for record in pooled.records:
                item = dict(record)
                key = _amendment_key(item)
                rkey = _refusal_key(key)
                if _is_refusal_in_cooldown(detail_refused.get(rkey), item.get("updateDate"), today):
                    skipped_cooldown.append(rkey)
                    if key not in enriched_keys:
                        rows.append(shape_amendment(item))
                    continue
                _enrich_or_record_5xx(key, item, keep_list_row_on_refusal=(key not in enriched_keys))
        else:
            for record in pooled.records:
                item = dict(record)
                listed_records[_amendment_key(item)] = item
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

    if max_details is not None:
        candidates: list[tuple[tuple[str, str, str], dict[str, Any], bool]] = []
        for key, record in listed_records.items():
            stamp = record.get("updateDate")
            if (*key, stamp) in enriched:
                continue
            candidates.append((key, record, True))
        for record in unenriched_prior:
            key = _amendment_key(record)
            if key not in listed_records:
                candidates.append((key, record, False))
        candidates.sort(
            key=lambda item: (str(item[1].get("updateDate") or ""), item[0]),
            reverse=True,
        )
        detail_budget_used = 0
        for key, record, from_list in candidates:
            rkey = _refusal_key(key)
            stamp = record.get("updateDate")
            if detail_budget_used >= max_details:
                if from_list and key not in enriched_keys:
                    rows.append(shape_amendment(dict(record)))
                continue
            if _is_refusal_in_cooldown(detail_refused.get(rkey), stamp, today):
                skipped_cooldown.append(rkey)
                if from_list and key not in enriched_keys:
                    rows.append(shape_amendment(dict(record)))
                continue
            _enrich_or_record_5xx(key, record, keep_list_row_on_refusal=(from_list and key not in enriched_keys))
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
        evidence.event("amendment-selection", since=None if last_since is None else last_since.isoformat(),
                       until=None if last_until is None else last_until.isoformat(), rows=len(rows),
                       detail_succeeded=detail_succeeded, detail_refused=len(run_refusals),
                       detail_cooldown_skipped=len(skipped_cooldown))
    metadata = _checked_through_metadata(
        prior_file if have_prior else None, updated_checked_through, detail_refused
    )
    return merge_contract_table(
        output_dir,
        "amendments",
        rows,
        prior_present=have_prior,
        download_prior=download_prior,
        parquet_metadata=metadata,
    )
