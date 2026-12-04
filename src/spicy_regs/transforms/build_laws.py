"""Build law metadata, native law sections and relationships to the U.S. Code.

Four tables from three publishers in one pass; law text and classifications
are addressed by what the law list enumerates. **``laws``**: the Congress.gov
``law/{congress}`` list route walked whole per scoped Congress (it lists
private laws too when ``law_type`` is omitted), one row per
``laws[]`` entry, each joined to the GovInfo PLAW USLM file whose ``<meta>``
states the Statutes at Large citation. For Congresses at or above
:data:`PLAW_BULK_FLOOR` (113th–present, where GovInfo publishes keyless PLAW
USLM bulkdata), pending laws are read from one keyless
``PLAW-{congress}-{kind}.zip`` archive per ``(congress, kind)`` via
``spicy_docs.sources.govinfo.uslm_acquisition.UslmAcquirer.acquire_public_law_archive``,
so a full 113th–119th backfill completes in one pass without per-law throttling
or ``api.data.gov`` exhaustion; individual per-law HTTP fallback (capped by
:data:`MAX_USLM_PER_RUN`) runs only for newly enacted laws not yet rolled into
their Congress's bulk ZIP (or when an archive read fails or a test stub omits
archive support). Pre-113th Congresses (104th–112th) have no GovInfo PLAW USLM
bulkdata (HTTP 404) and stay ``not_requested`` here until routed via
``bulkdata/STATUTE``. ``shape_law`` refuses a meta that states another law, so a
citation never lands on the wrong row; a validated file that states no
``NNN Stat. NNN`` (the private laws, and 23 public laws whose USLM emits an
empty ``<citableAs/>``) is ``captured_partial``, its literal ``citableAs`` kept
and its Statutes fields NULL.
**``law_sections``**: native sections from the same validated PLAW bytes,
with source paths and hashes. A successful reread replaces that law's whole
section set; an unsuccessful reread preserves its prior metadata and sections.
These are sections as printed in the enacted law, including amendment
instructions and explicitly marked quoted sections, not a consolidated Code.
**``law_code_sections``**: the OLRC per-Congress classification table, read in
the publisher's public-law order alone (the index links the current Congress's
session tables only) — the two orders hold the same rows, but the contract
keys a row on its position in one page, so the code-order twin would collide.
**``table3_records``**: OLRC's Table III bulk file, the whole table in one
15 MB zip, fetched once a run through spicy-docs' ``acquire_table3_bulk``. Every
public law of a Congress the laws table holds or the run scopes is derived from
it, so a Congress keeps its rows current after it leaves the laws scope, while
Table III catches up months behind enactment. The file splits an act's
records about ten to an ``<act>`` fragment; an act's rows are its fragments'
records in the file's own order, each shaped with its own fragment's Congress,
date and volume.
The file spells those its own way (``119``, ``2025-01-29``, ``139``, ``119-4``)
where a page prints ``119th Cong.``, ``Jan. 29, 2025``, ``139 Stat.`` and
``119–4``; the classifications agree on all 2,981 rows the pages published,
and the file also holds two acts the page walk never reached (receipt
``fork-execution-2026-09-21/table3-bulk-2026-09-26/``). Being the whole table,
it states absence too, but Table III only grows, so a held act it no longer
lists is retired only past a release-point advance and within
:data:`TABLE3_MAX_RETIRED_PER_RELEASE`, and journaled as ``rows-retired``.

**Incremental.** The list is re-walked whole every run; the PLAW is what is
not re-read. A law already published ``captured`` or ``captured_partial`` under
the current metadata and text readers with the same ``update_date`` and
retained section table is left standing; any other is asked for again, newest
first, under :data:`MAX_USLM_PER_RUN`. Every attempt publishes a truthful
outcome (``unavailable`` only for a ``404``/``410`` from the exact locator),
except that a failed attempt never replaces a validated prior row; a law the
cap does not reach keeps its prior row, or gets its list row with
``not_requested``. A classification page read this run replaces every prior
row for its Congress and session; one the reader refuses, or OLRC answers
``401``/``403``, keeps them, and the run journals it as
:data:`CLASSIFICATION_REFUSED`. Table III keeps one checkpoint per Congress:
the derivation rule, the bulk member's digest and release point, and each act's
shaped-row digest. OLRC states no ``Last-Modified``, ``ETag`` or
``Content-Length`` for the zip, on ``GET`` or ``HEAD``, so only its bytes can
say it is unchanged: while every scoped Congress holds a checkpoint for this
member, release point and rule, nothing is derived. Otherwise every scoped act
is derived again, and only an act whose rows changed, or which the file no
longer lists, is published, its whole row set replaced. A failed read, or one
the retirement guard or the reader refuses, publishes nothing for Table III and
keeps every checkpoint, while ``laws`` and ``law_code_sections`` publish as
usual; a refusal is journaled, and the nightly
``scripts/check_source_refusals.py`` fails on it. Whatever a run read, every
merged row of both classification tables has ``usc_section_key`` and
``usc_place`` derived again from its stored ``usc_section`` (and
``law_code_sections.action``) by spicy-docs' ``usc_section_place``, so a
change of that rule reaches held rows without a publisher read. A ``401``/``403`` from the
list or PLAW route aborts the run. OLRC's is a journaled refusal with reason
:data:`ACCESS_REFUSED` (the routes are keyless, so it is the publisher blocking
the read, as Akamai did for the Table III zip on 2026-10-02 and -03); when it
blocks Table III, or leaves no classification table read, the laws rollup
publishes the family and then fails the run (:func:`olrc_access_refused`).
Needs an api.data.gov key for the list route; the PLAW and OLRC routes are
keyless.
"""

from __future__ import annotations

import io
import re
import zipfile
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol

import httpx
from loguru import logger
from spicy_docs.reading.paged_json import PagedJsonBudget
from spicy_docs.schemas.law_tables import (
    USLM_READER_VERSION,
    shape_law,
    shape_law_code_section,
    shape_law_section,
    shape_table3_record,
    usc_section_place,
)
from spicy_docs.schemas.tables import TableContractError, digest, json_column
from spicy_docs.sources.congress.listing import LIST_ROUTES, MAX_LIMIT, CongressListingReader, list_route_url
from spicy_docs.sources.govinfo.uslm import (
    DEFAULT_MAX_BYTES as USLM_SINGLE_MAX_BYTES,
    PublicLawSelection,
    UslmIdentityError,
    UslmSourceError,
    public_law_xml_locator,
)
from spicy_docs.sources.govinfo.law_text import LAW_TEXT_READER_VERSION, read_law_sections
from spicy_docs.sources.govinfo.uslm_acquisition import (
    UslmAcquirer,
    UslmAcquisitionBudget,
    UslmSourceUnavailableError,
)
from spicy_docs.sources.uscode import Table3Page, Table3Record, UsCodeSourceError, iter_table3_acts
from spicy_docs.sources.uscode.acquisition import (
    UsCodeAcquirer,
    UsCodeAcquisitionBudget,
    UsCodeSourceUnavailableError,
)
from spicy_docs.sources.uscode.classification import CLASSIFICATION_INDEX_URL
from spicy_docs.transport.captured import attached_capture
from spicy_docs.transport.credentials import CredentialRefusedError, scrub_credential

from spicy_regs.generations import spicy_docs_code
from spicy_regs.sources import r2
from spicy_regs.sources.congress_bills import API_KEY_ENV_VARS, _resolve_api_key
from spicy_regs.transforms.congress_scope import congresses_from_env
from spicy_regs.transforms.congress_walk import ListingSource, PerRunCap, walk_route
from spicy_regs.transforms.read_checkpoints import checkpoint_metadata, read_checkpoints
from spicy_regs.transforms.table_merge import (
    merge_contract_table,
    published_table,
    retired_rows,
    set_column,
    write_in_place,
)

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence


class LawTextSource(Protocol):
    """What this transform needs of the PLAW USLM acquirer."""

    def acquire_public_law(self, selection: Any, *, max_bytes: int | None = ...) -> Any: ...


class OlrcSource(Protocol):
    """What this transform needs of the OLRC acquirer: the classification index and tables, and Table III's bulk file."""

    def acquire_classification_index(self, *, max_bytes: int | None = ...) -> Any: ...

    def acquire_classification_table(
        self, congress: int, session: int, *, order: Any = ..., max_bytes: int | None = ..., max_rows: int = ...
    ) -> Any: ...

    def acquire_table3_bulk(self, *, release_point: str | None = ..., max_bytes: int | None = ...) -> Any: ...


LIST_BUDGET = PagedJsonBudget(
    max_requests=500,
    max_page_bytes=8 * 1024 * 1024,
    timeout_seconds=60.0,
    min_request_interval_seconds=0.2,
)

#: Keyless GovInfo PLAW USLM bulkdata begins at the 113th Congress (measured 2026-12-03:
#: ``PLAW-112-public.zip`` answers HTTP 404; ``PLAW-{113..119}-public.zip`` answer HTTP 200,
#: 47.82 MB combined). Pre-113th laws avoid futile PLAW 404 storms and await ``STATUTE`` routing.
PLAW_BULK_FLOOR = 113

#: One keyless request per ``PLAW-{congress}-{kind}.zip`` archive (up to ~9.5 MB across 113th–119th,
#: bounded at 64 MiB for headroom); single-law fallback narrows to ``DEFAULT_MAX_BYTES`` (32 MiB).
USLM_BUDGET = UslmAcquisitionBudget(
    max_requests=4,
    max_bytes=64 * 1024 * 1024,
    timeout_seconds=180.0,
    min_request_interval_seconds=0.5,
)

#: The largest OLRC read here is Table III's bulk zip: 14,966,992 bytes in 22
#: seconds and one request on 2026-09-26, where a session table is ~115 KB.
#: The timeout bounds each read, not a whole download, so a slow zip that keeps
#: arriving is not cut. 1.5 seconds between request starts is the pace
#: spicy-docs' U.S. Code guide asks of this publisher.
OLRC_BUDGET = UsCodeAcquisitionBudget(
    max_requests=4,
    max_bytes=32 * 1024 * 1024,
    timeout_seconds=120.0,
    min_request_interval_seconds=1.5,
)

#: Pages of ``MAX_LIMIT`` per Congress; a Congress enacts a few hundred laws.
MAX_PAGES = 20

#: Cap on individual per-law PLAW HTTP fallback requests per run (for newly enacted laws not
#: yet present in ``PLAW-{congress}-{kind}.zip``, or when bulk-archive support is absent).
#: Bulk-archive members do not consume this cap; setting ``max_uslm=0`` disables all USLM reads.
MAX_USLM_PER_RUN = 300

NAME = "laws"
CODE_SECTIONS = "law_code_sections"
TABLE3 = "table3_records"
TEXT_SECTIONS = "law_sections"
CAPTURED = "captured"
#: The outcomes whose USLM identity was validated; a failed later attempt never replaces one.
VALIDATED = ("captured", "captured_partial")
#: The one classification order read; see the module docstring.
TABLE_ORDER = "public-law"
#: The ``table3-bulk-refused`` and ``classification-refused`` reason for a 401/403 from a keyless OLRC route: a
#: blocked read, which the laws rollup fails the run on after publishing (:func:`olrc_access_refused`).
ACCESS_REFUSED = "access-refused"
#: The journal event naming each classification request refused this run, beside the session tables read.
CLASSIFICATION_REFUSED = "classification-refused"
#: The OLRC reads a 401/403 can block, by the journal event that records each, as the failed run names them.
OLRC_READS = {CLASSIFICATION_REFUSED: "the classification tables", "table3-bulk-refused": "Table III"}


class HeldLaw(NamedTuple):
    """The prior table's state for one ``law_id``: its list ``update_date`` and USLM outcome."""

    update_date: str | None
    uslm_outcome: str | None
    reader_version: str | None = None
    text_outcome: str | None = None
    text_reader_version: str | None = None


#: At most this many held acts may leave Table III in one release, and only when
#: its release point advances; more, or any without an advance, refuses the read
#: and publishes nothing. Table III only grows: across the eight consecutive
#: releases from 116-150 (2020-07) to 119-73, 8 to 155 acts were added each
#: time, and not one of 182,775 act-transitions dropped an act (receipt
#: ``fork-execution-2026-09-21/table3-bulk-2026-09-26/wayback/``). One allows a
#: publisher's correction of a single act; a partial dump drops thousands.
TABLE3_MAX_RETIRED_PER_RELEASE = 1


def table3_rule() -> str:
    """The rule ``table3_records`` rows are derived under: this derivation and SpicyDocs' code.

    The code (:func:`~spicy_regs.generations.spicy_docs_code`), not the release string,
    so a version-only SpicyDocs release derives nothing again, as for print citations
    and committee reports. A code change derives the next read again, which costs no
    request (the zip is fetched every run) and publishes only acts whose rows moved.
    """
    return f"table3-bulk-v1;code={spicy_docs_code()}"

#: A public-law key as Table III states it: ``119-4`` in the bulk, ``119–4`` on a page.
_PUBLIC_LAW_KEY = re.compile(r"(\d+)[-\u2013](\d+)")


def olrc_acquirer(
    transport: httpx.BaseTransport | None = None, *, budget: UsCodeAcquisitionBudget = OLRC_BUDGET
) -> UsCodeAcquirer:
    """The OLRC acquirer the rollup reads with; the arguments are for tests and measurements."""
    return UsCodeAcquirer(budget=budget, transport=transport)


def _transport_error(error: BaseException) -> str:
    return scrub_credential(str(error), "")


def _held_laws(prior_file: Path | None, congresses: tuple[int, ...], sections_file: Path | None = None) -> dict[str, HeldLaw]:
    """``law_id`` -> what is published for it, for the scoped Congresses."""
    if prior_file is None:
        return {}
    import duckdb

    columns = {row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{prior_file}')").fetchall()}
    uslm_cp = {
        str(row["law_id"]): row
        for row in read_checkpoints(prior_file, "laws-uslm")
        if isinstance(row.get("law_id"), str)
    }
    selected = [
        name if name in columns else "NULL"
        for name in (
            "uslm_reader_version",
            "law_text_outcome",
            "law_text_reader_version",
            "law_section_count",
            "uslm_sha256",
        )
    ]
    rows = duckdb.sql(
        f"SELECT law_id, update_date, uslm_outcome, {', '.join(selected)} FROM read_parquet('{prior_file}') WHERE congress IN (SELECT UNNEST(?))",
        params=[[str(c) for c in congresses]],
    ).fetchall()
    held: dict[str, HeldLaw] = {}
    uslm_shas: dict[str, str | None] = {}
    section_counts: dict[str, str | None] = {}
    for law_id, update_date, uslm_outcome, reader_ver, text_outcome, text_ver, sec_count, uslm_sha in rows:
        key = str(law_id)
        cp = uslm_cp.get(key, {})
        eff_reader = reader_ver if reader_ver is not None else cp.get("uslm_reader_version")
        eff_text_outcome = text_outcome if sections_file is not None else None
        eff_text_ver = (
            (text_ver if text_ver is not None else cp.get("law_text_reader_version"))
            if sections_file is not None
            else None
        )
        held[key] = HeldLaw(update_date, uslm_outcome, eff_reader, eff_text_outcome, eff_text_ver)
        uslm_shas[key] = uslm_sha if uslm_sha is not None else cp.get("uslm_sha256")
        section_counts[key] = None if sec_count is None else str(sec_count)
    if sections_file is not None and "law_section_count" in columns and ("uslm_sha256" in columns or uslm_cp):
        # A parent status alone cannot establish that its matching children survived.
        sec_cols = {row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{sections_file}')").fetchall()}
        sec_cp = {
            str(row["law_id"]): row.get("source_sha256")
            for row in read_checkpoints(sections_file, "laws-sections")
            if isinstance(row.get("law_id"), str)
        }
        sha_expr = "min(source_sha256), max(source_sha256)" if "source_sha256" in sec_cols else "NULL, NULL"
        sec_stats = {
            str(lid): (int(n), lo, hi)
            for lid, n, lo, hi in duckdb.sql(
                f"SELECT law_id, count(*), {sha_expr} FROM read_parquet('{sections_file}') GROUP BY law_id"
            ).fetchall()
        }
        for key, item in list(held.items()):
            if item.text_outcome != "parsed":
                continue
            raw_count = section_counts.get(key)
            expected_count = (
                int(raw_count)
                if raw_count is not None and (raw_count.isdigit() or (raw_count.startswith("-") and raw_count[1:].isdigit()))
                else None
            )
            actual_count, lo, hi = sec_stats.get(key, (0, None, None))
            if actual_count > 0 and lo is None and hi is None:
                lo = hi = sec_cp.get(key)
            uslm_sha = uslm_shas.get(key)
            if expected_count != actual_count or lo != uslm_sha or hi != uslm_sha:
                held[key] = item._replace(text_reader_version=None)
    return held


def _laws_uslm_checkpoints(prior_file: Path | None, fresh_rows: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Per-law USLM reader versions and digests retained in Parquet KV metadata without exposing bookkeeping columns."""
    checkpoints: dict[str, dict[str, Any]] = {
        str(row["law_id"]): dict(row)
        for row in read_checkpoints(prior_file, "laws-uslm")
        if isinstance(row.get("law_id"), str)
    }
    if prior_file is not None:
        import duckdb

        cols = {row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{prior_file}')").fetchall()}
        wanted = ("uslm_reader_version", "law_text_reader_version", "uslm_sha256")
        if "law_id" in cols and any(c in cols for c in wanted):
            sel = ", ".join(c if c in cols else "NULL" for c in wanted)
            for law_id, reader_ver, text_ver, uslm_sha in duckdb.sql(
                f"SELECT law_id, {sel} FROM read_parquet('{prior_file}')"
            ).fetchall():
                if law_id is not None and (reader_ver is not None or text_ver is not None or uslm_sha is not None):
                    key = str(law_id)
                    existing = checkpoints.get(key, {})
                    checkpoints[key] = {
                        "law_id": key,
                        "uslm_reader_version": reader_ver if reader_ver is not None else existing.get("uslm_reader_version"),
                        "law_text_reader_version": text_ver if text_ver is not None else existing.get("law_text_reader_version"),
                        "uslm_sha256": uslm_sha if uslm_sha is not None else existing.get("uslm_sha256"),
                    }
    for row in fresh_rows:
        law_id = row.get("law_id")
        if isinstance(law_id, str) and law_id:
            checkpoints[law_id] = {
                "law_id": law_id,
                "uslm_reader_version": row.get("uslm_reader_version"),
                "law_text_reader_version": row.get("law_text_reader_version"),
                "uslm_sha256": row.get("uslm_sha256"),
            }
    return checkpoints


def _law_section_checkpoints(
    prior_file: Path | None,
    fresh_sections: Iterable[Mapping[str, Any]],
    evaluated: set[str],
) -> dict[str, dict[str, Any]]:
    """Per-law section source digests retained in Parquet KV metadata so ``_held_laws`` verifies parent/child parity."""
    checkpoints: dict[str, dict[str, Any]] = {
        str(row["law_id"]): dict(row)
        for row in read_checkpoints(prior_file, "laws-sections")
        if isinstance(row.get("law_id"), str)
    }
    if prior_file is not None:
        import duckdb

        cols = {row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{prior_file}')").fetchall()}
        if {"law_id", "source_sha256"} <= cols:
            for law_id, lo, hi in duckdb.sql(
                f"SELECT law_id, min(source_sha256), max(source_sha256) FROM read_parquet('{prior_file}') GROUP BY law_id"
            ).fetchall():
                if law_id is not None and lo is not None and lo == hi:
                    checkpoints.setdefault(str(law_id), {"law_id": str(law_id), "source_sha256": str(lo)})
    fresh_by_law: dict[str, str | None] = {}
    for row in fresh_sections:
        law_id = row.get("law_id")
        if isinstance(law_id, str) and law_id:
            fresh_by_law[law_id] = row.get("source_sha256")
    for law_id in evaluated:
        if law_id in fresh_by_law:
            checkpoints[law_id] = {"law_id": law_id, "source_sha256": fresh_by_law[law_id]}
        else:
            checkpoints.pop(law_id, None)
    return checkpoints


def _held_congresses(prior_file: Path | None) -> set[int]:
    """Every Congress the published laws table holds, in or out of the run's scope."""
    if prior_file is None:
        return set()
    import duckdb

    rows = duckdb.sql(f"SELECT DISTINCT congress FROM read_parquet('{prior_file}')").fetchall()
    return {int(congress) for (congress,) in rows if str(congress).isdigit()}


def _held_acts(prior_file: Path | None) -> tuple[set[str], str | None]:
    """Every act the published ``table3_records`` holds, and the newest release point its rows state."""
    if prior_file is None:
        return set(), None
    import duckdb

    rows = duckdb.sql(f"SELECT DISTINCT act_key, release_point FROM read_parquet('{prior_file}')").fetchall()
    return {str(act) for act, _ in rows}, _newest_release_point(point for _, point in rows)


def _newest_release_point(points: Iterable[object]) -> str | None:
    """The latest of some release-point labels (``119-73``), ordered by Congress then law; ``None`` if none parse."""
    parsed = [(law, str(point)) for point in points if (law := _public_law(str(point) if point else None))]
    return max(parsed)[1] if parsed else None


def _list_laws(
    reader: ListingSource, congresses: tuple[int, ...]
) -> list[tuple[Mapping[str, Any], Mapping[str, Any], dict]]:
    """Every ``(record, laws[] entry, plain row)`` the route lists, newest law first.

    The plain row — the shaper with no USLM — is the key and the version the
    incremental rule reads; an entry the contract refuses is logged and
    skipped rather than published with a hole in its key.
    """
    route = LIST_ROUTES["law"]
    listed: list[tuple[Mapping[str, Any], Mapping[str, Any], dict]] = []
    for congress in congresses:
        walk = walk_route(
            reader,
            route,
            list_route_url(route, congress=congress, limit=MAX_LIMIT),
            max_pages=MAX_PAGES,
            label=f"Laws: Congress {congress}",
        )
        for record in walk.records:
            entries = record.get("laws")
            for law in entries if isinstance(entries, list) else ():
                if not isinstance(law, Mapping):
                    continue
                try:
                    plain = shape_law(record, law)
                except TableContractError as error:
                    logger.warning("Laws: list entry {!r} refused by the contract: {}", law, error)
                    continue
                listed.append((record, law, plain))
    listed.sort(key=lambda item: (int(item[2]["congress"]), int(item[2]["number"])), reverse=True)
    return listed


def _shape_validated_uslm(
    record: Mapping[str, Any],
    law: Mapping[str, Any],
    plain: dict,
    selection: PublicLawSelection,
    *,
    metadata: Any,
    xml_bytes: bytes,
    xml_sha256: str,
    observed_at: str,
    resolved_url: str,
    validation_url: str,
    stage: str,
    evidence: CaptureEvidence | None = None,
    text_sections: list[dict] | None = None,
) -> dict:
    """Shape a validated PLAW XML member (from a bulk archive or single-law capture) and parse its sections."""
    try:
        row = shape_law(
            record, law, uslm=metadata, uslm_sha256=xml_sha256,
            uslm_observed_at=observed_at, uslm_outcome=CAPTURED,
        )
    except TableContractError as error:
        if evidence:
            evidence.refusal(error, stage=stage)
        return shape_law(
            record, law, uslm_sha256=xml_sha256,
            uslm_observed_at=observed_at,
            uslm_outcome="captured_refused", uslm_reason="contract_refused",
        )
    try:
        document = read_law_sections(xml_bytes, selection=selection, final_url=validation_url)
        children = [shape_law_section(section, document=document, observed_at=observed_at)
                    for section in document.sections]
    except (UslmSourceError, TableContractError) as error:
        reason = scrub_credential(str(error), "")[:1000]
        row = shape_law(record, law, uslm=metadata, uslm_sha256=xml_sha256,
                        uslm_observed_at=observed_at, uslm_outcome=CAPTURED,
                        law_text_outcome="refused", law_text_reader_version=LAW_TEXT_READER_VERSION,
                        law_text_reason="section_structure_refused", law_text_url=resolved_url)
        if evidence:
            evidence.event("law-text-refused", stage=stage, law_id=plain["law_id"], reason=reason,
                           source_sha256=xml_sha256, reader_version=LAW_TEXT_READER_VERSION)
        return row
    row = shape_law(record, law, uslm=metadata, uslm_sha256=xml_sha256,
                    uslm_observed_at=observed_at, uslm_outcome=CAPTURED,
                    law_text_outcome="parsed", law_text_reader_version=LAW_TEXT_READER_VERSION,
                    law_section_count=len(children), law_body_remainder=document.unsectioned_body,
                    law_text_issues=document.issues, law_text_url=resolved_url)
    if text_sections is not None:
        text_sections.extend(children)
    return row


def _open_plaw_archive(
    acquire_archive: Callable[..., Any],
    congress: int,
    kind: str,
    evidence: CaptureEvidence | None = None,
) -> tuple[Any, zipfile.ZipFile, dict[int, tuple[str, Any, str]]] | None:
    """Fetch one keyless ``PLAW-{congress}-{kind}.zip`` archive, retain it once, and index members by law number."""
    stage = f"uslm-archive:{congress}:{kind}"
    try:
        acquired = acquire_archive(congress, kind)
    except UslmSourceUnavailableError as error:
        if evidence:
            evidence.refusal(error, stage=stage)
        logger.info("Laws: bulk archive PLAW-{}-{}.zip unavailable (HTTP {}); falling back per-law if needed",
                    congress, kind, error.capture.status_code)
        return None
    except (UslmSourceError, httpx.HTTPError, ConnectionError) as error:
        if evidence:
            evidence.refusal(error, stage=stage)
            if isinstance(error, UslmSourceError):
                evidence.event("uslm-archive-refused", stage=stage, congress=congress, kind=kind,
                               error_type=type(error).__name__, message=_transport_error(error)[:500])
        logger.warning("Laws: bulk archive PLAW-{}-{}.zip not established, falling back per-law: {}",
                       congress, kind, _transport_error(error))
        return None
    if evidence:
        evidence.capture(acquired.capture, stage=stage)
        evidence.event("uslm-archive-read", stage=stage, congress=congress, kind=kind,
                       entries=len(acquired.archive.entries), sha256=acquired.capture.sha256,
                       byte_size=len(acquired.capture.body))
    entries_by_number: dict[int, tuple[str, Any, str]] = {}
    for entry in acquired.archive.entries:
        number = entry.metadata.doc_number
        if number is not None and str(number).isdigit():
            entries_by_number[int(number)] = (entry.name, entry.metadata, entry.sha256)
    archive_zip = zipfile.ZipFile(io.BytesIO(acquired.capture.body))
    logger.info("Laws: bulk archive PLAW-{}-{}.zip — {:,} validated laws ({:,} bytes)",
                congress, kind, len(entries_by_number), len(acquired.capture.body))
    return acquired, archive_zip, entries_by_number


def _uslm_row(
    uslm: LawTextSource, record: Mapping[str, Any], law: Mapping[str, Any], plain: dict,
    evidence: CaptureEvidence | None = None,
    text_sections: list[dict] | None = None,
) -> dict:
    """The law's row with its per-law PLAW leg: every attempted read states a truthful outcome.

    ``unavailable`` is only a ``404``/``410`` from the exact PLAW locator. A
    ``200`` body the reader refuses is ``captured_refused``, with the reason
    saying whether it stated another law (``native_identity_refused``) or was
    not the requested native USLM at all (``native_shape_refused``, e.g. an
    HTML page); its digest is kept, its unvalidated metadata is not. Any other
    failure is ``request_failed``. A ``401``/``403`` propagates and aborts the
    run. The caller decides whether a failed attempt may replace a prior row.
    """
    selection = PublicLawSelection(int(plain["congress"]), plain["law_type"], int(plain["number"]))
    stage = "uslm:" + plain["law_id"]
    try:
        acquired = uslm.acquire_public_law(selection, max_bytes=USLM_SINGLE_MAX_BYTES)
    except UslmSourceUnavailableError as error:
        if evidence:
            evidence.refusal(error, stage=stage)
        # The 404 is an observation at a time; the row carries it so a reader can tell a lag the folder may
        # since have closed from one established today. The locator is the row's ``package_id`` under
        # GovInfo's PLAW bulkdata folder, and the response itself is in the evidence journal.
        return shape_law(record, law, uslm_outcome="unavailable", uslm_reason="source_unavailable",
                         uslm_observed_at=error.capture.observed_at)
    except (UslmSourceError, httpx.HTTPError, ConnectionError) as error:
        if evidence:
            evidence.refusal(error, stage=stage)
        capture = attached_capture(error)
        refused = capture is not None and capture.status_code == 200
        reason = "native_identity_refused" if isinstance(error, UslmIdentityError) else "native_shape_refused"
        return shape_law(
            record, law, uslm_outcome="captured_refused" if refused else "request_failed",
            uslm_reason=reason if refused else "request_failed",
            uslm_sha256=capture.sha256 if refused else None,
            uslm_observed_at=None if capture is None else capture.observed_at,
        )
    if evidence:
        evidence.capture(acquired.capture, stage=stage)
    return _shape_validated_uslm(
        record, law, plain, selection,
        metadata=acquired.metadata,
        xml_bytes=acquired.capture.body,
        xml_sha256=acquired.capture.sha256,
        observed_at=acquired.capture.observed_at,
        resolved_url=acquired.capture.resolved_url,
        validation_url=acquired.capture.resolved_url,
        stage=stage,
        evidence=evidence,
        text_sections=text_sections,
    )


def _law_rows(
    listed: list[tuple[Mapping[str, Any], Mapping[str, Any], dict]],
    held: Mapping[str, HeldLaw],
    uslm: LawTextSource,
    cap: PerRunCap,
    evidence: CaptureEvidence | None = None,
    text_sections: list[dict] | None = None,
    text_evaluated: set[str] | None = None,
) -> list[dict]:
    rows: list[dict] = []
    outcomes: Counter[str] = Counter()
    unchanged = deferred = from_archive = from_single = 0
    pre_floor_congresses: set[int] = set()
    acquire_archive = getattr(uslm, "acquire_public_law_archive", None)
    use_archives = callable(acquire_archive) and cap.remaining > 0
    archive_cache: dict[tuple[int, str], tuple[Any, zipfile.ZipFile, dict[int, tuple[str, Any, str]]] | None] = {}
    active_congress: int | None = None

    def _close_archives() -> None:
        for cached in archive_cache.values():
            if cached is not None:
                cached[1].close()
        archive_cache.clear()

    try:
        for record, law, plain in listed:
            prior = held.get(plain["law_id"])
            # A validated read under the current rule stands until the list row moves; ``captured_partial`` is
            # the whole truth about a law whose USLM states no Statutes citation, not a read to retry every run.
            if (prior is not None and prior.uslm_outcome in VALIDATED
                    and prior.reader_version == USLM_READER_VERSION and prior.update_date == plain["update_date"]
                    and prior.text_outcome == "parsed" and prior.text_reader_version == LAW_TEXT_READER_VERSION):
                unchanged += 1
                continue
            congress_num = int(plain["congress"])
            children: list[dict] = []
            row: dict | None = None
            if congress_num < PLAW_BULK_FLOOR:
                pre_floor_congresses.add(congress_num)
            else:
                if use_archives:
                    assert callable(acquire_archive)
                    if active_congress != congress_num:
                        _close_archives()
                        active_congress = congress_num
                    key = (congress_num, plain["law_type"])
                    if key not in archive_cache:
                        archive_cache[key] = _open_plaw_archive(acquire_archive, congress_num, plain["law_type"], evidence)
                    cached = archive_cache[key]
                    if cached is not None:
                        acquired_archive, archive_zip, entries_by_number = cached
                        entry_info = entries_by_number.get(int(plain["number"]))
                        if entry_info is not None:
                            member_name, metadata, member_sha256 = entry_info
                            selection = PublicLawSelection(congress_num, plain["law_type"], int(plain["number"]))
                            row = _shape_validated_uslm(
                                record, law, plain, selection,
                                metadata=metadata,
                                xml_bytes=archive_zip.read(member_name),
                                xml_sha256=member_sha256,
                                observed_at=acquired_archive.capture.observed_at,
                                resolved_url=acquired_archive.capture.resolved_url,
                                validation_url=public_law_xml_locator(selection),
                                stage="uslm:" + plain["law_id"],
                                evidence=evidence,
                                text_sections=children,
                            )
                            from_archive += 1
                if row is None and cap.take():
                    row = _uslm_row(uslm, record, law, plain, evidence, children)
                    from_single += 1
                if row is not None and evidence:
                    evidence.event("law-read", law_id=plain["law_id"], outcome=row["uslm_outcome"],
                                   reason=row["uslm_reason"], reader_version=USLM_READER_VERSION)
                if (row is not None and prior is not None and prior.uslm_outcome in VALIDATED
                        and (row["uslm_outcome"] not in VALIDATED
                             or (prior.text_outcome == "parsed" and row["law_text_outcome"] != "parsed"))):
                    # A failed new attempt must not erase an earlier validated body.
                    deferred += 1
                    continue
            if row is None:
                if prior is not None:
                    # The prior row stands until a run reaches this law again.
                    deferred += 1
                    continue
                row = plain
            if row["law_text_outcome"] == "parsed":
                if text_sections is not None:
                    text_sections.extend(children)
                if text_evaluated is not None:
                    text_evaluated.add(str(row["law_id"]))
            outcomes[row["uslm_outcome"]] += 1
            rows.append(row)
    finally:
        _close_archives()
    if pre_floor_congresses:
        logger.info(
            "Laws: skipped PLAW USLM for pre-{} Congress(es) {} (no GovInfo PLAW USLM bulkdata; route via STATUTE)",
            PLAW_BULK_FLOOR,
            sorted(pre_floor_congresses),
        )
    logger.info(
        "Laws: {:,} listed — {:,} rows this run ({:,} bulk-archive, {:,} per-law) by uslm_outcome {}, "
        "{:,} already captured and unchanged, {:,} held over",
        len(listed),
        len(rows),
        from_archive,
        from_single,
        dict(outcomes),
        unchanged,
        deferred,
    )
    return rows


def _classification_rows(olrc: OlrcSource, congresses: tuple[int, ...],
                         evidence: CaptureEvidence | None = None, evaluated: set | None = None) -> list[dict]:
    """Every line of each public-law-order session table the index links for a scoped Congress.

    A request the reader refuses (``page-refused``: OLRC answered its classification pages with a maintenance
    page and status 200 on 2026-10-02 and -03) or OLRC answers 401/403 (:data:`ACCESS_REFUSED`)
    reads nothing, so every row of its session stands; the run journals one :data:`CLASSIFICATION_REFUSED`
    event naming each refused request beside the tables it did read. A transport failure is only logged, and
    the next run retries it.
    """
    read: list[str] = []
    refused: list[dict[str, object]] = []

    def acquire(request: Callable[[], Any], url: str, stage: str) -> Any | None:
        try:
            acquired = request()
        except (UsCodeSourceError, CredentialRefusedError, httpx.HTTPError, ConnectionError) as error:
            if evidence:
                evidence.refusal(error, stage=stage)
            logger.warning("Laws: classification {} not established, its rows stand: {}", url, _transport_error(error))
            if isinstance(error, (UsCodeSourceError, CredentialRefusedError)):
                refused.append(_refused_request(url, error))
            return None
        if evidence:
            evidence.capture(acquired.capture, stage=stage)
        return acquired

    rows: list[dict] = []
    linked = []
    index = acquire(olrc.acquire_classification_index, CLASSIFICATION_INDEX_URL, "classification:index")
    if index is not None:
        linked = [link for link in index.result.tables if link.order == TABLE_ORDER and link.congress in congresses]
        if unlinked := sorted(set(congresses) - {link.congress for link in linked}):
            logger.info("Laws: the classification index links no table for Congress {}", unlinked)
    for link in linked:
        acquired = acquire(partial(olrc.acquire_classification_table, link.congress, link.session, order=TABLE_ORDER),
                           link.url, "classification:" + link.href)
        if acquired is None:
            continue
        read.append(link.url)
        table = acquired.result
        if evaluated is not None:
            evaluated.add((str(table.congress), str(table.session)))
        observed_at = acquired.capture.observed_at
        rows.extend(shape_law_code_section(record, table=table, observed_at=observed_at) for record in table.records)
        logger.info(
            "Laws: classification table {} — {:,} rows, stated {!r}, prepared {}",
            link.href,
            len(table.records),
            table.stated_laws,
            table.prepared_date,
        )
    if refused and evidence:
        evidence.event(CLASSIFICATION_REFUSED, congresses=list(congresses), read=read, refused=refused)
    return rows


def _refused_request(url: str, error: Exception) -> dict[str, object]:
    """One refused classification request as journaled: URL, reason, the reader's or transport's own words, and
    the status, time and digest of the response the reader refused. A 401/403 keeps no response (its status is
    in the transport's message), so its time is when the refusal was caught."""
    capture = attached_capture(error)
    answered = ({"status_code": capture.status_code, "observed_at": capture.observed_at, "sha256": capture.sha256}
                if capture else {"observed_at": datetime.now(UTC).isoformat()})
    return {"url": url, "reason": ACCESS_REFUSED if isinstance(error, CredentialRefusedError) else "page-refused",
            **answered, "error_type": type(error).__name__, "message": _transport_error(error)[:500]}


def _public_law(key: str | None) -> tuple[int, int] | None:
    """``(congress, number)`` of a public-law key such as ``119-4`` or ``119–4``; ``None`` for anything else."""
    match = _PUBLIC_LAW_KEY.fullmatch((key or "").strip())
    return (int(match[1]), int(match[2])) if match else None


def _table3_current(checkpoint: Mapping[str, Any] | None, bulk: Any) -> bool:
    """Whether a Congress's checkpoint was derived from this bulk member and release point under the current rule.

    The release point is in the member's name, not its bytes, so an unchanged
    member under a new release point is still a new statement of currency.
    """
    return (checkpoint is not None and checkpoint.get("rule") == table3_rule()
            and checkpoint.get("member_sha256") == bulk.member_sha256
            and checkpoint.get("release_point") == bulk.release_point and isinstance(checkpoint.get("acts"), dict))


def _bulk_rows(
    body: bytes, congresses: set[int], *, release_point: str, observed_at: str
) -> dict[int, dict[str, list[dict]]]:
    """Each scoped public law's ``table3_records`` rows from the bulk zip, by Congress and act.

    The file splits an act's records about ten to an ``<act>`` fragment, and each
    fragment states its own Congress, date and volume: 87-845 prints one record
    in volume 76 and the rest in 76A. So each record is shaped with its own
    fragment standing in for the page (``Table3Page`` with no chain links), and
    ``seq`` counts records through the act in the file's order, as a page
    numbers its rows. The file's own ``sequence`` cannot: it repeats within 70
    acts, restarts in 87-845's second volume and runs out of order in 5.
    A record's volume is its fragment's where the record states a page, as a
    page's Statutes link carries it. Pre-1957 chapters
    (``1955-08-01:360``) are not public laws and are left out, as before.
    """
    acts: dict[int, dict[str, list[dict]]] = {}
    for fragment in iter_table3_acts(body):
        law = _public_law(fragment.search_key)
        if law is None or law[0] not in congresses:
            continue
        context = Table3Page("table3-bulk", fragment.search_key, fragment.num, release_point, fragment.congress,
                             fragment.statutes_at_large_volume, fragment.date, None, None, (),
                             ("release-point:member-name",))
        rows = acts.setdefault(law[0], {}).setdefault(fragment.search_key, [])
        for record in fragment.records:
            volume = fragment.statutes_at_large_volume if record.statutes_at_large_page else None
            stated = Table3Record(record.act_section, volume, record.statutes_at_large_page, record.usc_title,
                                  record.usc_section, record.usc_status)
            rows.append(shape_table3_record(stated, page=context, seq=len(rows), observed_at=observed_at))
    return acts


class Table3Read(NamedTuple):
    """What one Table III bulk read publishes: its rows, the acts it retires, and the release point it states."""

    rows: list[dict]
    retiring: list[str]
    release_point: str | None


#: Maximum static-site Table III act pages fetched in one fallback run.
MAX_TABLE3_STATIC_ACTS_PER_RUN = 50


def _table3_static_rows(
    olrc: Any,
    congresses: set[int],
    held: set[str],
    published_release_point: str | None,
    checkpoints: dict[str, dict],
    evaluated: set[str],
    evidence: CaptureEvidence | None,
    *,
    rule: str,
    scope: list[int],
    stated: dict[str, object],
    refuse: Callable[..., Table3Read],
) -> Table3Read:
    """Fall back to OLRC's static ``table3_lookup.json.gz`` and ``.html`` act pages when the bulk zip returns 404/410."""
    unchanged = Table3Read([], [], None)
    try:
        lookup_acq = olrc.acquire_table3_lookup()
    except UsCodeSourceError as error:
        if evidence:
            evidence.refusal(error, stage="table3:lookup")
        return refuse("lookup-refused", error_type=type(error).__name__, message=_transport_error(error)[:500])
    except CredentialRefusedError as error:
        if evidence:
            evidence.refusal(error, stage="table3:lookup")
        return refuse(ACCESS_REFUSED, error_type=type(error).__name__, message=_transport_error(error)[:500])
    except (httpx.HTTPError, ConnectionError) as error:
        if evidence:
            evidence.refusal(error, stage="table3:lookup")
        logger.warning("Laws: Table III static lookup not established — every row stands: {}", _transport_error(error))
        return unchanged
    if evidence:
        evidence.capture(lookup_acq.capture, stage="table3:lookup")

    entries = lookup_acq.result.entries
    lookup_release_point = _newest_release_point(entry.citation for entry in entries)
    point, held_point = _public_law(lookup_release_point), _public_law(published_release_point)
    if point is None:
        return refuse("release-point-unreadable", source="table3-lookup")
    if held_point is not None and point < held_point:
        return refuse("release-point-regressed", release_point=lookup_release_point, source="table3-lookup")

    already_known = set(held)
    for congress in scope:
        checkpoint = checkpoints.get(str(congress))
        if checkpoint and checkpoint.get("rule") == rule and checkpoint.get("mode") == "static-lookup":
            already_known.update((checkpoint.get("acts") or {}).keys())

    scoped_entries = [
        (parsed, entry)
        for entry in entries
        if (parsed := _public_law(entry.citation)) is not None
        and parsed[0] in congresses
        and entry.citation not in already_known
    ]
    scoped_entries.sort(key=lambda item: item[0], reverse=True)
    batch = scoped_entries[:MAX_TABLE3_STATIC_ACTS_PER_RUN]
    deferred = max(0, len(scoped_entries) - len(batch))

    if not batch:
        logger.info(
            "Laws: Table III bulk unavailable; static lookup current at release point {} ({}) for Congresses {}; "
            "nothing derived",
            lookup_release_point,
            lookup_acq.capture.sha256,
            scope,
        )
        if evidence:
            evidence.event(
                "table3-static-lookup",
                **stated,
                lookup_release_point=lookup_release_point,
                lookup_sha256=lookup_acq.capture.sha256,
                derived=False,
                fetched=[],
            )
        return unchanged

    rows: list[dict] = []
    fetched: list[str] = []
    transport_failed = False
    for parsed, entry in batch:
        stage = f"table3:act:{entry.citation}"
        try:
            act_acq = olrc.acquire_table3_act(entry.citation, static=True)
        except CredentialRefusedError as error:
            if evidence:
                evidence.refusal(error, stage=stage)
            return refuse(
                ACCESS_REFUSED,
                act_key=entry.citation,
                error_type=type(error).__name__,
                message=_transport_error(error)[:500],
            )
        except UsCodeSourceError as error:
            if evidence:
                evidence.refusal(error, stage=stage)
            return refuse(
                "act-refused",
                act_key=entry.citation,
                error_type=type(error).__name__,
                message=_transport_error(error)[:500],
            )
        except (httpx.HTTPError, ConnectionError) as error:
            if evidence:
                evidence.refusal(error, stage=stage)
            logger.warning("Laws: Table III static act {} not established: {}", entry.citation, _transport_error(error))
            transport_failed = True
            break
        if evidence:
            evidence.capture(act_acq.capture, stage=stage)
        page = replace(act_acq.result, release_point=act_acq.result.release_point or lookup_release_point)
        act_rows = [
            shape_table3_record(rec, page=page, seq=idx, observed_at=act_acq.capture.observed_at)
            for idx, rec in enumerate(page.records)
        ]
        rows.extend(act_rows)
        evaluated.add(entry.citation)
        fetched.append(entry.citation)
        congress_key = str(parsed[0])
        prior_cp = checkpoints.get(congress_key) or {}
        prior_acts = dict(prior_cp.get("acts") or {}) if isinstance(prior_cp.get("acts"), Mapping) else {}
        prior_acts[entry.citation] = _rows_digest(act_rows)
        checkpoints[congress_key] = {
            "congress": congress_key,
            "rule": rule,
            "mode": "static-lookup",
            "member_sha256": lookup_acq.capture.sha256,
            "sha256": lookup_acq.capture.sha256,
            "release_point": lookup_release_point,
            "observed_at": act_acq.capture.observed_at,
            "acts": prior_acts,
        }

    if not fetched and transport_failed:
        return unchanged

    logger.info(
        "Laws: Table III static fallback at release point {} — fetched {} acts {}, {:,} rows{}",
        lookup_release_point,
        len(fetched),
        fetched,
        len(rows),
        f" ({deferred} deferred)" if deferred else "",
    )
    if evidence:
        evidence.event(
            "table3-static-lookup",
            **stated,
            lookup_release_point=lookup_release_point,
            lookup_sha256=lookup_acq.capture.sha256,
            derived=bool(fetched),
            fetched=fetched,
            deferred=deferred,
            rows=len(rows),
        )
    return Table3Read(rows, [], lookup_release_point)


def _table3_rows(
    olrc: OlrcSource,
    congresses: set[int],
    held: set[str],
    published_release_point: str | None,
    checkpoints: dict[str, dict],
    evaluated: set[str],
    evidence: CaptureEvidence | None = None,
) -> Table3Read:
    """Every scoped act's rows from one read of the Table III bulk file; only changed or retired acts are published.

    One request a run, retained as evidence. ``checkpoints`` maps a Congress to
    what was last derived for it: rule, member digest, release point and each
    act's shaped-row digest. While every scoped Congress's checkpoint names this
    member and release point under the current rule, nothing is derived.
    Otherwise each scoped act is derived and compared with its digest (a held
    act with none is published). A held or checkpointed act the file no longer
    lists is retired, ``evaluated`` with no rows, which removes them.

    When ``acquire_table3_bulk`` answers 404/410 (:class:`UsCodeSourceUnavailableError`),
    and the acquirer provides ``acquire_table3_lookup``, falls back cleanly to OLRC's
    static ``table3_lookup.json.gz`` and ``.html`` act pages, deriving only newly listed
    scoped acts not already held.

    The read is refused, publishing nothing and keeping every checkpoint, when
    its release point sorts before ``published_release_point`` (the newest the
    table or a checkpoint states), when it drops an act without advancing past
    it, when it drops more than :data:`TABLE3_MAX_RETIRED_PER_RELEASE`, or when
    the reader refuses the file itself (a renamed or reshaped member, a
    malformed zip, a ``404`` without lookup support), or when the publisher answers ``401``/``403``
    (:data:`ACCESS_REFUSED`). Each refusal journals ``table3-bulk-refused``,
    which the nightly ``scripts/check_source_refusals.py`` fails on, because it
    repeats every run until someone acts: the rest of the laws family still
    publishes. A transport failure changes nothing and is only logged; the next
    run retries it.
    """
    unchanged = Table3Read([], [], None)
    rule, scope = table3_rule(), sorted(congresses)
    published = _newest_release_point([published_release_point, *(c.get("release_point") for c in checkpoints.values())])
    stated: dict[str, object] = {"published_release_point": published, "rule": rule, "congresses": scope}

    def refuse(reason: str, **fields: object) -> Table3Read:
        logger.warning("Laws: Table III bulk refused ({}) — every row stands: {} {}", reason, stated, fields or "")
        if evidence:
            evidence.event("table3-bulk-refused", reason=reason, **stated, **fields)
        return unchanged

    try:
        acquired = olrc.acquire_table3_bulk()
    except UsCodeSourceUnavailableError as error:
        if hasattr(olrc, "acquire_table3_lookup"):
            if evidence:
                evidence.event(
                    "table3-bulk-unavailable",
                    stage="table3:bulk",
                    error_type=type(error).__name__,
                    message=_transport_error(error)[:500],
                    **stated,
                )
            return _table3_static_rows(
                olrc,
                congresses,
                held,
                published,
                checkpoints,
                evaluated,
                evidence,
                rule=rule,
                scope=scope,
                stated=stated,
                refuse=refuse,
            )
        if evidence:
            evidence.refusal(error, stage="table3:bulk")
        return refuse("file-refused", error_type=type(error).__name__, message=_transport_error(error)[:500])
    except UsCodeSourceError as error:
        if evidence:
            evidence.refusal(error, stage="table3:bulk")
        return refuse("file-refused", error_type=type(error).__name__, message=_transport_error(error)[:500])
    except CredentialRefusedError as error:
        # This route is keyless, so a 401/403 is the publisher blocking the read (Akamai, 2026-10-02 and -03),
        # not a revoked credential: nothing is published as absence, the laws family publishes, and the rollup
        # fails the run after publishing (:func:`olrc_access_refused`) so the block is not hidden.
        if evidence:
            evidence.refusal(error, stage="table3:bulk")
        return refuse(ACCESS_REFUSED, error_type=type(error).__name__, message=_transport_error(error)[:500])
    except (httpx.HTTPError, ConnectionError) as error:
        if evidence:
            evidence.refusal(error, stage="table3:bulk")
        logger.warning("Laws: Table III bulk not established — every row stands: {}", _transport_error(error))
        return unchanged
    if evidence:
        evidence.capture(acquired.capture, stage="table3:bulk")
    bulk = acquired.result
    stated |= {"release_point": bulk.release_point, "member_sha256": bulk.member_sha256}

    point, held_point = _public_law(bulk.release_point), _public_law(published)
    if point is None:  # the member name's grammar makes this unreachable; a refusal, not a crash, if it moves
        return refuse("release-point-unreadable")
    if held_point is not None and point < held_point:
        return refuse("release-point-regressed")
    advanced = held_point is None or point > held_point
    if all(_table3_current(checkpoints.get(str(congress)), bulk) for congress in scope):
        logger.info("Laws: Table III bulk unchanged at release point {} ({}) for Congresses {}; nothing derived",
                    bulk.release_point, bulk.member_sha256, scope)
        if evidence:
            evidence.event("table3-bulk", **stated, derived=False)
        return unchanged
    derived = _bulk_rows(acquired.capture.body, congresses, release_point=bulk.release_point,
                         observed_at=acquired.capture.observed_at)
    rows: list[dict] = []
    changed: list[str] = []
    retiring: list[str] = []
    digests: dict[int, dict[str, str | None]] = {}
    for congress in scope:
        prior = (checkpoints.get(str(congress)) or {}).get("acts") or {}
        acts = derived.get(congress, {})
        digests[congress] = {key: _rows_digest(act_rows) for key, act_rows in acts.items()}
        for key, act_digest in digests[congress].items():
            if prior.get(key) != act_digest:
                changed.append(key)
                rows.extend(acts[key])
        known = {key for key in held | set(prior) if (act := _public_law(key)) is not None and act[0] == congress}
        retiring.extend(sorted(known - set(acts)))
    if retiring and not advanced:
        return refuse("acts-dropped-without-release-point-advance", dropped=retiring)
    if len(retiring) > TABLE3_MAX_RETIRED_PER_RELEASE:
        return refuse("acts-dropped-past-bound", dropped=retiring, bound=TABLE3_MAX_RETIRED_PER_RELEASE)
    for congress in scope:
        checkpoints[str(congress)] = {"congress": str(congress), "rule": rule,
                                      "member_sha256": bulk.member_sha256, "sha256": acquired.capture.sha256,
                                      "release_point": bulk.release_point, "observed_at": acquired.capture.observed_at,
                                      "acts": digests[congress]}
    evaluated.update(changed, retiring)
    if retiring:
        logger.warning("Laws: Table III at release point {} no longer lists {}; their rows are retired",
                       bulk.release_point, retiring)
    logger.info(
        "Laws: Table III bulk at release point {} — {:,} acts derived for Congresses {}, {:,} published {}, {:,} rows",
        bulk.release_point, sum(map(len, derived.values())), scope, len(changed), changed, len(rows),
    )
    if evidence:
        evidence.event("table3-bulk", **stated, derived=True,
                       acts={str(congress): sorted(acts) for congress, acts in derived.items()},
                       published=changed, retiring=retiring, rows=len(rows))
    return Table3Read(rows, retiring, bulk.release_point)


def olrc_access_refused(evidence: CaptureEvidence) -> list[str]:
    """The OLRC reads this run's 401/403 blocked, named as in :data:`OLRC_READS`, in the order the run made them.

    Table III is blocked when its one request was :data:`ACCESS_REFUSED`; the classification tables when that left
    no session table read, so a refusal on only some of them is that session's gap, journaled but not failing the
    run. Read from the run's own journal so the rollup can publish the family first and fail the run after: an
    exception from the build would publish nothing, which is what hid the 2026-10-02 and -03 blocks behind a red run.
    """
    import json

    from spicy_regs.source_evidence import JOURNAL

    journal = evidence.artifact_dir / JOURNAL
    if not journal.exists():
        return []
    return [OLRC_READS[event["event"]] for event in map(json.loads, journal.read_text().splitlines())
            if event.get("event") in OLRC_READS and _blocked(event)]


def _blocked(refusal: Mapping[str, Any]) -> bool:
    """Whether a journaled OLRC refusal is a 401/403 that left its read with nothing."""
    if refusal["event"] == CLASSIFICATION_REFUSED:
        return not refusal["read"] and any(request["reason"] == ACCESS_REFUSED for request in refusal["refused"])
    return refusal.get("reason") == ACCESS_REFUSED


def _journal_retired(prior_file: Path | None, read: Table3Read, scratch_dir: Path,
                     evidence: CaptureEvidence | None) -> None:
    """Journal the acts the merge will remove as ``rows-retired``, as ``retired_rows`` finds them.

    Run before the merge, which deletes its prior: the prior's rows of a retiring
    act that no fresh row supplies again are what ``replace_parents`` drops.
    Keyed on ``act_key``; qualification reconciles the act keys the prior held and
    the output does not against exactly these (``generation_audit``).
    """
    from spicy_regs.parquet_layout import write_table
    if not read.retiring or prior_file is None or evidence is None:
        return
    import duckdb
    import pyarrow as pa

    fresh = scratch_dir / "_table3_records_fresh_keys.parquet"
    write_table(pa.table({"act_key": pa.array([row["act_key"] for row in read.rows], pa.string())}), fresh)
    listed = ", ".join("'" + key.replace("'", "''") + "'" for key in read.retiring)
    try:
        with duckdb.connect() as con:
            removed = retired_rows(con, identity=("act_key",), prior_file=prior_file, new_file=fresh,
                                   retire=f"act_key IN ({listed})")
    finally:
        fresh.unlink(missing_ok=True)
    evidence.event("rows-retired", stage="table3", table=TABLE3, key=["act_key"],
                   rows=[list(key) for key in sorted({tuple(row) for row in removed})],
                   reason="the Table III bulk file no longer lists the act, and its release point advanced",
                   scope={"release_point": read.release_point})


def _rows_digest(rows: list[dict]) -> str | None:
    """A digest of an act's shaped rows without their observation time: equal digests publish nothing new."""
    return digest(json_column([{name: value for name, value in row.items() if name != "observed_at"} for row in rows]))


def _rederive_places(path: Path, *, action: bool) -> Path:
    """Every row's ``usc_section_key`` and ``usc_place`` again, from its stored section (and action); O(rows).

    Table III passes no action: it prints the place inside the section. Each distinct pair is read once.
    """
    import pyarrow.parquet as pq

    table = pq.read_table(path)
    sections = table["usc_section"].to_pylist()
    actions = table["action"].to_pylist() if action else [None] * len(sections)
    pairs = list(zip(sections, actions, strict=True))
    derived = {pair: usc_section_place(*pair) for pair in set(pairs)}
    table = set_column(table, "usc_section_key", [derived[pair][0] for pair in pairs])
    write_in_place(set_column(table, "usc_place", [derived[pair][1] for pair in pairs]), path)
    return path


def _correct_approval_date(path: Path, evidence: CaptureEvidence | None) -> None:
    """Use the printed approval date where Public Law 118-53 has a USLM placeholder."""
    import pyarrow.parquet as pq

    table = pq.read_table(path)
    approved_dates = table["approved_date"].to_pylist()
    for index, law_id in enumerate(table["law_id"].to_pylist()):
        if law_id != "118-public-53" or approved_dates[index] != "0001-01-01":
            continue
        original_date = approved_dates[index]
        approved_dates[index] = "2024-05-07"
        write_in_place(set_column(table, "approved_date", approved_dates), path)
        if evidence:
            evidence.event(
                "law-approval-date-corrected", law_id=law_id,
                original_approved_date=original_date, approved_date=approved_dates[index],
                source_sha256=table["uslm_sha256"][index].as_py(),
                reason="The printed law gives May 7, 2024 as the approval date",
                evidence_url="https://www.govinfo.gov/content/pkg/PLAW-118publ53/html/PLAW-118publ53.htm",
            )
        break


def build_laws(
    output_dir: Path,
    *,
    reader: ListingSource | None = None,
    uslm: LawTextSource | None = None,
    olrc: OlrcSource | None = None,
    max_uslm: int = MAX_USLM_PER_RUN,
    download_prior: Callable[[str, Path], bool] = r2.download,
    evidence: CaptureEvidence | None = None,
) -> tuple[Path, Path, Path, Path]:
    """Build law metadata, Code relationships and sections from the law's own XML."""
    if reader is None:
        api_key = _resolve_api_key()
        if not api_key:
            raise RuntimeError(f"Laws need an api.data.gov key (set one of {', '.join(API_KEY_ENV_VARS)})")
        if evidence:
            evidence.credential = api_key
        reader = CongressListingReader(budget=LIST_BUDGET, api_key=api_key,
                                       transport=evidence.transport(stage="laws:list", max_bytes=LIST_BUDGET.max_page_bytes)
                                       if evidence else None)
    uslm = uslm or UslmAcquirer(budget=USLM_BUDGET)
    olrc = olrc or olrc_acquirer()

    congresses = congresses_from_env()
    priors = {name: published_table(output_dir, name, download_prior) for name in (NAME, CODE_SECTIONS, TABLE3, TEXT_SECTIONS)}

    # 1. The enumeration, whole, then the PLAW leg under its cap.
    if evidence:
        evidence.event("selection", congresses=congresses, max_uslm=max_uslm,
                       uslm_reader_version=USLM_READER_VERSION, table3_rule=table3_rule())
    listed = _list_laws(reader, congresses)
    if evidence:
        evidence.event("law-list-complete", law_ids=[plain["law_id"] for _, _, plain in listed])
    text_sections: list[dict] = []
    text_evaluated: set[str] = set()
    law_rows = _law_rows(listed, _held_laws(priors[NAME], congresses, priors[TEXT_SECTIONS]), uslm,
                         PerRunCap(max_uslm, "Laws: PLAW files"), evidence, text_sections, text_evaluated)

    # 2. The per-Congress classification tables the index links.
    sessions: set[tuple[str, str]] = set()
    section_rows = _classification_rows(olrc, congresses, evidence, sessions)

    # 3. Table III, from its bulk file, for every Congress the laws table holds as well as the scoped ones.
    checkpoints = {r["congress"]: r for r in read_checkpoints(priors[TABLE3], "laws-table3")
                   if isinstance(r.get("congress"), str) and isinstance(r.get("acts"), dict)}
    evaluated: set[str] = set()
    held, published_release_point = _held_acts(priors[TABLE3])
    table3 = _table3_rows(olrc, set(congresses) | _held_congresses(priors[NAME]), held, published_release_point,
                          checkpoints, evaluated, evidence)
    _journal_retired(priors[TABLE3], table3, output_dir, evidence)

    uslm_checkpoints = _laws_uslm_checkpoints(priors[NAME], law_rows)
    section_checkpoints = _law_section_checkpoints(priors[TEXT_SECTIONS], text_sections, text_evaluated)
    laws = merge_contract_table(
        output_dir,
        NAME,
        law_rows,
        prior_present=priors[NAME] is not None,
        parquet_metadata=checkpoint_metadata(
            priors[NAME], "laws-uslm", (uslm_checkpoints[k] for k in sorted(uslm_checkpoints))
        ),
    )
    _correct_approval_date(laws, evidence)

    return (
        laws,
        _rederive_places(merge_contract_table(output_dir, CODE_SECTIONS, section_rows,
                                              prior_present=priors[CODE_SECTIONS] is not None,
                                              replace_parents=(("congress", "session"), sessions)), action=True),
        _rederive_places(merge_contract_table(output_dir, TABLE3, table3.rows, prior_present=priors[TABLE3] is not None,
                                              replace_parents=("act_key", evaluated),
                                              parquet_metadata=checkpoint_metadata(priors[TABLE3], "laws-table3",
                                                                                   checkpoints.values())), action=False),
        merge_contract_table(
            output_dir,
            TEXT_SECTIONS,
            text_sections,
            prior_present=priors[TEXT_SECTIONS] is not None,
            replace_parents=("law_id", text_evaluated),
            parquet_metadata=checkpoint_metadata(
                priors[TEXT_SECTIONS], "laws-sections", (section_checkpoints[k] for k in sorted(section_checkpoints))
            ),
        ),
    )
