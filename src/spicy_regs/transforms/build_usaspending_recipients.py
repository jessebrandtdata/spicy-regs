"""Transform: build ``usaspending_recipients.parquet`` from USASpending.gov.

Produces a native subject table keyed on ``recipient_id`` — the
federal-award **recipient** reference dimension that sits alongside the
regulations.gov corpus and complements the SAM entity registry and FEC
committee table for resolving organization commenters by their federal
funding. The same UEI can appear at multiple ``recipient_level`` values (parent
``P`` / child ``C`` / standalone ``R``), so ``recipient_id``, unique per level,
is the primary/dedup key; consumers filter by level and join on ``uei``.

Two selections of the ranking by trailing-12-month federal award amount. The
daily one reads the top ``DEFAULT_MAX_PAGES`` pages. The weekly one
(``every_funded``) walks until the ranking reaches a non-positive amount: every
recipient funded in the last twelve months, about 231,700 on 2026-09-26 (the
funded tail ended near page 2,317 of the endpoint's ~18M-recipient history),
refused rather than truncated if the tail has not come by ``FUNDED_WALK_PAGE_BOUND``.
There is no watermark: recipients are a reference dimension, not a time series.
Each run merges with the prior table, dedup on ``recipient_id`` preferring the
fresh row, and a recipient that drops out of the window keeps its last observed
amount and ``observed_at`` (owner decision 48).
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import write_table
from spicy_regs.transforms.parquet_rows import str_or_none
from spicy_regs.sources import r2
from spicy_regs.transforms.government_source_shapes import (
    SUBJECT_SCHEMAS,
    ensure_native_prior,
    map_subject,
    write_duckdb_native,
)

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence

OUTPUT = "usaspending_recipients.parquet"

# The provider serves at most 100 rows per request; the default selection walks
# the top 100 pages (at most 10,000 rows). max_pages remains an explicit
# operational scope control over the top-N ranking, not the whole population.
PER_PAGE = 100
DEFAULT_MAX_PAGES = 100
#: The weekly walk's bound: about twice the page the funded tail ended on (2,317, 2026-09-26).
FUNDED_WALK_PAGE_BOUND = 5_000
_MAX_REQUESTS_PER_PAGE = 5

# The published schema, all VARCHAR, in a fixed order (``data_dictionary`` reads
# this list). ``recipient_id`` is the primary / dedup key.
COLUMNS = (
    "recipient_id",
    "uei",
    "duns",
    "name",
    "recipient_level",
    "total_award_amount",
    "observed_at",
    "source_capture_sha256",
)
_SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])



def _shape(doc: dict) -> dict:
    """Map one raw USASpending recipient onto the published column shape."""
    return {
        "recipient_id": doc.get("id"),
        "uei": doc.get("uei"),
        "duns": doc.get("duns"),
        "name": doc.get("name"),
        "recipient_level": doc.get("recipient_level"),
        "total_award_amount": str_or_none(doc.get("amount")),
        "observed_at": doc.get("_source_observed_at"),
        "source_capture_sha256": doc.get("_source_capture_sha256"),
    }


def _iter_recipient_rows(
    *,
    per_page: int = PER_PAGE,
    max_pages: int | None = None,
    transport: httpx.BaseTransport | None = None,
    evidence: CaptureEvidence | None = None,
    include_observation: bool = False,
    every_funded: bool = False,
) -> Iterator[dict]:
    """Yield the selected top-page recipient ranking through SpicyDocs' evidenced reader.

    SpicyDocs owns the POST page-number walk, page parsing, declared counts,
    continuations and exact page evidence. The walk stops after ``max_pages``
    pages rather than refusing at the owner's page bound: a configured page cap
    completes this selected scope, not the entire recipient population. A page
    whose metadata omits or contradicts its continuation, a continuation that
    skips a page or follows an empty page, and a missing or repeated recipient
    ``id`` refuse the selection. With ``every_funded`` the walk instead ends on the
    first page that reaches a non-positive amount, yielding only the positive
    ones, and refuses if the bound comes first.
    """
    from spicy_docs.reading.paged_json import PagedJsonBudget, PagedJsonSourceError
    from spicy_docs.sources.usaspending import UsaspendingRecipientsReader, recipients_request

    pages = max_pages if max_pages is not None else FUNDED_WALK_PAGE_BOUND if every_funded else DEFAULT_MAX_PAGES
    url, body = recipients_request(limit=per_page)
    budget = PagedJsonBudget(
        max_requests=_MAX_REQUESTS_PER_PAGE,
        max_page_bytes=16 * 1024 * 1024,
        timeout_seconds=60,
        min_request_interval_seconds=0,
    )
    seen: set[str] = set()
    if evidence is not None:
        # The owner requests identity encoding and reads raw bytes, so each
        # page's ``capture.sha256`` names the blob this tee retains; the tee
        # alone also keeps retries and pages the owner refuses.
        evidence.event("selection", stage="usaspending", url=url, request_body=body, max_pages=pages,
                       every_funded=every_funded)
        transport = evidence.transport(transport, stage="usaspending-response", max_bytes=budget.max_page_bytes)
    with UsaspendingRecipientsReader(budget=budget, transport=transport) as reader:
        for index, page in enumerate(reader.recipients(body, max_pages=pages)):
            metadata = json.loads(page.capture.body).get("page_metadata")
            if not isinstance(metadata, dict) or type(metadata.get("hasNext")) is not bool or "next" not in metadata:
                raise PagedJsonSourceError("USAspending page omitted its continuation metadata")
            if metadata["hasNext"] != (page.next_url is not None):
                raise PagedJsonSourceError("USAspending hasNext and next disagree")
            if page.next_url is not None:
                if (
                    not page.records
                    or page.next_body is None
                    or page.request_body is None
                    or page.next_body["page"] != page.request_body["page"] + 1
                ):
                    raise PagedJsonSourceError("USAspending continuation skips a page or follows an empty page")
            if evidence is not None:
                # The tee journals when the request started; a row states the reader's response-complete
                # time, so the journal carries that too, keyed by the same digest.
                evidence.event("page-read", stage="usaspending", sha256=page.capture.sha256,
                               observed_at=page.capture.observed_at, records=len(page.records))
            reached_unfunded = False
            for record in page.records:
                identity = record.get("id")
                if not isinstance(identity, str) or not identity.strip() or identity in seen:
                    raise PagedJsonSourceError("USAspending page contains a missing or repeated recipient identity")
                seen.add(identity)
                if every_funded and not _funded(record):
                    reached_unfunded = True
                    continue
                observed = dict(record)
                if include_observation:
                    observed["_source_observed_at"] = page.capture.observed_at
                    observed["_source_capture_sha256"] = page.capture.sha256
                yield observed
            if every_funded and (reached_unfunded or page.next_url is None):
                return  # the ranking reached its unfunded tail, or ended
            if index + 1 == pages and page.next_url is not None:
                if every_funded:
                    raise PagedJsonSourceError(f"USAspending funded ranking had not ended after {pages:,} pages")
                return  # the requested top-page selection is complete even when more pages exist


def _funded(record: Mapping[str, Any]) -> bool:
    """A positive trailing-12-month amount; the ranking sorts by it descending, so the first other one ends the walk.

    The owner parses amounts as ``Decimal``, so a float-only test would end every walk on its first recipient.
    """
    amount = record.get("amount")
    return isinstance(amount, int | float | Decimal) and not isinstance(amount, bool) and amount > 0


def build_usaspending_recipients(
    output_dir: Path, *, max_pages: int | None = None, evidence: CaptureEvidence | None = None,
    every_funded: bool = False,
) -> Path:
    """Build ``usaspending_recipients.parquet`` (the selected ranking merged with the prior table)."""
    import duckdb

    schema = SUBJECT_SCHEMAS["usaspending_recipients"]
    out_file = output_dir / OUTPUT
    prior_file = output_dir / "_usaspending_prior.parquet"
    prior_native = output_dir / "_usaspending_prior_native.parquet"
    new_file = output_dir / "_usaspending_new.parquet"

    # 1. Pull the prior table (best effort — absence just means a clean build).
    have_prior = prior_file.exists() or r2.download(OUTPUT, prior_file)
    try:
        selected_prior = ensure_native_prior("usaspending_recipients", prior_file, prior_native) if have_prior else None
        if selected_prior is not None:
            logger.info("USASpending recipients: merging against prior table {}", selected_prior)
        else:
            logger.info("USASpending recipients: no prior table found — clean build")

        # 2. Fetch + shape + map into a native "new rows" parquet.
        rows = [
            map_subject("usaspending_recipients", _shape(doc))
            for doc in _iter_recipient_rows(
                max_pages=max_pages, include_observation=True, evidence=evidence, every_funded=every_funded,
            )
        ]
        table = pa.Table.from_pylist(rows, schema=schema) if rows else schema.empty_table()
        write_table(table, new_file, compression="zstd")
        logger.info("USASpending recipients: fetched {:,} recipients this run", len(rows))

        # 3. Merge prior + new, dedup on recipient_id preferring the new row.
        spill_dir = output_dir / ".duckdb_tmp"
        spill_dir.mkdir(exist_ok=True)
        con = duckdb.connect()
        try:
            con.execute("SET memory_limit='4GB'")
            con.execute("SET preserve_insertion_order=false")
            con.execute("SET threads=2")
            con.execute(f"SET temp_directory='{spill_dir}'")

            cols = ", ".join(f'"{c}"' for c in schema.names)
            new_path = str(new_file).replace("'", "''")
            if selected_prior is not None:
                prior_path = str(selected_prior).replace("'", "''")
                union = (
                    f"SELECT {cols}, 0 AS _src FROM read_parquet('{prior_path}') "
                    f"UNION ALL BY NAME "
                    f"SELECT {cols}, 1 AS _src FROM read_parquet('{new_path}')"
                )
            else:
                union = f"SELECT {cols}, 1 AS _src FROM read_parquet('{new_path}')"
            query = f"""
                SELECT {cols} FROM (
                    SELECT {cols}, ROW_NUMBER() OVER (
                        PARTITION BY recipient_id ORDER BY _src DESC
                    ) AS _rn
                    FROM ({union})
                    WHERE recipient_id IS NOT NULL
                )
                WHERE _rn = 1
                ORDER BY CAST(total_award_amount AS DOUBLE) DESC NULLS LAST, recipient_id
            """
            write_duckdb_native(con, query, out_file, schema)
        finally:
            con.close()
        prior_file.unlink(missing_ok=True)
    finally:
        for scratch in (prior_native, new_file):
            scratch.unlink(missing_ok=True)

    total = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("USASpending recipients: {:,} rows", total)
    return out_file
