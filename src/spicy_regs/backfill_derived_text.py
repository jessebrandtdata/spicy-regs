"""Backfill comment ``text_content`` from Mirrulations derived-data extracted text.

The ETL fills ``text_content`` inline for *new* comments
(:class:`~spicy_regs.transforms.enrich_derived_text.EnrichCommentText`), but
every comment published before that wiring still has ``text_content`` NULL. This
is the one-time / re-runnable backfill: it fills ``text_content`` from the
bucket's ``derived-data`` prefix (no PDF download, no JSON re-ingest). By
default, rows are candidates only if they already carry an ``attachments_json``
and have no ``text_extraction_status`` yet, so repeated runs only do new work.
A filled row gets status ``derived`` and its provenance in
``pdf_extraction_results_json`` (:mod:`spicy_regs.sources.derived_text`). Fills
stream to a staging Parquet file as they are fetched, so a run never holds every
fetched text in memory.

That default has a blind spot: comments ingested before the pipeline started
recording ``attachments_json`` never get a chance, even though Mirrulations may
already have extracted text for their attachments. Pass
``discover_from_derived=True`` (CLI: ``--discover-from-derived``) to select
candidates by ``text_extraction_status`` alone and let the derived-data listing
itself decide whether extracted text exists — this is strictly more expensive
(every docket in scope gets listed, not just ones already known to have
attachments) so scope it with ``--agency``/``--limit``.

There are two write targets, because comments now live in two places:

* **Catalog (``--use-iceberg``)** — the R2 Data Catalog (Iceberg) is the
  system of record. Under the Iceberg pipeline the public mirror is regenerated
  daily from the catalog (see :func:`spicy_regs.sources.iceberg.export_public_comments`),
  so a mirror-only backfill is transient — the next ``publish-comments-mirror``
  run overwrites it. This path upserts the filled rows straight into the catalog
  (one agency at a time, the DELETE+INSERT idiom of ``iceberg._merge``), so the
  fill survives. Run ``publish-comments-mirror`` afterwards to surface it.
* **Published Parquet (default)** — the pre-Iceberg, in-place path: it reads the
  already-published comment Parquet (monolith or the ``agency_code=<X>``
  partition tree) and writes it back. Kept for the legacy layout / local use.
  NB: under the live Iceberg pipeline this is *not durable* — prefer
  ``--use-iceberg``.

It is the derived-data sibling of :mod:`spicy_regs.enrich_pdf`: same incremental,
attachment-only shape, but the text source is Mirrulations' pre-extracted
``.txt`` rather than a downloaded PDF. A wrinkle the PDF path doesn't have: the
Hive comment partitions drop the ``agency_code`` column (it is encoded in the
``agency_code=<X>`` directory name), but the derived-data S3 path is keyed by
agency — so the partition walker (and the catalog path) supply the agency
explicitly; the monolithic ``comments.parquet`` still carries the column per row.
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import polars as pl
from dotenv import load_dotenv
from loguru import logger

from spicy_regs.enrich_pdf import apply_text_updates, with_text_columns
from spicy_regs.parquet_layout import BufferedParquetWriter, write_table
from spicy_regs.pipelines.mirrulations_originals import MirrulationsOriginals
from spicy_regs.schemas import RecordType
from spicy_docs.sources import mirrulations
from spicy_regs.sources.derived_text import DERIVED_STATUS
from spicy_regs.transforms.derived_text_pool import DerivedTextPool
from spicy_regs.transforms.comment_text_updates import text_update_stats, write_text_updates

ResourceFactory = Callable[[], Any]

_AGENCY_DIR_RE = re.compile(r"agency_code=([^/]+)")

#: The columns candidate selection reads; ``agency_code`` only when no agency is given.
_CANDIDATE_COLUMNS = ("comment_id", "docket_id", "agency_code", "attachments_json", "text_extraction_status")


def _pending(status: str | None, overwrite: bool) -> bool:
    """Whether a row may be filled: no status yet, or with ``overwrite`` a previous derived fill.

    Rows the PDF path filled (``ok``, ``empty``, ``encrypted``, ``error``) are never
    candidates: Spicy Regs' own extraction is not replaced by Mirrulations'.
    """
    return status is None or status == "" or (overwrite and status == DERIVED_STATUS)


def _derived_text_updates(
    df: pl.DataFrame,
    *,
    agency: str | None,
    resource_factory: ResourceFactory,
    limit: int | None,
    max_workers: int,
    overwrite: bool,
    updates_path: Path,
    discover_from_derived: bool = False,
    originals: MirrulationsOriginals | None = None,
) -> dict[str, int]:
    """Fetch derived-data text for a frame's candidate comments into ``updates_path``.

    Filled rows stream to ``updates_path`` as a ``(comment_id, _new_text,
    _new_status, _new_pdf_results)`` Parquet file while dockets are still being
    fetched, so no run holds every fetched text; the file is written only when
    some comment was selected. Returns the stats. This is the shared core of both
    write paths: the published-Parquet path joins the file back onto the whole
    frame; the catalog path upserts exactly its rows.

    By default only attachment-bearing comments (``attachments_json`` truthy)
    are candidates. When ``discover_from_derived`` is set, that gate is
    dropped — every comment without a ``text_extraction_status`` is a
    candidate, and the per-docket derived-data listing (via
    :meth:`~spicy_regs.sources.derived_text.DerivedCommentText.fill_for`)
    is what actually decides whether extracted text exists. This is how rows
    ingested before ``attachments_json`` was recorded get found at all. Rows
    that already have a ``text_extraction_status`` are skipped either way, so
    repeated runs are incremental; ``overwrite`` re-fills only rows already
    ``derived`` (:func:`_pending`). ``agency``
    overrides the per-row ``agency_code`` (the Hive partitions don't carry
    that column); when ``None`` it is read from the frame. Work is grouped by
    docket, then comments fan out across ``max_workers`` with one shared
    listing per docket, including a single large docket. A refused listing counts its comments as ``failed``,
    never ``missing``, and leaves them pending; an access refusal ends the run.
    """
    select_cols = [c for c in _CANDIDATE_COLUMNS if agency is None or c != "agency_code"]
    candidates = df.select(select_cols).unique(subset="comment_id", keep="first", maintain_order=True)

    # Group candidate comment ids by (agency, docket) so each docket's
    # derived-data prefix is listed exactly once, honoring the row budget.
    work_by_docket: dict[tuple[str, str], list[str]] = {}
    selected = 0
    for row in candidates.iter_rows(named=True):
        if limit is not None and selected >= limit:
            break
        comment_id = row["comment_id"]
        if comment_id is None:
            continue
        if not discover_from_derived and not row["attachments_json"]:
            continue
        if not _pending(row["text_extraction_status"], overwrite):
            continue
        row_agency = agency or row.get("agency_code")
        docket_id = row["docket_id"]
        if not (row_agency and docket_id):
            continue
        work_by_docket.setdefault((row_agency, docket_id), []).append(comment_id)
        selected += 1

    stats = text_update_stats() | {"selected": selected}
    if not work_by_docket:
        logger.info("No comments to backfill from derived-data")
        return stats

    logger.info(
        "Backfilling {} comments across {} dockets from derived-data ({} workers)...",
        selected,
        len(work_by_docket),
        max_workers,
    )

    records = (
        {"agency_code": docket_agency, "docket_id": docket_id, "comment_id": comment_id}
        for (docket_agency, docket_id), comment_ids in work_by_docket.items()
        for comment_id in comment_ids
    )
    with DerivedTextPool(
        resource_factory, max_workers=max_workers,
        capture=originals.retain_attachment if originals is not None else None,
        on_fill=originals.expect_fill if originals is not None else None,
    ) as pool:
        stats = write_text_updates(pool.map(records), updates_path)
    if originals is not None:
        originals.commit()  # Before publishing any row that cites these attachments.

    logger.info(
        "Backfill: {} derived, {} missing, {} failed ({} refused dockets)",
        stats["derived"],
        stats["missing"],
        stats["failed"],
        stats["failed_dockets"],
    )
    return stats


def enrich_comments_with_derived_text(
    df: pl.DataFrame,
    *,
    agency: str | None = None,
    resource_factory: ResourceFactory = mirrulations.s3_resource,
    limit: int | None = None,
    max_workers: int = 8,
    overwrite: bool = False,
    discover_from_derived: bool = False,
) -> tuple[pl.DataFrame, dict[str, int]]:
    """Fill ``text_content`` / ``text_extraction_status`` / provenance on an in-memory comments frame.

    Fetch derived text for the frame's candidates (:func:`_derived_text_updates`)
    and join it back onto the whole frame, returning the enriched frame and
    stats. See ``discover_from_derived`` there for the opt-in mode that finds
    legacy rows with no ``attachments_json``. Files go through
    :func:`_backfill_file`, which never holds the frame or the texts in memory.
    """
    df = with_text_columns(df)
    with TemporaryDirectory(prefix="derived-text-") as staging:
        updates = Path(staging) / "updates.parquet"
        stats = _derived_text_updates(
            df,
            agency=agency,
            resource_factory=resource_factory,
            limit=limit,
            max_workers=max_workers,
            overwrite=overwrite,
            updates_path=updates,
            discover_from_derived=discover_from_derived,
        )
        if not stats["derived"]:
            return df, stats
        return apply_text_updates(df, pl.read_parquet(updates), "comment_id"), stats


def _backfill_file(
    path: Path,
    *,
    evidence_dir: Path,
    agency: str | None,
    resource_factory: ResourceFactory,
    limit: int | None,
    max_workers: int,
    overwrite: bool,
    discover_from_derived: bool = False,
    publish_originals: bool = False,
) -> dict[str, int]:
    """Enrich one published Parquet file in place, writing only when a row was filled.

    Only the candidate columns are read into memory. Fills stream to a staging
    file beside ``path``, and the join onto the file streams to a sibling that
    replaces it, so neither the texts nor the table are held whole.
    """
    present = pl.read_parquet_schema(path)
    candidates = pl.read_parquet(path, columns=[c for c in _CANDIDATE_COLUMNS if c in present])
    with TemporaryDirectory(dir=path.parent, prefix=".derived-text-") as staging:
        updates = Path(staging) / "updates.parquet"
        with MirrulationsOriginals(evidence_dir, mirrulations.BUCKET, publish=publish_originals) as originals:
            stats = _derived_text_updates(
                with_text_columns(candidates),
                agency=agency,
                resource_factory=resource_factory,
                limit=limit,
                max_workers=max_workers,
                overwrite=overwrite,
                updates_path=updates,
                discover_from_derived=discover_from_derived,
                originals=originals,
            )
        if stats["derived"]:
            enriched = Path(staging) / path.name
            frame = with_text_columns(pl.scan_parquet(path))
            joined = apply_text_updates(frame, pl.scan_parquet(updates), "comment_id")
            writer: BufferedParquetWriter | None = None
            try:
                for chunk in joined.collect_batches(engine="streaming", maintain_order=True):
                    if chunk.is_empty():
                        continue
                    table = chunk.to_arrow()
                    if writer is None:
                        writer = BufferedParquetWriter(enriched, table.schema, compression="zstd")
                    writer.write_table(table)
            finally:
                if writer is not None:
                    writer.close()
            if writer is None:
                empty_df = joined.collect()
                assert isinstance(empty_df, pl.DataFrame)
                write_table(empty_df.to_arrow(), enriched, compression="zstd")
            enriched.replace(path)
            logger.info("Wrote {} ({} filled)", path, stats["derived"])
    return stats


def backfill_comments_parquet(
    comments_path: Path,
    *,
    resource_factory: ResourceFactory = mirrulations.s3_resource,
    limit: int | None = None,
    max_workers: int = 8,
    overwrite: bool = False,
    discover_from_derived: bool = False,
    publish_originals: bool = False,
) -> dict[str, int]:
    """Backfill the monolithic ``comments.parquet`` (carries ``agency_code``)."""
    if not comments_path.exists():
        raise FileNotFoundError(f"{comments_path} not found; download or build the dataset first")
    return _backfill_file(
        comments_path,
        evidence_dir=comments_path.parent,
        agency=None,
        resource_factory=resource_factory,
        limit=limit,
        max_workers=max_workers,
        overwrite=overwrite,
        discover_from_derived=discover_from_derived,
        publish_originals=publish_originals,
    )


def backfill_comment_partitions(
    partition_dir: Path,
    *,
    resource_factory: ResourceFactory = mirrulations.s3_resource,
    limit: int | None = None,
    max_workers: int = 8,
    overwrite: bool = False,
    discover_from_derived: bool = False,
    publish_originals: bool = False,
) -> tuple[dict[str, int], list[Path]]:
    """Backfill every ``agency_code=*/*.parquet`` partition; agency comes from the path.

    Returns the aggregate stats and the list of partition files that were
    actually modified (so a caller can upload only those to R2). ``limit`` (if
    given) is the total comment budget across all partitions.
    """
    parts = sorted(partition_dir.glob("agency_code=*/*.parquet"))
    if not parts:
        raise FileNotFoundError(f"No comment partitions found under {partition_dir}")

    totals = text_update_stats()
    changed: list[Path] = []
    remaining = limit
    for part in parts:
        if remaining is not None and remaining <= 0:
            logger.info("Reached --limit budget; {} partitions left unprocessed", len(parts) - parts.index(part))
            break
        match = _AGENCY_DIR_RE.search(str(part.parent))
        if not match:
            logger.warning("Skipping {} — no agency_code in path", part)
            continue
        stats = _backfill_file(
            part,
            evidence_dir=partition_dir.parent,
            agency=match.group(1),
            resource_factory=resource_factory,
            limit=remaining,
            max_workers=max_workers,
            overwrite=overwrite,
            discover_from_derived=discover_from_derived,
            publish_originals=publish_originals,
        )
        for key, value in stats.items():
            totals[key] += value
        if stats["derived"]:
            changed.append(part)
        if remaining is not None:
            remaining -= stats["selected"]

    logger.info("Backfill totals: {} (changed {} partitions)", totals, len(changed))
    return totals, changed


def _backfill_agency_in_catalog(
    con,
    record_type: RecordType,
    agency: str,
    *,
    resource_factory: ResourceFactory = mirrulations.s3_resource,
    limit: int | None = None,
    max_workers: int = 8,
    overwrite: bool = False,
    discover_from_derived: bool = False,
    comment_ids: frozenset[str] | None = None,
    originals: MirrulationsOriginals | None = None,
) -> dict[str, int]:
    """Fill + upsert one agency's candidate comments in the attached catalog.

    Selects the agency's candidate rows from the catalog table (by default,
    attachment-bearing with no ``text_extraction_status``, or already ``derived``
    with ``overwrite``;
    with ``discover_from_derived`` the ``attachments_json`` requirement is
    dropped so legacy rows ingested before that column existed are candidates
    too — see :func:`_derived_text_updates`), fetches derived text, and upserts
    the filled rows back with the same per-agency DELETE+INSERT idiom as
    :func:`spicy_regs.sources.iceberg._merge` (Iceberg has no ``MERGE INTO`` in
    DuckDB). Scoping every statement to one agency keeps it off the whole
    tens-of-millions-row table. ``con`` is the catalog connection (injected so
    this is testable against a local DuckDB attached under the ``reg_catalog``
    alias). Returns fill stats.
    """
    from spicy_regs.sources import iceberg

    from spicy_regs.sources.regulatory_catalog import processing_table

    ag = iceberg._sql_str(agency)
    tbl = processing_table(con, record_type, where=f"agency_code = '{ag}'")
    rederive = f" OR text_extraction_status = '{DERIVED_STATUS}'" if overwrite else ""
    status_filter = f"AND (text_extraction_status IS NULL OR text_extraction_status = ''{rederive})"
    attachment_filter = (
        "" if discover_from_derived else "AND attachments_json IS NOT NULL AND TRIM(attachments_json) NOT IN ('', '[]')"
    )
    # A targeted refill (decision 41's fallen-back attachments) names its comments instead of a whole agency.
    id_filter = ("AND comment_id IN (" + ", ".join(f"'{iceberg._sql_str(c)}'" for c in sorted(comment_ids)) + ")"
                 if comment_ids else "")
    limit_sql = f" LIMIT {int(limit)}" if limit is not None else ""
    candidates = con.execute(
        f"""
        SELECT comment_id, docket_id, agency_code, attachments_json, text_extraction_status
        FROM {tbl}
        WHERE agency_code = '{ag}'
          {attachment_filter}
          {status_filter}
          {id_filter}
        {limit_sql}
        """
    ).pl()
    if candidates.is_empty():
        return text_update_stats()

    with TemporaryDirectory(prefix="derived-text-") as staging:
        updates = Path(staging) / "updates.parquet"
        stats = _derived_text_updates(
            candidates,
            agency=agency,
            resource_factory=resource_factory,
            limit=limit,
            max_workers=max_workers,
            overwrite=overwrite,
            updates_path=updates,
            discover_from_derived=discover_from_derived,
            originals=originals,
        )
        if not stats["derived"]:
            return stats
        # Durable per-agency upsert into the catalog, read from the staged file. The
        # shared helper builds the replacement rows in a self-contained temp table
        # before the INSERT — a rule that matters on the R2 Data Catalog (see
        # iceberg.upsert_comment_text / PR #117). Staged rows always carry text,
        # status and provenance, so the helper's COALESCE is a direct assignment here.
        iceberg.upsert_comment_text(con, record_type, agency, updates)

    logger.info(
        "catalog[{}]: upserted {} derived row(s) ({} missing, {} failed)",
        agency,
        stats["derived"],
        stats["missing"],
        stats["failed"],
    )
    return stats


def backfill_comments_catalog(
    record_type: RecordType,
    *,
    agencies: list[str] | None = None,
    output_dir: Path = Path("output"),
    resource_factory: ResourceFactory = mirrulations.s3_resource,
    limit: int | None = None,
    max_workers: int = 8,
    overwrite: bool = False,
    discover_from_derived: bool = False,
    comment_ids: frozenset[str] | None = None,
) -> dict[str, int]:
    """Backfill ``text_content`` directly in the R2 Data Catalog (durable path).

    Iterates agencies (all in the table, or the given subset) and upserts each
    one's filled rows via :func:`_backfill_agency_in_catalog`, honoring a global
    ``limit`` budget. Writing the catalog — the system of record — means the fill
    survives the daily ``publish-comments-mirror`` regeneration (a mirror-only
    backfill does not). Run ``publish-comments-mirror`` afterwards to surface it
    in the public read files. Returns aggregate stats.
    """
    from spicy_regs.sources import iceberg

    con = iceberg._connect_for_table(record_type)
    try:
        tbl = iceberg._qualified(record_type)
        if agencies:
            agency_list = [a.strip().upper() for a in agencies if a.strip()]
        else:
            agency_list = [
                r[0]
                for r in con.execute(
                    f"SELECT DISTINCT agency_code FROM {tbl} WHERE agency_code IS NOT NULL ORDER BY 1"
                ).fetchall()
            ]

        with MirrulationsOriginals(output_dir, mirrulations.BUCKET, publish=True) as originals:
            totals = text_update_stats()
            remaining = limit
            for agency in agency_list:
                if remaining is not None and remaining <= 0:
                    logger.info("Reached --limit budget; {} agency bucket(s) left unprocessed", len(agency_list))
                    break
                stats = _backfill_agency_in_catalog(
                    con,
                    record_type,
                    agency,
                    resource_factory=resource_factory,
                    limit=remaining,
                    max_workers=max_workers,
                    overwrite=overwrite,
                    discover_from_derived=discover_from_derived,
                    comment_ids=comment_ids,
                    originals=originals,
                )
                for key, value in stats.items():
                    totals[key] += value
                if remaining is not None:
                    remaining -= stats["selected"]

        logger.info("Catalog backfill totals: {} across {} agency bucket(s)", totals, len(agency_list))
        logger.info("Next: run publish-comments-mirror so the filled text reaches the public read mirror.")
        return totals
    finally:
        con.close()


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Backfill comment text_content from Mirrulations derived-data extracted text."
    )
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--limit", type=int, default=None, help="Max comments to backfill this run")
    parser.add_argument(
        "--max-workers", type=int, default=8, help="Comments fetched at once, bounded to 16 workers"
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Also re-fill rows already marked derived; rows the PDF path filled are never replaced",
    )
    parser.add_argument(
        "--use-iceberg",
        action="store_true",
        help="Backfill directly in the R2 Data Catalog (durable; survives the mirror republish). "
        "Needs R2_CATALOG_* credentials. Run publish-comments-mirror afterwards.",
    )
    parser.add_argument(
        "--agency",
        default=None,
        help="Comma-separated agency codes to limit the --use-iceberg backfill (default: all)",
    )
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Published-Parquet path only: upload changed partitions + index to R2 (needs credentials)",
    )
    parser.add_argument(
        "--discover-from-derived",
        action="store_true",
        help="Find candidates by text_extraction_status alone, dropping the attachments_json "
        "requirement — catches comments ingested before that column was populated. The "
        "derived-data listing itself decides whether extracted text exists. More expensive "
        "(every docket in scope gets listed); scope with --agency/--limit.",
    )
    parser.add_argument(
        "--comment-ids",
        default=None,
        help="Comma-separated comment ids: with --use-iceberg and --agency, only these are candidates "
        "(add --overwrite to re-fill rows already derived)",
    )
    args = parser.parse_args()
    comment_ids = frozenset(c.strip() for c in args.comment_ids.split(",") if c.strip()) if args.comment_ids else None
    if comment_ids and not (args.use_iceberg and args.agency):
        parser.error("--comment-ids needs --use-iceberg and --agency (the agencies those comments belong to)")

    # Durable path: write the catalog (the system of record the mirror is
    # regenerated from). The published-Parquet paths below are not durable under
    # the live Iceberg pipeline — the next publish-comments-mirror overwrites them.
    if args.use_iceberg:
        from spicy_regs.schemas.regulations import RECORD_TYPES

        agencies = [a for a in args.agency.split(",")] if args.agency else None
        stats = backfill_comments_catalog(
            RECORD_TYPES["comments"],
            agencies=agencies,
            output_dir=args.output_dir,
            limit=args.limit,
            max_workers=args.max_workers,
            overwrite=args.overwrite,
            discover_from_derived=args.discover_from_derived,
            comment_ids=comment_ids,
        )
        _exit_on_failures(stats)
        return

    # Prefer the Hive-partitioned layout, fall back to the monolithic file.
    partition_dir = args.output_dir / "comments" / "agency"
    if partition_dir.exists():
        stats, changed = backfill_comment_partitions(
            partition_dir,
            limit=args.limit,
            max_workers=args.max_workers,
            overwrite=args.overwrite,
            discover_from_derived=args.discover_from_derived,
            publish_originals=args.upload,
        )
        if args.upload and changed:
            from spicy_regs.sources.r2 import upload_comment_partitions

            upload_comment_partitions(args.output_dir, changed)
    else:
        stats = backfill_comments_parquet(
            args.output_dir / "comments.parquet",
            limit=args.limit,
            max_workers=args.max_workers,
            overwrite=args.overwrite,
            discover_from_derived=args.discover_from_derived,
            publish_originals=args.upload,
        )
        if args.upload:
            from spicy_regs.sources.r2 import upload_file

            upload_file(args.output_dir / "comments.parquet")
    _exit_on_failures(stats)


def _exit_on_failures(stats: dict[str, int]) -> None:
    """Fail the command, after its fills are written, when a docket listing was refused or a fetch failed."""
    if stats["failed"]:
        raise SystemExit(
            f"{stats['failed']} comment(s) left pending after a failed fetch or listing "
            f"({stats['failed_dockets']} docket listing(s) refused)"
        )


if __name__ == "__main__":
    main()
