"""Source links for the native bill tables, independent of historical receipt schemas."""

from contextlib import ExitStack
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.etl_bulk import bulk_connection
from spicy_regs.processing_checkpoints import open_checkpoint_file, resolve_checkpoint_path, sidecar_key

POINTER = pa.field("source_sha256", pa.string())

# Each sentence describes the source of that row. For an estimate found in the
# feed, the bill XML used for its report citations remains separate evidence.
DESCRIPTIONS = {
    "congress_bills": "SHA-256 of the retained bill status, list, or detail source verified for this bill record.",
    "bill_versions": "SHA-256 of the retained printing body or its GovInfo ZIP. For a listing-only version, this points to the retained bill status XML that lists the printing.",
    "bill_sections": "SHA-256 of the retained printing body or its GovInfo ZIP used to produce this section.",
    "bill_cosponsors": "SHA-256 of the retained source that records the cosponsor and the listed sponsorship details.",
    "bill_actions": "SHA-256 of the retained bill status or Congress.gov action source verified for this action.",
    "bill_committee_activities": "SHA-256 of the retained bill status source that records this committee activity.",
    "bill_committees": "SHA-256 of the retained bill status source that records this bill's committee involvement.",
    "bill_publisher_summaries": "SHA-256 of the retained bill status or Congress.gov summary source verified for this publisher summary.",
    "cbo_cost_estimates": "SHA-256 of the retained CBO feed or bill status source that records the estimate. A feed-sourced estimate may use separate bill XML evidence for its report citations.",
    "cbo_feed_items": "SHA-256 of the retained CBO feed that contains this item.",
    "bill_vote_references": "SHA-256 of the retained legislative action source that names the roll call.",
}

# The public values alone can stay the same when the acquisition route changes.
# These builder-only fields distinguish the source in that case.
_SOURCE_CHECKPOINTS = {
    "congress_bills": ("url", "url_source"),
    "bill_versions": ("source", "sha256", "requested_url", "resolved_url"),
    "bill_cosponsors": ("input_sha256", "source_path", "source_xml"),
    "bill_publisher_summaries": ("source_page_sha256",),
    "cbo_cost_estimates": ("source", "url"),
    "cbo_feed_items": ("feed_url",),
    "bill_vote_references": ("url",),
}
_BATCH = 32_000


def published_schema_matches(dataset: str, selected: pa.Schema, base: pa.Schema) -> bool:
    return selected.equals(base) or (dataset in DESCRIPTIONS and selected.equals(base.append(POINTER)))


def _checkpoint_sources(
    path: Path, file: pq.ParquetFile, fields: tuple[str, ...], *, checkpoint_path: Path | None = None
) -> Path | pa.Table:
    """Validate checkpoint parity and return its on-disk path (preferred for DuckDB scan) or legacy Arrow table."""
    try:
        resolved = resolve_checkpoint_path(file, source_path=path, checkpoint_path=checkpoint_path)
    except ValueError as error:
        if "missing its processing checkpoint" in str(error):
            raise ValueError("Selected bill source pointer is missing its processing checkpoint") from None
        raise
    if resolved is not None:
        with pq.ParquetFile(resolved) as checkpoint:
            if checkpoint.metadata.num_rows != file.metadata.num_rows or any(
                name not in checkpoint.schema_arrow.names for name in fields
            ):
                raise ValueError("Selected bill source pointer does not match its processing checkpoint")
        return resolved
    with open_checkpoint_file(file, source_path=path, checkpoint_path=checkpoint_path) as checkpoint:
        if checkpoint.metadata.num_rows != file.metadata.num_rows or any(
            name not in checkpoint.schema_arrow.names for name in fields
        ):
            raise ValueError("Selected bill source pointer does not match its processing checkpoint")
        data = checkpoint.read(columns=list(fields))
    return data.append_column("member_row", pa.array(range(data.num_rows), type=pa.int64()))


def _source_matches(
    dataset,
    source,
    prior,
    current_file,
    selected_file,
    *,
    checkpoint: Path | None = None,
    prior_checkpoint: Path | None = None,
):
    """Yield source links ordered by row ordinal, with no assignment by identity alone."""
    columns = current_file.schema_arrow.names
    on_row = " AND ".join(f'c."{name}" IS NOT DISTINCT FROM p."{name}"' for name in columns)
    with bulk_connection(directory=source.parent) as (con, _):
        if con.execute(
            "SELECT 1 FROM read_parquet(?) WHERE source_sha256 IS NOT NULL "
            "AND NOT regexp_full_match(source_sha256, 'sha256:[0-9a-f]{64}') LIMIT 1",
            [str(prior)],
        ).fetchone():
            raise ValueError(f"{dataset}: invalid selected source_sha256")
        current_rows = "SELECT * FROM read_parquet(?, file_row_number=true)"
        prior_rows = current_rows + " WHERE source_sha256 IS NOT NULL"
        params: list[str] = [str(source), str(prior)]
        materialize = ""
        if fields := _SOURCE_CHECKPOINTS.get(dataset):
            materialize = "MATERIALIZED"
            cur_cp = _checkpoint_sources(source, current_file, fields, checkpoint_path=checkpoint)
            pri_cp = _checkpoint_sources(prior, selected_file, fields, checkpoint_path=prior_checkpoint)
            # Attach each checkpoint by ordinal before comparing the two populations.
            # A four-way join can pair millions of unrelated rows that share a source URL.
            source_columns = ", ".join(f's."{name}" AS checkpoint_{i}' for i, name in enumerate(fields))
            params = []
            if isinstance(cur_cp, Path):
                current_rows = (
                    f"SELECT r.*, {source_columns} FROM read_parquet(?, file_row_number=true) r "
                    "JOIN read_parquet(?, file_row_number=true) s ON s.file_row_number = r.file_row_number"
                )
                params.extend([str(source), str(cur_cp)])
            else:
                con.register("current_source", cur_cp)
                current_rows = (
                    f"SELECT r.*, {source_columns} FROM read_parquet(?, file_row_number=true) r "
                    "JOIN current_source s ON s.member_row = r.file_row_number"
                )
                params.append(str(source))
            if isinstance(pri_cp, Path):
                prior_rows = (
                    f"SELECT r.*, {source_columns} FROM read_parquet(?, file_row_number=true) r "
                    "JOIN read_parquet(?, file_row_number=true) s ON s.file_row_number = r.file_row_number "
                    "WHERE r.source_sha256 IS NOT NULL"
                )
                params.extend([str(prior), str(pri_cp)])
            else:
                con.register("prior_source", pri_cp)
                prior_rows = (
                    f"SELECT r.*, {source_columns} FROM read_parquet(?, file_row_number=true) r "
                    "JOIN prior_source s ON s.member_row = r.file_row_number "
                    "WHERE r.source_sha256 IS NOT NULL"
                )
                params.append(str(prior))
            on_row += "".join(
                f" AND c.checkpoint_{i} IS NOT DISTINCT FROM p.checkpoint_{i}" for i in range(len(fields))
            )
        con.execute(
            f"WITH current_rows AS {materialize} ({current_rows}), prior_rows AS {materialize} ({prior_rows}) "
            f"SELECT c.file_row_number, p.source_sha256 FROM current_rows c JOIN prior_rows p ON {on_row} "
            "ORDER BY c.file_row_number",
            params,
        )
        while rows := con.fetchmany(_BATCH):
            yield from rows


def write_pointers(
    dataset: str,
    source: Path,
    target: Path,
    *,
    prior: Path | None = None,
    checkpoint: Path | None = None,
    prior_checkpoint: Path | None = None,
) -> None:
    """Add nullable pointers and carry only links whose full native row and source details still agree."""
    staged = target.with_name(f".{target.name}.pointers.partial")
    try:
        with ExitStack() as stack:
            current = stack.enter_context(pq.ParquetFile(source))
            schema = current.schema_arrow.append(POINTER)
            matches = iter(())
            if prior is not None:
                selected = stack.enter_context(pq.ParquetFile(prior))
                if not published_schema_matches(dataset, selected.schema_arrow, current.schema_arrow):
                    raise ValueError(f"{dataset}: selected source pointer member has unexpected columns")
                if POINTER.name in selected.schema_arrow.names:
                    matches = _source_matches(
                        dataset,
                        source,
                        prior,
                        current,
                        selected,
                        checkpoint=checkpoint,
                        prior_checkpoint=prior_checkpoint,
                    )
                    stack.callback(matches.close)
            writer = stack.enter_context(ParquetWriter(staged, schema, compression="zstd"))
            metadata = {
                key: value for key, value in (current.metadata.metadata or {}).items() if key != b"ARROW:schema"
            }
            if metadata:
                writer.add_key_value_metadata(metadata)
            start = 0
            match = next(matches, None)
            for batch in current.iter_batches(batch_size=_BATCH):
                end = start + batch.num_rows
                pointers = [None] * batch.num_rows
                while match is not None and match[0] < end:
                    row, pointer = match
                    if row < start or pointers[row - start] is not None:
                        raise ValueError(f"{dataset}: multiple selected source rows match one native row")
                    pointers[row - start] = pointer
                    match = next(matches, None)
                writer.write_batch(batch.append_column(POINTER, pa.array(pointers, type=POINTER.type)))
                start = end
            if match is not None:
                raise ValueError(f"{dataset}: selected source pointer has no matching native row")
        staged.replace(target)
    finally:
        staged.unlink(missing_ok=True)


def retain_pointers(
    dataset: str,
    target: Path,
    subjects: tuple[Path, ...],
    *,
    prior_checkpoints: tuple[Path, ...] = (),
) -> None:
    """Apply admitted selected links to a freshly mapped table before file outcomes pin its members."""
    if prior_checkpoints and len(prior_checkpoints) != len(subjects):
        raise ValueError(f"{dataset}: selected checkpoint member count differs from subject member count")
    if target.is_file():
        if len(subjects) > 1:
            raise ValueError(f"{dataset}: expected one selected native member")
        write_pointers(
            dataset,
            target,
            target,
            prior=subjects[0] if subjects else None,
            prior_checkpoint=prior_checkpoints[0] if prior_checkpoints else None,
        )
        return
    prior_members = {path.relative_to(path.parent.parent): path for path in subjects}
    if len(prior_members) != len(subjects):
        raise ValueError(f"{dataset}: duplicate selected native member path")
    prior_cp_map = (
        {
            subj.relative_to(subj.parent.parent): cp
            for subj, cp in zip(subjects, prior_checkpoints, strict=True)
        }
        if prior_checkpoints
        else {}
    )
    for member in sorted(target.rglob("*.parquet")):
        rel = member.relative_to(target)
        candidate_cp = target.parent / sidecar_key(f"{dataset}/{rel.as_posix()}")
        write_pointers(
            dataset,
            member,
            member,
            prior=prior_members.get(rel),
            checkpoint=candidate_cp if (candidate_cp.exists() or candidate_cp.is_symlink()) else None,
            prior_checkpoint=prior_cp_map.get(rel),
        )
