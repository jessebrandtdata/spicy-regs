"""Seal the comments mirror and its aggregate index as one generation.

:func:`build_comments_generation` is the route: no ETL receipts since ss-juz8. The remote staging and prepared
publication below belong to the one-shot v1 promotion of 2026-10-10, which published receipts; the mirror refuses
that route now, and they go with it once a receipts-free publication has run.
"""

from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import pyarrow.parquet as pq
import pyarrow as pa

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.duckdb_settings import ExportResources
from spicy_regs.etl_receipts import ReceiptContext
from spicy_regs.generations import build_generation
from spicy_regs.transforms.regulations_receipts import policy


def _index_records(path, generation_id, witness):
    ordinal = 0
    with pq.ParquetFile(path) as source:
        for batch in source.iter_batches(batch_size=2000):
            for row in batch.to_pylist():
                yield row, ReceiptContext(generation_id, str(ordinal), "comments-index/1", [witness])
                ordinal += 1


def _matched_subject_batches(parquet, paired, schema, batch_size):
    """Repack preserved rows only after exact ordered agreement with receipt input.

    The declared/readback schema check precedes this safe cast; the cast only
    restores the serializer's structural LIST child names. Alignment handles
    receipt-only attempts and different input row-group boundaries.
    """
    batches = iter(parquet.iter_batches(batch_size=batch_size, use_threads=False))
    held, offset = None, 0
    for subject, receipt in paired:
        if subject is None:
            yield subject, receipt
            continue
        parts, remaining = [], subject.num_rows
        while remaining:
            if held is None or offset == held.num_rows:
                held, offset = next(batches, None), 0
                if held is None:
                    raise ValueError("Retained Comments subject ended before receipt input")
            count = min(remaining, held.num_rows - offset)
            parts.append(held.slice(offset, count))
            offset += count
            remaining -= count
        restored = pa.Table.from_batches(parts).cast(schema, safe=True)
        if not restored.equals(subject, check_metadata=True):
            raise ValueError("Retained Comments values or order differ from receipt input")
        yield restored, receipt
    if (held is not None and offset != held.num_rows) or next(batches, None) is not None:
        raise ValueError("Retained Comments subject has extra rows")


def stage_comments_remote(records, current, *, failures, generation_id, snapshot,
                          output_dir, client, bucket, staging_prefix, max_bytes,
                          previous_url, batch_size=128, retained_subject=None,
                          retained_subject_sha256=None, on_subject=None, on_member=None):
    """Write both large members from one input pass, retaining only narrow index scratch.

    Returned upload receipts remain unpublished and require full generation
    admission. The same splitter, history inheritance, index builder and
    predecessor checks serve local and remote output.
    """
    from spicy_regs.etl_receipts import RECEIPT_SCHEMA, _dataset_batches
    from spicy_regs.sources.remote_parquet import (
        ParquetUpload, StoredParquet, remote_parquet_writer, open_pinned_s3, parquet_schema,
    )
    from spicy_regs.sources.iceberg import _build_comments_index
    from spicy_regs.schemas.regulations import RECORD_TYPES
    from spicy_regs.pipelines.comments_mirror import validate_export

    if not staging_prefix or staging_prefix != staging_prefix.strip("/"):
        raise ValueError("Remote Comments needs an explicit attempt staging prefix")
    reuse_subject = retained_subject_sha256 is not None
    existing = client.list_objects_v2(Bucket=bucket, Prefix=staging_prefix + "/", MaxKeys=2)
    if reuse_subject:
        if (retained_subject is None or not isinstance(retained_subject_sha256, str)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", retained_subject_sha256)
                or retained_subject["key"] != staging_prefix + "/comments.parquet"
                or not 0 < retained_subject["byte_size"] <= max_bytes
                or existing.get("IsTruncated")
                or [item["Key"] for item in existing.get("Contents", [])] != [retained_subject["key"]]
                or client.list_multipart_uploads(
                    Bucket=bucket, Prefix=staging_prefix + "/", MaxUploads=1).get("Uploads")):
            raise ValueError("Known-digest recovery needs exactly its completed subject and no other outputs")
    elif existing.get("Contents") or existing.get("IsTruncated"):
        raise ValueError("Remote Comments needs a new, empty attempt staging prefix")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="comments-validation-", dir=output_dir) as temporary, ExitStack() as preparation:
        scratch = Path(temporary)
        candidate_path = scratch / "candidate.parquet"
        columns = ("comment_id", "agency_code", "docket_id", "posted_date")
        schema = pa.schema([current.subject_schema.field(name) for name in columns])
        receipt_upload = preparation.enter_context(remote_parquet_writer(
            client=client, bucket=bucket, key=staging_prefix + "/etl_receipts.parquet",
            schema=RECEIPT_SCHEMA, max_bytes=max_bytes))
        with ExitStack() as subject_output, \
                ParquetWriter(candidate_path, schema, compression="zstd") as projection_writer:
            projection = ParquetUpload(projection_writer, schema)
            if not reuse_subject:
                subject_upload = subject_output.enter_context(remote_parquet_writer(
                    client=client, bucket=bucket, key=staging_prefix + "/comments.parquet",
                    schema=current.subject_schema, max_bytes=max_bytes))
            with ExitStack() as inputs:
                paired = _dataset_batches(records, current, failures=failures, batch_size=batch_size)
                if retained_subject is not None:
                    head = client.head_object(Bucket=bucket, Key=retained_subject["key"])
                    if (head.get("ETag") != retained_subject["etag"]
                            or head.get("ContentLength") != retained_subject["byte_size"]):
                        raise ValueError("Retained Comments subject version changed")
                    stream = inputs.enter_context(open_pinned_s3(
                        client=client, bucket=bucket, key=retained_subject["key"],
                        etag=retained_subject["etag"]))
                    parquet = inputs.enter_context(pq.ParquetFile(stream))
                    if (not parquet.schema_arrow.equals(parquet_schema(current.subject_schema), check_metadata=True)
                            or parquet.metadata.num_rows != retained_subject["rows"]):
                        raise ValueError("Retained Comments schema or population differs")
                    paired = _matched_subject_batches(parquet, paired, current.subject_schema, batch_size)
                for subject, receipt in paired:
                    if subject is not None:
                        if not reuse_subject:
                            subject_upload.write(subject)
                        # Retained rows have already passed exact ordered comparison.
                        # Share their arrays and coalesce the small replay batches.
                        projection.write(pa.Table.from_arrays([subject[name] for name in columns], schema=schema))
                    receipt_upload.write(receipt)
                if retained_subject is not None:
                    head = client.head_object(Bucket=bucket, Key=retained_subject["key"])
                    if (head.get("ETag") != retained_subject["etag"]
                            or head.get("ContentLength") != retained_subject["byte_size"]):
                        raise ValueError("Retained Comments subject changed during receipt reconstruction")
            if retained_subject is not None:
                # Release the old, potentially large footer before index work.
                del parquet, stream
            del paired
            projection.flush()
        if reuse_subject:
            assert retained_subject is not None  # Validated before staging any output.
            subject = StoredParquet(**retained_subject, sha256=retained_subject_sha256)
        else:
            subject = subject_upload.stored
        assert subject is not None
        if on_subject is not None:
            on_subject(subject)
        if on_member is not None:
            on_member(subject)
        # Keep the staged schema/footer checks without rereading the remote body.
        # Complete generation admission still independently decodes every page.
        with open_pinned_s3(client=client, bucket=bucket, key=subject.key, etag=subject.etag) as stream, \
                pq.ParquetFile(stream) as parquet:
            if not parquet.schema_arrow.equals(parquet_schema(current.subject_schema), check_metadata=True):
                raise ValueError("Staged Comments schema differs")
            if projection.rows != subject.rows or projection.rows != parquet.metadata.num_rows:
                raise ValueError("Staged Comments and index-input populations differ")

        with duckdb.connect() as con:
            ExportResources().configure(con, scratch / "index-spill")
            con.from_parquet(str(candidate_path)).create_view("candidate")
            _build_comments_index(con, RECORD_TYPES["comments"], output_dir,
                                  source_sql="SELECT * FROM candidate")
        index_policy = policy("comments_index")
        witness = {"source_id": "comments", "source_uri": None, "sha256": subject.sha256,
                   "locator": json.dumps(snapshot, sort_keys=True), "body_version": generation_id}
        with remote_parquet_writer(client=client, bucket=bucket, key=staging_prefix + "/comments_index.parquet",
                                   schema=index_policy.subject_schema, max_bytes=max_bytes) as index_upload:
            for index, receipt in _dataset_batches(
                    _index_records(output_dir / "comments_index.parquet", generation_id, witness),
                    index_policy, batch_size=2000):
                assert index is not None
                index_upload.write(index)
                receipt_upload.write(receipt)
        assert index_upload.stored is not None
        if on_member is not None:
            on_member(index_upload.stored)
        # Close the receipts while retaining the projection for the checks below.
        # ExitStack also retains ordinary abort behavior if earlier work fails.
        preparation.close()
        assert receipt_upload.stored is not None
        if on_member is not None:
            on_member(receipt_upload.stored)

        def candidates(con):
            con.from_parquet(str(candidate_path)).create_view("candidate")
            con.from_parquet(str(output_dir / "comments_index.parquet")).create_view("candidate_index")

        predecessor = validate_export(output_dir, previous_url, candidate_builder=candidates)
    return subject, receipt_upload.stored, index_upload.stored, predecessor


#: The comments family's two tables, published together. Whether they carry receipts is not this module's to say:
#: the "receipts retired" marker on each one's installed policy (``subject_catalog.RECEIPTS_RETIRED``) is the one owner
#: (ss-ag1j). Admission requires a receipt member to classify every table beside it, so both leave receipts together.
TABLES = ("comments.parquet", "comments_index.parquet")


def _can_adopt_files(owned_root: Path, files: tuple[Path, ...]) -> tuple[Path, list[Path]] | None:
    """Return ``(resolved_root, resolved_files)`` when every output can be moved safely via ``owned_output_root``."""
    resolved_root = owned_root.resolve()
    if not resolved_root.is_dir():
        return None
    root_dev = resolved_root.stat().st_dev
    resolved_files: list[Path] = []
    seen_inodes: set[tuple[int, int]] = set()
    for path in files:
        if path.is_symlink():
            return None
        try:
            info = path.lstat()
        except OSError:
            return None
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_dev != root_dev:
            return None
        candidate = path.parent.resolve() / path.name
        if not candidate.is_relative_to(resolved_root) or candidate == resolved_root:
            return None
        inode = (info.st_dev, info.st_ino)
        if inode in seen_inodes:
            return None
        seen_inodes.add(inode)
        resolved_files.append(candidate)
    return resolved_root, resolved_files


def build_comments_generation(output_dir, result, *, owned_output_root: Path | None = None):
    """Seal the exported comments and their index as one family generation, without ETL receipts.

    Each table must have the columns and types its installed policy declares, the check receipt admission made
    before (ss-juz8). The published index is the export's own file, the one the fixed ``comments_index.parquet``
    URL serves. ``catalog_comments`` records the digest of the table read, as every comments generation has.

    When ``owned_output_root`` is supplied and the exported files live as single-link regular files inside it,
    they are moved into the generation directory via ``rename()`` (avoiding a multi-GB copy) and relative
    symlinks are placed back at their original paths so downstream readers continue working unchanged.
    """
    from spicy_regs.native_types import described_schema

    output_dir = Path(output_dir)
    comments = Path(result["comments"])
    index = Path(result["index"])
    with comments.open("rb") as stream:
        comments_sha256 = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
    comments_size = comments.stat().st_size

    adopt_plan = (
        _can_adopt_files(Path(owned_output_root), (comments, index))
        if owned_output_root is not None
        else None
    )
    resolved_output = output_dir.resolve()
    existing_output = next(p for p in (resolved_output, *resolved_output.parents) if p.exists())
    if (
        adopt_plan is not None
        and resolved_output.is_relative_to(adopt_plan[0])
        and existing_output.stat().st_dev == adopt_plan[0].stat().st_dev
    ):
        resolved_root, resolved_files = adopt_plan
        directory = resolved_output / ".comments-generations" / uuid4().hex
        build_generation(
            directory,
            family="comments",
            files=resolved_files,
            expected_keys=TABLES,
            schemas={name: described_schema(policy(name).subject_schema)
                     for name in (key.removesuffix(".parquet") for key in TABLES)},
            parents={"catalog_comments": {"sha256": comments_sha256, "byteSize": comments_size}},
            owned_output_root=resolved_root,
        )
        for original_path, target_name in ((comments, "comments.parquet"), (index, "comments_index.parquet")):
            target = directory / target_name
            if not original_path.exists() and not original_path.is_symlink():
                os.symlink(os.path.relpath(target, original_path.parent.resolve()), original_path)
        return directory

    directory = output_dir / ".comments-generations" / uuid4().hex
    build_generation(
        directory,
        family="comments",
        files=[comments, index],
        expected_keys=TABLES,
        schemas={name: described_schema(policy(name).subject_schema)
                 for name in (key.removesuffix(".parquet") for key in TABLES)},
        parents={"catalog_comments": {"sha256": comments_sha256, "byteSize": comments_size}},
    )
    return directory
