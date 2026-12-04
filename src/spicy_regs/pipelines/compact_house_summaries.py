"""Compact over-partitioned House disbursement summary generations into single-file Parquet tables.

Reads pinned live (or local cached) partitioned generations for the four House summary families
(``house-allowance-formula``, ``house-allowance-summary``, ``house-financial-summary``,
``house-mailing-summary``), verifies every source member's SHA-256, byte size, and Arrow schema,
compacts each table into a single zstd-compressed Parquet file, proves 0 row/column/partition diffs
via DuckDB symmetric multiset comparison, and seals an ordinary single-file generation with
``policy="hash_only"`` source evidence and inherited prior lineage.

This module never writes to R2. Use ``publish-local-generation --compact-table ...`` after
reviewing the compacted candidate and dry-run receipt.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.contract_types import described_schema
from spicy_regs.disbursement_summary_tables import (
    FAMILY_TABLES as DISBURSEMENT_SUMMARY_FAMILIES,
    SINGLE_FILE_SUMMARY_FAMILIES,
)
from spicy_regs.generations import build_generation
from spicy_regs.odcs_contracts import (
    export_odcs_contracts,
    parquet_schema_diff,
)
from spicy_regs.schemas.disbursement_summaries import SCHEMAS as SUMMARY_SCHEMAS
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication, r2

COMPACTABLE_FAMILIES = SINGLE_FILE_SUMMARY_FAMILIES
DEFAULT_USER_AGENT = "spicy-regs-audit/1.0"
COMPACTION_PUBLISHER_ID = "spicygov-r2-compaction"
COMPACTION_POLICY_DECISION = "ss-crgo-house-summary-compaction-hash-only"
_DOWNLOAD_CHUNK = 1024 * 1024
_COMPACT_BATCH_ROWS = 8_192


@dataclass(frozen=True)
class TableParitySummary:
    table_key: str
    prior_members: int
    compacted_members: int
    prior_bytes: int
    compacted_bytes: int
    prior_rows: int
    compacted_rows: int
    partition_count: int
    row_diff_count: int
    schema_diff_count: int
    content_checksum: str


@dataclass(frozen=True)
class CompactionResult:
    family: str
    prior_digest: str
    artifact_digest: str
    logical_id: str
    evidence_digest: str
    generation_dir: str
    evidence_dir: str
    odcs_dir: str | None
    tables: tuple[TableParitySummary, ...]
    index_bytes_before: int
    index_bytes_after: int
    index_bytes_saved: int
    publish_dry_run_command: tuple[str, ...]
    publish_live_command: tuple[str, ...]


def _parser_version() -> str:
    digest = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    return f"compact-house-summaries-v1:sha256:{digest}"


def _fetch_bytes(
    client: httpx.Client,
    url: str,
    *,
    expected_size: int | None = None,
    expected_sha256: str | None = None,
) -> bytes:
    response = client.get(url)
    response.raise_for_status()
    raw = response.content
    if expected_size is not None and len(raw) != expected_size:
        raise ValueError(f"Fetched {url} has {len(raw)} bytes, expected {expected_size}")
    if expected_sha256 is not None:
        actual = "sha256:" + hashlib.sha256(raw).hexdigest()
        if actual != expected_sha256:
            raise ValueError(f"Fetched {url} digest {actual} differs from expected {expected_sha256}")
    return raw


def _verify_file_identity(path: Path, *, expected_size: int, expected_sha256: str) -> None:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while chunk := stream.read(_DOWNLOAD_CHUNK):
            size += len(chunk)
            digest.update(chunk)
    actual_sha = "sha256:" + digest.hexdigest()
    if size != expected_size or actual_sha != expected_sha256:
        raise ValueError(
            f"Cached member {path.name} ({size} bytes, {actual_sha}) differs from pinned "
            f"({expected_size} bytes, {expected_sha256})"
        )


def _fetch_member_file(
    client: httpx.Client,
    url: str,
    dest: Path,
    *,
    expected_size: int,
    expected_sha256: str,
) -> Path:
    if dest.is_file():
        _verify_file_identity(dest, expected_size=expected_size, expected_sha256=expected_sha256)
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent) as scratch:
        tmp = Path(scratch) / dest.name
        digest = hashlib.sha256()
        size = 0
        with client.stream("GET", url) as response:
            response.raise_for_status()
            with tmp.open("wb") as out:
                for chunk in response.iter_bytes(_DOWNLOAD_CHUNK):
                    size += len(chunk)
                    digest.update(chunk)
                    out.write(chunk)
        actual_sha = "sha256:" + digest.hexdigest()
        if size != expected_size or actual_sha != expected_sha256:
            raise ValueError(
                f"Downloaded {url} ({size} bytes, {actual_sha}) differs from pinned "
                f"({expected_size} bytes, {expected_sha256})"
            )
        tmp.replace(dest)
    return dest


def _member_sort_key(member: Mapping[str, Any], partition_columns: Sequence[str]) -> tuple:
    part = member.get("partition") or {}
    parsed: list[tuple[int, Any]] = []
    for col in partition_columns:
        raw = str(part.get(col, ""))
        if re.fullmatch(r"-?\d+", raw):
            parsed.append((0, int(raw)))
        else:
            parsed.append((1, raw))
    return (tuple(parsed), str(member["key"]))


def _table_member_descriptors(
    table_key: str,
    table_spec: Mapping[str, Any],
    *,
    entry: Mapping[str, Any] | None = None,
    fetch_manifest=None,
) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
    if "partitionColumns" in table_spec:
        part_cols = tuple(table_spec["partitionColumns"])
        if "members" in table_spec:
            raw_members = table_spec["members"]
        else:
            if entry is None:
                raise ValueError(f"Externalized split table {table_key} requires its family entry to resolve members")
            raw_members = publication.resolve_table_member_descriptors(
                entry,
                table_key,
                fetch_manifest=fetch_manifest,
            )
        members = sorted(
            (dict(member) for member in raw_members),
            key=lambda item: _member_sort_key(item, part_cols),
        )
        return members, part_cols
    return [
        {
            "key": table_key,
            "sha256": table_spec["sha256"],
            "byteSize": table_spec["byteSize"],
            "rows": table_spec["rows"],
        }
    ], ()


def _compact_members_to_single_file(
    member_paths: Sequence[Path],
    destination: Path,
    *,
    expected_schema: pa.Schema,
) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as scratch:
        tmp = Path(scratch) / destination.name
        with ParquetWriter(tmp, expected_schema, compression="zstd") as writer:
            for member_path in member_paths:
                actual_schema = pq.read_schema(member_path)
                if issues := parquet_schema_diff(expected_schema, actual_schema, check_order=True, check_nullability=True):
                    raise ValueError(
                        f"Source member {member_path.name} drifted from declared Arrow schema: " + "; ".join(issues)
                    )
                with pq.ParquetFile(member_path) as reader:
                    for batch in reader.iter_batches(batch_size=_COMPACT_BATCH_ROWS):
                        writer.write_table(pa.Table.from_batches([batch], schema=expected_schema))
        tmp.replace(destination)
    return destination


def verify_table_parity(
    member_paths: Sequence[Path],
    compacted_path: Path,
    *,
    expected_schema: pa.Schema,
    partition_columns: Sequence[str],
    expected_rows: int,
) -> dict[str, Any]:
    """Prove 0 schema diffs, 0 row diffs, and exact partition/multiset equality between split and compacted Parquet."""
    actual_schema = pq.read_schema(compacted_path)
    schema_issues = parquet_schema_diff(expected_schema, actual_schema, check_order=True, check_nullability=True)
    if schema_issues:
        raise ValueError("Compacted Parquet Arrow schema mismatch: " + "; ".join(schema_issues))

    expected_duckdb_cols = [list(col) for col in described_schema(expected_schema)]
    member_strs = [str(p) for p in member_paths]
    compacted_str = str(compacted_path)

    with duckdb.connect() as con:
        compacted_cols = [
            [row[0], row[1]]
            for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning = false)", [compacted_str]
            ).fetchall()
        ]
        if compacted_cols != expected_duckdb_cols:
            raise ValueError(f"Compacted DuckDB columns {compacted_cols} differ from expected {expected_duckdb_cols}")

        source_cols = [
            [row[0], row[1]]
            for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning = false)", [member_strs]
            ).fetchall()
        ]
        if source_cols != compacted_cols:
            raise ValueError("Compacted DuckDB columns differ from source member columns")

        source_row = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?, hive_partitioning = false)", [member_strs]
        ).fetchone()
        compacted_row = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?, hive_partitioning = false)", [compacted_str]
        ).fetchone()
        if source_row is None or compacted_row is None:
            raise RuntimeError("DuckDB COUNT(*) returned no row during compaction parity check")
        source_rows = int(source_row[0])
        compacted_rows = int(compacted_row[0])
        if source_rows != expected_rows or compacted_rows != expected_rows:
            raise ValueError(
                f"Row count mismatch: expected={expected_rows}, source={source_rows}, compacted={compacted_rows}"
            )

        partition_count = 0
        if partition_columns:
            quoted = ", ".join('CAST("' + col.replace('"', '""') + '" AS VARCHAR)' for col in partition_columns)
            group_by = ", ".join(str(idx) for idx in range(1, len(partition_columns) + 1))
            src_parts = dict(
                (tuple(row[:-1]), int(row[-1]))
                for row in con.execute(
                    f"SELECT {quoted}, COUNT(*) FROM read_parquet(?, hive_partitioning = false) GROUP BY {group_by}",
                    [member_strs],
                ).fetchall()
            )
            dst_parts = dict(
                (tuple(row[:-1]), int(row[-1]))
                for row in con.execute(
                    f"SELECT {quoted}, COUNT(*) FROM read_parquet(?, hive_partitioning = false) GROUP BY {group_by}",
                    [compacted_str],
                ).fetchall()
            )
            if src_parts != dst_parts:
                raise ValueError(
                    f"Partition count mismatch after compaction: source has {len(src_parts)} partitions, "
                    f"compacted has {len(dst_parts)}"
                )
            partition_count = len(dst_parts)

        diff_row = con.execute(
            """
            SELECT COUNT(*) FROM (
                (SELECT * FROM read_parquet(?, hive_partitioning = false)
                 EXCEPT ALL
                 SELECT * FROM read_parquet(?, hive_partitioning = false))
                UNION ALL
                (SELECT * FROM read_parquet(?, hive_partitioning = false)
                 EXCEPT ALL
                 SELECT * FROM read_parquet(?, hive_partitioning = false))
            )
            """,
            [member_strs, compacted_str, compacted_str, member_strs],
        ).fetchone()
        if diff_row is None:
            raise RuntimeError("DuckDB EXCEPT ALL returned no row during compaction parity check")
        diff_count = int(diff_row[0])
        if diff_count != 0:
            raise ValueError(f"Compaction multiset parity failed: {diff_count} differing row(s)")

        # Order-independent multiset hash checksum on both sides as an independent corroborating witness.
        col_list = ", ".join('"' + col.replace('"', '""') + '"' for col in expected_schema.names)
        hash_sql = f"""
            SELECT
                COUNT(*)::VARCHAR,
                COALESCE(BIT_XOR(hash({col_list}))::VARCHAR, '0'),
                COALESCE(SUM(CAST(hash({col_list}) AS HUGEINT))::VARCHAR, '0')
            FROM read_parquet(?, hive_partitioning = false)
        """
        src_digest_tuple = con.execute(hash_sql, [member_strs]).fetchone()
        dst_digest_tuple = con.execute(hash_sql, [compacted_str]).fetchone()
        if src_digest_tuple is None or dst_digest_tuple is None or src_digest_tuple != dst_digest_tuple:
            raise ValueError(
                f"Multiset hash witness mismatch: source={src_digest_tuple}, compacted={dst_digest_tuple}"
            )
        checksum = "sha256:" + hashlib.sha256("|".join(str(part) for part in dst_digest_tuple).encode()).hexdigest()

    return {
        "rows": compacted_rows,
        "partition_count": partition_count,
        "row_diff_count": 0,
        "schema_diff_count": 0,
        "content_checksum": checksum,
    }


def _publish_commands(
    family: str,
    generation_dir: Path,
    evidence_dir: Path,
    odcs_dir: Path | None,
    prior_digest: str,
    table_keys: Sequence[str],
    output_root: Path,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    base = [
        "uv",
        "run",
        "--frozen",
        "publish-local-generation",
        "--family",
        family,
        "--generation",
        str(generation_dir),
        "--evidence",
        str(evidence_dir),
        "--expect-prior",
        prior_digest,
    ]
    if odcs_dir is not None:
        base.extend(["--odcs-dir", str(odcs_dir)])
    for key in sorted(table_keys):
        base.extend(["--compact-table", key])
    dry_cmd = tuple([*base, "--dry-run", "--output", str(output_root / "dry-run-receipt")])
    live_cmd = tuple([*base, "--output", str(output_root / "publish-receipt")])
    return dry_cmd, live_cmd


def compact_family(
    family: str,
    output_dir: Path,
    *,
    live_index_path: Path | None = None,
    base_url: str = r2.VERIFIED_PUBLIC_URL,
    member_cache_dir: Path | None = None,
    archive_root: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    export_odcs: bool = True,
) -> CompactionResult:
    """Compact one live House summary family into a verified single-file local generation."""
    if family not in COMPACTABLE_FAMILIES:
        raise ValueError(
            f"Unsupported family {family!r} for House summary compaction; expected one of {sorted(COMPACTABLE_FAMILIES)}"
        )
    output_dir = Path(output_dir).resolve()
    if (output_dir / "generation").exists() or (output_dir / "tables").exists():
        raise ValueError(f"Use a fresh output directory for {family} compaction: {output_dir}")
    output_dir.mkdir(parents=True, exist_ok=True)

    base = base_url.rstrip("/")
    headers = {"User-Agent": user_agent, "Accept-Encoding": "identity"}
    with httpx.Client(headers=headers, timeout=120, follow_redirects=True, transport=transport) as client:
        if live_index_path is not None:
            raw_index = Path(live_index_path).read_bytes()
        else:
            raw_index = _fetch_bytes(client, f"{base}/{publication.INDEX_V2_KEY}")
        live_index = publication.parse_index(raw_index)
        prior_entry = live_index["families"].get(family)
        if prior_entry is None:
            raise ValueError(f"Family {family!r} is absent from the publication index")

        cache_root = (
            Path(member_cache_dir).resolve()
            if member_cache_dir is not None
            else (output_dir / "_source_members")
        )
        root_cache = cache_root / prior_entry["prefix"] / "artifact.json"
        if root_cache.is_file():
            prior_root_bytes = root_cache.read_bytes()
            publication.family_root(prior_root_bytes, prior_entry)
        else:
            prior_root_bytes = _fetch_bytes(client, f"{base}/{prior_entry['prefix']}/artifact.json")
            publication.family_root(prior_root_bytes, prior_entry)
            root_cache.parent.mkdir(parents=True, exist_ok=True)
            with TemporaryDirectory(dir=root_cache.parent) as scratch:
                tmp_root = Path(scratch) / root_cache.name
                tmp_root.write_bytes(prior_root_bytes)
                tmp_root.replace(root_cache)

        declared_tables = DISBURSEMENT_SUMMARY_FAMILIES[family]
        expected_keys = tuple(f"{name}.parquet" for name in declared_tables)
        if set(prior_entry["tables"]) != set(expected_keys):
            raise ValueError(
                f"Live {family} tables {sorted(prior_entry['tables'])} differ from declared {sorted(expected_keys)}"
            )

        evidence = CaptureEvidence(output_dir, family, archive_root=archive_root)
        try:
            evidence.inherit_pinned_root(live_index, prior_root_bytes)
            owner = evidence.for_source(
                COMPACTION_PUBLISHER_ID,
                "hash_only",
                parser_version=_parser_version(),
                policy_decision_id=COMPACTION_POLICY_DECISION,
            )

            tables_dir = output_dir / "tables"
            tables_dir.mkdir(parents=True, exist_ok=True)
            compacted_paths: list[Path] = []
            table_summaries: list[TableParitySummary] = []

            manifest_cache: dict[str, bytes] = {}

            def _fetch_prior_manifest(remote_key: str, _ref: Mapping[str, Any]) -> bytes:
                if remote_key in manifest_cache:
                    return manifest_cache[remote_key]
                cached_manifest = cache_root / remote_key
                if cached_manifest.is_file():
                    raw_manifest = cached_manifest.read_bytes()
                else:
                    raw_manifest = _fetch_bytes(client, f"{base}/{remote_key}")
                    cached_manifest.parent.mkdir(parents=True, exist_ok=True)
                    cached_manifest.write_bytes(raw_manifest)
                manifest_cache[remote_key] = raw_manifest
                return raw_manifest

            for table_name in declared_tables:
                table_key = f"{table_name}.parquet"
                table_spec = prior_entry["tables"][table_key]
                expected_schema = SUMMARY_SCHEMAS[table_name]
                members, part_cols = _table_member_descriptors(
                    table_key,
                    table_spec,
                    entry=prior_entry,
                    fetch_manifest=_fetch_prior_manifest,
                )

                member_jobs = [
                    (
                        member,
                        f"{base}/{prior_entry['prefix']}/{member['key']}",
                        cache_root / prior_entry["prefix"] / member["key"],
                    )
                    for member in members
                ]

                def _download_one(job: tuple[dict[str, Any], str, Path]) -> Path:
                    member, url, dest = job
                    return _fetch_member_file(
                        client,
                        url,
                        dest,
                        expected_size=int(member["byteSize"]),
                        expected_sha256=str(member["sha256"]),
                    )

                if transport is None and len(member_jobs) > 1:
                    with ThreadPoolExecutor(max_workers=min(8, len(member_jobs))) as pool:
                        fetched_paths = list(pool.map(_download_one, member_jobs))
                else:
                    fetched_paths = [_download_one(job) for job in member_jobs]

                local_members: list[Path] = []
                for (member, url, _), local_path in zip(member_jobs, fetched_paths, strict=True):
                    rel_key = member["key"]
                    retained = owner.retain_file(
                        local_path,
                        stage="house-summary-prior-member",
                        raw_source=True,
                        source_url=url,
                        original_location=url,
                    )
                    if retained["sha256"] != member["sha256"] or retained["byte_size"] != member["byteSize"]:
                        raise ValueError(f"Retained member receipt for {rel_key} drifted from live pin")
                    local_members.append(local_path)

                compacted_path = tables_dir / table_key
                _compact_members_to_single_file(local_members, compacted_path, expected_schema=expected_schema)
                parity = verify_table_parity(
                    local_members,
                    compacted_path,
                    expected_schema=expected_schema,
                    partition_columns=part_cols,
                    expected_rows=int(table_spec["rows"]),
                )
                compacted_paths.append(compacted_path)
                table_summaries.append(
                    TableParitySummary(
                        table_key=table_key,
                        prior_members=len(members),
                        compacted_members=1,
                        prior_bytes=int(table_spec["byteSize"]),
                        compacted_bytes=compacted_path.stat().st_size,
                        prior_rows=int(table_spec["rows"]),
                        compacted_rows=int(parity["rows"]),
                        partition_count=int(parity["partition_count"]),
                        row_diff_count=int(parity["row_diff_count"]),
                        schema_diff_count=int(parity["schema_diff_count"]),
                        content_checksum=str(parity["content_checksum"]),
                    )
                )

            evidence.event(
                "house-summary-compaction",
                prior_artifact_digest=prior_entry["artifactDigest"],
                prior_logical_id=prior_entry["logicalId"],
                tables=[asdict(summary) for summary in table_summaries],
            )
            artifact = build_generation(
                output_dir / "generation",
                family=family,
                files=compacted_paths,
                expected_keys=expected_keys,
                schemas={name: described_schema(SUMMARY_SCHEMAS[name]) for name in declared_tables},
                read_snapshot=live_index,
                inputs=evidence.inputs(),
                owned_output_root=output_dir,
            )
        except BaseException as error:
            evidence.finish(error)
            raise
        evidence.finish()

    odcs_dir: Path | None = None
    if export_odcs:
        odcs_dir = output_dir / "odcs"
        export_odcs_contracts(odcs_dir, families=(family,))

    from rulespec_artifacts import LocalMemberSource, iter_member_descriptors

    gen_dir = output_dir / "generation"
    members_desc = list(iter_member_descriptors(artifact, LocalMemberSource(gen_dir)))
    entry = publication.generation_entry(artifact, members_desc)
    moved = {**entry, "publishedAt": prior_entry.get("publishedAt") or publication._instant()}
    _, raw_after = publication._merge_family(live_index, family, moved)
    index_bytes_before = len(raw_index)
    index_bytes_after = len(raw_after)

    dry_cmd, live_cmd = _publish_commands(
        family,
        gen_dir,
        evidence.artifact_dir,
        odcs_dir,
        prior_entry["artifactDigest"],
        expected_keys,
        output_dir,
    )
    if evidence.artifact is None:
        raise RuntimeError(f"{family}: compaction source evidence was not sealed")
    return CompactionResult(
        family=family,
        prior_digest=prior_entry["artifactDigest"],
        artifact_digest=artifact.pin.artifact_digest,
        logical_id=artifact.pin.logical_id,
        evidence_digest=evidence.artifact.pin.artifact_digest,
        generation_dir=str(gen_dir),
        evidence_dir=str(evidence.artifact_dir),
        odcs_dir=str(odcs_dir) if odcs_dir is not None else None,
        tables=tuple(table_summaries),
        index_bytes_before=index_bytes_before,
        index_bytes_after=index_bytes_after,
        index_bytes_saved=index_bytes_before - index_bytes_after,
        publish_dry_run_command=dry_cmd,
        publish_live_command=live_cmd,
    )


def compact_families(
    families: Sequence[str],
    output_dir: Path,
    *,
    live_index_path: Path | None = None,
    base_url: str = r2.VERIFIED_PUBLIC_URL,
    member_cache_dir: Path | None = None,
    archive_root: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    verify_dry_run: bool = False,
    scratch_raw: bool = False,
) -> dict[str, Any]:
    """Compact one or more House summary families and measure combined ``publication.v2.json`` savings."""
    selected = tuple(dict.fromkeys(families))
    if not selected:
        raise ValueError("Select at least one House summary family to compact")
    output_dir = Path(output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    if live_index_path is not None:
        raw_before = Path(live_index_path).read_bytes()
    else:
        headers = {"User-Agent": user_agent, "Accept-Encoding": "identity"}
        with httpx.Client(headers=headers, timeout=120, follow_redirects=True, transport=transport) as client:
            raw_before = _fetch_bytes(client, f"{base_url.rstrip('/')}/{publication.INDEX_V2_KEY}")
    before_path = output_dir / "live-publication.v2.json"
    before_path.write_bytes(raw_before)
    merged_index = publication.parse_index(raw_before)
    merged_raw = raw_before

    from spicy_regs import local_publication
    from spicy_regs.generations import verify_generation_metadata

    results: list[CompactionResult] = []
    dry_run_receipts: dict[str, str] = {}
    for family in selected:
        fam_out = output_dir / family
        result = compact_family(
            family,
            fam_out,
            live_index_path=before_path,
            base_url=base_url,
            member_cache_dir=member_cache_dir,
            archive_root=archive_root,
            transport=transport,
            user_agent=user_agent,
            export_odcs=True,
        )
        results.append(result)

        if verify_dry_run:
            step_index_path = fam_out / "step-prior-publication.v2.json"
            step_index_path.write_bytes(merged_raw)
            prior_root = (
                Path(member_cache_dir).resolve()
                if member_cache_dir is not None
                else (fam_out / "_source_members")
            )
            dry_out = fam_out / "dry-run-receipt"
            argv = [
                "--family",
                family,
                "--generation",
                result.generation_dir,
                "--evidence",
                result.evidence_dir,
                "--expect-prior",
                result.prior_digest,
                "--dry-run",
                "--live-index",
                str(step_index_path),
                "--prior-root",
                str(prior_root),
                "--output",
                str(dry_out),
            ]
            if result.odcs_dir is not None:
                argv.extend(["--odcs-dir", result.odcs_dir])
            if scratch_raw or archive_root is not None:
                argv.append("--scratch-raw")
            for table in result.tables:
                argv.extend(["--compact-table", table.table_key])
            local_publication.main(argv)
            dry_run_receipts[family] = str(dry_out / "dry-run.json")

        gen_dir = Path(result.generation_dir)
        art, members = verify_generation_metadata(gen_dir)
        entry = publication.generation_entry(art, members)
        prior_ts = merged_index["families"][family].get("publishedAt") or publication._instant()
        merged_index, merged_raw = publication._merge_family(merged_index, family, {**entry, "publishedAt": prior_ts})

    reconstructed_path = output_dir / "reconstructed-publication.v2.json"
    reconstructed_path.write_bytes(merged_raw)
    bytes_before = len(raw_before)
    bytes_after = len(merged_raw)
    bytes_saved = bytes_before - bytes_after
    return {
        "families": [asdict(r) for r in results],
        "total_members_before": sum(t.prior_members for r in results for t in r.tables),
        "total_members_after": sum(t.compacted_members for r in results for t in r.tables),
        "total_rows": sum(t.compacted_rows for r in results for t in r.tables),
        "total_row_diffs": sum(t.row_diff_count for r in results for t in r.tables),
        "total_schema_diffs": sum(t.schema_diff_count for r in results for t in r.tables),
        "index_limit_bytes": publication.INDEX_LIMIT,
        "publication_v2_bytes_before": bytes_before,
        "publication_v2_pct_before": round(100.0 * bytes_before / publication.INDEX_LIMIT, 2),
        "publication_v2_bytes_after": bytes_after,
        "publication_v2_pct_after": round(100.0 * bytes_after / publication.INDEX_LIMIT, 2),
        "publication_v2_bytes_saved": bytes_saved,
        "publication_v2_kib_saved": round(bytes_saved / 1024.0, 2),
        "reconstructed_index": str(reconstructed_path),
        "dry_run_receipts": dry_run_receipts,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--family",
        action="append",
        choices=sorted(COMPACTABLE_FAMILIES),
        help="House summary family to compact (repeatable)",
    )
    parser.add_argument("--all", action="store_true", help="Compact all 4 House summary families")
    parser.add_argument("--output-dir", type=Path, required=True, help="Output root for compacted generations")
    parser.add_argument("--live-index", type=Path, help="Local publication.v2.json instead of fetching public R2")
    parser.add_argument("--base-url", default=r2.VERIFIED_PUBLIC_URL, help="Public R2 base URL for read-only fetches")
    parser.add_argument("--cache-dir", type=Path, help="Optional cache directory for downloaded source Parquet members")
    parser.add_argument("--archive-root", type=Path, help="Override raw archive root (rehearsal only)")
    parser.add_argument("--verify-dry-run", action="store_true", help="Run publish-local-generation --dry-run per family")
    parser.add_argument("--scratch-raw", action="store_true", help="Pass --scratch-raw when --verify-dry-run is set")
    args = parser.parse_args(argv)

    families = sorted(COMPACTABLE_FAMILIES) if args.all else (args.family or [])
    if not families:
        parser.error("Specify --all or at least one --family")
    summary = compact_families(
        families,
        args.output_dir,
        live_index_path=args.live_index,
        base_url=args.base_url,
        member_cache_dir=args.cache_dir,
        archive_root=args.archive_root,
        verify_dry_run=args.verify_dry_run,
        scratch_raw=args.scratch_raw,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
