"""Tests for House summary single-file layout, compaction pipeline, parity verification, and publication gates."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import local_publication
from spicy_regs.disbursement_summary_tables import SINGLE_FILE_SUMMARY_FAMILIES
from spicy_regs.generations import build_generation
from spicy_regs.pipelines import compact_house_summaries as compaction
from spicy_regs.schemas.disbursement_pages import PARTITION_COLUMNS
from spicy_regs.schemas.disbursement_summaries import family_tables
from spicy_regs.source_evidence import CaptureEvidence, EvidenceMemberSource, verify_evidence
from spicy_regs.sources import publication
from spicy_regs.sources.disk_store import DiskStore

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def _sample_value(dtype: pa.DataType, seed: int, col_name: str):
    if col_name == "report_year":
        return 2020 + (seed % 5)
    if col_name == "report_start_month":
        return (seed % 4) * 3 + 1
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return f"val-{col_name}-{seed}"
    if pa.types.is_boolean(dtype):
        return seed % 2 == 0
    if pa.types.is_int8(dtype):
        return 2
    if pa.types.is_integer(dtype):
        return seed
    if pa.types.is_decimal(dtype):
        return Decimal(f"{seed}.2500")
    if pa.types.is_date(dtype):
        return date(2020 + (seed % 5), ((seed % 4) * 3) + 1, 1)
    if pa.types.is_list(dtype):
        return [f"issue_{seed}"] if seed % 2 == 0 else []
    return None


def _partitioned_family_store(tmp_path: Path, family: str, *, quarters: list[tuple[int, int]]):
    chamber, profile = family.split("-", 1)
    _, tables, schemas = family_tables(chamber, profile)
    source = tmp_path / f"{family}-src"
    for table_name in tables:
        schema = schemas[table_name]
        for idx, (year, month) in enumerate(quarters, start=1):
            shard = source / table_name / f"report_year={year}" / f"report_start_month={month}" / "part-000000.parquet"
            shard.parent.mkdir(parents=True, exist_ok=True)
            rows = []
            for row_i in range(2):
                seed = idx * 10 + row_i
                record = {field.name: _sample_value(field.type, seed, field.name) for field in schema}
                record["report_year"] = year
                record["report_start_month"] = month
                rows.append(record)
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), shard, compression="zstd")

    evidence = CaptureEvidence(tmp_path / f"{family}-ev", family)
    evidence.retain_bytes(b"original house pdf fixture", stage="house-pdf-original", raw_source=True)
    gen_dir = tmp_path / f"{family}-gen"
    table_keys = [f"{name}.parquet" for name in tables]
    build_generation(
        gen_dir,
        family=family,
        files=[source / name for name in tables],
        expected_keys=table_keys,
        partitioned=dict.fromkeys(table_keys, PARTITION_COLUMNS),
        inputs=evidence.inputs(),
    )
    evidence.finish()
    return gen_dir, evidence.artifact_dir


def _mock_r2_transport(store: DiskStore, base_url: str = "https://mock-r2.test") -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("user-agent") == compaction.DEFAULT_USER_AGENT
        key = str(request.url).removeprefix(base_url + "/")
        path = store.objects.get(key)
        if path is None or not path.is_file():
            return httpx.Response(404, request=request)
        return httpx.Response(200, content=path.read_bytes(), request=request)

    return httpx.MockTransport(handler)


def test_compact_all_four_house_summary_families_end_to_end_and_reclaims_index_bytes(tmp_path):
    """Compacting all 4 House summary families preserves 0 row/schema diffs, hash_only evidence, and shrinks index."""
    live_store = DiskStore(tmp_path / "live-r2", bucket="live")
    quarters = [(year, month) for year in range(2020, 2024) for month in (1, 4, 7, 10)]  # 16 quarters each
    prior_index = publication.empty_index()
    for family in sorted(SINGLE_FILE_SUMMARY_FAMILIES):
        gen_dir, ev_dir = _partitioned_family_store(tmp_path / "seed" / family, family, quarters=quarters)
        prior_index = publication.publish_generation(
            gen_dir,
            client=live_store,
            bucket="live",
            prior_index=prior_index,
            evidence_directories=(ev_dir,),
        )
    # Hydrate seeded split tables into legacy inline ``members`` arrays to mirror the pre-externalization
    # live publication.v2.json layout that ss-crgo reclaims >20 KiB from.
    from rulespec_artifacts import canonical_json_bytes

    hydrated = publication.hydrate_index(prior_index, client=live_store, bucket="live")
    live_store.put_object(Bucket="live", Key=publication.INDEX_V2_KEY, Body=canonical_json_bytes(hydrated))

    transport = _mock_r2_transport(live_store)
    out_dir = tmp_path / "compacted"
    summary = compaction.compact_families(
        sorted(SINGLE_FILE_SUMMARY_FAMILIES),
        out_dir,
        base_url="https://mock-r2.test",
        transport=transport,
        verify_dry_run=True,
        scratch_raw=True,
    )

    assert summary["total_members_before"] == 4 * 3 * len(quarters)
    assert summary["total_members_after"] == 4 * 3
    assert summary["total_row_diffs"] == 0
    assert summary["total_schema_diffs"] == 0
    assert summary["publication_v2_bytes_after"] < summary["publication_v2_bytes_before"]
    assert summary["publication_v2_bytes_saved"] > 20_000
    assert set(summary["dry_run_receipts"]) == SINGLE_FILE_SUMMARY_FAMILIES

    for fam_report in summary["families"]:
        ev_dir = Path(fam_report["evidence_dir"])
        admitted = verify_evidence(ev_dir)
        assert admitted.pin.artifact_digest == fam_report["evidence_digest"]
        ev_source = EvidenceMemberSource(ev_dir)
        # Only lineage-metadata (the tiny prior artifact.json) may appear as a blob; zero source Parquets!
        blob_keys = [k for k in ev_source.keys() if k.startswith("blobs/sha256/")]
        assert len(blob_keys) == 1
        events = [json.loads(line) for line in (ev_dir / "journal.jsonl").read_text().splitlines()]
        member_events = [e for e in events if e.get("stage") == "house-summary-prior-member"]
        assert len(member_events) == 3 * len(quarters)
        assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in member_events)
        assert all("blob_member" not in e for e in member_events)

        dry_receipt = json.loads(Path(summary["dry_run_receipts"][fam_report["family"]]).read_text())
        assert dry_receipt["status"] == "dry_run_accepted"
        assert dry_receipt["other_family_changes"] == []
        assert len(dry_receipt["compacted_tables"]) == 3


def test_compaction_publication_gate_fails_closed_on_missing_flag_or_lost_partition_or_drift(tmp_path):
    """Split-to-single-file compaction requires explicit --compact-table and proves every prior partition's rows."""
    family = "house-financial-summary"
    quarters = [(2023, 1), (2023, 4), (2023, 7), (2023, 10)]
    live_store = DiskStore(tmp_path / "live-r2", bucket="live")
    gen_dir, ev_dir = _partitioned_family_store(tmp_path / "seed", family, quarters=quarters)
    publication.publish_generation(
        gen_dir,
        client=live_store,
        bucket="live",
        prior_index=publication.empty_index(),
        evidence_directories=(ev_dir,),
    )
    live_index_path = tmp_path / "live-publication.v2.json"
    live_index_path.write_bytes(live_store.objects[publication.INDEX_V2_KEY].read_bytes())

    result = compaction.compact_family(
        family,
        tmp_path / "compacted",
        live_index_path=live_index_path,
        base_url="https://mock-r2.test",
        transport=_mock_r2_transport(live_store),
    )

    prior_root = tmp_path / "compacted" / "_source_members"
    base_args = [
        "--family",
        family,
        "--generation",
        result.generation_dir,
        "--evidence",
        result.evidence_dir,
        "--expect-prior",
        result.prior_digest,
        "--odcs-dir",
        result.odcs_dir,
        "--dry-run",
        "--scratch-raw",
        "--live-index",
        str(live_index_path),
        "--prior-root",
        str(prior_root),
    ]

    # 1. Without --compact-table, publication refuses vanished split partitions.
    with pytest.raises(publication.PublicationError, match="lacks partitions its prior generation holds"):
        local_publication.main([*base_args, "--output", str(tmp_path / "no-flag")])
    assert not (tmp_path / "no-flag").exists()

    # 2. With --compact-table for all 3 tables, BOTH metadata dry-run and --deep-audit DiskStore dry-run pass!
    compact_flags = [arg for t in result.tables for arg in ("--compact-table", t.table_key)]
    local_publication.main([*base_args, *compact_flags, "--deep-audit", "--output", str(tmp_path / "deep-ok")])
    deep_receipt = json.loads((tmp_path / "deep-ok" / "dry-run.json").read_text())
    assert deep_receipt["status"] == "dry_run_accepted"
    assert deep_receipt["other_family_changes"] == []

    # 3. Dropping even ONE row from ONE partition inside a compacted single-file table fails closed!
    _, tables, schemas = family_tables("house", "financial-summary")
    shrunk_dir = tmp_path / "shrunk-src"
    shrunk_dir.mkdir()
    for table_name in tables:
        src_pq = Path(result.generation_dir) / f"{table_name}.parquet"
        tbl = pq.read_table(src_pq)
        if table_name == tables[0]:
            # Drop the last row from partition (2023, 10) while duplicating a row from (2023, 1) so total rows match!
            kept = tbl.slice(0, tbl.num_rows - 1)
            dup = tbl.slice(0, 1)
            tbl = pa.concat_tables([kept, dup])
        pq.write_table(tbl, shrunk_dir / f"{table_name}.parquet", compression="zstd")

    shrunk_ev = CaptureEvidence(tmp_path / "shrunk-ev", family)
    shrunk_ev.retain_bytes(b"fixture", stage="fixture", raw_source=True)
    shrunk_gen = tmp_path / "shrunk-gen"
    build_generation(
        shrunk_gen,
        family=family,
        files=[shrunk_dir / f"{name}.parquet" for name in tables],
        expected_keys=[f"{name}.parquet" for name in tables],
        inputs=shrunk_ev.inputs(),
    )
    shrunk_ev.finish()

    with pytest.raises(publication.PublicationError, match="lost or shrank prior partitions.*report_start_month=10"):
        local_publication.main(
            [
                "--family",
                family,
                "--generation",
                str(shrunk_gen),
                "--evidence",
                str(shrunk_ev.artifact_dir),
                "--expect-prior",
                result.prior_digest,
                "--odcs-dir",
                result.odcs_dir,
                "--dry-run",
                "--scratch-raw",
                "--live-index",
                str(live_index_path),
                "--prior-root",
                str(prior_root),
                *compact_flags,
                "--output",
                str(tmp_path / "shrunk-refused"),
            ]
        )
    assert not (tmp_path / "shrunk-refused").exists()


def test_census_acs_metadata_and_docs_reflect_52_jurisdiction_2024_baseline():
    """Verify census-acs docs, descriptions.yaml, and generated metadata reflect the 52-jurisdiction 2024 baseline."""
    from spicy_regs import data_dictionary as dd

    repo_root = Path(__file__).resolve().parents[1]
    acs_doc = (repo_root / "docs" / "census-acs.md").read_text(encoding="utf-8")
    assert "52" in acs_doc
    assert "Shared publication remains pending" not in acs_doc
    assert "Other vintages, states, districts and measures are outside this pilot." not in acs_doc
    assert "census_acs_congressional_district_observations" in acs_doc

    metadata = json.loads((repo_root / "src" / "spicy_regs" / "table_metadata.json").read_text(encoding="utf-8"))
    for table in ("census_acs_county_observations", "census_acs_congressional_district_observations"):
        entry = metadata[table]
        assert entry["kind"] == "window"
        assert "52-jurisdiction" in entry["coverage"]
        assert "2020–2024" in entry["coverage"]
        assert dd.coverage_prose_errors(table, entry["coverage"], entry["measured_on"]) == []


def test_compact_family_refuses_corrupt_root_without_poisoning_cache(tmp_path):
    """W2: compact_family validates prior artifact.json before caching it, so corrupt responses never poison --cache-dir."""
    family = "house-financial-summary"
    live_store = DiskStore(tmp_path / "live-r2", bucket="live")
    gen_dir, ev_dir = _partitioned_family_store(tmp_path / "seed", family, quarters=[(2023, 1)])
    publication.publish_generation(
        gen_dir,
        client=live_store,
        bucket="live",
        prior_index=publication.empty_index(),
        evidence_directories=(ev_dir,),
    )
    live_index_path = tmp_path / "live.v2.json"
    live_index_path.write_bytes(live_store.objects[publication.INDEX_V2_KEY].read_bytes())
    live_index = publication.parse_index(live_index_path.read_bytes())
    prior_prefix = live_index["families"][family]["prefix"]

    def corrupt_handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("/artifact.json"):
            return httpx.Response(200, content=b'{"tampered": true}', request=request)
        return httpx.Response(404, request=request)

    cache_dir = tmp_path / "cache"
    with pytest.raises(publication.PublicationError):
        compaction.compact_family(
            family,
            tmp_path / "out",
            live_index_path=live_index_path,
            base_url="https://mock-r2.test",
            member_cache_dir=cache_dir,
            transport=httpx.MockTransport(corrupt_handler),
        )
    assert not (cache_dir / prior_prefix / "artifact.json").exists()


def test_compact_tables_negative_guards_and_duckdb_error_handling(tmp_path):
    """W4 + W5: compact_tables refuses unknown table, still-partitioned candidate, column drift, corrupt Parquet, and traversal keys."""
    family = "house-financial-summary"
    quarters = [(2023, 1), (2023, 4)]
    live_store = DiskStore(tmp_path / "live-r2", bucket="live")
    gen_dir, ev_dir = _partitioned_family_store(tmp_path / "seed", family, quarters=quarters)
    prior_index = publication.publish_generation(
        gen_dir,
        client=live_store,
        bucket="live",
        prior_index=publication.empty_index(),
        evidence_directories=(ev_dir,),
    )
    live_index_path = tmp_path / "live.v2.json"
    live_index_path.write_bytes(live_store.objects[publication.INDEX_V2_KEY].read_bytes())

    result = compaction.compact_family(
        family,
        tmp_path / "compacted",
        live_index_path=live_index_path,
        base_url="https://mock-r2.test",
        transport=_mock_r2_transport(live_store),
    )
    table_keys = [t.table_key for t in result.tables]

    # 1. Unknown table key in compact_tables refuses fail-closed.
    with pytest.raises(publication.PublicationError, match="Compacted table"):
        publication.publish_generation(
            Path(result.generation_dir),
            client=live_store,
            bucket="live",
            prior_index=prior_index,
            evidence_directories=(Path(result.evidence_dir),),
            compact_tables=frozenset([*table_keys, "nonexistent_table.parquet"]),
        )

    # 2. Still-partitioned candidate passed in compact_tables refuses fail-closed.
    with pytest.raises(publication.PublicationError, match="candidate is still partitioned"):
        publication.publish_generation(
            gen_dir,
            client=live_store,
            bucket="live",
            prior_index=prior_index,
            evidence_directories=(ev_dir,),
            compact_tables=frozenset([table_keys[0]]),
        )

    # 3. Column drift in compacted candidate refuses fail-closed.
    prior_entry = prior_index["families"][family]
    prior_table = prior_entry["tables"][table_keys[0]]
    drifted_table = {
        "columns": [*prior_table["columns"], ["extra_col", "VARCHAR"]],
        "rows": prior_table["rows"],
        "byteSize": 100,
    }
    with pytest.raises(publication.PublicationError, match="columns differ"):
        publication._verify_compacted_table_partitions(
            Path(result.generation_dir), table_keys[0], drifted_table, prior_table
        )

    # 4. Path traversal key refuses fail-closed (W4).
    valid_meta = {
        "columns": prior_table["columns"],
        "rows": prior_table["rows"],
        "byteSize": 100,
    }
    with pytest.raises(publication.PublicationError, match="single file name"):
        publication._verify_compacted_table_partitions(
            Path(result.generation_dir), "../escape.parquet", valid_meta, prior_table
        )

    # 5. Corrupt Parquet file catches duckdb.Error and raises PublicationError (W4).
    corrupt_gen = tmp_path / "corrupt-gen"
    corrupt_gen.mkdir()
    (corrupt_gen / table_keys[0]).write_bytes(b"not a valid parquet file")
    with pytest.raises(publication.PublicationError, match="could not be read as Parquet"):
        publication._verify_compacted_table_partitions(
            corrupt_gen, table_keys[0], valid_meta, prior_table
        )


def test_verify_table_parity_catches_non_partition_cell_mutation_and_member_sort_key_handles_bad_negatives(tmp_path):
    """W5 + Nit 1: verify_table_parity detects single-cell value mutation with identical row/partition counts; sort key handles '--1'."""
    # Nit 1: malformed negative token like '--1' must sort as string, never crash int().
    assert compaction._member_sort_key({"key": "a", "partition": {"report_year": "--1"}}, ("report_year",)) == (
        ((1, "--1"),),
        "a",
    )
    assert compaction._member_sort_key({"key": "a", "partition": {"report_year": "-5"}}, ("report_year",)) == (
        ((0, -5),),
        "a",
    )

    schema = pa.schema(
        [
            pa.field("report_year", pa.int32(), nullable=False),
            pa.field("report_start_month", pa.int8(), nullable=False),
            pa.field("office_name", pa.string(), nullable=False),
            pa.field("amount", pa.int64(), nullable=False),
        ]
    )
    m1 = tmp_path / "part1.parquet"
    m2 = tmp_path / "part2.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [{"report_year": 2023, "report_start_month": 1, "office_name": "Office A", "amount": 100}],
            schema=schema,
        ),
        m1,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"report_year": 2023, "report_start_month": 4, "office_name": "Office B", "amount": 200}],
            schema=schema,
        ),
        m2,
    )

    mutated = tmp_path / "mutated.parquet"
    # Identical schema, identical row count (2), identical partition counts ((2023,1)->1, (2023,4)->1),
    # but a single non-partition cell value mutated (200 -> 201)!
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"report_year": 2023, "report_start_month": 1, "office_name": "Office A", "amount": 100},
                {"report_year": 2023, "report_start_month": 4, "office_name": "Office B", "amount": 201},
            ],
            schema=schema,
        ),
        mutated,
    )
    with pytest.raises(ValueError, match="multiset parity failed"):
        compaction.verify_table_parity(
            [m1, m2],
            mutated,
            expected_schema=schema,
            partition_columns=("report_year", "report_start_month"),
            expected_rows=2,
        )
