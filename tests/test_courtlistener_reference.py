"""Hermetic tests for the receipts-free ``courtlistener-reference`` family (2026-09-30 pin)."""

from __future__ import annotations

import bz2
from datetime import date
import hashlib
import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import scripts.check_rollup_freshness as freshness
from spicy_docs.sources.courtlistener.listing import BulkObject
from spicy_regs import data_dictionary as dd
from spicy_regs import local_publication, mcp_server, odcs_contracts, table_joins
from spicy_regs.contract_types import described_schema
from spicy_regs.explorer_metadata import build_bundle
from spicy_regs.pipelines import courtlistener_reference as pipeline
from spicy_regs.pipelines.raw_releases import open_raw, raw_original
from spicy_regs.source_evidence import JOURNAL
from spicy_regs.sources import publication
from spicy_regs.transforms import build_courtlistener_reference as module
from tests.generation_fakes import Store

REPO_ROOT = Path(__file__).resolve().parents[1]

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def _pg_escape_csv_line(values: list[str | None]) -> str:
    """Encode one row in PostgreSQL COPY CSV dialect (ESCAPE '\\', FORCE_QUOTE * for non-null)."""
    cells: list[str] = []
    for val in values:
        if val is None:
            cells.append("")
        else:
            escaped = val.replace("\\", "\\\\").replace('"', '\\"')
            cells.append(f'"{escaped}"')
    return ",".join(cells)


def _write_pg_bz2(path: Path, columns: tuple[str, ...], rows: list[dict[str, str | None]]) -> tuple[bytes, str]:
    header = ",".join(f'"{c}"' for c in columns)
    lines = [header]
    for row in rows:
        lines.append(_pg_escape_csv_line([row.get(col) for col in columns]))
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    compressed = bz2.compress(payload)
    path.write_bytes(compressed)
    sha256 = "sha256:" + hashlib.sha256(compressed).hexdigest()
    return compressed, sha256


def _default_row(spec: module.ReferenceTableSpec, idx: int) -> dict[str, str | None]:
    row: dict[str, str | None] = {}
    for col in spec.columns:
        if col.source == "id":
            row[col.source] = "scotus" if spec.dataset == "courts" and idx == 1 else str(idx)
        elif pa.types.is_boolean(col.dtype):
            row[col.source] = "t" if idx % 2 == 1 else "f"
        elif pa.types.is_integer(col.dtype):
            row[col.source] = str(idx * 10)
        elif pa.types.is_floating(col.dtype):
            row[col.source] = f"{idx}.5"
        elif col.source in ("date_created", "date_modified"):
            row[col.source] = "2026-09-30 12:00:00+00"
        elif not col.nullable:
            row[col.source] = f"{spec.dataset}_{col.source}_{idx}"
        else:
            row[col.source] = None
    return row


def _build_fixture_pack(bulk_dir: Path, dump_date: str = "2026-09-30") -> tuple[dict[str, Path], dict]:
    """Create all 19 synthetic PostgreSQL .csv.bz2 exports + a matching selection document."""
    bulk_dir.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}
    datasets_meta: dict[str, dict] = {}

    for spec in module.TABLE_SPECS:
        rows = [_default_row(spec, 1), _default_row(spec, 2)]
        # Inject realistic raw visual review edge cases per key dataset.
        if spec.dataset == "courts":
            rows[0]["id"] = "scotus"
            rows[0]["parent_court_id"] = None
            rows[0]["notes"] = "Line one\r\nLine \"two\" with \\slash"
            rows[0]["start_date"] = "1789-09-24"
            rows[1]["id"] = "ca9"
            rows[1]["parent_court_id"] = "scotus"
            rows[1]["notes"] = ""
        elif spec.dataset == "courthouses":
            rows[0]["court_id"] = "scotus"
            rows[0]["zip_code"] = "02110"
            rows[1]["court_id"] = "ca9"
        elif spec.dataset == "people-db-people":
            rows[0]["id"] = "100"
            rows[0]["fjc_id"] = "865"  # pre-2017 legacy jid
            rows[0]["date_dob"] = "1697-09-17"  # historical outlier preserved as VARCHAR
            rows[0]["date_granularity_dob"] = "%Y-%m-%d"
            rows[0]["is_alias_of_id"] = None
            rows[1]["id"] = "200"
            rows[1]["fjc_id"] = "3979311"  # post-2017 nid stored in fjc_id
            rows[1]["date_dod"] = "0031-01-01"
            rows[1]["is_alias_of_id"] = "100"
        elif spec.dataset == "people-db-schools":
            rows[0]["id"] = "10"
            rows[0]["is_alias_of_id"] = None
            rows[1]["id"] = "11"
            rows[1]["is_alias_of_id"] = "10"
        elif spec.dataset == "people-db-positions":
            rows[0]["id"] = "500"
            rows[0]["person_id"] = "100"
            rows[0]["court_id"] = "scotus"
            rows[0]["school_id"] = "10"
            rows[0]["appointer_id"] = None
            rows[0]["date_start"] = "0217-08-11"
            rows[1]["id"] = "501"
            rows[1]["person_id"] = "200"
            rows[1]["court_id"] = "ca9"
            rows[1]["appointer_id"] = "500"  # references position_id, not person_id
            rows[1]["predecessor_id"] = "100"
            rows[1]["supervisor_id"] = "100"
            rows[1]["date_termination"] = "2916-01-01"
        elif spec.dataset == "people-db-educations":
            for r in rows:
                r["person_id"] = "100"
                r["school_id"] = "10"
        elif spec.dataset in ("people-db-political-affiliations", "people-db-races"):
            for r in rows:
                r["person_id"] = "100"
        elif spec.dataset == "search_opinioncluster_panel":
            rows[0]["opinioncluster_id"] = "9001"
            rows[0]["person_id"] = "100"
            rows[1]["opinioncluster_id"] = "9001"
            rows[1]["person_id"] = "200"
        elif spec.dataset == "originating-court-information":
            rows[0]["assigned_to_id"] = "100"
            rows[0]["ordering_judge_id"] = "200"
            rows[0]["docket_number"] = "1:20-cv-001\n2:20-cv-002"
            rows[0]["date_judgment"] = "3030-11-30"
            rows[1]["assigned_to_id"] = None
        elif spec.dataset == "financial-disclosures":
            rows[0]["id"] = "700"
            rows[0]["person_id"] = "100"
            rows[0]["report_type"] = "-1"  # signed publisher sentinel
            rows[0]["addendum_content_raw"] = "Part VIII line 1\nPart VIII line 2"
            rows[1]["id"] = "701"
            rows[1]["person_id"] = "200"
            rows[1]["report_type"] = "1"
        elif spec.dataset.startswith("financial-disclosure"):
            rows[0]["financial_disclosure_id"] = "700"
            rows[1]["financial_disclosure_id"] = "701"
            if "date_raw" in spec.source_columns:
                rows[0]["date_raw"] = "2025-01-01\n2025-06-01"

        filename = f"{spec.dataset}-{dump_date}.csv.bz2"
        path = bulk_dir / filename
        compressed, sha256 = _write_pg_bz2(path, spec.source_columns, rows)
        paths[spec.dataset] = path
        datasets_meta[spec.dataset] = {
            "dataset": spec.dataset,
            "table": spec.table,
            "filename": filename,
            "url": f"https://com-courtlistener-storage.s3.amazonaws.com/bulk-data/{filename}",
            "byte_size": len(compressed),
            "etag": '"fixture-etag"',
            "sha256": sha256,
        }

    selection = {
        "family": module.FAMILY,
        "dump_date": dump_date,
        "skipped_stub_datasets": sorted(module.SKIPPED_STUB_DATASETS),
        "datasets": datasets_meta,
    }
    return paths, selection


def test_end_to_end_hash_only_receipts_free_build_and_dry_run(tmp_path, monkeypatch):
    bulk_dir = tmp_path / "bulk"
    _, selection = _build_fixture_pack(bulk_dir)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    build_dir = tmp_path / "build"

    artifact, evidence_dir, summary = pipeline.build(
        build_dir,
        dump_date="2026-09-30",
        bulk_dir=bulk_dir,
        selection=selection,
        archive_root=raw_root,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    assert summary["family"] == module.FAMILY
    assert summary["evidence_policy"] == "hash_only"
    assert summary["total_rows"] == 19 * 2
    assert len(summary["tables"]) == 19
    assert set(summary["skipped_stub_datasets"]) == module.SKIPPED_STUB_DATASETS

    # Verify hash_only: zero raw evidence blobs uploaded, every raw retention has body_retained=False.
    blobs_dir = evidence_dir / "blobs"
    assert not blobs_dir.exists() or [p for p in blobs_dir.rglob("*") if p.is_file()] == []
    journal_events = [json.loads(line) for line in (evidence_dir / JOURNAL).read_text().splitlines() if line.strip()]
    retained = [e for e in journal_events if e.get("stage") == pipeline.STAGE_EXPORT]
    assert len(retained) == 19
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in retained)

    # Verify raw visual edge cases survived cleanly in typed Parquet.
    courts_tbl = pq.read_table(build_dir / "generation" / "court_courts.parquet")
    assert courts_tbl.schema.equals(module.SCHEMAS["court_courts"])
    courts_rows = {r["court_id"]: r for r in courts_tbl.to_pylist()}
    assert courts_rows["scotus"]["notes"] == 'Line one\r\nLine "two" with \\slash'
    assert courts_rows["scotus"]["parent_court_id"] is None
    assert courts_rows["ca9"]["notes"] == ""

    people_rows = {r["person_id"]: r for r in pq.read_table(build_dir / "generation" / "court_people.parquet").to_pylist()}
    assert people_rows["100"]["date_dob"] == "1697-09-17"
    assert people_rows["200"]["fjc_id"] == "3979311"

    disc_rows = {
        r["financial_disclosure_id"]: r
        for r in pq.read_table(build_dir / "generation" / "court_financial_disclosures.parquet").to_pylist()
    }
    assert disc_rows["700"]["report_type"] == -1
    assert disc_rows["700"]["addendum_content_raw"] == "Part VIII line 1\nPart VIII line 2"

    # Receipts-free publication into an in-memory Store.
    index = publication.publish_generation(
        build_dir / "generation",
        client=Store(),
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(evidence_dir,),
    )
    entry = index["families"][module.FAMILY]
    assert entry["artifactDigest"] == artifact.pin.artifact_digest
    assert entry.get("etlReceipts") is None
    assert len(entry["tables"]) == 19

    # Explorer metadata documents all 19 tables cleanly.
    bundle = build_bundle(index)
    for spec in module.TABLE_SPECS:
        meta = bundle["tables"][spec.table]
        assert meta["metadataStatus"] == meta["sourceStatus"] == "documented"
        assert meta["recordIdentity"]["columns"] == [spec.primary_key]
        assert meta["family"] == module.FAMILY
        assert [src["id"] for src in meta["sources"]] == ["courts"]

    # publish-local-generation --dry-run --scratch-raw accepts the candidate receipts-free.
    live = tmp_path / "live-publication.v2.json"
    live.write_text(json.dumps(publication.empty_index()))
    dry_out = tmp_path / "dry-run-out"
    local_publication.main(
        [
            "--generation",
            str(build_dir / "generation"),
            "--family",
            module.FAMILY,
            "--evidence",
            str(evidence_dir),
            "--output",
            str(dry_out),
            "--dry-run",
            "--scratch-raw",
            "--live-index",
            str(live),
        ]
    )
    receipt = json.loads((dry_out / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["family"] == module.FAMILY
    assert receipt["etlReceipts"] is None
    assert len(receipt["tables"]) == 19

    # Local MCP connection queries joined tables cleanly.
    monkeypatch.setattr(mcp_server, "DATA_DIR", build_dir / "generation")
    with mcp_server._build_connection() as con:
        joined = con.execute(
            """
            SELECT p.person_id, pos.position_id, pos.appointer_id, d.report_type
            FROM court_people p
            JOIN court_people_positions pos ON pos.person_id = p.person_id
            JOIN court_financial_disclosures d ON d.person_id = p.person_id
            ORDER BY p.person_id
            """
        ).fetchall()
        assert joined == [("100", "500", None, -1), ("200", "501", "500", 1)]


@pytest.mark.parametrize("stub", sorted(module.SKIPPED_STUB_DATASETS))
def test_skipped_stubs_are_explicitly_refused(tmp_path, stub):
    bulk_dir = tmp_path / "bulk"
    paths, selection = _build_fixture_pack(bulk_dir)

    stub_file = bulk_dir / f"{stub}-2026-09-30.csv.bz2"
    stub_file.write_bytes(bz2.compress(b'"id"\n'))

    # Transform refuses skipped stubs.
    with pytest.raises(ValueError, match="explicitly excluded"):
        module.build_courtlistener_reference_tables({**paths, stub: stub_file}, tmp_path / "out")

    # Pipeline refuses skipped stubs in selection.
    bad_selection = {
        **selection,
        "datasets": {
            **selection["datasets"],
            stub: {
                "dataset": stub,
                "filename": stub_file.name,
                "url": f"https://com-courtlistener-storage.s3.amazonaws.com/bulk-data/{stub_file.name}",
                "byte_size": stub_file.stat().st_size,
                "sha256": "sha256:" + hashlib.sha256(stub_file.read_bytes()).hexdigest(),
            },
        },
    }
    with pytest.raises(ValueError, match="excluded stub"):
        pipeline.build(tmp_path / f"build-{stub}", bulk_dir=bulk_dir, selection=bad_selection)


def test_refuses_non_hash_only_policy_and_corrupt_csv_inputs(tmp_path):
    bulk_dir = tmp_path / "bulk"
    paths, selection = _build_fixture_pack(bulk_dir)

    with pytest.raises(ValueError, match="policy='hash_only'"):
        pipeline.build(tmp_path / "bad-policy", bulk_dir=bulk_dir, selection=selection, evidence_policy="full")

    # Duplicate primary key fails closed.
    spec = module.SPECS_BY_DATASET["courts"]
    row = _default_row(spec, 1)
    dup_path = tmp_path / "dup-courts.csv.bz2"
    _write_pg_bz2(dup_path, spec.source_columns, [row, row])
    with pytest.raises(ValueError, match="duplicate court_id"):
        module.build_reference_table(spec.dataset, dup_path, tmp_path / "dup-out")

    # Malformed boolean fails closed.
    bad_bool = dict(row, in_use="maybe")
    bad_bool_path = tmp_path / "bad-bool.csv.bz2"
    _write_pg_bz2(bad_bool_path, spec.source_columns, [bad_bool])
    with pytest.raises(ValueError, match="canonical PostgreSQL boolean"):
        module.build_reference_table(spec.dataset, bad_bool_path, tmp_path / "bool-out")

    # Malformed integer fails closed.
    bad_int = dict(row, pacer_court_id="not_an_int")
    bad_int_path = tmp_path / "bad-int.csv.bz2"
    _write_pg_bz2(bad_int_path, spec.source_columns, [bad_int])
    with pytest.raises(ValueError, match="valid BIGINT integer"):
        module.build_reference_table(spec.dataset, bad_int_path, tmp_path / "int-out")

    # Header drift fails closed.
    bad_hdr_path = tmp_path / "bad-hdr.csv.bz2"
    _write_pg_bz2(bad_hdr_path, (*spec.source_columns[:-1], "drifted_column"), [row])
    with pytest.raises(ValueError, match="header differs from expected"):
        module.build_reference_table(spec.dataset, bad_hdr_path, tmp_path / "hdr-out")

    # Reuse of existing output dir fails closed.
    existing = tmp_path / "already-exists"
    existing.mkdir()
    with pytest.raises(ValueError, match="fresh output directory"):
        pipeline.build(existing, bulk_dir=bulk_dir, selection=selection)


def test_registration_parity_joins_and_receipts_free_invariants():
    from spicy_regs import etl_policy_registry

    expected_tables = tuple(sorted(module.SCHEMAS))
    assert len(expected_tables) == 19

    # Receipts-free: no etl_policies JSON for any of the 19 tables.
    installed = etl_policy_registry.installed_policies()
    for table in expected_tables:
        assert not (REPO_ROOT / "src" / "spicy_regs" / "etl_policies" / f"{table}.json").exists()
        assert table not in installed

    # local_publication + odcs_contracts + explorer_sources + freshness cadence
    assert module.FAMILY in local_publication.LOCAL_FAMILIES
    assert local_publication._family_schemas(module.FAMILY) == module.SCHEMAS
    assert odcs_contracts.FAMILY_TABLES[module.FAMILY] == expected_tables
    assert odcs_contracts.FAMILY_DOMAIN_ASSIGNMENTS[module.FAMILY] == ("spicygov", ("SpicyEntities",))

    explorer_sources = json.loads((REPO_ROOT / "src/spicy_regs/explorer_sources.json").read_text())
    assert explorer_sources["families"][module.FAMILY]["sources"] == ["courts"]
    assert (
        explorer_sources["families"][module.FAMILY]["evidence"]
        == "src/spicy_regs/transforms/build_courtlistener_reference.py"
    )

    cadence = freshness.FAMILY_CADENCE[module.FAMILY]
    assert (cadence.months, cadence.release_lag, cadence.grace) == (3, 1, 30)

    # Dictionary + MCP parity across all 19 tables.
    expected_dd_schemas = dd.expected_schemas()
    descriptions = dd.load_descriptions()
    for spec in module.TABLE_SPECS:
        assert spec.table in dd.TABLES
        assert spec.table in dd.MCP_QUERYABLE
        assert spec.table in mcp_server.TABLES
        assert expected_dd_schemas[spec.table] == described_schema(spec.schema)
        entry = descriptions[spec.table]
        assert entry["subject"] == "courts"
        assert entry["identity_columns"] == [spec.primary_key]
        assert entry["coverage"].startswith("Not a range.")
        assert dd.coverage_prose_errors(spec.table, entry["coverage"], str(entry["measured_on"])) == []
        assert dd.data_quality_prose_errors(spec.table, entry["data_quality"]) == []
        assert dd.receipt_pointers(entry) == []

    # Cross-family FJC bridge and appointer self-FK declared cleanly.
    joins_by_pair = {(j.child, j.child_columns, j.parent, j.parent_columns): j for j in table_joins.JOINS}
    fjc_join = joins_by_pair[("court_people", ("fjc_id",), "fjc_judges", ("jid_raw",))]
    assert fjc_join.kind == "unmeasured" and fjc_join.expected_cardinality == "one"
    appointer_join = joins_by_pair[
        ("court_people_positions", ("appointer_id",), "court_people_positions", ("position_id",))
    ]
    assert appointer_join.kind == "unmeasured" and appointer_join.expected_cardinality == "one"

    # managed_only prevents bare legacy fallback when not in publication index.
    with pytest.MonkeyPatch.context() as mp:
        from spicy_regs.sources import publication as pub
        from tests.test_generation_mcp import connection_fixture

        mp.setattr(mcp_server, "DATA_DIR", None)
        built = connection_fixture(mp, pub.empty_index(), {}, tables=("court_people", "court_financial_disclosures"))
        mcp_server._build_connection()
        (con,) = built
        try:
            assert con.seen == []
            avail = mcp_server._available_tables(con.cursor())
            assert "court_people" not in avail
            assert "court_financial_disclosures" not in avail
        finally:
            con.close()


def test_acquire_then_build_round_trip_via_raw_archive(tmp_path, monkeypatch):
    """Mock-transport acquire() -> CentralRawArchiveStore -> build(bulk_dir=None) round-trip."""
    staging_dir = tmp_path / "served"
    paths, expected_selection = _build_fixture_pack(staging_dir)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    monkeypatch.delenv("COURTLISTENER_BULK_DIR", raising=False)

    payloads_by_url: dict[str, tuple[bytes, str]] = {}
    bulk_objects: list[BulkObject] = []
    for spec in module.TABLE_SPECS:
        meta = expected_selection["datasets"][spec.dataset]
        payload = paths[spec.dataset].read_bytes()
        etag = f'"{hashlib.md5(payload).hexdigest()}"'
        obj = BulkObject(
            key=f"bulk-data/{meta['filename']}",
            size=len(payload),
            last_modified="2026-09-30T12:00:00.000Z",
            etag=etag,
        )
        payloads_by_url[obj.url] = (payload, etag)
        bulk_objects.append(obj)

    def _handler(request: httpx.Request) -> httpx.Response:
        entry = payloads_by_url.get(str(request.url))
        if entry is None:
            return httpx.Response(404, content=b"not found")
        body, etag = entry
        return httpx.Response(
            200,
            content=body,
            headers={"ETag": etag, "Content-Type": "application/x-bzip2"},
        )

    acq_dir = tmp_path / "acq"
    selection = pipeline.acquire(
        acq_dir,
        dump_date=date(2026, 9, 30),
        objects=bulk_objects,
        transport=httpx.MockTransport(_handler),
    )

    assert selection["family"] == module.FAMILY
    assert selection["dump_date"] == "2026-09-30"
    assert len(selection["datasets"]) == 19
    assert set(selection["skipped_stub_datasets"]) == module.SKIPPED_STUB_DATASETS

    # Every acquired archive lives as an extensionless CAS object in CentralRawArchiveStore.
    store = open_raw(raw_root)
    for spec in module.TABLE_SPECS:
        entry = selection["datasets"][spec.dataset]
        assert entry["sha256"] == expected_selection["datasets"][spec.dataset]["sha256"]
        stored = raw_original(store, entry["sha256"], entry["byte_size"])
        assert stored.is_file()
        assert stored.suffix == ""

    build_dir = tmp_path / "build-from-raw"
    artifact, evidence_dir, summary = pipeline.build(
        build_dir,
        dump_date="2026-09-30",
        bulk_dir=None,
        selection=selection,
        archive_root=raw_root,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    assert artifact.pin.artifact_digest.startswith("sha256:")
    assert summary["evidence_policy"] == "hash_only"
    assert summary["total_rows"] == 19 * 2
    assert len(summary["tables"]) == 19

    blobs_dir = evidence_dir / "blobs"
    assert not blobs_dir.exists() or [p for p in blobs_dir.rglob("*") if p.is_file()] == []
    courts_rows = {
        r["court_id"]: r for r in pq.read_table(build_dir / "generation" / "court_courts.parquet").to_pylist()
    }
    assert set(courts_rows) == {"scotus", "ca9"}


def test_compressed_decompressed_ceilings_and_courts_single_piece_bound(tmp_path, monkeypatch):
    """Enforce compressed/decompressed size bounds (bz2 bomb guard) and courts single-piece bound."""
    bulk_dir = tmp_path / "bulk"
    paths, _ = _build_fixture_pack(bulk_dir)

    # 1. Oversize compressed export refused BEFORE hashing.
    courts_path = paths["courts"]
    compressed_size = courts_path.stat().st_size
    with monkeypatch.context() as mp:
        mp.setattr(module, "_file_sha256", lambda p: pytest.fail(f"must not hash oversize export {p}"))
        with pytest.raises(ValueError, match="exceeds max_compressed_bytes"):
            module.build_reference_table(
                "courts",
                courts_path,
                tmp_path / "out-comp",
                max_compressed_bytes=compressed_size - 1,
            )

    # 2. Symlink refused BEFORE hashing.
    symlink_path = tmp_path / "courts-link.csv.bz2"
    symlink_path.symlink_to(courts_path)
    with monkeypatch.context() as mp:
        mp.setattr(module, "_file_sha256", lambda p: pytest.fail(f"must not hash symlink {p}"))
        with pytest.raises(ValueError, match="regular file"):
            module.build_reference_table("courts", symlink_path, tmp_path / "out-sym")

    # 3. High-ratio bzip2 payload exceeding max_decompressed_bytes fails closed without committing Parquet.
    spec = module.SPECS_BY_DATASET["courthouses"]
    many_rows = []
    for idx in range(1, 200):
        row = _default_row(spec, idx)
        row["building_name"] = "A" * 512
        many_rows.append(row)
    bomb_path = tmp_path / "courthouses-bomb.csv.bz2"
    _write_pg_bz2(bomb_path, spec.source_columns, many_rows)
    bomb_out = tmp_path / "out-bomb"
    with pytest.raises(ValueError, match="exceeds max_decompressed_bytes"):
        module.build_reference_table(
            "courthouses",
            bomb_path,
            bomb_out,
            max_decompressed_bytes=4096,
            piece_bytes=1 << 20,
            parse_workers=2,
            decompression_threads=2,
        )
    assert not (bomb_out / spec.output).exists()

    # 4. Alphabetic primary-key `courts` table refuses piece_bytes <= decompressed size (single-piece bound).
    courts_out = tmp_path / "out-courts-split"
    with pytest.raises(ValueError, match="alphabetic primary key requires single-piece non-split decoding"):
        module.build_reference_table(
            "courts",
            courts_path,
            courts_out,
            piece_bytes=128,
            parse_workers=2,
            decompression_threads=2,
        )
    assert not (courts_out / "court_courts.parquet").exists()

    # 5. Header-only (zero-row) `courts` export reports "export contains zero data rows" before single-piece check.
    empty_courts_path = tmp_path / "courts-empty.csv.bz2"
    _write_pg_bz2(empty_courts_path, module.SPECS_BY_DATASET["courts"].source_columns, [])
    empty_courts_out = tmp_path / "out-courts-empty"
    with pytest.raises(ValueError, match="export contains zero data rows"):
        module.build_reference_table(
            "courts",
            empty_courts_path,
            empty_courts_out,
            piece_bytes=1 << 20,
            parse_workers=2,
            decompression_threads=2,
        )
    assert not (empty_courts_out / "court_courts.parquet").exists()
