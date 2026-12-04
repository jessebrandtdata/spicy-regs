"""Tests for externalized per-family member manifests and the coarse <=50 partition budget (ss-50gf)."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import canonical_json_bytes

from spicy_regs import cli, local_publication, mcp_server
from spicy_regs.generation_audit import Declaration, audit
from spicy_regs.generations import build_generation
from spicy_regs.local_data import local_selection, verify_local_members
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication as pub
from spicy_regs.sources.disk_store import DiskStore
from tests.generation_fakes import Store
from tests.test_generation_audit import public_base
from tests.test_generation_mcp import connection_fixture
from tests.test_local_mcp import serve
from tests.test_mcp_server import _records, _tool_data

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def _write_partitioned_table(
    root: Path,
    table_name: str,
    partitions: list[tuple[str, int]],
    *,
    col: str = "shard",
    parts_per_partition: int = 1,
) -> Path:
    table_dir = root / table_name
    for value, rows_per_part in partitions:
        for part_idx in range(parts_per_partition):
            out = table_dir / f"{col}={value}" / f"part-{part_idx:06d}.parquet"
            out.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(
                pa.table({
                    "id": [f"{value}-{part_idx}-{i}" for i in range(rows_per_part)],
                    col: [value] * rows_per_part,
                }),
                out,
                store_schema=False,
            )
    return table_dir


def _build_and_publish_split(
    tmp_path: Path,
    store: Store,
    *,
    name: str,
    family: str = "demo-family",
    table_name: str = "demo_events",
    partitions: list[tuple[str, int]],
    parts_per_partition: int = 1,
    col: str = "shard",
    extra_table_name: str | None = None,
    prior: dict | None = None,
    allow_over_partition_tables: frozenset[str] = frozenset(),
) -> dict:
    src = tmp_path / f"{name}-src"
    files = [_write_partitioned_table(src, table_name, partitions, col=col, parts_per_partition=parts_per_partition)]
    expected_keys = [f"{table_name}.parquet"]
    partitioned = {f"{table_name}.parquet": (col,)}
    if extra_table_name is not None:
        files.append(_write_partitioned_table(src, extra_table_name, partitions[:2], col=col))
        expected_keys.append(f"{extra_table_name}.parquet")
        partitioned[f"{extra_table_name}.parquet"] = (col,)
    gen_dir = tmp_path / f"{name}-gen"
    build_generation(
        gen_dir,
        family=family,
        files=files,
        expected_keys=expected_keys,
        partitioned=partitioned,
        read_snapshot=prior,
    )
    return pub.publish_generation(
        gen_dir,
        client=store,
        bucket="test",
        prior_index=prior or pub.empty_index(),
        allow_over_partition_tables=allow_over_partition_tables,
    )


def _serve_store(monkeypatch, store: Store, base_url: str = "https://data.test") -> list[str]:
    """Serve ``store.objects`` over mocked httpx.stream and record requested object keys."""
    requested: list[str] = []
    prefix = base_url.rstrip("/") + "/"

    @contextmanager
    def stream(method, url, **kwargs):
        assert str(url).startswith(prefix), f"unexpected url: {url}"
        key = str(url).removeprefix(prefix)
        requested.append(key)
        request = httpx.Request(method, url)
        if key in store.objects:
            yield httpx.Response(200, content=store.objects[key], request=request)
        else:
            yield httpx.Response(404, request=request)

    monkeypatch.setattr(httpx, "stream", stream)
    monkeypatch.setenv("R2_PUBLIC_URL", base_url)
    return requested


# --------------------------------------------------------------------------- #
# 1. O(1) publication.v2.json scaling proof
# --------------------------------------------------------------------------- #
def test_publication_v2_scales_o1_with_member_count(tmp_path):
    """Publishing 5 vs 50 partitions produces O(1) byte growth in publication.v2.json (vs >10 KiB linear inline)."""
    store_5 = Store()
    idx_5 = _build_and_publish_split(
        tmp_path, store_5, name="p5", partitions=[(f"s{i:03d}", 2) for i in range(5)]
    )
    store_50 = Store()
    idx_50 = _build_and_publish_split(
        tmp_path, store_50, name="p50", partitions=[(f"s{i:03d}", 2) for i in range(50)]
    )

    desc_5 = idx_5["families"]["demo-family"]["tables"]["demo_events.parquet"]
    desc_50 = idx_50["families"]["demo-family"]["tables"]["demo_events.parquet"]
    assert "members" not in desc_5 and "memberManifest" in desc_5 and desc_5["memberCount"] == 5
    assert "members" not in desc_50 and "memberManifest" in desc_50 and desc_50["memberCount"] == 50

    ext_bytes_5 = len(store_5.objects[pub.INDEX_V2_KEY])
    ext_bytes_50 = len(store_50.objects[pub.INDEX_V2_KEY])
    # Externalized descriptor size is O(1): only integer digit widths (memberCount/rows/byteSize) can differ.
    assert abs(ext_bytes_50 - ext_bytes_5) <= 16

    inline_bytes_5 = len(canonical_json_bytes(pub.hydrate_index(idx_5, client=store_5, bucket="test")))
    inline_bytes_50 = len(canonical_json_bytes(pub.hydrate_index(idx_50, client=store_50, bucket="test")))
    assert inline_bytes_50 - inline_bytes_5 > 8_000
    assert inline_bytes_50 - ext_bytes_50 > 8_000
    assert inline_bytes_50 > 10 * ext_bytes_50

    # Round-trip member resolution matches hydrated inline members byte-for-byte.
    resolved_50 = pub.resolve_table_member_descriptors(
        idx_50["families"]["demo-family"], "demo_events.parquet", client=store_50, bucket="test"
    )
    assert len(resolved_50) == 50
    assert resolved_50 == pub.hydrate_index(idx_50, client=store_50, bucket="test")["families"]["demo-family"]["tables"]["demo_events.parquet"]["members"]


# --------------------------------------------------------------------------- #
# 2. Mixed backward compatibility (single + legacy inline + externalized)
# --------------------------------------------------------------------------- #
def test_mixed_index_reads_single_inline_and_externalized_across_readers_mcp_cli_and_audit(tmp_path, monkeypatch):
    """One publication.v2.json with single-file, legacy inline split, and externalized split tables works everywhere."""
    store = Store()

    # Family A: single-file table
    single_src = tmp_path / "single-src"
    single_src.mkdir()
    pq.write_table(pa.table({"id": ["s-1", "s-2"]}), single_src / "single_items.parquet", store_schema=False)
    single_gen = tmp_path / "single-gen"
    build_generation(single_gen, family="single-family", files=[single_src / "single_items.parquet"], expected_keys=("single_items.parquet",))
    idx = pub.publish_generation(single_gen, client=store, bucket="test", prior_index=pub.empty_index())

    # Family B: split table converted into legacy inline members in publication.v2.json
    idx = _build_and_publish_split(
        tmp_path,
        store,
        name="legacy-inline",
        family="inline-family",
        table_name="inline_events",
        partitions=[("2024", 2), ("2025", 3)],
        prior=idx,
    )
    idx = pub.hydrate_index(idx, tables=("inline_events",), client=store, bucket="test")
    store.objects[pub.INDEX_V2_KEY] = canonical_json_bytes(idx)

    # Family C: TWO externalized split tables sharing one pinned members.json
    idx = _build_and_publish_split(
        tmp_path,
        store,
        name="externalized",
        family="ext-family",
        table_name="ext_primary",
        extra_table_name="ext_secondary",
        partitions=[("a", 2), ("b", 3), ("c", 4)],
        prior=idx,
    )
    assert "members" in idx["families"]["inline-family"]["tables"]["inline_events.parquet"]
    assert "memberManifest" in idx["families"]["ext-family"]["tables"]["ext_primary.parquet"]
    assert "memberManifest" in idx["families"]["ext-family"]["tables"]["ext_secondary.parquet"]
    assert pub.is_split_table(idx["families"]["inline-family"]["tables"]["inline_events.parquet"])
    assert pub.is_split_table(idx["families"]["ext-family"]["tables"]["ext_primary.parquet"])
    assert pub.is_externalized_split_table(idx["families"]["ext-family"]["tables"]["ext_primary.parquet"])
    assert pub.table_member_count(idx["families"]["ext-family"]["tables"]["ext_primary.parquet"]) == 3
    pin = pub.table_pin(idx, "ext_primary.parquet")
    assert pin["tableDescriptorDigest"].startswith("sha256:") and pin["family"] == "ext-family"

    requested = _serve_store(monkeypatch, store, "https://data.test")
    loaded = pub.load_index("https://data.test")
    assert isinstance(loaded, pub.PublicationIndex) and loaded.base_url == "https://data.test"

    # published_urls deduplicates ext-family/members.json to a SINGLE HTTP fetch across both tables.
    requested.clear()
    urls = pub.published_urls("https://data.test", index=loaded)
    assert len(urls["single_items"]) == 1
    assert len(urls["inline_events"]) == 2
    assert len(urls["ext_primary"]) == 3
    assert len(urls["ext_secondary"]) == 2
    ext_manifest_key = f"{loaded['families']['ext-family']['prefix']}/members.json"
    assert requested.count(ext_manifest_key) == 1

    # DuckDB / MCP server queries BOTH legacy inline and externalized split tables cleanly.
    locations: dict[str, Path] = {}
    for table_key in ("single_items.parquet", "inline_events.parquet", "ext_primary.parquet", "ext_secondary.parquet"):
        for member in pub.table_members(loaded, table_key):
            local_pq = tmp_path / "mcp-pq" / member.path
            local_pq.parent.mkdir(parents=True, exist_ok=True)
            local_pq.write_bytes(store.objects[member.path])
            locations[member.path] = local_pq
    built = connection_fixture(monkeypatch, loaded, locations, tables=())
    orig_bounded_get = pub._bounded_get
    mcp_manifest_url = f"{mcp_server.R2_BASE_URL}/{ext_manifest_key}"

    def bounded_get_with_manifest(url, **kwargs):
        if url == mcp_manifest_url:
            return store.objects[ext_manifest_key]
        return orig_bounded_get(url, **kwargs)

    monkeypatch.setattr(pub, "_bounded_get", bounded_get_with_manifest)
    mcp_server._build_connection()
    [con] = built
    try:
        assert con.inner.execute("SELECT shard, count(*) FROM inline_events GROUP BY 1 ORDER BY 1").fetchall() == [
            ("2024", 2), ("2025", 3)
        ]
        assert con.inner.execute("SELECT shard, count(*) FROM ext_primary GROUP BY 1 ORDER BY 1").fetchall() == [
            ("a", 2), ("b", 3), ("c", 4)
        ]
    finally:
        con.inner.close()

    # Restore real _bounded_get over _serve_store for _immutable_metadata_inputs, CLI download, and mirror checks.
    monkeypatch.undo()
    requested = _serve_store(monkeypatch, store, "https://data.test")
    monkeypatch.setattr(mcp_server, "R2_BASE_URL", "https://data.test")
    mcp_server._MEMBER_MANIFEST_CACHE.clear()
    requested.clear()
    single_prefix = loaded["families"]["single-family"]["prefix"]
    meta_inputs = mcp_server._immutable_metadata_inputs(
        loaded,
        None,
        frozenset({f"https://data.test/{single_prefix}/single_items.parquet"}),
    )
    assert meta_inputs is not None
    assert f"https://data.test/{single_prefix}/single_items.parquet" in meta_inputs
    assert ext_manifest_key not in requested

    # CLI download hydrates selected externalized split table so offline local_selection / verify_local_members work
    # with ZERO network calls.
    download_dir = tmp_path / "offline-data"
    cli.cmd_download(argparse.Namespace(output_dir=download_dir, types=["ext_primary"], force=False))
    monkeypatch.setattr(httpx, "stream", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("offline read hit network")))
    selection = local_selection(download_dir)
    assert len(selection.paths("ext_primary")) == 3
    verified = verify_local_members(selection)
    assert len(verified) == 3
    con_local, server_local = serve(monkeypatch, download_dir)
    try:
        res = _tool_data(server_local, "query_sql", {"sql": "SELECT count(*) AS n FROM ext_primary"})
        assert _records(res) == [{"n": 9}]
    finally:
        con_local.close()

    # Generation audit passes cleanly on externalized split family.
    decl = {"ext_primary": Declaration((("id", "VARCHAR"), ("shard", "VARCHAR")), ("id",), "test")}
    report = audit(public_base(store, tmp_path / "pub-audit"), family="ext-family", table="ext_primary", declarations=decl)
    assert report["findings"] == []
    assert report["sections"]["publication"]["tables"]["ext_primary.parquet"]["index_equals_manifest"] is True
    assert len(report["sections"]["publication"]["tables"]["ext_primary.parquet"]["manifest"]) == 3

    # Mirror & restore_family support externalized split tables cleanly.
    _serve_store(monkeypatch, store, "https://data.test")
    entry_ext = loaded["families"]["ext-family"]
    mirror_dir = tmp_path / "mirror"
    pub.mirror_generation(mirror_dir, entry_ext, base_url="https://data.test")
    assert (mirror_dir / entry_ext["prefix"] / "members.json").is_file()
    assert len(list((mirror_dir / entry_ext["prefix"] / "ext_primary").rglob("*.parquet"))) == 3

    # Remove ext-family from index and restore_family back cleanly.
    reduced = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    saved_entry = reduced["families"].pop("ext-family")
    store.objects[pub.INDEX_V2_KEY] = canonical_json_bytes(reduced)
    restored = pub.restore_family(store, "test", "ext-family", saved_entry, expected=None)
    assert "ext-family" in restored["families"]


# --------------------------------------------------------------------------- #
# 3. Fail-closed tamper detection and schema validation
# --------------------------------------------------------------------------- #
def test_externalized_manifest_rejects_tampering_and_invalid_descriptors(tmp_path):
    """Tampered members.json, wrong memberCount/digest/size, path traversal, or mixed keys fail closed."""
    store = Store()
    idx = _build_and_publish_split(
        tmp_path, store, name="tamper", partitions=[("p1", 2), ("p2", 3)]
    )
    entry = idx["families"]["demo-family"]
    table = entry["tables"]["demo_events.parquet"]
    manifest_key = f"{entry['prefix']}/members.json"
    raw_manifest = store.objects[manifest_key]

    # Tampered digest in manifest bytes -> PublicationError
    bad_bytes = raw_manifest[:-1] + (b" " if raw_manifest[-1:] != b" " else b"\n")
    with pytest.raises(pub.PublicationError, match="differs from its pinned digest"):
        pub.parse_external_table_members("demo_events.parquet", table, bad_bytes)

    # Wrong byteSize -> PublicationError
    with pytest.raises(pub.PublicationError, match="byteSize"):
        pub.parse_external_table_members("demo_events.parquet", table, raw_manifest + b" ")

    # Tampered memberCount (re-signed manifest won't match memberCount) -> PublicationError
    wrong_count_table = {**table, "memberCount": 3}
    with pytest.raises(pub.PublicationError, match="expected memberCount 3"):
        pub.parse_external_table_members("demo_events.parquet", wrong_count_table, raw_manifest)

    # Tampered member row sum inside a freshly re-hashed manifest -> PublicationError
    doc = json.loads(raw_manifest)
    for m in doc["members"]:
        if m.get("objectKey", "").startswith("demo_events/"):
            m["recordCount"] += 1
            break
    rehashed_raw = canonical_json_bytes(doc)
    rehashed_table = {
        **table,
        "memberManifest": {
            "key": "members.json",
            "byteSize": len(rehashed_raw),
            "sha256": "sha256:" + hashlib.sha256(rehashed_raw).hexdigest(),
        },
    }
    with pytest.raises(pub.PublicationError, match="Invalid externalized member manifest"):
        pub.parse_external_table_members("demo_events.parquet", rehashed_table, rehashed_raw)

    # Invalid publication.v2.json descriptors fail at parse_index time.
    hydrated = pub.hydrate_index(idx, client=store, bucket="test")
    inline_members = hydrated["families"]["demo-family"]["tables"]["demo_events.parquet"]["members"]
    invalid_variants: list[dict[str, Any]] = [
        {**table, "members": inline_members},  # both inline and externalized
        {**table, "sha256": "sha256:" + "0" * 64},  # both single-file sha256 and externalized
        {k: v for k, v in table.items() if k != "memberCount"},  # missing memberCount
        {k: v for k, v in table.items() if k != "partitionColumns"},  # missing partitionColumns
        {**table, "memberCount": 0},  # zero memberCount
        {**table, "memberManifest": {**table["memberManifest"], "key": "../members.json"}},  # traversal
        {**table, "memberManifest": {**table["memberManifest"], "key": "sub/members.json"}},  # nested path
    ]
    for bad_table in invalid_variants:
        bad_idx = {
            **idx,
            "families": {
                "demo-family": {**entry, "tables": {"demo_events.parquet": bad_table}},
            },
        }
        with pytest.raises(pub.PublicationError, match="Invalid publication index"):
            pub.parse_index(json.dumps(bad_idx).encode())

    # Version 1 refuses externalized split tables.
    with pytest.raises(pub.PublicationError, match="Invalid publication index"):
        pub.parse_index(json.dumps({**idx, "version": 1}).encode())

    # Missing local manifest under local_root produces actionable --prior-root error.
    with pytest.raises(pub.PublicationError, match="--prior-root"):
        pub.resolve_table_member_descriptors(entry, "demo_events.parquet", local_root=tmp_path / "empty-dir")

    # Audit catches tampered externalized memberManifest digest in publication.v2.json.
    tampered_idx = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    tampered_idx["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberManifest"]["sha256"] = "sha256:" + "0" * 64
    store.objects[pub.INDEX_V2_KEY] = canonical_json_bytes(tampered_idx)
    decl = {"demo_events": Declaration((("id", "VARCHAR"), ("shard", "VARCHAR")), ("id",), "test")}
    report = audit(public_base(store, tmp_path / "tampered-audit"), family="demo-family", table="demo_events", declarations=decl)
    assert any(f["code"] == "index-equals-manifest-false" for f in report["findings"])


# --------------------------------------------------------------------------- #
# 4. Coarse partition budget (<=50 members/table, target ~250-500 MiB shards)
# --------------------------------------------------------------------------- #
def test_partition_budget_enforces_50_member_cap_with_grandfathering_and_override(tmp_path):
    """New tables are capped at <=50 members; legacy >50 tables are grandfathered at <=prior count; override works."""
    assert pub.MAX_TABLE_MEMBERS == 50

    # 50 members passes cleanly.
    store_ok = Store()
    idx_50 = _build_and_publish_split(
        tmp_path, store_ok, name="cap50", partitions=[(f"p{i:03d}", 1) for i in range(50)]
    )
    assert idx_50["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 50

    # 51 members on a new table refuses with actionable <=50 and 250-500 MiB guidance.
    store_new = Store()
    with pytest.raises(pub.PublicationError, match=r"coarse partition budget.*50.*250-500 MiB.*--allow-over-partition-table"):
        _build_and_publish_split(
            tmp_path, store_new, name="cap51-new", partitions=[(f"p{i:03d}", 1) for i in range(51)]
        )
    assert not store_new.writes

    # Explicit override admits a genuinely large >50-member table.
    idx_51 = _build_and_publish_split(
        tmp_path,
        store_new,
        name="cap51-override",
        partitions=[(f"p{i:03d}", 1) for i in range(51)],
        allow_over_partition_tables=frozenset({"demo_events.parquet"}),
    )
    assert idx_51["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 51

    # Growing an existing <=50 table from 50 -> 51 refuses without override.
    with pytest.raises(pub.PublicationError, match=r"coarse partition budget.*50"):
        _build_and_publish_split(
            tmp_path,
            store_ok,
            name="grow-50-to-51",
            partitions=[(f"p{i:03d}", 1) for i in range(51)],
            prior=idx_50,
        )

    # Grandfathered legacy >50 table (54 members across 27 partitions x 2 parts each, modeling court_opinion_texts=77):
    store_gf = Store()
    idx_54 = _build_and_publish_split(
        tmp_path,
        store_gf,
        name="gf-seed",
        partitions=[(f"p{i:03d}", 2) for i in range(27)],
        parts_per_partition=2,
        allow_over_partition_tables=frozenset({"demo_events.parquet"}),
    )
    assert idx_54["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 54

    # Republishing at same count (54) succeeds without override (grandfathered).
    idx_54_same = _build_and_publish_split(
        tmp_path,
        store_gf,
        name="gf-same",
        partitions=[(f"p{i:03d}", 2) for i in range(27)],
        parts_per_partition=2,
        prior=idx_54,
    )
    assert idx_54_same["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 54

    # Growing grandfathered table from 54 -> 56 refuses without override...
    with pytest.raises(pub.PublicationError, match=r"Refusing to grow grandfathered over-partitioned table.*from 54 to 56"):
        _build_and_publish_split(
            tmp_path,
            store_gf,
            name="gf-grow-refused",
            partitions=[(f"p{i:03d}", 2) for i in range(28)],
            parts_per_partition=2,
            prior=idx_54_same,
        )

    # ...and succeeds with explicit override!
    idx_56 = _build_and_publish_split(
        tmp_path,
        store_gf,
        name="gf-grow-override",
        partitions=[(f"p{i:03d}", 2) for i in range(28)],
        parts_per_partition=2,
        prior=idx_54_same,
        allow_over_partition_tables=frozenset({"demo_events.parquet"}),
    )
    assert idx_56["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 56


@pytest.fixture
def demo_cli_family(monkeypatch):
    family = "demo-family"
    monkeypatch.setattr(local_publication, "LOCAL_FAMILIES", local_publication.LOCAL_FAMILIES | {family})
    return family


def test_local_publication_cli_enforces_and_overrides_partition_budget(tmp_path, demo_cli_family):
    """publish-local-generation --dry-run enforces <=50 members and accepts --allow-over-partition-table."""
    family = demo_cli_family
    src = tmp_path / "cli-src"
    table_dir = _write_partitioned_table(src, "opinions_sample", [(f"s{i:03d}", 1) for i in range(51)])
    ev = CaptureEvidence(tmp_path / "cli-ev", family)
    ev.retain_bytes(b"fixture", stage="fixture", raw_source=True)
    gen_dir = tmp_path / "cli-gen"
    build_generation(
        gen_dir,
        family=family,
        files=[table_dir],
        expected_keys=("opinions_sample.parquet",),
        partitioned={"opinions_sample.parquet": ("shard",)},
        inputs=ev.inputs(),
    )
    ev.finish()

    live_index = tmp_path / "empty-live.v2.json"
    live_index.write_bytes(canonical_json_bytes(pub.empty_index()))

    base_argv = [
        "--family",
        family,
        "--generation",
        str(gen_dir),
        "--evidence",
        str(ev.artifact_dir),
        "--dry-run",
        "--scratch-raw",
        "--live-index",
        str(live_index),
    ]
    with pytest.raises(pub.PublicationError, match=r"coarse partition budget.*50"):
        local_publication.main([*base_argv, "--output", str(tmp_path / "refused")])
    assert not (tmp_path / "refused").exists()

    # Unknown --allow-over-partition-table name must fail closed.
    with pytest.raises(pub.PublicationError, match=r"Over-partition override table\(s\) not declared"):
        local_publication.main([
            *base_argv,
            "--allow-over-partition-table",
            "does_not_exist.parquet",
            "--output",
            str(tmp_path / "unknown-override"),
        ])
    assert not (tmp_path / "unknown-override").exists()

    local_publication.main([
        *base_argv,
        "--allow-over-partition-table",
        "opinions_sample.parquet",
        "--output",
        str(tmp_path / "accepted"),
    ])
    receipt = json.loads((tmp_path / "accepted" / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["over_partition_tables"] == ["opinions_sample.parquet"]


def test_partition_budget_boundary_transitions_and_legacy_inline_grandfathering(tmp_path):
    """Single-file -> 51-member split refuses; legacy inline 77 -> 77 externalized and 54 -> 52 shrink succeed."""
    # 1. Single-file table -> 51-member split refuses without override (and accepts with override).
    store_sf = Store()
    single_pq = tmp_path / "single-src" / "demo_events.parquet"
    single_pq.parent.mkdir(parents=True)
    pq.write_table(
        pa.table({"id": [f"r{i}" for i in range(51)], "shard": [f"s{i:03d}" for i in range(51)]}),
        single_pq,
        store_schema=False,
    )
    gen_single = tmp_path / "single-gen"
    build_generation(
        gen_single,
        family="demo-family",
        files=[single_pq],
        expected_keys=("demo_events.parquet",),
    )
    idx_single = pub.publish_generation(gen_single, client=store_sf, bucket="live", prior_index=pub.empty_index())
    assert not pub.is_split_table(idx_single["families"]["demo-family"]["tables"]["demo_events.parquet"])

    with pytest.raises(pub.PublicationError, match=r"coarse partition budget.*50"):
        _build_and_publish_split(
            tmp_path,
            store_sf,
            name="single-to-51-refused",
            partitions=[(f"s{i:03d}", 1) for i in range(51)],
            prior=idx_single,
        )
    idx_51 = _build_and_publish_split(
        tmp_path,
        store_sf,
        name="single-to-51-override",
        partitions=[(f"s{i:03d}", 1) for i in range(51)],
        prior=idx_single,
        allow_over_partition_tables=frozenset({"demo_events.parquet"}),
    )
    assert idx_51["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 51

    # 2. Grandfathered legacy INLINE 77-member split -> 77-member EXTERNALIZED migration succeeds without override.
    store_legacy = Store()
    legacy_dir = _write_partitioned_table(tmp_path / "legacy77-src", "court_texts", [(f"b{i:03d}", 1) for i in range(77)])
    gen_legacy = tmp_path / "legacy77-gen"
    art_legacy = build_generation(
        gen_legacy,
        family="court-legacy",
        files=[legacy_dir],
        expected_keys=("court_texts.parquet",),
        partitioned={"court_texts.parquet": ("shard",)},
    )
    from rulespec_artifacts import LocalMemberSource, iter_member_descriptors

    legacy_entry = pub.generation_entry(
        art_legacy,
        iter_member_descriptors(art_legacy, LocalMemberSource(gen_legacy)),
        inline_members=True,
    )
    assert "members" in legacy_entry["tables"]["court_texts.parquet"]
    assert len(legacy_entry["tables"]["court_texts.parquet"]["members"]) == 77
    legacy_index, legacy_raw = pub._merge_family(
        {**pub.empty_index(), "version": 2},
        "court-legacy",
        {**legacy_entry, "publishedAt": pub._instant()},
    )
    store_legacy.put_object(Bucket="live", Key=pub.INDEX_V2_KEY, Body=legacy_raw)
    # Seed legacy generation files so server-side copy can reuse them if unchanged.
    for rel in LocalMemberSource(gen_legacy).keys():
        store_legacy.put_object(
            Bucket="live",
            Key=f"{legacy_entry['prefix']}/{rel}",
            Body=(gen_legacy / rel).read_bytes(),
        )
    migrated = _build_and_publish_split(
        tmp_path,
        store_legacy,
        name="legacy77-to-ext77",
        family="court-legacy",
        table_name="court_texts",
        partitions=[(f"b{i:03d}", 2) for i in range(77)],
        prior=legacy_index,
    )
    migrated_tbl = migrated["families"]["court-legacy"]["tables"]["court_texts.parquet"]
    assert pub.is_externalized_split_table(migrated_tbl)
    assert migrated_tbl["memberCount"] == 77

    # 3. Grandfathered shrink (54 -> 52 across same 26 partitions? Keep all 27 partitions while coalescing 2 parts -> 1 on two partitions: 54 -> 52).
    store_shrink = Store()
    idx_54 = _build_and_publish_split(
        tmp_path,
        store_shrink,
        name="gf-shrink-54",
        partitions=[(f"p{i:03d}", 2) for i in range(27)],
        parts_per_partition=2,
        allow_over_partition_tables=frozenset({"demo_events.parquet"}),
    )
    assert idx_54["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 54
    # Keep all 27 partitions, with 25 partitions having 2 parts and 2 partitions coalesced to 1 part (52 members, same rows!).
    shrink_src = tmp_path / "gf-shrink-52-src" / "demo_events"
    for i in range(27):
        val = f"p{i:03d}"
        if i < 2:
            out = shrink_src / f"shard={val}" / "part-000000.parquet"
            out.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({"id": [f"{val}-0", f"{val}-1", f"{val}-2", f"{val}-3"], "shard": [val] * 4}), out, store_schema=False)
        else:
            for part_idx in range(2):
                out = shrink_src / f"shard={val}" / f"part-{part_idx:06d}.parquet"
                out.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.table({"id": [f"{val}-{part_idx}-{j}" for j in range(2)], "shard": [val] * 2}), out, store_schema=False)
    gen_52 = tmp_path / "gf-shrink-52-gen"
    build_generation(
        gen_52,
        family="demo-family",
        files=[shrink_src],
        expected_keys=("demo_events.parquet",),
        partitioned={"demo_events.parquet": ("shard",)},
    )
    idx_52 = pub.publish_generation(gen_52, client=store_shrink, bucket="live", prior_index=idx_54)
    assert idx_52["families"]["demo-family"]["tables"]["demo_events.parquet"]["memberCount"] == 52


# --------------------------------------------------------------------------- #
# 5. Blocker 1: Derived family with externalized split parent (input_proof + dry-run)
# --------------------------------------------------------------------------- #
def test_derived_family_with_externalized_split_parent_end_to_end(tmp_path, demo_cli_family):
    """Publishing and dry-running a derived family referencing an externalized split parent resolves input_proof."""
    from rulespec_artifacts import LocalMemberSource
    from spicy_regs.source_catalog.input_proof import save_input_proof

    store = DiskStore(tmp_path / "disk-r2", bucket="live")
    parent_dir = _write_partitioned_table(tmp_path / "parent-src", "parent_events", [("2024", 2), ("2025", 3)])
    parent_gen = tmp_path / "parent-gen"
    build_generation(
        parent_gen,
        family="parent-split",
        files=[parent_dir],
        expected_keys=("parent_events.parquet",),
        partitioned={"parent_events.parquet": ("shard",)},
    )
    parent_idx = pub.publish_generation(parent_gen, client=store, bucket="live", prior_index=pub.empty_index())
    parent_entry = parent_idx["families"]["parent-split"]
    assert pub.is_externalized_split_table(parent_entry["tables"]["parent_events.parquet"])

    # Plain JSON dict round-trip (as stored inside artifact.json readSnapshot, never a PublicationIndex).
    plain_snapshot = json.loads(json.dumps(parent_idx))
    parent_pin = pub.table_pin(plain_snapshot, "parent_events.parquet")

    derived_pq = tmp_path / "derived-src" / "derived_summary.parquet"
    derived_pq.parent.mkdir(parents=True)
    pq.write_table(pa.table({"summary": ["ok"], "total": [5]}), derived_pq, store_schema=False)

    ev = CaptureEvidence(tmp_path / "derived-ev", demo_cli_family)
    ev.retain_bytes(b"derived-evidence", stage="fixture", raw_source=True)
    derived_gen = tmp_path / "derived-gen"
    derived_art = build_generation(
        derived_gen,
        family=demo_cli_family,
        files=[derived_pq],
        expected_keys=("derived_summary.parquet",),
        parents={"parent_events.parquet": parent_pin},
        read_snapshot=plain_snapshot,
        inputs=ev.inputs(),
    )
    ev.finish()

    # 1. Live publish to DiskStore resolves parent split manifest inside _stage_verified_generation -> input_proof().
    published = pub.publish_generation(
        derived_gen,
        client=store,
        bucket="live",
        prior_index=parent_idx,
        evidence_directories=(ev.artifact_dir,),
    )
    digest_hex = derived_art.pin.artifact_digest.removeprefix("sha256:")
    proof_key = f"generation-inputs/{demo_cli_family}/{digest_hex}/inputs.json"
    proof_doc = json.loads(store.objects[proof_key].read_bytes())
    parent_records = proof_doc["generations"][0]["parents"]
    assert len(parent_records) == 2
    assert {r["object_key"] for r in parent_records} == {
        "parent_events/shard=2024/part-000000.parquet",
        "parent_events/shard=2025/part-000000.parquet",
    }

    # 2. Mirror root with only the parent manifest + saved publication.v2.json -> save_input_proof + dry-run (both modes).
    mirror_root = tmp_path / "mirror"
    live_index = mirror_root / "publication.v2" / "live.json"
    live_index.parent.mkdir(parents=True)
    live_index.write_bytes(canonical_json_bytes(plain_snapshot))
    parent_manifest_rel = f"{parent_entry['prefix']}/{parent_entry['tables']['parent_events.parquet']['memberManifest']['key']}"
    mirrored_manifest = mirror_root / parent_manifest_rel
    mirrored_manifest.parent.mkdir(parents=True, exist_ok=True)
    mirrored_manifest.write_bytes(store.objects[parent_manifest_rel].read_bytes())

    from spicy_regs.source_evidence import EvidenceMemberSource, verify_evidence

    saved_proof = save_input_proof(
        tmp_path / "saved-proof",
        derived_art,
        LocalMemberSource(derived_gen),
        ((EvidenceMemberSource(ev.artifact_dir), verify_evidence(ev.artifact_dir)),),
        local_root=mirror_root,
    )
    assert len(json.loads(saved_proof.read_bytes())["generations"][0]["parents"]) == 2

    # Metadata-only --dry-run (infers mirror_root from .../publication.v2/live.json).
    local_publication.main([
        "--family", demo_cli_family,
        "--generation", str(derived_gen),
        "--evidence", str(ev.artifact_dir),
        "--dry-run",
        "--scratch-raw",
        "--live-index", str(live_index),
        "--output", str(tmp_path / "dry-meta"),
    ])
    assert json.loads((tmp_path / "dry-meta/dry-run.json").read_text())["status"] == "dry_run_accepted"

    # --dry-run --deep-audit seeds referenced parent manifests into DiskStore even when live family is absent!
    local_publication.main([
        "--family", demo_cli_family,
        "--generation", str(derived_gen),
        "--evidence", str(ev.artifact_dir),
        "--dry-run",
        "--deep-audit",
        "--scratch-raw",
        "--live-index", str(live_index),
        "--output", str(tmp_path / "dry-deep"),
    ])
    assert json.loads((tmp_path / "dry-deep/dry-run.json").read_text())["status"] == "dry_run_accepted"
    assert demo_cli_family in published["families"]


# --------------------------------------------------------------------------- #
# 6. Warning 2, Warning 4 & Nit validation hardening
# --------------------------------------------------------------------------- #
def test_externalized_manifest_and_partition_validation_hardening(tmp_path):
    """parse_external_table_members, _load_manifest_bytes, and _split_table fail closed on malformed inputs."""
    valid_bytes = canonical_json_bytes({"format": "spicy-artifact-members", "formatVersion": "1.0", "members": []})
    valid_sha = "sha256:" + hashlib.sha256(valid_bytes).hexdigest()
    good_ref = {"key": "members.json", "sha256": valid_sha, "byteSize": len(valid_bytes)}
    base_table = {
        "rows": 1,
        "byteSize": 10,
        "columns": [["id", "VARCHAR"], ["shard", "VARCHAR"]],
        "partitionColumns": ["shard"],
        "memberCount": 1,
        "memberManifest": good_ref,
    }
    good_entry = {
        "prefix": "generations/demo/" + "a" * 64,
        "artifactDigest": "sha256:" + "a" * 64,
    }

    # Malformed memberManifest refs (path traversal, extra keys, bool as int) must raise PublicationError.
    bad_refs: tuple[Any, ...] = (
        {"key": "../escape.json", "sha256": valid_sha, "byteSize": len(valid_bytes)},
        {**good_ref, "extra": 1},
        {"key": "members.json", "sha256": valid_sha, "byteSize": True},
        "not-a-dict",
    )
    for bad_ref in bad_refs:
        with pytest.raises(pub.PublicationError):
            pub.parse_external_table_members("demo.parquet", {**base_table, "memberManifest": bad_ref}, valid_bytes)
        with pytest.raises(pub.PublicationError):
            pub._load_manifest_bytes(good_entry, bad_ref, local_root=tmp_path)

    # bool memberCount must raise PublicationError.
    with pytest.raises(pub.PublicationError):
        pub.parse_external_table_members("demo.parquet", {**base_table, "memberCount": True}, valid_bytes)

    # Bad entry["prefix"] (path traversal or digest mismatch) must raise PublicationError before filesystem access.
    for bad_entry in (
        {"prefix": "../../etc"},
        {"prefix": "generations/demo/" + "a" * 64, "artifactDigest": "sha256:" + "b" * 64},
    ):
        with pytest.raises(pub.PublicationError):
            pub._load_manifest_bytes(bad_entry, good_ref, local_root=tmp_path)

    # _split_table rejects "." and ".." partition values (matching spicygov).
    for dot_val in (".", ".."):
        with pytest.raises(ValueError, match="invalid member partition"):
            pub._split_table(
                "demo.parquet",
                {
                    "byteSize": 10,
                    "rows": 1,
                    "columns": [["id", "VARCHAR"], ["shard", "VARCHAR"]],
                    "partitionColumns": ["shard"],
                    "members": [
                        {
                            "key": f"demo/shard={dot_val}/part-000000.parquet",
                            "sha256": "sha256:" + "1" * 64,
                            "byteSize": 10,
                            "rows": 1,
                            "partition": {"shard": dot_val},
                        }
                    ],
                },
            )


def test_mcp_reset_connection_cache_clears_member_manifest_cache():
    """_reset_connection_cache clears _MEMBER_MANIFEST_CACHE under its lock."""
    cache = mcp_server._member_manifest_cache("https://example.test")
    cache[("generations/demo/" + "a" * 64 + "/members.json", "sha256:" + "b" * 64)] = b"{}"
    assert "https://example.test" in mcp_server._MEMBER_MANIFEST_CACHE
    mcp_server._reset_connection_cache()
    assert mcp_server._MEMBER_MANIFEST_CACHE == {}


# --------------------------------------------------------------------------- #
# 7. Real ODCS audit_parquet_parity & DDK bridge collect_pilot_external_tables
# --------------------------------------------------------------------------- #
def test_odcs_audit_parquet_parity_resolves_externalized_split_tables(tmp_path):
    """odcs_contracts.audit_parquet_parity validates publication.v2.json and resolves externalized split tables."""
    from spicy_regs import odcs_contracts as odcs
    from tests.test_odcs_contracts import _enrolled_contract, _table_for_schema

    amdt_contract = _enrolled_contract("amendments")
    amdt_schema = odcs.contract_declared_schemas(amdt_contract)["amendments"]
    congress_idx = amdt_schema.get_field_index("congress")
    congress_type = amdt_schema.field(congress_idx).type

    src = tmp_path / "amdt-src" / "amendments"
    for congress in ("118", "119"):
        tbl = _table_for_schema(amdt_schema, count=1)
        val = int(congress) if pa.types.is_integer(congress_type) else congress
        tbl = tbl.set_column(congress_idx, amdt_schema.field(congress_idx), pa.array([val], type=congress_type))
        p = src / f"congress={congress}" / "part-000000.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(tbl, p)
    gen_dir = tmp_path / "amdt-gen"
    build_generation(
        gen_dir,
        family="amendments",
        files=[src],
        expected_keys=("amendments.parquet",),
        partitioned={"amendments.parquet": ("congress",)},
    )
    store = DiskStore(tmp_path / "odcs-r2", bucket="live")
    idx = pub.publish_generation(gen_dir, client=store, bucket="live", prior_index=pub.empty_index())
    entry = idx["families"]["amendments"]
    assert pub.is_externalized_split_table(entry["tables"]["amendments.parquet"])
    pub_bytes = store.objects[pub.INDEX_V2_KEY].read_bytes()
    manifest_rel = f"{entry['prefix']}/{entry['tables']['amendments.parquet']['memberManifest']['key']}"
    manifest_bytes = store.objects[manifest_rel].read_bytes()

    seen_paths: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        rel = req.url.path.lstrip("/")
        seen_paths.append(f"{req.method} {rel}")
        if rel == pub.INDEX_V2_KEY:
            return httpx.Response(200, content=pub_bytes)
        if rel == pub.SNAPSHOT_POINTER:
            return httpx.Response(404, request=req)
        if rel in store.objects:
            raw = store.objects[rel].read_bytes()
            if req.method == "HEAD":
                return httpx.Response(200, headers={"Content-Length": str(len(raw))})
            rng = req.headers.get("Range")
            if rng and rng.startswith("bytes="):
                start, end = (int(x) for x in rng.removeprefix("bytes=").split("-"))
                return httpx.Response(206, content=raw[start : end + 1])
            return httpx.Response(200, content=raw)
        return httpx.Response(404, request=req)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        report = odcs.audit_parquet_parity(families=["amendments"], r2_base_url="https://r2.test", http_client=client)
    assert report["verified_table_count"] == 1
    assert report["drift_gap_count"] == 0
    assert report["missing_parquet_count"] == 0
    assert sum(1 for entry_call in seen_paths if entry_call == f"GET {manifest_rel}") == 1

    # Tampered manifest bytes must fail closed with PublicationError.
    def tampered_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.lstrip("/") == manifest_rel:
            return httpx.Response(200, content=manifest_bytes[:-1] + b" ")
        return handler(req)

    with httpx.Client(transport=httpx.MockTransport(tampered_handler)) as client:
        with pytest.raises(pub.PublicationError, match="differs from its pinned digest"):
            odcs.audit_parquet_parity(families=["amendments"], r2_base_url="https://r2.test", http_client=client)


def test_ddk_bridge_collect_pilot_external_tables_resolves_externalized_split_tables():
    """ddk_bridge.collect_pilot_external_tables resolves externalized memberManifest split tables and fails closed on tampering."""
    from spicy_regs import ddk_bridge
    from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=("bill-family",))
        pub_doc = json.loads(srv.objects[pub.INDEX_V2_KEY])
        bf = pub_doc["families"]["bill-family"]
        prefix = bf["prefix"]
        bs_tbl = bf["tables"]["bill_sections.parquet"]
        inline_members = bs_tbl.pop("members")
        manifest_payload = canonical_json_bytes({
            "format": "spicy-artifact-members",
            "formatVersion": "1.0",
            "members": [
                {
                    "objectKey": m["key"],
                    "role": "table",
                    "sha256": m["sha256"],
                    "byteSize": m["byteSize"],
                    "recordCount": m["rows"],
                }
                for m in inline_members
            ],
        })
        srv.seed(f"{prefix}/members.json", manifest_payload, content_type="application/json")
        bs_tbl["memberCount"] = len(inline_members)
        bs_tbl["memberManifest"] = {
            "key": "members.json",
            "sha256": "sha256:" + hashlib.sha256(manifest_payload).hexdigest(),
            "byteSize": len(manifest_payload),
        }
        srv.seed(pub.INDEX_V2_KEY, canonical_json_bytes(pub_doc), content_type="application/json")

        collection = ddk_bridge.collect_pilot_external_tables(
            families=("bill-family",),
            public_base_url=srv.base_url,
            allow_insecure_http=True,
        )
        bs_external = next(t for t in collection.tables if t.table_name == "bill_sections")
        assert len(bs_external.members) == len(inline_members)
        assert sum(m.rows for m in bs_external.members) == bs_tbl["rows"]
        assert sum(m.size for m in bs_external.members) == bs_tbl["byteSize"]

        # Tampering the pinned members.json must fail closed with BridgeError.
        srv.seed(f"{prefix}/members.json", manifest_payload[:-1] + b" ", content_type="application/json")
        with pytest.raises(ddk_bridge.BridgeError, match="differs from its pinned digest"):
            ddk_bridge.collect_pilot_external_tables(
                families=("bill-family",),
                public_base_url=srv.base_url,
                allow_insecure_http=True,
            )
