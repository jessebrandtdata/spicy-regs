"""Tests for externalized internal processing checkpoint sidecars (ss-ixig).

Verifies:
1. New builds write ZERO ``spicy_regs.read_checkpoints.*`` KV bytes in public Parquet
   ``FileMetaData`` footers (keeping footers tiny) and store checkpoints in internal sibling
   Parquet sidecars (``processing_checkpoints/*.parquet``, ``visibility == "internal"``,
   ``role == "checkpoint"``).
2. ``generations.verify_generation`` strictly admits valid internal sidecars and refuses
   visibility/role/membership/schema/target tampering; ``publication.v2.json`` and
   ``input_proof`` exclude internal sidecars while preserving existing schema compatibility.
3. Local and remote round-trip parity (including ``public_activity_events`` model-only rows
   and ``bill_family_archives`` custom KV metadata), mirroring, and retention pruning.
4. Seamless live migration from a legacy footer-embedded ``bill-family`` generation
   (``c5a1284e8523...``-style) over remote HTTP/R2 with ZERO re-downloads, preserved
   ``source_sha256`` pointers and refusal metadata, Night-1 shrink guard handling, and
   strict Night-2 shrink guard enforcement + unchanged sidecar server-side copying.
5. DDK bridge / ODCS / data dictionary / MCP exclusion and bounded anonymous HTTP Range
   footer readback without weakening DDK's 16 MiB footer cap.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from hashlib import sha256
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import (
    ArtifactVerificationError,
    LocalMemberSource,
    canonical_json_bytes,
    iter_member_descriptors,
    stamp_root,
)

from spicy_regs import (
    congress_subjects,
    congress_tables,
    data_dictionary,
    ddk_bridge,
    generation_retention as retention,
    odcs_contracts,
)
from spicy_regs.bill_source_pointers import DESCRIPTIONS as SOURCE_POINTER_DESCRIPTIONS
from spicy_regs.generations import build_generation, verify_generation
from spicy_regs.navigation_read_outcomes import FILE_CHECKPOINTS
from spicy_regs.pipelines.rollups import bill_family
from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors
from spicy_regs.processing_checkpoints import (
    CHECKPOINT_DIR,
    CHECKPOINT_ROLE,
    CHECKPOINT_VISIBILITY,
    KIND_FILE_CHECKPOINT,
    KIND_SOURCE_COLUMNS,
    PREFIX,
    SOURCE_COLUMNS_KEY,
    CheckpointMember,
    custom_metadata,
    file_checkpoint_key,
    file_checkpoint_path,
    open_checkpoint_file,
    sidecar_key,
    sidecar_path,
)
from spicy_regs.selected_generations import SelectedDataset, remember_generation, remember_selection
from spicy_regs.source_catalog.input_proof import input_proof
from spicy_regs.sources import publication as pub, r2
from spicy_regs.transforms.build_bill_family import STATUS_REFUSALS_KEY, build_bill_family
from tests.generation_fakes import Store
from tests.test_bill_family import StubBodyAcquirer, StubBulkAcquirer, _stub_source, _two_bills
from tests.test_ddk_bridge import _LoopbackR2Server, _parquet_bytes_for_schema, _sample_value


def _parquet_footer_byte_length(path: Path) -> int:
    """Return the exact Parquet FileMetaData byte length from the 8-byte trailer."""
    raw = path.read_bytes()
    assert raw[-4:] == b"PAR1", f"{path} is not a Parquet file"
    return int.from_bytes(raw[-8:-4], "little")


def _wire_remote_store(monkeypatch: pytest.MonkeyPatch, store: Store, base_url: str = "https://example.test") -> None:
    """Wire R2 client + public HTTP reads against an in-memory ``Store``."""
    monkeypatch.setenv("R2_PUBLIC_URL", base_url)
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "fake")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fake")
    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "verified_target_client", lambda: (store, "spicy-regs"))

    def _bounded_get(url: str, *, allow_missing: bool = True, **_kwargs: Any) -> bytes | None:
        key = url.removeprefix(base_url.rstrip("/") + "/")
        if key not in store.objects:
            if allow_missing:
                return None
            raise pub.PublicationError(f"Missing remote object: {key}")
        return store.objects[key]

    def _fetch_member(url: str, member: pub.Member, dest: Path, label: str = "") -> pub.DownloadedMember | None:
        key = member.path
        if key not in store.objects:
            return None
        raw = store.objects[key]
        digest = "sha256:" + sha256(raw).hexdigest()
        if (member.sha256 is not None and digest != member.sha256) or (
            member.byte_size is not None and len(raw) != member.byte_size
        ):
            raise pub.PublicationError(f"Digest mismatch fetching {label or key}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        from spicy_regs.local_data import file_state_from_stat

        return pub.DownloadedMember(sha256=digest, byte_size=len(raw), state=file_state_from_stat(dest.lstat()))

    monkeypatch.setattr(pub, "_bounded_get", _bounded_get)
    monkeypatch.setattr(pub, "fetch_member", _fetch_member)


def _rewrite_generation_as_legacy_embedded(modern_gen: Path, legacy_dir: Path) -> Path:
    """Convert a modern sidecar generation back into a legacy footer-embedded generation (like live R2 c5a1284e8523).

    - Moves ``source-columns`` sidecars back into each public Parquet's ``SOURCE_COLUMNS_KEY`` KV metadata
      via ``ParquetWriter.add_key_value_metadata`` (matching the exact pre-ss-ixig writer).
    - Moves ``file-checkpoint`` sidecars back into ``bill_family_document_file_outcomes.parquet`` KV metadata.
    - Builds an admitted generation with ZERO ``processingCheckpoints`` in ``artifact.json``.
    """
    admitted = verify_generation(modern_gen)
    spec = admitted.root["spec"]
    cp_spec = spec.get("processingCheckpoints") or {}
    assert cp_spec, "source generation must have processingCheckpoints to synthesize a legacy prior"

    stage = legacy_dir.parent / (legacy_dir.name + "-stage")
    stage.mkdir(parents=True, exist_ok=True)

    source_cp_by_target: dict[str, Path] = {}
    file_cps: dict[str, Path] = {}
    for cp_key, info in cp_spec.items():
        if info["kind"] == KIND_SOURCE_COLUMNS:
            source_cp_by_target[info["target"]] = modern_gen / cp_key
        elif info["kind"] == KIND_FILE_CHECKPOINT:
            file_cps[info["dataset"]] = modern_gen / cp_key

    files: list[Path] = []
    expected_keys = tuple(sorted(spec["tables"]))
    partitioned: dict[str, tuple[str, ...]] = {}
    for table_key, table_info in sorted(spec["tables"].items()):
        if "partitionColumns" in table_info:
            partitioned[table_key] = tuple(table_info["partitionColumns"])
            src_dir = modern_gen / table_key.removesuffix(".parquet")
            dst_dir = stage / table_key.removesuffix(".parquet")
            for member in sorted(src_dir.rglob("*.parquet")):
                rel = member.relative_to(src_dir)
                out = dst_dir / rel
                out.parent.mkdir(parents=True, exist_ok=True)
                out.write_bytes(member.read_bytes())
            files.append(dst_dir)
            continue

        src_file = modern_gen / table_key
        dst_file = stage / table_key
        table = pq.read_table(src_file)
        extra_kv: dict[bytes, bytes] = {}
        if table_key in source_cp_by_target:
            extra_kv[SOURCE_COLUMNS_KEY] = source_cp_by_target[table_key].read_bytes()
        dataset = table_key.removesuffix(".parquet")
        if dataset == "bill_family_document_file_outcomes":
            for cp_name, cp_path in sorted(file_cps.items()):
                extra_kv[PREFIX + cp_name.encode()] = cp_path.read_bytes()
        with pq.ParquetWriter(dst_file, table.schema, compression="zstd") as writer:
            if extra_kv:
                writer.add_key_value_metadata(extra_kv)
            if table.num_rows:
                writer.write_table(table)
        files.append(dst_file)

    build_generation(
        legacy_dir,
        family=spec["family"],
        files=files,
        expected_keys=expected_keys,
        partitioned=partitioned,
    )
    legacy_admitted = verify_generation(legacy_dir)
    assert "processingCheckpoints" not in legacy_admitted.root["spec"]
    assert not (legacy_dir / CHECKPOINT_DIR).exists()
    return legacy_dir


# ---------------------------------------------------------------------------
# 1. Public footer cleanliness, internal sidecar declaration & admission gates
# ---------------------------------------------------------------------------


def test_bill_family_externalizes_checkpoints_to_internal_sidecars_with_tiny_footers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92,119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)

    def builder(work: Path, *, download_prior, download_members, **kwargs):
        return build_bill_family(
            work,
            download_prior=download_prior,
            download_members=download_members,
            bulk_acquirer=StubBulkAcquirer(),
            body_acquirer=StubBodyAcquirer(),
            list_source=_stub_source(_two_bills()),
            **kwargs,
        )

    monkeypatch.setattr(bill_family, "build_bill_family", builder)
    bill_family.BillFamilyRollup(output_dir=tmp_path, skip_upload=True).run()
    [generation] = list((tmp_path / "generations").iterdir())

    admitted = verify_generation(generation)
    spec = admitted.root["spec"]
    cp_spec = spec.get("processingCheckpoints")
    assert isinstance(cp_spec, dict) and cp_spec

    # 1. Every public Parquet file has ZERO read_checkpoints KV bytes and a tiny FileMetaData footer.
    members = list(iter_member_descriptors(admitted, LocalMemberSource(generation)))
    public_members = [m for m in members if m.role != CHECKPOINT_ROLE]
    checkpoint_members = [m for m in members if m.role == CHECKPOINT_ROLE]
    assert public_members and checkpoint_members
    assert {m.object_key for m in checkpoint_members} == set(cp_spec)

    for member in public_members:
        assert member.object_key is not None
        path = generation / member.object_key
        meta = custom_metadata(path)
        assert not any(k.startswith(PREFIX) for k in meta), (
            f"Public Parquet {member.object_key} leaked read_checkpoints KV metadata: {list(meta)}"
        )
        assert _parquet_footer_byte_length(path) < 64 * 1024, f"{member.object_key} footer unexpectedly large"

    # 2. Every checkpoint entry declares visibility == "internal" and lives under processing_checkpoints/.
    for key, info in cp_spec.items():
        assert key.startswith(f"{CHECKPOINT_DIR}/")
        assert info["visibility"] == CHECKPOINT_VISIBILITY == "internal"
        assert info["kind"] in {KIND_SOURCE_COLUMNS, KIND_FILE_CHECKPOINT}
        if info["kind"] == KIND_SOURCE_COLUMNS:
            assert info["target"] in spec["tables"] or any(m.object_key == info["target"] for m in public_members)
        else:
            assert info["dataset"] in FILE_CHECKPOINTS
            assert f"{info['dataset']}.parquet" not in spec["tables"]

    # Confirm the key bill-family datasets whose footers blew up DDK now live in internal sidecars.
    for expected_key in (
        sidecar_key("bill_versions.parquet"),
        sidecar_key("bill_cosponsors.parquet"),
        sidecar_key("section_diff_items.parquet"),
        sidecar_key("public_activity_events.parquet"),
        sidecar_key("bill_publisher_summaries.parquet"),
        file_checkpoint_key("bill_family_archives"),
        file_checkpoint_key("bill_family_backfills"),
        file_checkpoint_key("bill_family_backfill_walks"),
    ):
        assert expected_key in cp_spec, f"Missing expected sidecar {expected_key}"
        assert (generation / expected_key).is_file()

    # 3. publication.v2.json entry excludes all internal sidecars and passes parse_index untouched.
    entry = pub.generation_entry(admitted, members)
    assert "processingCheckpoints" not in entry
    assert not any(key.startswith(f"{CHECKPOINT_DIR}/") for key in entry["tables"])
    for cp_name in FILE_CHECKPOINTS:
        assert f"{cp_name}.parquet" not in entry["tables"]
    index_doc = pub.empty_index()
    index_doc["version"] = 2
    pub._merge_family(index_doc, "bill-family", entry)
    assert pub.parse_index(canonical_json_bytes(index_doc)) == index_doc

    # 4. input_proof excludes internal checkpoint members from public outputs.
    from spicy_regs.source_evidence import EvidenceMemberSource, verify_evidence

    ev_root = tmp_path / "source-evidence"
    ev_pairs = (
        tuple(
            (EvidenceMemberSource(art.parent), verify_evidence(art.parent))
            for art in sorted(ev_root.rglob("artifact.json"))
        )
        if ev_root.is_dir()
        else ()
    )
    receipt, _controls = input_proof(admitted, LocalMemberSource(generation), ev_pairs, members=members)
    proof_keys = {item["object_key"] for item in receipt["generations"][0]["outputs"]}
    assert not any(key.startswith(f"{CHECKPOINT_DIR}/") for key in proof_keys)
    assert proof_keys == {m.object_key for m in public_members}


def test_verify_generation_refuses_malformed_or_public_checkpoint_declarations(tmp_path: Path) -> None:
    src = tmp_path / "src"
    src.mkdir()
    pub_file = src / "bill_versions.parquet"
    pq.write_table(pa.table({"printing_id": ["p1"], "version_code": ["ih"]}), pub_file, compression="zstd")
    cp_file = src / CHECKPOINT_DIR / "bill_versions.parquet"
    cp_file.parent.mkdir(parents=True)
    pq.write_table(pa.table({"printing_id": ["p1"], "source": ["billstatus"]}), cp_file, compression="zstd")

    gen = tmp_path / "gen"
    build_generation(
        gen,
        family="bill-family",
        files=[pub_file],
        expected_keys=["bill_versions.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_versions.parquet"),
                path=cp_file,
                dataset="bill_versions",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_versions.parquet",
            )
        ],
    )
    assert (
        verify_generation(gen).root["spec"]["processingCheckpoints"][sidecar_key("bill_versions.parquet")]["visibility"]
        == "internal"
    )

    # Tampering visibility from "internal" to "public" (even with re-stamped root digest) must fail admission.
    bad_vis = tmp_path / "bad-vis"
    bad_vis.mkdir()
    for item in gen.rglob("*"):
        if item.is_file():
            dst = bad_vis / item.relative_to(gen)
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(item.read_bytes())
    root = json.loads((bad_vis / "artifact.json").read_text())
    root["spec"]["processingCheckpoints"][sidecar_key("bill_versions.parquet")]["visibility"] = "public"
    (bad_vis / "artifact.json").write_bytes(canonical_json_bytes(stamp_root(root)))
    with pytest.raises(ValueError, match="visibility"):
        verify_generation(bad_vis)

    # Deleting the sidecar file fails admission.
    missing_cp = tmp_path / "missing-cp"
    missing_cp.mkdir()
    for item in gen.rglob("*"):
        if item.is_file() and CHECKPOINT_DIR not in item.parts:
            dst = missing_cp / item.relative_to(gen)
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(item.read_bytes())
    with pytest.raises(ArtifactVerificationError):
        verify_generation(missing_cp)

    # File checkpoint colliding with a public table name fails build_generation / verify_generation.
    with pytest.raises(ValueError, match="Invalid file-checkpoint member"):
        build_generation(
            tmp_path / "bad-collision",
            family="bill-family",
            files=[pub_file],
            expected_keys=["bill_versions.parquet"],
            checkpoint_members=[
                CheckpointMember(
                    object_key=file_checkpoint_key("bill_versions"),
                    path=cp_file,
                    dataset="bill_versions",
                    kind=KIND_FILE_CHECKPOINT,
                    target=None,
                )
            ],
        )

    # Source-columns checkpoint targeting a non-existent public member fails.
    with pytest.raises(ValueError, match="Source-columns checkpoint does not match"):
        build_generation(
            tmp_path / "bad-target",
            family="bill-family",
            files=[pub_file],
            expected_keys=["bill_versions.parquet"],
            checkpoint_members=[
                CheckpointMember(
                    object_key=sidecar_key("missing.parquet"),
                    path=cp_file,
                    dataset="missing",
                    kind=KIND_SOURCE_COLUMNS,
                    target="missing.parquet",
                )
            ],
        )


# ---------------------------------------------------------------------------
# 2. Round-trip parity, conflict refusal, mirroring, and retention
# ---------------------------------------------------------------------------


def test_conflicting_embedded_and_sidecar_checkpoints_and_symlinks_refused(tmp_path: Path) -> None:
    cp_schema = pa.schema([("id", pa.string()), ("source", pa.string())])
    cp_table = pa.Table.from_pylist([{"id": "1", "source": "a"}], schema=cp_schema)
    cp_path = tmp_path / CHECKPOINT_DIR / "tbl.parquet"
    cp_path.parent.mkdir(parents=True)
    pq.write_table(cp_table, cp_path, compression="zstd")

    # Conflicting embedded KV + sibling sidecar -> refused.
    pub_path = tmp_path / "tbl.parquet"
    pq.write_table(
        pa.table({"id": ["1"]}).replace_schema_metadata({SOURCE_COLUMNS_KEY: cp_path.read_bytes()}),
        pub_path,
        compression="zstd",
    )
    with pq.ParquetFile(pub_path) as pf:
        with pytest.raises(ValueError, match="conflicting embedded and sidecar"):
            open_checkpoint_file(pf, source_path=pub_path)
        with pytest.raises(ValueError, match="conflicting embedded and sidecar"):
            open_checkpoint_file(pf, checkpoint_path=cp_path)

    # Symlink sidecar -> refused (both via sibling discovery and explicit checkpoint_path).
    clean_pub = tmp_path / "clean" / "tbl.parquet"
    clean_pub.parent.mkdir(parents=True)
    pq.write_table(pa.table({"id": ["1"]}), clean_pub, compression="zstd")
    link = sidecar_path(clean_pub)
    link.parent.mkdir(parents=True)
    link.symlink_to(cp_path)
    with pq.ParquetFile(clean_pub) as pf:
        with pytest.raises(ValueError, match="symlink"):
            open_checkpoint_file(pf, source_path=clean_pub)
        with pytest.raises(ValueError, match="symlink"):
            open_checkpoint_file(pf, checkpoint_path=link)

    # Symlinked processing_checkpoints parent directory -> refused in open_checkpoint_file and SelectedInputs.
    from spicy_regs.selected_generations import SelectedInputs

    sym_parent_root = tmp_path / "sym-parent"
    sym_parent_root.mkdir()
    real_cp_dir = tmp_path / "real-cp-dir"
    real_cp_dir.mkdir()
    pq.write_table(cp_table, real_cp_dir / "bill_versions.parquet", compression="zstd")
    (sym_parent_root / CHECKPOINT_DIR).symlink_to(real_cp_dir)
    sym_pub = sym_parent_root / "bill_versions.parquet"
    pq.write_table(pa.table({"id": ["1"]}), sym_pub, compression="zstd")
    with pq.ParquetFile(sym_pub) as pf:
        with pytest.raises(ValueError, match="symlink"):
            open_checkpoint_file(pf, source_path=sym_pub)
        with pytest.raises(ValueError, match="symlink"):
            open_checkpoint_file(pf, checkpoint_path=sym_parent_root / CHECKPOINT_DIR / "bill_versions.parquet")
    with pytest.raises(ValueError, match="symlink"):
        SelectedInputs(sym_parent_root, tmp_path / "sel-work", index=None, public_url="").select("bill_versions")
    pq.write_table(cp_table, real_cp_dir / "bill_family_backfills.parquet", compression="zstd")
    with pytest.raises(ValueError, match="symlink"):
        SelectedInputs(sym_parent_root, tmp_path / "sel-work2", index=None, public_url="").select(
            "bill_family_backfills"
        )


def test_public_activity_events_model_only_rows_round_trip_via_sidecar(tmp_path: Path) -> None:
    """public_activity_events checkpoint can hold MORE rows than its public table (model-only events)."""
    activity_schema = pa.schema([(name, pa.string()) for name in congress_subjects.INPUT_COLUMNS["public_activity_events"]])
    rows = [
        {
            "bill_id": "119-hr-1",
            "event_type": "bill_introduced",
            "subject_id": "119-hr-1:introduced",
            "occurred_at": "2026-11-01T00:00:00Z",
            "detected_at": "2026-11-02T01:00:00Z",
            "event_data_json": '{"title":"Public Event"}',
        },
        {
            "bill_id": "119-hr-1",
            "event_type": "summary_generated",
            "subject_id": "119-hr-1:summary:1",
            "occurred_at": "2026-11-01T02:00:00Z",
            "detected_at": "2026-11-02T02:00:00Z",
            "event_data_json": '{"summary":"Model-only event"}',
        },
    ]
    source = tmp_path / "source.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=activity_schema), source, compression="zstd")
    public_out = tmp_path / "out" / "public_activity_events.parquet"
    congress_tables.to_public("public_activity_events", source, public_out)

    # Public table holds 1 row and ZERO checkpoint KV metadata; sidecar holds all 2 rows.
    assert pq.read_table(public_out).num_rows == 1
    assert not any(k.startswith(PREFIX) for k in custom_metadata(public_out))
    cp_file = sidecar_path(public_out)
    assert cp_file.is_file()
    assert pq.read_table(cp_file).num_rows == 2

    # Generation admission accepts checkpoint row count > public table row count.
    gen = tmp_path / "gen"
    build_generation(
        gen,
        family="bill-family",
        files=[public_out],
        expected_keys=["public_activity_events.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("public_activity_events.parquet"),
                path=cp_file,
                dataset="public_activity_events",
                kind=KIND_SOURCE_COLUMNS,
                target="public_activity_events.parquet",
            )
        ],
    )
    admitted = verify_generation(gen)
    assert admitted.root["spec"]["tables"]["public_activity_events.parquet"]["rows"] == 1
    assert admitted.root["spec"]["processingCheckpoints"][sidecar_key("public_activity_events.parquet")]["rows"] == 2

    # Restoring via as_builder_input recovers both rows identically.
    restored = tmp_path / "restored.parquet"
    congress_tables.as_builder_input(
        "public_activity_events",
        (gen / "public_activity_events.parquet",),
        restored,
        checkpoints=(gen / sidecar_key("public_activity_events.parquet"),),
    )
    assert pq.read_table(restored).equals(pq.read_table(source))


def test_file_checkpoint_sidecar_refuses_wrong_schema_and_beats_stale_loose_file(tmp_path: Path) -> None:
    dataset = "bill_family_backfills"
    columns = congress_subjects.INPUT_COLUMNS[dataset]
    good_schema = pa.schema([(name, pa.string()) for name in columns])
    good_row = dict.fromkeys(columns, "from-sidecar")
    cp = file_checkpoint_path(tmp_path / "gen", dataset)
    cp.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([good_row], schema=good_schema), cp, compression="zstd")

    # Pinned sidecar wins over stale loose file in workspace root.
    stale_row = dict.fromkeys(columns, "stale-loose")
    pq.write_table(pa.Table.from_pylist([stale_row], schema=good_schema), tmp_path / f"{dataset}.parquet")
    remember_selection(tmp_path, [SelectedDataset(dataset, (), None, None, (cp,))])
    restored = SelectedPriors(tmp_path / "read-good", root=tmp_path).get(dataset)
    assert restored is not None
    assert pq.read_table(restored).to_pylist() == [good_row]

    # Malformed sidecar schema fails closed without writing partial output.
    bad_schema = good_schema.set(0, pa.field(columns[0], pa.int64()))
    bad_cp = file_checkpoint_path(tmp_path / "bad-gen", dataset)
    bad_cp.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([good_row | {columns[0]: 7}], schema=bad_schema), bad_cp, compression="zstd")
    bad_root = tmp_path / "bad-root"
    remember_selection(bad_root, [SelectedDataset(dataset, (), None, None, (bad_cp,))])
    with pytest.raises(ValueError, match=f"{dataset}: processing checkpoint schema differs"):
        SelectedPriors(tmp_path / "read-bad", root=bad_root).get(dataset)
    assert not list((tmp_path / "read-bad").rglob("*.parquet"))


def test_mirror_and_retention_preserve_and_prune_internal_checkpoint_sidecars(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store()
    _wire_remote_store(monkeypatch, store)
    index = pub.empty_index()
    digests: list[str] = []

    for run in range(4):
        src = tmp_path / f"src-{run}"
        src.mkdir()
        pub_file = src / "bill_versions.parquet"
        pq.write_table(pa.table({"printing_id": [f"p-{run}"], "version_code": ["ih"]}), pub_file, compression="zstd")
        cp_file = src / CHECKPOINT_DIR / "bill_versions.parquet"
        cp_file.parent.mkdir(parents=True)
        pq.write_table(
            pa.table({"printing_id": [f"p-{run}"], "source": [f"src-{run}"]}),
            cp_file,
            compression="zstd",
        )
        gen = tmp_path / f"gen-{run}"
        build_generation(
            gen,
            family="bill-family",
            files=[pub_file],
            expected_keys=["bill_versions.parquet"],
            read_snapshot=index if index["families"] else None,
            checkpoint_members=[
                CheckpointMember(
                    object_key=sidecar_key("bill_versions.parquet"),
                    path=cp_file,
                    dataset="bill_versions",
                    kind=KIND_SOURCE_COLUMNS,
                    target="bill_versions.parquet",
                )
            ],
        )
        index = pub.publish_generation(gen, client=store, bucket="spicy-regs", prior_index=index)
        digests.append(index["families"]["bill-family"]["artifactDigest"].removeprefix("sha256:"))

    # 1. mirror_generation clones/downloads internal checkpoint sidecars alongside public tables,
    # and mirror_absent_bytes accounts for internal sidecars too.
    latest_entry = index["families"]["bill-family"]
    mirror_root = tmp_path / "mirror"
    counts = pub.mirror_generation(mirror_root, latest_entry, base_url="https://example.test")
    mirrored_cp = mirror_root / latest_entry["prefix"] / sidecar_key("bill_versions.parquet")
    assert mirrored_cp.is_file()
    assert counts["missing"] == 0
    assert pub.mirror_absent_bytes(mirror_root, latest_entry) == 0
    cp_size = mirrored_cp.stat().st_size
    mirrored_cp.unlink()
    assert pub.mirror_absent_bytes(mirror_root, latest_entry) == cp_size
    pub.mirror_generation(mirror_root, latest_entry, base_url="https://example.test")
    assert pub.mirror_absent_bytes(mirror_root, latest_entry) == 0
    assert verify_generation(mirror_root / latest_entry["prefix"]).pin.artifact_digest == latest_entry["artifactDigest"]

    # 2. Retention keeps sidecars on kept generations (last 3) and deletes sidecars on pruned generation 0.
    old_ts = datetime.now(timezone.utc) - timedelta(days=2)
    for key in list(store.modified):
        store.modified[key] = old_ts
    plan_doc = retention.plan(
        store,
        "spicy-regs",
        pins=retention.ExplicitPins(generations={}, materialized_snapshots={}, ddk_releases={}),
        docspec={},
        archive={},
        ddk_locks={},
        ddk_lock_snapshots={},
        ddk_lock_releases={},
        now=datetime.now(timezone.utc),
    )
    pruned_prefix = f"generations/bill-family/{digests[0]}"
    assert plan_doc["delete"] == [pruned_prefix]
    retention.execute(store, "spicy-regs", plan_doc, plan_doc)
    assert f"{pruned_prefix}/artifact.json" in store.objects
    assert f"{pruned_prefix}/{sidecar_key('bill_versions.parquet')}" not in store.objects
    for kept_digest in digests[1:]:
        assert f"generations/bill-family/{kept_digest}/{sidecar_key('bill_versions.parquet')}" in store.objects


# ---------------------------------------------------------------------------
# 3. Seamless live migration from legacy footer-embedded prior + Night-1/Night-2 shrink guard
# ---------------------------------------------------------------------------


def test_live_migration_from_legacy_footer_embedded_bill_family_and_shrink_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Simulate live R2 c5a1284e8523 -> Night 1 externalization -> Night 2 steady state over remote R2/HTTP."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92,119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)

    from spicy_docs.sources.congress.bill_status import BillIdentity

    class RefusedMemberBulk(StubBulkAcquirer):
        def acquire(self, congress, bill_type, *, unchanged_since=None):
            result = super().acquire(congress, bill_type, unchanged_since=unchanged_since)
            if result.archive is not None and congress == 119:
                result.archive.members += (
                    SimpleNamespace(
                        identity=BillIdentity(119, "hr", 4), status=None, refusal="fixture publisher refusal"
                    ),
                )
                result.archive.refused_count += 1
            return result

    builds: list[tuple[StubBulkAcquirer, StubBodyAcquirer, Any]] = []

    def builder(work: Path, *, download_prior, download_members, **kwargs):
        bulk, bodies, older = RefusedMemberBulk(), StubBodyAcquirer(), _stub_source(_two_bills())
        builds.append((bulk, bodies, older))
        return build_bill_family(
            work,
            download_prior=download_prior,
            download_members=download_members,
            bulk_acquirer=bulk,
            body_acquirer=bodies,
            list_source=older,
            **kwargs,
        )

    monkeypatch.setattr(bill_family, "build_bill_family", builder)

    # Step 0: Seed a real bill-family build, then convert it into a legacy footer-embedded generation.
    seed_root = tmp_path / "seed"
    bill_family.BillFamilyRollup(output_dir=seed_root, skip_upload=True).run()
    [seed_gen] = list((seed_root / "generations").iterdir())
    legacy_gen = _rewrite_generation_as_legacy_embedded(seed_gen, tmp_path / "legacy-gen")
    assert SOURCE_COLUMNS_KEY in custom_metadata(legacy_gen / "bill_versions.parquet")
    assert (PREFIX + b"bill_family_archives") in custom_metadata(
        legacy_gen / "bill_family_document_file_outcomes.parquet"
    )

    # Capture expected restored builder inputs from the legacy generation before migration.
    legacy_local = tmp_path / "legacy-read"
    remember_generation(legacy_local, legacy_gen, verify_generation(legacy_gen))
    legacy_priors = SelectedPriors(legacy_local / "work", root=legacy_local)
    expected_restored = {}
    for ds in (
        "bill_family_archives",
        "bill_family_backfills",
        "bill_family_backfill_walks",
        "bill_versions",
        "bill_cosponsors",
        "section_diff_items",
        "bill_publisher_summaries",
        "public_activity_events",
    ):
        restored = legacy_priors.get(ds)
        assert restored is not None, ds
        expected_restored[ds] = pq.ParquetFile(restored).read()
    assert (
        json.loads(expected_restored["bill_family_archives"].schema.metadata[STATUS_REFUSALS_KEY.encode()])[
            "119-hr-4"
        ]["refusal"]
        == "fixture publisher refusal"
    )

    # Publish the legacy generation to our remote Store + mocked HTTP endpoint.
    store = Store()
    _wire_remote_store(monkeypatch, store)
    pub.publish_generation(legacy_gen, client=store, bucket="spicy-regs", prior_index=pub.empty_index())

    # Step 1 (Night 1): Run BillFamilyRollup remotely against the legacy footer-embedded prior!
    # Keep Congress 92 active so 119 stays untouched and tests carry-forward + archive/refusal preservation.
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92")
    night1_root = tmp_path / "night1"
    bill_family.BillFamilyRollup(output_dir=night1_root, skip_upload=False).run()
    night1_bulk, night1_bodies, night1_older = builds[-1]
    assert night1_bulk.zip_downloads == []
    assert night1_bodies.requested == []
    assert night1_older.requested == []

    night1_index = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    night1_entry = night1_index["families"]["bill-family"]
    [night1_gen] = list((night1_root / "generations").iterdir())
    night1_admitted = verify_generation(night1_gen)
    assert night1_admitted.root["spec"].get("processingCheckpoints")
    for table_key in night1_entry["tables"]:
        table_path = night1_gen / table_key
        if table_path.is_file():
            assert not any(k.startswith(PREFIX) for k in custom_metadata(table_path)), table_key

    # Remote readback of Night-1 generation via SelectedInputs/SelectedPriors matches legacy prior identically!
    remote_priors = SelectedPriors(tmp_path / "remote-read-night1", root=tmp_path / "empty", index=night1_index)
    for ds, expected in expected_restored.items():
        restored = remote_priors.get(ds)
        assert restored is not None, ds
        actual = pq.ParquetFile(restored).read()
        assert actual.equals(expected), ds
        assert (actual.schema.metadata or {}) == (expected.schema.metadata or {}), ds
        selected = remote_priors.select(ds)
        assert selected is not None and selected.checkpoints, f"{ds} should have been read from internal sidecar"

    # Source pointers (source_sha256) remain intact on Night-1 public tables.
    for ds in SOURCE_POINTER_DESCRIPTIONS:
        if (night1_gen / f"{ds}.parquet").is_file():
            assert "source_sha256" in pq.read_schema(night1_gen / f"{ds}.parquet").names

    # Step 2 (Night 2): Run BillFamilyRollup again against Night 1's remote sidecar generation.
    night2_root = tmp_path / "night2"
    bill_family.BillFamilyRollup(output_dir=night2_root, skip_upload=False).run()
    night2_bulk, night2_bodies, night2_older = builds[-1]
    assert night2_bulk.zip_downloads == []
    assert night2_bodies.requested == []
    assert night2_older.requested == []

    # Step 3: Prove Night-1 shrink guard admits < 0.20x public shrinkage ONLY when externalizing real sidecar bytes
    # (simulating bill_versions 21.86 MiB / section_diff_items 73.21 MiB footer offload), AND Night-2 enforces strict guard!
    guard_store = Store()
    _wire_remote_store(monkeypatch, guard_store)
    activity_schema = pa.schema([(name, pa.string()) for name in congress_subjects.INPUT_COLUMNS["public_activity_events"]])
    # 1 public row + 800 model-only rows -> legacy footer-embedded public file is >10x larger than externalized public file!
    rows = [
        {
            "bill_id": "119-hr-1",
            "event_type": "bill_introduced",
            "subject_id": "119-hr-1:introduced",
            "occurred_at": "2026-11-01T00:00:00Z",
            "detected_at": "2026-11-02T01:00:00Z",
            "event_data_json": '{"title":"Public"}',
        },
        *(
            {
                "bill_id": f"119-hr-{i}",
                "event_type": "summary_generated",
                "subject_id": f"119-hr-{i}:summary:{i}",
                "occurred_at": f"2026-11-01T00:{i % 60:02d}:00Z",
                "detected_at": f"2026-11-02T01:{i % 60:02d}:00Z",
                "event_data_json": json.dumps({"summary": sha256(f"model-only-{i}".encode()).hexdigest()}),
            }
            for i in range(1, 801)
        ),
    ]
    act_src = tmp_path / "act-src.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=activity_schema), act_src, compression="zstd")
    n1_pub = tmp_path / "guard-n1" / "public_activity_events.parquet"
    congress_tables.to_public("public_activity_events", act_src, n1_pub)
    n1_cp = sidecar_path(n1_pub)
    assert n1_pub.stat().st_size < (n1_pub.stat().st_size + n1_cp.stat().st_size) * 0.15

    # Publish legacy footer-embedded generation (NO processingCheckpoints).
    leg_act_dir = tmp_path / "guard-legacy-src"
    leg_act_dir.mkdir()
    leg_act_pub = leg_act_dir / "public_activity_events.parquet"
    pub_tbl = pq.read_table(n1_pub)
    with pq.ParquetWriter(leg_act_pub, pub_tbl.schema, compression="zstd") as writer:
        writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: n1_cp.read_bytes()})
        writer.write_table(pub_tbl)
    leg_act_gen = tmp_path / "guard-legacy-gen"
    build_generation(leg_act_gen, family="bill-family", files=[leg_act_pub], expected_keys=["public_activity_events.parquet"])
    guard_idx = pub.publish_generation(leg_act_gen, client=guard_store, bucket="spicy-regs", prior_index=pub.empty_index())
    assert n1_pub.stat().st_size < leg_act_pub.stat().st_size * 0.15

    # Night 1: externalizing sidecar passes even though public file is < 0.10x of legacy size!
    n1_guard_gen = tmp_path / "guard-n1-gen"
    build_generation(
        n1_guard_gen,
        family="bill-family",
        files=[n1_pub],
        expected_keys=["public_activity_events.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("public_activity_events.parquet"),
                path=n1_cp,
                dataset="public_activity_events",
                kind=KIND_SOURCE_COLUMNS,
                target="public_activity_events.parquet",
            )
        ],
    )
    guard_idx = pub.publish_generation(n1_guard_gen, client=guard_store, bucket="spicy-regs", prior_index=guard_idx)

    # Night 2: now that prior already has processingCheckpoints, shrinking a public table below 0.20x MUST FAIL
    # even if a huge sidecar makes (public + sidecar) larger than prior!
    strict_store = Store()
    _wire_remote_store(monkeypatch, strict_store)
    n1_src = tmp_path / "strict-n1"
    n1_src.mkdir()
    big_pub = n1_src / "bill_versions.parquet"
    pq.write_table(
        pa.table({"id": [str(i) for i in range(400)], "payload": [f"val-{i:04d}-" + "x" * 80 for i in range(400)]}),
        big_pub,
        row_group_size=1,
        store_schema=False,
    )
    s_cp = n1_src / CHECKPOINT_DIR / "bill_versions.parquet"
    s_cp.parent.mkdir(parents=True)
    pq.write_table(pa.table({"id": [str(i) for i in range(400)], "src": ["a"] * 400}), s_cp, compression="zstd")
    s1_gen = tmp_path / "strict-gen-1"
    build_generation(
        s1_gen,
        family="bill-family",
        files=[big_pub],
        expected_keys=["bill_versions.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_versions.parquet"),
                path=s_cp,
                dataset="bill_versions",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_versions.parquet",
            )
        ],
    )
    strict_idx = pub.publish_generation(s1_gen, client=strict_store, bucket="spicy-regs", prior_index=pub.empty_index())

    n2_src = tmp_path / "strict-n2"
    n2_src.mkdir()
    tiny_pub = n2_src / "bill_versions.parquet"
    pq.write_table(
        pa.table(
            {"id": [str(i) for i in range(400)], "payload": [None] * 400},
            schema=pa.schema([("id", pa.string()), ("payload", pa.string())]),
        ),
        tiny_pub,
        compression="zstd",
        store_schema=False,
    )
    huge_cp = n2_src / CHECKPOINT_DIR / "bill_versions.parquet"
    huge_cp.parent.mkdir(parents=True)
    pq.write_table(
        pa.table({"id": [str(i) for i in range(400)], "src": [f"{i:04d}-" + "y" * 2000 for i in range(400)]}),
        huge_cp,
        compression="none",
        use_dictionary=False,
    )
    s2_gen = tmp_path / "strict-gen-2"
    build_generation(
        s2_gen,
        family="bill-family",
        files=[tiny_pub],
        expected_keys=["bill_versions.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_versions.parquet"),
                path=huge_cp,
                dataset="bill_versions",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_versions.parquet",
            )
        ],
    )
    assert tiny_pub.stat().st_size < big_pub.stat().st_size * 0.20
    assert (tiny_pub.stat().st_size + huge_cp.stat().st_size) > big_pub.stat().st_size
    with pytest.raises(RuntimeError, match=r"Refusing to upload bill_versions\.parquet"):
        pub.publish_generation(s2_gen, client=strict_store, bucket="spicy-regs", prior_index=strict_idx)


# ---------------------------------------------------------------------------
# 4. DDK bridge, ODCS, data dictionary & bounded footer size verification
# ---------------------------------------------------------------------------


def _partitioned_parquet_bytes(schema: pa.Schema, *, overrides: dict[str, Any], rows: int = 2) -> bytes:
    arrays = []
    for field in schema:
        if field.name in overrides:
            values = [overrides[field.name]] * rows
        else:
            values = [_sample_value(field.type, i) for i in range(rows)]
        arrays.append(pa.array(values, type=field.type))
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_arrays(arrays, schema=schema), buf, store_schema=False)
    return buf.getvalue()


def test_ddk_bridge_and_catalog_exclude_internal_sidecars_and_pass_range_footer_readback(tmp_path: Path) -> None:
    """Publish a full ODCS bill-family generation WITH internal checkpoint sidecars and prove:
    - DDK catalog, Iceberg snapshots, ODCS contracts, and data dictionary exclude every internal sidecar.
    - Anonymous HTTP Range footer readback succeeds on every public table well within DDK's 16 MiB cap.
    """
    pytest.importorskip("ddk")
    loaded = odcs_contracts.load_enrolled_family_contract("bill-family")
    assert loaded is not None
    contract, _ = loaded

    src = tmp_path / "bill-family-src"
    src.mkdir()
    files: list[Path] = []
    expected_keys: list[str] = []
    partitioned: dict[str, tuple[str, ...]] = {}
    checkpoints: list[CheckpointMember] = []

    for schema_obj in contract["schema"]:
        tname = schema_obj["name"]
        arrow_schema = odcs_contracts.odcs_schema_to_pyarrow(schema_obj)
        expected_keys.append(f"{tname}.parquet")
        if tname == "bill_sections":
            partitioned["bill_sections.parquet"] = ("congress",)
            part_dir = src / "bill_sections"
            congress_field = arrow_schema.field("congress")
            for congress in ("118", "119"):
                part = part_dir / f"congress={congress}" / "part-000000.parquet"
                part.parent.mkdir(parents=True, exist_ok=True)
                cval: Any = int(congress) if pa.types.is_integer(congress_field.type) else congress
                part.write_bytes(_partitioned_parquet_bytes(arrow_schema, overrides={"congress": cval}, rows=2))
            files.append(part_dir)
        else:
            out = src / f"{tname}.parquet"
            out.write_bytes(_parquet_bytes_for_schema(arrow_schema, rows=2))
            files.append(out)
            if tname in {"bill_versions", "bill_cosponsors", "section_diff_items", "public_activity_events"}:
                cp = src / CHECKPOINT_DIR / f"{tname}.parquet"
                cp.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.table({"id": ["1", "2"], "internal_col": ["x", "y"]}), cp, compression="zstd")
                checkpoints.append(
                    CheckpointMember(
                        object_key=sidecar_key(f"{tname}.parquet"),
                        path=cp,
                        dataset=tname,
                        kind=KIND_SOURCE_COLUMNS,
                        target=f"{tname}.parquet",
                    )
                )

    for cp_name in sorted(FILE_CHECKPOINTS):
        cp = src / CHECKPOINT_DIR / f"{cp_name}.parquet"
        cp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"key": ["k1"], "val": ["v1"]}), cp, compression="zstd")
        checkpoints.append(
            CheckpointMember(
                object_key=file_checkpoint_key(cp_name),
                path=cp,
                dataset=cp_name,
                kind=KIND_FILE_CHECKPOINT,
                target=None,
            )
        )

    gen = tmp_path / "bill-family-gen"
    admitted = build_generation(
        gen,
        family="bill-family",
        files=files,
        expected_keys=expected_keys,
        partitioned=partitioned,
        checkpoint_members=checkpoints,
    )
    members = list(iter_member_descriptors(admitted, LocalMemberSource(gen)))
    entry = pub.generation_entry(admitted, members)
    entry["publishedAt"] = "2026-12-02T00:00:00Z"

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        prefix = entry["prefix"]
        # Seed EVERY file in the admitted generation (including internal processing_checkpoints/*.parquet!).
        for item in gen.rglob("*"):
            if item.is_file():
                rel = item.relative_to(gen).as_posix()
                ctype = "application/json" if rel.endswith(".json") else "application/octet-stream"
                srv.seed(f"{prefix}/{rel}", item.read_bytes(), content_type=ctype)
        pub_doc = {"format": "spicy-regs-publication", "version": 2, "families": {"bill-family": entry}}
        srv.seed(pub.INDEX_V2_KEY, json.dumps(pub_doc, sort_keys=True).encode(), content_type="application/json")

        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        # Confirm internal sidecars really exist on the server alongside public tables.
        assert f"{prefix}/{sidecar_key('section_diff_items.parquet')}" in srv.objects
        assert f"{prefix}/{file_checkpoint_key('bill_family_archives')}" in srv.objects

        receipt = ddk_bridge.publish_bridge(
            families=("bill-family",),
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            verify_member_bytes=False,
            schema_readback_mode="range",
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert receipt["status"] == "committed"
        assert receipt["parquet_upload_count"] == 0
        assert receipt["tables"] == len(contract["schema"])

        ptr_doc = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
        manifest_doc = json.loads(srv.objects[ptr_doc["release_manifest"]["remote_key"]])
        exposed_tables = {t["table_name"] for t in manifest_doc["logical_tables"]}
        assert not any(CHECKPOINT_DIR in name for name in exposed_tables)
        assert not (exposed_tables & set(FILE_CHECKPOINTS))
        for table_entry in manifest_doc["logical_tables"]:
            for member_entry in table_entry.get("members", ()):
                assert CHECKPOINT_DIR not in member_entry.get("remote_key", "")

        # Anonymous HTTP Range footer readback succeeds with 0 full-body Parquet downloads and tiny footers.
        srv.clear_logs()
        readback = ddk_bridge.verify_live_bridge_readback(
            public_base_url=srv.base_url,
            families=("bill-family",),
            fetcher=fetcher,
            expected_release_id=receipt["release_id"],
            expected_lock_sha256=receipt["lock_sha256"],
            verify_member_bytes=False,
            schema_readback_mode="range",
            allow_insecure_http=True,
        )
        assert len(readback["verified_schemas"]) == len(contract["schema"])
        assert not [e for e in srv.http_log if CHECKPOINT_DIR in e["key"]]
        assert not [
            e for e in srv.http_log if e["method"] == "GET" and e["key"].endswith(".parquet") and e["range"] is None
        ]

    # ODCS contract and data dictionary catalog never expose internal processing_checkpoints/* paths.
    odcs_names = {s["name"] for s in contract["schema"]}
    assert not any(CHECKPOINT_DIR in name for name in odcs_names)
    assert not (odcs_names & set(FILE_CHECKPOINTS))
    dict_descriptions = data_dictionary.load_descriptions()
    assert not any(CHECKPOINT_DIR in name for name in dict_descriptions)
    catalog_doc = json.loads((Path(__file__).resolve().parents[1] / "data_dictionary" / "catalog.json").read_text())
    catalog_tables = {item["table"] for item in catalog_doc.get("tables", ())}
    assert not any(CHECKPOINT_DIR in name for name in catalog_tables)
    # DDK's internal footer cap remains strictly untouched (no weakened cap introduced in ddk_bridge).
    assert not hasattr(ddk_bridge, "MAX_FOOTER_BYTES")


# ---------------------------------------------------------------------------
# 5. Review-hardening tests: Night-1 supersession/row-collapse, traversal,
#    negative admission, partitioned sidecars, carry-forward/partial/copy, pointers
# ---------------------------------------------------------------------------


def test_night1_shrink_guard_allows_small_supersession_and_refuses_row_collapse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Night-1 externalization admits minor downward supersession (e.g. 1 row) while refusing >50% row collapse."""
    store = Store()
    _wire_remote_store(monkeypatch, store)
    pub_schema = pa.schema([("bill_id", pa.string()), ("cosponsor_index", pa.string())])
    cp_schema = pa.schema([("bill_id", pa.string()), ("cosponsor_index", pa.string()), ("source_xml", pa.string())])

    def _make_pair(name: str, count: int, *, payload_repeat: int = 1) -> tuple[Path, Path]:
        d = tmp_path / name
        d.mkdir(parents=True)
        pub_path = d / "bill_cosponsors.parquet"
        cp_path = d / CHECKPOINT_DIR / "bill_cosponsors.parquet"
        cp_path.parent.mkdir(parents=True)
        pq.write_table(
            pa.Table.from_pylist(
                [{"bill_id": f"119-hr-{i}", "cosponsor_index": str(i)} for i in range(count)],
                schema=pub_schema,
            ),
            pub_path,
            compression="zstd",
            store_schema=False,
        )
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "bill_id": f"119-hr-{i}",
                        "cosponsor_index": str(i),
                        "source_xml": "".join(
                            sha256(f"xml-{i}-{k}".encode()).hexdigest() for k in range(payload_repeat)
                        ),
                    }
                    for i in range(count)
                ],
                schema=cp_schema,
            ),
            cp_path,
            compression="zstd",
        )
        return pub_path, cp_path

    # Seed legacy footer-embedded prior with 100 rows where embedded checkpoint dominates byte size (>10x public).
    leg_pub_clean, leg_cp = _make_pair("leg-src", 100, payload_repeat=4)
    leg_pub = tmp_path / "leg-embedded" / "bill_cosponsors.parquet"
    leg_pub.parent.mkdir(parents=True)
    tbl = pq.read_table(leg_pub_clean)
    with pq.ParquetWriter(leg_pub, tbl.schema, compression="zstd") as writer:
        writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: leg_cp.read_bytes()})
        writer.write_table(tbl)
    leg_gen = tmp_path / "leg-gen"
    build_generation(leg_gen, family="bill-family", files=[leg_pub], expected_keys=["bill_cosponsors.parquet"])
    prior_index = pub.publish_generation(leg_gen, client=store, bucket="spicy-regs", prior_index=pub.empty_index())

    # (a) 1-row Night-1 supersession (99 rows): public file shrinks to < 0.20x of legacy embedded size,
    # combined bytes stay ~99% and row ratio is 0.99 >= 0.50 -> MUST SUCCEED!
    n1_ok_pub, n1_ok_cp = _make_pair("n1-99-rows", 99, payload_repeat=4)
    assert n1_ok_pub.stat().st_size < leg_pub.stat().st_size * 0.20
    n1_ok_gen = tmp_path / "n1-ok-gen"
    build_generation(
        n1_ok_gen,
        family="bill-family",
        files=[n1_ok_pub],
        expected_keys=["bill_cosponsors.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_cosponsors.parquet"),
                path=n1_ok_cp,
                dataset="bill_cosponsors",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_cosponsors.parquet",
            )
        ],
    )
    ok_index = pub.publish_generation(n1_ok_gen, client=store, bucket="spicy-regs", prior_index=prior_index)
    assert ok_index["families"]["bill-family"]["tables"]["bill_cosponsors.parquet"]["rows"] == 99

    # (b) >50% public-row collapse (40/100 rows = 0.40 < 0.50) masked by a huge sidecar -> MUST FAIL CLOSED!
    collapse_store = Store()
    _wire_remote_store(monkeypatch, collapse_store)
    collapse_prior = pub.publish_generation(
        leg_gen, client=collapse_store, bucket="spicy-regs", prior_index=pub.empty_index()
    )
    bad_pub, bad_cp = _make_pair("n1-40-rows", 40, payload_repeat=12)
    assert (bad_pub.stat().st_size + bad_cp.stat().st_size) > leg_pub.stat().st_size
    bad_gen = tmp_path / "n1-bad-gen"
    build_generation(
        bad_gen,
        family="bill-family",
        files=[bad_pub],
        expected_keys=["bill_cosponsors.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_cosponsors.parquet"),
                path=bad_cp,
                dataset="bill_cosponsors",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_cosponsors.parquet",
            )
        ],
    )
    with pytest.raises(RuntimeError, match=r"row count would drop from 100 to 40"):
        pub.publish_generation(bad_gen, client=collapse_store, bucket="spicy-regs", prior_index=collapse_prior)


@pytest.mark.parametrize(
    "bad_key",
    [
        "../escape.parquet",
        "processing_checkpoints/../escape.parquet",
        "bill_versions.parquet",
        "processing_checkpoints/notes.json",
        "/processing_checkpoints/bill_versions.parquet",
    ],
)
def test_family_checkpoint_members_refuses_traversal_and_invalid_keys(bad_key: str) -> None:
    digest = "sha256:" + "a" * 64
    root = {
        "spec": {
            "processingCheckpoints": {
                bad_key: {
                    "visibility": CHECKPOINT_VISIBILITY,
                    "kind": KIND_SOURCE_COLUMNS,
                    "dataset": "bill_versions",
                    "target": "bill_versions.parquet",
                    "columns": [["id", "VARCHAR"]],
                    "rows": 1,
                }
            }
        }
    }
    manifest_members = [
        {"role": CHECKPOINT_ROLE, "objectKey": bad_key, "sha256": digest, "byteSize": 100, "recordCount": 1}
    ]
    entry = {"prefix": f"generations/bill-family/{'b' * 64}"}
    with pytest.raises(pub.PublicationError):
        pub.family_checkpoint_members(root, manifest_members, entry)


def test_verify_generation_refuses_empty_checkpoints_and_role_mismatches(tmp_path: Path) -> None:
    src = tmp_path / "src"
    src.mkdir()
    pub_file = src / "bill_versions.parquet"
    pq.write_table(pa.table({"printing_id": ["p1"], "version_code": ["ih"]}), pub_file, compression="zstd")
    cp_file = src / CHECKPOINT_DIR / "bill_versions.parquet"
    cp_file.parent.mkdir(parents=True)
    pq.write_table(pa.table({"printing_id": ["p1"], "source": ["billstatus"]}), cp_file, compression="zstd")

    gen = tmp_path / "gen"
    build_generation(
        gen,
        family="bill-family",
        files=[pub_file],
        expected_keys=["bill_versions.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_versions.parquet"),
                path=cp_file,
                dataset="bill_versions",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_versions.parquet",
            )
        ],
    )

    def _clone_with_mutations(name: str, mutate_manifest=None, mutate_root=None) -> Path:
        dst_root = tmp_path / name
        dst_root.mkdir()
        for item in gen.rglob("*"):
            if item.is_file():
                target = dst_root / item.relative_to(gen)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(item.read_bytes())
        root = json.loads((dst_root / "artifact.json").read_text())
        if mutate_manifest is not None:
            man = json.loads((dst_root / "members.json").read_text())
            mutate_manifest(man)
            man_bytes = canonical_json_bytes(man)
            (dst_root / "members.json").write_bytes(man_bytes)
            root["memberManifests"][0]["sha256"] = "sha256:" + sha256(man_bytes).hexdigest()
            root["memberManifests"][0]["byteSize"] = len(man_bytes)
        if mutate_root is not None:
            mutate_root(root)
        (dst_root / "artifact.json").write_bytes(canonical_json_bytes(stamp_root(root)))
        return dst_root

    # 1. Empty processingCheckpoints: {} in artifact.json (with no checkpoint members) -> refused!
    empty_cp = tmp_path / "empty-cp"
    build_generation(empty_cp, family="bill-family", files=[pub_file], expected_keys=["bill_versions.parquet"])
    empty_root = json.loads((empty_cp / "artifact.json").read_text())
    empty_root["spec"]["processingCheckpoints"] = {}
    (empty_cp / "artifact.json").write_bytes(canonical_json_bytes(stamp_root(empty_root)))
    with pytest.raises(ValueError, match="processingCheckpoints"):
        verify_generation(empty_cp)

    # 2. processing_checkpoints/* member given role="table" instead of role="checkpoint" -> refused!
    wrong_role = _clone_with_mutations(
        "wrong-role",
        mutate_manifest=lambda m: [
            x.__setitem__("role", "table") for x in m["members"] if x["objectKey"].startswith(f"{CHECKPOINT_DIR}/")
        ],
    )
    with pytest.raises(ValueError, match="checkpoint"):
        verify_generation(wrong_role)

    # 3. etl_receipts.parquet disguised with role="checkpoint" -> refused!
    fake_receipt_cp = _clone_with_mutations(
        "fake-receipt-cp",
        mutate_manifest=lambda m: [
            x.__setitem__("objectKey", "etl_receipts.parquet")
            for x in m["members"]
            if x["role"] == CHECKPOINT_ROLE
        ],
        mutate_root=lambda r: r["spec"].__setitem__(
            "processingCheckpoints",
            {
                "etl_receipts.parquet": {
                    "visibility": CHECKPOINT_VISIBILITY,
                    "kind": KIND_FILE_CHECKPOINT,
                    "dataset": "bill_family_archives",
                    "columns": [["printing_id", "VARCHAR"], ["source", "VARCHAR"]],
                    "rows": 1,
                }
            },
        ),
    )
    (fake_receipt_cp / "etl_receipts.parquet").write_bytes(
        (fake_receipt_cp / sidecar_key("bill_versions.parquet")).read_bytes()
    )
    (fake_receipt_cp / sidecar_key("bill_versions.parquet")).unlink()
    with pytest.raises(ValueError, match="receipt|checkpoint"):
        verify_generation(fake_receipt_cp)


def test_partitioned_congress_bills_sidecars_and_atomic_legislative_cleanup(tmp_path: Path) -> None:
    """Partitioned congress_bills writes sidecars at generation root (outside split dir), works with
    SelectedInputs local discovery & bill_source_pointers.retain_pointers, and legislative_tables cleans up atomically.
    """
    from spicy_regs import bill_source_pointers, legislative_tables
    from spicy_regs.selected_generations import SelectedInputs

    ws = tmp_path / "workspace"
    ws.mkdir()
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    bill_cols = congress_subjects.INPUT_COLUMNS["congress_bills"]
    bill_schema = pa.schema([(c, pa.string()) for c in bill_cols])

    def _bill_row(congress: str, num: int, url: str) -> dict[str, str | None]:
        row: dict[str, str | None] = dict.fromkeys(bill_cols, None)
        row.update(
            {
                "bill_id": f"{congress}-hr-{num}",
                "congress": congress,
                "bill_type": "hr",
                "bill_number": str(num),
                "url": url,
                "url_source": "billstatus",
            }
        )
        return row

    cp_members: list[CheckpointMember] = []
    for congress in ("118", "119"):
        raw = raw_dir / f"bills-{congress}.parquet"
        pq.write_table(
            pa.Table.from_pylist([_bill_row(congress, 1, f"https://govinfo.gov/{congress}-hr-1")], schema=bill_schema),
            raw,
        )
        dest = ws / "congress_bills" / f"congress={congress}" / "part-000000.parquet"
        congress_tables.to_public("congress_bills", raw, dest)
        # Sidecar MUST NOT land inside congress_bills/ split directory!
        assert not (dest.parent / CHECKPOINT_DIR).exists()
        expected_cp = ws / CHECKPOINT_DIR / "congress_bills" / f"congress={congress}" / "part-000000.parquet"
        assert expected_cp.is_file()
        assert sidecar_path(dest) == expected_cp
        cp_members.append(
            CheckpointMember(
                object_key=sidecar_key(f"congress_bills/congress={congress}/part-000000.parquet"),
                path=expected_cp,
                dataset="congress_bills",
                kind=KIND_SOURCE_COLUMNS,
                target=f"congress_bills/congress={congress}/part-000000.parquet",
            )
        )

    # build_generation admits partitioned congress_bills cleanly without stumbling over sidecars!
    gen = tmp_path / "gen"
    build_generation(
        gen,
        family="bill-family",
        files=[ws / "congress_bills"],
        expected_keys=["congress_bills.parquet"],
        partitioned={"congress_bills.parquet": ("congress",)},
        checkpoint_members=cp_members,
    )
    assert verify_generation(gen)

    # Local-workspace SelectedInputs discovers partitioned sidecars cleanly.
    selected = SelectedInputs(ws, tmp_path / "sel", index=None, public_url="").select("congress_bills")
    assert selected is not None
    assert len(selected.subjects) == 2
    assert len(selected.checkpoints) == 2
    assert all(CHECKPOINT_DIR in p.parts for p in selected.checkpoints)

    # Round-trip via as_builder_input restores checkpoint columns from partitioned sidecars.
    restored = tmp_path / "restored-bills.parquet"
    congress_tables.as_builder_input("congress_bills", selected.subjects, restored, checkpoints=selected.checkpoints)
    restored_rows = pq.read_table(restored).to_pylist()
    assert {r["bill_id"]: r["url"] for r in restored_rows} == {
        "118-hr-1": "https://govinfo.gov/118-hr-1",
        "119-hr-1": "https://govinfo.gov/119-hr-1",
    }

    # retain_pointers on partitioned directory preserves non-null source_sha256 using on-disk sidecars (DuckDB scan).
    prior_root = tmp_path / "prior-ws"
    prior_subjects: list[Path] = []
    prior_cps: list[Path] = []
    ptr_118 = "sha256:" + "1" * 64
    ptr_119 = "sha256:" + "2" * 64
    for congress, digest in (("118", ptr_118), ("119", ptr_119)):
        src_part = ws / "congress_bills" / f"congress={congress}" / "part-000000.parquet"
        prior_part = prior_root / "congress_bills" / f"congress={congress}" / "part-000000.parquet"
        prior_part.parent.mkdir(parents=True)
        t = pq.ParquetFile(src_part).read()
        pq.write_table(
            t.append_column("source_sha256", pa.array([digest] * t.num_rows, type=pa.string())),
            prior_part,
        )
        prior_cp = prior_root / CHECKPOINT_DIR / "congress_bills" / f"congress={congress}" / "part-000000.parquet"
        prior_cp.parent.mkdir(parents=True)
        prior_cp.write_bytes((ws / CHECKPOINT_DIR / "congress_bills" / f"congress={congress}" / "part-000000.parquet").read_bytes())
        prior_subjects.append(prior_part)
        prior_cps.append(prior_cp)

    bill_source_pointers.retain_pointers(
        "congress_bills", ws / "congress_bills", tuple(prior_subjects), prior_checkpoints=tuple(prior_cps)
    )
    assert pq.ParquetFile(ws / "congress_bills" / "congress=118" / "part-000000.parquet").read()["source_sha256"].to_pylist() == [ptr_118]
    assert pq.ParquetFile(ws / "congress_bills" / "congress=119" / "part-000000.parquet").read()["source_sha256"].to_pylist() == [ptr_119]

    # legislative_tables.to_public atomic cleanup on partitioned failure leaves zero partial sidecar dirs.
    bad_leg_src = tmp_path / "bad-leg-src" / "congress=119"
    bad_leg_src.mkdir(parents=True)
    pq.write_table(pa.table({"printing_id": [None], "bill_id": ["119-hr-1"]}), bad_leg_src / "part-000000.parquet")
    bad_leg_dst = tmp_path / "bad-leg-out" / "bill_versions"
    with pytest.raises(ValueError):
        legislative_tables.to_public("bill_versions", bad_leg_src.parent, bad_leg_dst)
    assert not bad_leg_dst.exists()
    assert not (bad_leg_dst.parent / CHECKPOINT_DIR / "bill_versions").exists()
    assert not list((bad_leg_dst.parent / CHECKPOINT_DIR).glob(".bill_versions.partial"))


def test_unchanged_carry_forward_partial_writer_and_night2_server_side_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify:
    (a) RollupPipeline Unchanged carry-forward preserves all internal checkpoint sidecars;
    (b) publication_family partial writer carries untouched sidecars and fails closed if replacing a checkpointed
        table without rebuilding its sidecar;
    (c) Night-2 staging uses server-side copy_object (not put_object) for unchanged sidecars.
    """
    from spicy_regs.pipelines.rollups.base import RollupPipeline, Unchanged

    store = Store()
    _wire_remote_store(monkeypatch, store)

    # Seed Night-1 family with 2 tables (bill_versions + extra_table), where bill_versions has a sidecar.
    loaded_bf = odcs_contracts.load_enrolled_family_contract("bill-family")
    assert loaded_bf is not None
    bv_schema_obj = next(s for s in loaded_bf[0]["schema"] if s["name"] == "bill_versions")
    bv_arrow_schema = odcs_contracts.odcs_schema_to_pyarrow(bv_schema_obj)

    src = tmp_path / "n1-src"
    src.mkdir()
    bv = src / "bill_versions.parquet"
    extra = src / "extra_table.parquet"
    cp = src / CHECKPOINT_DIR / "bill_versions.parquet"
    cp.parent.mkdir(parents=True)
    bv.write_bytes(_parquet_bytes_for_schema(bv_arrow_schema, rows=1))
    pq.write_table(pa.table({"id": ["e1"]}), extra, compression="zstd")
    pq.write_table(pa.table({"printing_id": ["val-0"], "source": ["billstatus"]}), cp, compression="zstd")
    n1_gen = tmp_path / "n1-gen"
    build_generation(
        n1_gen,
        family="test-cp-family",
        files=[bv, extra],
        expected_keys=["bill_versions.parquet", "extra_table.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_versions.parquet"),
                path=cp,
                dataset="bill_versions",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_versions.parquet",
            )
        ],
    )
    index = pub.publish_generation(n1_gen, client=store, bucket="spicy-regs", prior_index=pub.empty_index())

    # (c) Night-2 staging of identical bill_versions sidecar (while extra_table changes) uses copy_object, not put_object!
    n2_src = tmp_path / "n2-src"
    n2_src.mkdir()
    extra2 = n2_src / "extra_table.parquet"
    pq.write_table(pa.table({"id": ["e1", "e2"]}), extra2, compression="zstd")
    n2_gen = tmp_path / "n2-gen"
    build_generation(
        n2_gen,
        family="test-cp-family",
        files=[bv, extra2],
        expected_keys=["bill_versions.parquet", "extra_table.parquet"],
        checkpoint_members=[
            CheckpointMember(
                object_key=sidecar_key("bill_versions.parquet"),
                path=cp,
                dataset="bill_versions",
                kind=KIND_SOURCE_COLUMNS,
                target="bill_versions.parquet",
            )
        ],
    )
    copies_before = len(store.copies)
    index2 = pub.publish_generation(n2_gen, client=store, bucket="spicy-regs", prior_index=index)
    new_prefix = index2["families"]["test-cp-family"]["prefix"]
    cp_remote_key = f"{new_prefix}/{sidecar_key('bill_versions.parquet')}"
    assert cp_remote_key in store.copies[copies_before:]
    assert store.sent[cp_remote_key] == 0

    # (a) Unchanged carry-forward preserves all internal checkpoint sidecars!
    class _UnchangedRollup(RollupPipeline):
        name = "test-cp-family"
        outputs = ("bill_versions.parquet", "extra_table.parquet")
        retain_source_evidence = True

        def build(self, output_dir: Path):
            if self.source_evidence is not None:
                self.source_evidence.event("probe", status="unchanged")
            raise Unchanged("no new rows")

    unchanged_root = tmp_path / "unchanged-run"
    _UnchangedRollup(output_dir=unchanged_root, skip_upload=False).run()
    idx_after_unchanged = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    unchanged_entry = idx_after_unchanged["families"]["test-cp-family"]
    unchanged_cps = pub.checkpoint_members_for_family("https://example.test", unchanged_entry)
    assert sidecar_key("bill_versions.parquet") in unchanged_cps

    # (b1) Partial writer updating ONLY extra_table carries untouched bill_versions sidecar cleanly!
    class _PartialExtraRollup(RollupPipeline):
        name = "partial-extra"
        publication_family = "test-cp-family"
        output = "extra_table.parquet"

        def build(self, output_dir: Path) -> Path:
            out = output_dir / "extra_table.parquet"
            pq.write_table(pa.table({"id": ["e1", "e2", "e3"]}), out, compression="zstd")
            return out

    partial_root = tmp_path / "partial-ok"
    _PartialExtraRollup(output_dir=partial_root, skip_upload=False).run()
    idx_after_partial = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    partial_entry = idx_after_partial["families"]["test-cp-family"]
    assert partial_entry["tables"]["extra_table.parquet"]["rows"] == 3
    partial_cps = pub.checkpoint_members_for_family("https://example.test", partial_entry)
    assert sidecar_key("bill_versions.parquet") in partial_cps

    # (b2) Partial writer replacing bill_versions WITHOUT rebuilding its source-columns sidecar FAILS CLOSED!
    class _PartialBadBvRollup(RollupPipeline):
        name = "partial-bad-bv"
        publication_family = "test-cp-family"
        output = "bill_versions.parquet"

        def build(self, output_dir: Path) -> Path:
            out = output_dir / "bill_versions.parquet"
            out.write_bytes(_parquet_bytes_for_schema(bv_arrow_schema, rows=2))
            return out

    with pytest.raises(pub.PublicationError, match="without rebuilding its internal checkpoint"):
        _PartialBadBvRollup(output_dir=tmp_path / "partial-bad", skip_upload=False).run()


def test_non_null_source_sha256_preserved_across_legacy_to_sidecar_and_steady_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prove non-null source_sha256 pointers survive Night-0 legacy KV -> Night-1 sidecar -> Night-2 sidecar
    and clear to None if a checkpoint source column changes.
    """
    from spicy_regs import bill_source_pointers

    ptr_keep = "sha256:" + "a" * 64
    ptr_change = "sha256:" + "b" * 64
    pub_schema = pa.schema([("printing_id", pa.string()), ("version_code", pa.string())])
    cp_schema = pa.schema(
        [
            ("printing_id", pa.string()),
            ("source", pa.string()),
            ("sha256", pa.string()),
            ("requested_url", pa.string()),
            ("resolved_url", pa.string()),
        ]
    )
    base_rows = [
        {"printing_id": "p1", "version_code": "ih"},
        {"printing_id": "p2", "version_code": "eh"},
    ]
    cp_rows = [
        {"printing_id": "p1", "source": "bulk", "sha256": "h1", "requested_url": "u1", "resolved_url": "r1"},
        {"printing_id": "p2", "source": "bulk", "sha256": "h2", "requested_url": "u2", "resolved_url": "r2"},
    ]

    # Night 0 (legacy): embedded SOURCE_COLUMNS_KEY in public footer + non-null source_sha256.
    n0_cp_tmp = tmp_path / "n0-cp.parquet"
    pq.write_table(pa.Table.from_pylist(cp_rows, schema=cp_schema), n0_cp_tmp, compression="zstd")
    n0_pub = tmp_path / "n0" / "bill_versions.parquet"
    n0_pub.parent.mkdir(parents=True)
    n0_table = pa.Table.from_pylist(base_rows, schema=pub_schema).append_column(
        "source_sha256", pa.array([ptr_keep, ptr_change], type=pa.string())
    )
    with pq.ParquetWriter(n0_pub, n0_table.schema, compression="zstd") as writer:
        writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: n0_cp_tmp.read_bytes()})
        writer.write_table(n0_table)

    # Night 1 (migration): clean public file + sibling sidecar -> retains BOTH non-null source_sha256 pointers!
    n1_pub = tmp_path / "n1" / "bill_versions.parquet"
    n1_pub.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(base_rows, schema=pub_schema), n1_pub, compression="zstd")
    n1_cp = sidecar_path(n1_pub)
    n1_cp.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(cp_rows, schema=cp_schema), n1_cp, compression="zstd")
    bill_source_pointers.retain_pointers("bill_versions", n1_pub, (n0_pub,), prior_checkpoints=())
    assert pq.read_table(n1_pub)["source_sha256"].to_pylist() == [ptr_keep, ptr_change]
    assert not any(k.startswith(PREFIX) for k in custom_metadata(n1_pub))

    # Night 2 (steady state): sidecar -> sidecar; row 1 unchanged (keeps ptr_keep), row 2 resolved_url changed (clears to None)!
    n2_pub = tmp_path / "n2" / "bill_versions.parquet"
    n2_pub.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(base_rows, schema=pub_schema), n2_pub, compression="zstd")
    n2_cp = sidecar_path(n2_pub)
    n2_cp.parent.mkdir(parents=True)
    cp_rows_n2 = [cp_rows[0], {**cp_rows[1], "resolved_url": "r2-changed"}]
    pq.write_table(pa.Table.from_pylist(cp_rows_n2, schema=cp_schema), n2_cp, compression="zstd")
    bill_source_pointers.retain_pointers("bill_versions", n2_pub, (n1_pub,), prior_checkpoints=(n1_cp,))
    assert pq.read_table(n2_pub)["source_sha256"].to_pylist() == [ptr_keep, None]
