"""Focused regression tests for Wave 1 (ss-rjcx): HEAD/ETag remote verification, parallel multipart, fast dry-run, and stat-based local reuse."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path
from types import SimpleNamespace

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import ArtifactVerificationError

from spicy_docs.storage.raw_archive import CentralRawArchiveStore
from spicy_regs import generations
from spicy_regs.pipelines import raw_releases
from spicy_regs.pipelines.comments_generation import build_comments_generation
from spicy_regs.pipelines.materialized import DatasetStage, MaterializedDatasetPipeline
from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.source_evidence import CaptureEvidence, verify_evidence
from spicy_regs.sources import disk_store as disk_store_module
from spicy_regs.sources import publication as pub
from spicy_regs.sources import r2
from tests.generation_fakes import Store


def _make_parquet(path: Path, rows: int = 4, *, extra_bytes: int = 0) -> Path:
    payload = "x" * extra_bytes
    table = pa.table({"id": [f"row-{i}-{payload}" for i in range(rows)], "value": list(range(rows))})
    pq.write_table(table, path)
    return path


def _parquet_transport(files: dict[str, tuple[bytes, str]], log: list[tuple[str, str, str | None]]) -> httpx.MockTransport:
    """Serve exact bytes over anonymous HTTPS supporting HEAD and Range GETs, recording every request."""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.lstrip("/")
        range_header = request.headers.get("range")
        log.append((request.method, path, range_header))
        if path not in files:
            return httpx.Response(404)
        data, etag = files[path]
        if request.method == "HEAD":
            return httpx.Response(
                200,
                headers={"content-length": str(len(data)), "etag": etag},
            )
        if range_header is not None:
            assert range_header.startswith("bytes=")
            start_s, end_s = range_header.removeprefix("bytes=").split("-", 1)
            start, end = int(start_s), min(int(end_s), len(data) - 1)
            if_match = request.headers.get("if-match")
            if if_match is not None and if_match != etag:
                return httpx.Response(412)
            body = data[start : end + 1]
            return httpx.Response(
                206,
                content=body,
                headers={
                    "content-length": str(len(body)),
                    "content-range": f"bytes {start}-{end}/{len(data)}",
                    "etag": etag,
                },
            )
        return httpx.Response(
            200,
            content=data,
            headers={"content-length": str(len(data)), "etag": etag},
        )

    return httpx.MockTransport(handler)


def test_default_publish_and_input_proof_do_zero_full_s3_gets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Default publish_generation stages Parquet, evidence blobs, and input proofs with 0 full-body S3 GETs."""
    monkeypatch.setattr(pub, "PART_BYTES", 64 * 1024)
    ev = CaptureEvidence(tmp_path / "ev", "test")
    ev_blob = os.urandom(200 * 1024)  # multipart evidence blob (> 3 parts)
    ev.retain_bytes(ev_blob, stage="bulk", raw_source=True)
    # Build a multi-member generation with a >64 KiB Parquet file (takes parallel multipart path).
    src = tmp_path / "src"
    src.mkdir()
    big_table = pa.table({"id": [os.urandom(128).hex() for _ in range(400)]})
    a_path = src / "a.parquet"
    b_path = src / "b.parquet"
    pq.write_table(big_table, a_path)
    _make_parquet(b_path, rows=3)
    assert a_path.stat().st_size > pub.PART_BYTES

    gen_dir = tmp_path / "gen"
    artifact = generations.build_generation(
        gen_dir,
        family="test",
        files=[a_path, b_path],
        expected_keys=["a.parquet", "b.parquet"],
        inputs=ev.inputs(),
    )
    ev.finish()

    store = Store()
    published = pub.publish_generation(
        gen_dir,
        client=store,
        bucket="test",
        prior_index=pub.empty_index(),
        evidence_directories=(ev.artifact_dir,),
    )
    prefix = published["families"]["test"]["prefix"]
    a_key = f"{prefix}/a.parquet"
    b_key = f"{prefix}/b.parquet"
    blob_key = f"{pub.EVIDENCE_PREFIX}/blobs/sha256/{hashlib.sha256(ev_blob).hexdigest()}"

    # 0 full S3 GETs on Parquet data members and evidence blobs!
    assert store.reads[a_key] == 0
    assert store.reads[b_key] == 0
    assert store.reads[blob_key] == 0
    # Control files (artifact.json, members.json) ARE verified via GET.
    assert store.reads[f"{prefix}/artifact.json"] >= 1
    assert store.reads[f"{prefix}/members.json"] >= 1
    # Composite multipart ETag was computed accurately and stored on PublishedIndex.member_etags.
    raw_a = (gen_dir / "a.parquet").read_bytes()
    parts = [raw_a[i : i + pub.PART_BYTES] for i in range(0, len(raw_a), pub.PART_BYTES)]
    expected_multipart_etag = (
        f'"{hashlib.md5(b"".join(hashlib.md5(p, usedforsecurity=False).digest() for p in parts), usedforsecurity=False).hexdigest()}-{len(parts)}"'
    )
    assert store._etag(a_key) == expected_multipart_etag
    assert published.member_etags is not None
    assert published.member_etags[a_key] == expected_multipart_etag
    assert published.member_etags[b_key] == store._etag(b_key)

    # input_proof upload (inputs.json) also verifies via HEAD with 0 full GETs.
    proof_key = f"generation-inputs/test/{artifact.pin.artifact_digest.removeprefix('sha256:')}/inputs.json"
    assert proof_key in store.objects
    assert store.reads[proof_key] == 0

    # Deep audit (verify_remote_bytes=True) still streams full-body S3 readbacks.
    deep_store = Store()
    pub.publish_generation(
        gen_dir,
        client=deep_store,
        bucket="test",
        prior_index=pub.empty_index(),
        evidence_directories=(ev.artifact_dir,),
        verify_remote_bytes=True,
    )
    assert deep_store.reads[a_key] >= 1
    assert deep_store.reads[b_key] >= 1
    assert deep_store.reads[blob_key] >= 1
    assert deep_store.reads[proof_key] >= 1


def test_multipart_head_etag_mismatch_refuses_before_pointer_move(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """If S3/R2 returns or stores a mismatched composite multipart ETag, HEAD verification refuses before pointer move."""
    monkeypatch.setattr(pub, "PART_BYTES", 64 * 1024)
    src = tmp_path / "src"
    src.mkdir()
    a_path = src / "a.parquet"
    pq.write_table(pa.table({"id": [os.urandom(128).hex() for _ in range(400)]}), a_path)
    assert a_path.stat().st_size > pub.PART_BYTES

    gen_dir = tmp_path / "gen"
    artifact = generations.build_generation(gen_dir, family="test", files=[a_path], expected_keys=["a.parquet"])
    member_key = f"generations/test/{artifact.pin.artifact_digest.removeprefix('sha256:')}/a.parquet"

    class DriftingETagStore(Store):
        def complete_multipart_upload(self, **kwargs):
            result = super().complete_multipart_upload(**kwargs)
            if kwargs["Key"] == member_key:
                self.etags[member_key] = '"00000000000000000000000000000000-2"'
            return result

    store = DriftingETagStore()
    with pytest.raises((pub.PublicationError, ArtifactVerificationError)):
        pub.publish_generation(gen_dir, client=store, bucket="test", prior_index=pub.empty_index())
    assert pub.INDEX_V2_KEY not in store.objects


def test_public_readback_head_and_64k_parquet_footer_range_vs_deep_audit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_public_readback uses HEAD + 64 KiB Range GET (PAR1 trailer) by default, refuses bad ETag/PAR1, and full-GETs on deep_audit."""
    pq_path = _make_parquet(tmp_path / "table.parquet", rows=20, extra_bytes=2048)
    raw = pq_path.read_bytes()
    assert raw[:4] == b"PAR1" and raw[-4:] == b"PAR1"
    etag = f'"{hashlib.md5(raw, usedforsecurity=False).hexdigest()}"'
    sha = "sha256:" + hashlib.sha256(raw).hexdigest()
    member = pub.Member("generations/demo/abc/table.parquet", sha, len(raw), 20)

    log: list[tuple[str, str, str | None]] = []
    transport = _parquet_transport({member.path: (raw, etag)}, log)
    mock_client = httpx.Client(transport=transport)
    monkeypatch.setattr(httpx, "head", mock_client.head)
    monkeypatch.setattr(httpx, "get", mock_client.get)
    monkeypatch.setattr(pub.time, "sleep", lambda _: None)

    # 1. Default HEAD + 64 KiB footer range check succeeds with ZERO full-body GETs.
    footer_bytes = pub.verify_member_head_and_footer(
        "https://data.spicygov.ai", member, expected_etag=etag, attempts=1
    )
    assert footer_bytes == min(len(raw), pub.PARQUET_FOOTER_TAIL_BYTES)
    assert [entry[:2] for entry in log] == [
        ("HEAD", member.path),
        ("GET", member.path),
    ]
    assert log[1][2] == f"bytes={max(0, len(raw) - pub.PARQUET_FOOTER_TAIL_BYTES)}-{len(raw) - 1}"

    # 2. Mismatched ETag refuses immediately.
    with pytest.raises(pub.PublicationError, match="ETag"):
        pub.verify_member_head_and_footer(
            "https://data.spicygov.ai", member, expected_etag='"wrong-etag"', attempts=1
        )

    # 3. Corrupt PAR1 footer trailer refuses immediately.
    corrupt = raw[:-4] + b"BAD!"
    corrupt_etag = f'"{hashlib.md5(corrupt, usedforsecurity=False).hexdigest()}"'
    corrupt_member = pub.Member("generations/demo/abc/corrupt.parquet", sha, len(corrupt), 20)
    corrupt_client = httpx.Client(transport=_parquet_transport({corrupt_member.path: (corrupt, corrupt_etag)}, []))
    monkeypatch.setattr(httpx, "head", corrupt_client.head)
    monkeypatch.setattr(httpx, "get", corrupt_client.get)
    with pytest.raises(pub.PublicationError, match="PAR1"):
        pub.verify_member_head_and_footer(
            "https://data.spicygov.ai", corrupt_member, expected_etag=corrupt_etag, attempts=1
        )


def test_fast_metadata_only_dry_run_never_instantiates_disk_store_or_reads_payloads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Default local_publication --dry-run runs all guards without touching DiskStore or streaming payload bytes."""
    from tests.test_local_publication import generation, run

    directory, _, evidence = generation(tmp_path, "fast-dry", {"irs990_filings": ["a", "b"]})
    live = tmp_path / "publication.v2.json"
    live.write_text(json.dumps(pub.empty_index()))

    class ForbiddenDiskStore:
        def __init__(self, *args, **kwargs):
            raise AssertionError("Metadata-only --dry-run must not instantiate DiskStore")

    monkeypatch.setattr(disk_store_module, "DiskStore", ForbiddenDiskStore)
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * 1024**3))

    out = run(tmp_path, "dry-out", directory, evidence, "--dry-run", "--scratch-raw", "--live-index", str(live))
    receipt = json.loads((out / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["store_disk_bytes_written"] == 0
    assert receipt["other_family_changes"] == []
    assert receipt["tables"]["irs990_filings.parquet"]["rows"] == 2


def test_generations_single_admit_local_state_and_cached_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """admit_generation_for_publication calls admit_artifact once, validates LocalFileState, and caches validation_identity."""
    src = tmp_path / "src"
    src.mkdir()
    a_path = _make_parquet(src / "a.parquet", rows=3)
    directory = tmp_path / "gen"
    generations.build_generation(directory, family="test", files=[a_path], expected_keys=["a.parquet"])
    import rulespec_artifacts

    calls = 0
    real_admit = rulespec_artifacts.admit_artifact

    def counted_admit(*args, **kwargs):
        nonlocal calls
        calls += 1
        return real_admit(*args, **kwargs)

    monkeypatch.setattr(rulespec_artifacts, "admit_artifact", counted_admit)
    artifact = generations.admit_generation_for_publication(directory)
    assert calls == 1
    assert artifact.local_member_states is not None

    # Mutating a payload member after admission is caught by verify_admitted_local_states without re-hashing.
    member_path = directory / "a.parquet"
    member_path.write_bytes(member_path.read_bytes() + b"x")
    with pytest.raises(ArtifactVerificationError):
        generations.verify_admitted_local_states(directory, artifact)

    # validation_identity and implementation_id are cached for the default package root.
    first_vi = generations.validation_identity()
    second_vi = generations.validation_identity()
    assert first_vi == second_vi
    assert generations.implementation_id() == generations.implementation_id()


def test_table_info_footer_fast_path_and_verify_pages_opt_in(tmp_path: Path) -> None:
    """_table_info reads footer metadata + 1-row probe by default and full pages when verify_pages=True."""
    pq_path = _make_parquet(tmp_path / "sample.parquet", rows=10)
    fast = generations._table_info(pq_path)
    deep = generations._table_info(pq_path, verify_pages=True)
    assert fast == deep == {"rows": 10, "columns": [["id", "VARCHAR"], ["value", "BIGINT"]]}


def test_raw_original_and_retain_file_stat_fast_path_skip_describe_blob(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """raw_original and CaptureEvidence.retain_file reuse unwrapped CAS files via stat without calling describe_blob."""
    store = CentralRawArchiveStore(tmp_path / "raw")
    payload = b"bulk-raw-archive-payload" * 100
    digest = "sha256:" + hashlib.sha256(payload).hexdigest()
    store.put_blob(digest, len(payload), [payload])

    def forbid_describe(*args, **kwargs):
        raise AssertionError("Stat fast path should not call store.describe_blob")

    monkeypatch.setattr(store, "describe_blob", forbid_describe)
    resolved = raw_releases.raw_original(store, digest, len(payload))
    assert resolved.read_bytes() == payload

    # Wrong size still refuses fail-closed!
    with pytest.raises(ValueError, match="differs from its original identity"):
        raw_releases.raw_original(store, digest, len(payload) + 1)

    # CaptureEvidence.retain_file on an existing CAS file skips _StreamCheck and put_blob!
    ev = CaptureEvidence(tmp_path / "run", "test", archive_root=store.root)
    monkeypatch.setattr(ev.store, "put_blob", forbid_describe)
    # record_receipt in spicy_docs==current still calls describe_blob; stub it here to isolate spicy-regs' own passes.
    monkeypatch.setattr(ev.store, "record_receipt", lambda *, files, receipt: {"object": "acquisitions/fake"})
    monkeypatch.setattr(ev.store, "describe_blob", forbid_describe)
    retained = ev.retain_file(resolved, stage="bulk", raw_source=True)
    assert retained["sha256"] == digest and retained["byte_size"] == len(payload)
    sealed = ev.seal(outcome="build-complete")
    verified = verify_evidence(ev.artifact_dir, expected_pin=sealed.pin, archive_root=store.root, verify_blobs=False)
    assert verified.pin == sealed.pin


def test_comments_mirror_verify_head_and_copy_object_no_double_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """r2.verify_public_file_head uses HEAD + 64 KiB PAR1 Range GET (0 full GETs) and copy_sources avoids re-uploading."""
    pq_path = _make_parquet(tmp_path / "comments.parquet", rows=5, extra_bytes=256)
    raw = pq_path.read_bytes()
    etag = f'"{hashlib.md5(raw, usedforsecurity=False).hexdigest()}"'
    sha_hex = hashlib.sha256(raw).hexdigest()

    log: list[tuple[str, str, str | None]] = []
    mock_client = httpx.Client(transport=_parquet_transport({"comments.parquet": (raw, etag)}, log))
    monkeypatch.setattr(httpx, "head", mock_client.head)
    monkeypatch.setattr(httpx, "get", mock_client.get)
    monkeypatch.setattr(pub.time, "sleep", lambda _: None)
    monkeypatch.setattr(r2, "object_version", lambda key: {"etag": etag, "bytes": len(raw)})

    result = r2.verify_public_file_head(pq_path, "comments.parquet", "https://data.spicygov.ai", expected_sha256=f"sha256:{sha_hex}")
    assert result == {"etag": etag, "bytes": len(raw), "sha256": sha_hex}
    assert [entry[:2] for entry in log] == [("HEAD", "comments.parquet"), ("GET", "comments.parquet")]
    assert log[1][2] is not None and log[1][2].startswith("bytes=")

    # publish_generation with copy_sources server-side copies instead of uploading a second time.
    gen_dir = tmp_path / "gen"
    gen_dir_artifact = generations.build_generation(
        gen_dir, family="comments", files=[pq_path], expected_keys=["comments.parquet"]
    )
    store = Store()
    store.objects["comments.parquet"] = raw
    store.etags["comments.parquet"] = etag
    published = pub.publish_generation(
        gen_dir,
        client=store,
        bucket="test",
        prior_index=pub.empty_index(),
        copy_sources={"comments.parquet": "comments.parquet"},
        copy_source_etags={"comments.parquet": etag},
    )
    gen_member_key = f"generations/comments/{gen_dir_artifact.pin.artifact_digest.removeprefix('sha256:')}/comments.parquet"
    assert published["families"]["comments"]["artifactDigest"] == gen_dir_artifact.pin.artifact_digest
    assert store.sent[gen_member_key] == 0  # server-side copied, 0 bytes re-uploaded!
    assert store.reads[gen_member_key] == 0  # verified via HEAD ETag, 0 full GETs!


def test_build_comments_generation_owned_output_root_moves_without_copy(tmp_path: Path) -> None:
    """build_comments_generation with owned_output_root renames comments.parquet in O(1) and preserves path via symlink."""
    from spicy_regs.transforms.regulations_receipts import policy

    comments_schema = policy("comments").subject_schema
    index_schema = policy("comments_index").subject_schema
    comments_path = tmp_path / "comments.parquet"
    index_path = tmp_path / "comments_index.parquet"
    pq.write_table(pa.Table.from_batches([], schema=comments_schema), comments_path)
    pq.write_table(pa.Table.from_batches([], schema=index_schema), index_path)
    before_inode = comments_path.lstat().st_ino

    gen_dir = build_comments_generation(
        tmp_path, {"comments": comments_path, "index": index_path}, owned_output_root=tmp_path
    )
    assert (gen_dir / "comments.parquet").lstat().st_ino == before_inode
    assert comments_path.is_symlink()
    assert pq.ParquetFile(comments_path).metadata.num_rows == 0


def test_rollup_base_owned_adoption_and_admitted_artifact_skip_copy_and_readmit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """RollupPipeline with isolated build_dir moves outputs via owned_output_root and passes admitted_artifact to publish."""
    seen: dict[str, object] = {}

    class DemoRollup(RollupPipeline):
        name = "demo"
        output = "demo.parquet"

        def generation_schemas(self):
            return {}

        def build(self, output_dir: Path) -> Path:
            path = _make_parquet(output_dir / self.output, rows=3)
            seen["build_inode"] = path.lstat().st_ino
            return path

    store = Store()
    monkeypatch.setenv("R2_PUBLIC_URL", "https://public.test")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "key")
    monkeypatch.setattr(pub, "load_index", lambda _: pub.empty_index())
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr("spicy_regs.sources.cloudflare.purge_urls", lambda _: None)

    real_publish = pub.publish_generation

    def spy_publish(*args, **kwargs):
        seen["admitted_artifact"] = kwargs.get("admitted_artifact")
        return real_publish(*args, **kwargs)

    monkeypatch.setattr(pub, "publish_generation", spy_publish)

    DemoRollup(output_dir=tmp_path, skip_upload=False).run()
    assert seen["admitted_artifact"] is not None
    gen_dirs = list((tmp_path / "generations").iterdir())
    assert len(gen_dirs) == 1
    assert (gen_dirs[0] / "demo.parquet").lstat().st_ino == seen["build_inode"]


def test_materialized_pipeline_caches_file_records_and_detects_post_admission_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """MaterializedDatasetPipeline hashes unchanged outputs once across admission and publish, and catches mutation."""
    from spicy_regs.pipelines import materialized as mat

    hash_calls: list[str] = []
    real_sha = mat._sha256

    def counted_sha(path: Path) -> str:
        hash_calls.append(path.name)
        return real_sha(path)

    monkeypatch.setattr(mat, "_sha256", counted_sha)
    monkeypatch.setattr(mat, "require_registered_receipts", lambda *a, **kw: None)
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "s")
    monkeypatch.setenv("R2_ENDPOINT", "https://r2.test")
    uploaded: list[str] = []
    monkeypatch.setattr(r2, "upload_file", lambda path, remote_key=None, **kw: uploaded.append(remote_key or path.name))

    class MiniMaterialized(MaterializedDatasetPipeline):
        dataset_name = "mini-demo"
        published_outputs = ("mini.parquet",)

        def stages(self) -> tuple[DatasetStage, ...]:
            def build_mini(out: Path, _ctx) -> None:
                _make_parquet(out / "mini.parquet", rows=2)

            return (
                DatasetStage(
                    name="build",
                    depends_on=(),
                    outputs=("mini.parquet",),
                    build=build_mini,
                ),
            )

    MiniMaterialized(output_dir=tmp_path / "clean", skip_upload=False, allow_bootstrap=True).run()
    assert hash_calls.count("mini.parquet") == 1  # hashed once, reused in _publish via stat fingerprint!
    assert any(key.endswith("/mini.parquet") for key in uploaded)

    # Mutating the artifact during validate_before_publish invalidates the stat fingerprint and refuses!
    class MutatingMaterialized(MiniMaterialized):
        def validate_before_publish(self, manifest_path: Path) -> None:
            _make_parquet(manifest_path.parent / "mini.parquet", rows=9)

    with pytest.raises(ValueError, match="changed after materialized admission"):
        MutatingMaterialized(output_dir=tmp_path / "mutated", skip_upload=False, allow_bootstrap=True).run()


# --- Verifier blocker & warning regression tests -----------------------------


def test_multipart_cancellation_releases_part_buffer_semaphore_without_leak(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Blocker #1 + Warning #8: cancelled queued futures and read errors release _PART_BUFFER_SEMAPHORE cleanly."""
    import threading

    monkeypatch.setattr(pub, "PART_BYTES", 64)
    monkeypatch.setattr(pub, "MULTIPART_WORKERS", 2)
    initial_permits = pub._PART_BUFFER_SEMAPHORE._value
    assert initial_permits == pub._MAX_IN_FLIGHT_PARTS

    # 1. Force a mid-upload failure while another worker is blocked and a subsequent future is queued/cancelled.
    payload = os.urandom(64 * 6)
    blob_path = tmp_path / "multi.bin"
    blob_path.write_bytes(payload)
    gate = threading.Event()
    part1_started = threading.Event()

    class FailingMultipartStore(Store):
        def upload_part(self, *, Bucket, Key, UploadId, PartNumber, Body, ContentMD5, ChecksumSHA256=None):
            if PartNumber == 1:
                part1_started.set()
                gate.wait(timeout=2)
                raise OSError("part 1 transport failure")
            if PartNumber == 2:
                part1_started.wait(timeout=2)
                gate.set()
                raise OSError("part 2 transport failure")
            return super().upload_part(
                Bucket=Bucket, Key=Key, UploadId=UploadId, PartNumber=PartNumber,
                Body=Body, ContentMD5=ContentMD5, ChecksumSHA256=ChecksumSHA256,
            )

    with pytest.raises(OSError, match="transport failure"):
        pub._put_immutable(FailingMultipartStore(), "test", "k/multi.bin", blob_path)
    assert pub._PART_BUFFER_SEMAPHORE._value == initial_permits

    # 2. Explicitly exercise a queued future whose fut.cancel() returns True.
    from concurrent.futures import Future, ThreadPoolExecutor as RealExecutor

    cancelled_holder: list[Future] = []

    class QueuingExecutor(RealExecutor):
        def submit(self, fn, *args, **kwargs):
            if args and args[0] == 2:
                fut: Future = Future()
                cancelled_holder.append(fut)
                return fut
            return super().submit(fn, *args, **kwargs)

    class FailPart1Store(Store):
        def upload_part(self, *, Bucket, Key, UploadId, PartNumber, Body, ContentMD5, ChecksumSHA256=None):
            if PartNumber == 1:
                raise OSError("immediate part 1 boom")
            return super().upload_part(
                Bucket=Bucket, Key=Key, UploadId=UploadId, PartNumber=PartNumber,
                Body=Body, ContentMD5=ContentMD5, ChecksumSHA256=ChecksumSHA256,
            )

    monkeypatch.setattr(pub, "ThreadPoolExecutor", QueuingExecutor)
    with pytest.raises(OSError, match="immediate part 1 boom"):
        pub._put_immutable(FailPart1Store(), "test", "k/multi2.bin", blob_path)
    assert cancelled_holder and cancelled_holder[0].cancelled()
    assert pub._PART_BUFFER_SEMAPHORE._value == initial_permits

    # 3. Stream read error after acquire releases semaphore cleanly.
    monkeypatch.setattr(pub, "ThreadPoolExecutor", RealExecutor)

    class BrokenStream:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self, n=-1):
            raise OSError("disk read failure")

    with pytest.raises(OSError, match="disk read failure"):
        pub._put_immutable_stream(Store(), "test", "k/broken.bin", BrokenStream, 200)
    assert pub._PART_BUFFER_SEMAPHORE._value == initial_permits


def test_copy_object_precondition_if_match_and_multipart_dest_etag_semantics(tmp_path: Path) -> None:
    """Blocker #2: copy PreconditionFailed falls back to verify_stored_member; CopySourceIfMatch pins mutable source; differing dest ETag accepted."""
    from botocore.exceptions import ClientError

    pq_path = _make_parquet(tmp_path / "comments.parquet", rows=5, extra_bytes=256)
    raw = pq_path.read_bytes()
    src_multipart_etag = f'"{hashlib.md5(b"part1part2", usedforsecurity=False).hexdigest()}-2"'
    dest_single_etag = f'"{hashlib.md5(raw, usedforsecurity=False).hexdigest()}"'

    gen_dir = tmp_path / "gen"
    artifact = generations.build_generation(
        gen_dir, family="comments", files=[pq_path], expected_keys=["comments.parquet"]
    )
    gen_key = f"generations/comments/{artifact.pin.artifact_digest.removeprefix('sha256:')}/comments.parquet"

    # (a) copy_object racing with a concurrent PreconditionFailed (corrupt bytes at destination) MUST refuse!
    class RaceCorruptCopyStore(Store):
        def copy_object(self, *, Bucket, Key, CopySource, CopySourceIfMatch=None, **kwargs):
            if Key == gen_key:
                # Simulate another writer sneaking in corrupt same-size bytes between HEAD and CopyObject.
                corrupt = bytearray(raw)
                corrupt[-1] ^= 0xFF
                self.objects[gen_key] = bytes(corrupt)
                raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "race"}}, "CopyObject")
            return super().copy_object(
                Bucket=Bucket, Key=Key, CopySource=CopySource, CopySourceIfMatch=CopySourceIfMatch, **kwargs
            )

    race_store = RaceCorruptCopyStore()
    race_store.objects["comments.parquet"] = raw
    race_store.etags["comments.parquet"] = src_multipart_etag
    with pytest.raises(ArtifactVerificationError):
        pub.publish_generation(
            gen_dir,
            client=race_store,
            bucket="test",
            prior_index=pub.empty_index(),
            copy_sources={"comments.parquet": "comments.parquet"},
            copy_source_etags={"comments.parquet": src_multipart_etag},
        )
    assert pub.INDEX_V2_KEY not in race_store.objects

    # (b) CopySourceIfMatch rejects mutable source whose ETag moved before CopyObject!
    moved_store = Store()
    moved_store.objects["comments.parquet"] = raw
    moved_store.etags["comments.parquet"] = '"moved-source-etag"'
    with pytest.raises(ClientError, match="PreconditionFailed"):
        pub.publish_generation(
            gen_dir,
            client=moved_store,
            bucket="test",
            prior_index=pub.empty_index(),
            copy_sources={"comments.parquet": "comments.parquet"},
            copy_source_etags={"comments.parquet": src_multipart_etag},
        )
    assert pub.INDEX_V2_KEY not in moved_store.objects

    # (c) CopyObjectResult["ETag"] differing from multipart source ETag succeeds when HEAD matches CopyObjectResult["ETag"]!
    seen_if_match: list[str | None] = []

    class RecomputingCopyStore(Store):
        def copy_object(self, *, Bucket, Key, CopySource, CopySourceIfMatch=None, **kwargs):
            seen_if_match.append(CopySourceIfMatch)
            result = super().copy_object(
                Bucket=Bucket, Key=Key, CopySource=CopySource, CopySourceIfMatch=CopySourceIfMatch, **kwargs
            )
            if Key == gen_key:
                # S3/R2 CopyObject produces a single-part ETag for a copied multipart source.
                self.etags[gen_key] = dest_single_etag
                return {"CopyObjectResult": {"ETag": dest_single_etag}}
            return result

    ok_store = RecomputingCopyStore()
    ok_store.objects["comments.parquet"] = raw
    ok_store.etags["comments.parquet"] = src_multipart_etag
    published = pub.publish_generation(
        gen_dir,
        client=ok_store,
        bucket="test",
        prior_index=pub.empty_index(),
        copy_sources={"comments.parquet": "comments.parquet"},
        copy_source_etags={"comments.parquet": src_multipart_etag},
    )
    assert seen_if_match == [src_multipart_etag]
    assert published.member_etags is not None
    assert published.member_etags[gen_key] == dest_single_etag
    assert ok_store.reads[gen_key] == 0


def test_verify_stored_member_multipart_same_part_count_falls_back_to_stream(tmp_path: Path) -> None:
    """Blocker #3: differing multipart ETags with the same -N part count return None (fallback) instead of raising."""
    raw = b"multipart-payload" * 32
    sha = "sha256:" + hashlib.sha256(raw).hexdigest()
    store = Store()
    key = "generations/demo/abc/table.parquet"
    store.objects[key] = raw
    store.etags[key] = '"' + ("a" * 32) + '-3"'
    member = pub.Member(key, sha, len(raw), 1)
    # Different multipart ETag with the same -3 part count (e.g. different part split boundaries) -> None, NOT RuntimeError!
    result = pub.verify_stored_member(store, "test", member, expected_etag='"' + ("b" * 32) + '-3"')
    assert result is None


def test_partition_footer_stats_rejects_missing_column_zero_rows_and_binary_columns(tmp_path: Path) -> None:
    """Blocker #4: 0-row Parquet missing partition column fails closed; raw BINARY / DATE columns fall back to DuckDB."""
    # (a) 0-row Parquet missing partition column "year" must NOT be proven by footer stats and must fail _check_partition!
    empty_missing = tmp_path / "empty_missing.parquet"
    pq.write_table(pa.table({"id": pa.array([], type=pa.string())}), empty_missing)
    assert generations._partition_proven_by_footer_stats(empty_missing, {"year": "2025"}) is False
    with pytest.raises(Exception):
        generations._check_partition(empty_missing, {"year": "2025"})

    # 0-row Parquet that DOES have the valid partition column still returns True cleanly.
    empty_valid = tmp_path / "empty_valid.parquet"
    pq.write_table(
        pa.table({"id": pa.array([], type=pa.string()), "year": pa.array([], type=pa.int32())}),
        empty_valid,
    )
    assert generations._partition_proven_by_footer_stats(empty_valid, {"year": "2025"}) is True

    # (b) Raw BINARY column with backslash bytes falls back to DuckDB (not proven by footer stats).
    binary_pq = tmp_path / "binary_col.parquet"
    pq.write_table(pa.table({"part": pa.array([b"a\\b"], type=pa.binary())}), binary_pq)
    assert generations._partition_proven_by_footer_stats(binary_pq, {"part": "a\\b"}) is False

    # (c) DATE32 logical type on INT32 physical type falls back to DuckDB.
    date_pq = tmp_path / "date_col.parquet"
    pq.write_table(pa.table({"d": pa.array([1], type=pa.date32())}), date_pq)
    assert generations._partition_proven_by_footer_stats(date_pq, {"d": "1"}) is False


def test_verify_generation_metadata_refuses_symlinks_and_parent_traversal(tmp_path: Path) -> None:
    """Blocker #5: verify_generation_metadata reads via LocalMemberSource.open and refuses symlinked root or ../ manifest."""
    from rulespec_artifacts import canonical_json_bytes, expected_artifact_digest, expected_logical_id

    src = tmp_path / "src"
    src.mkdir()
    a_path = _make_parquet(src / "a.parquet", rows=2)
    gen_dir = tmp_path / "gen"
    generations.build_generation(gen_dir, family="test", files=[a_path], expected_keys=["a.parquet"])

    # (a) Symlink at artifact.json -> ArtifactVerificationError!
    sym_dir = tmp_path / "sym-gen"
    shutil.copytree(gen_dir, sym_dir)
    outside = tmp_path / "outside-artifact.json"
    outside.write_bytes((sym_dir / "artifact.json").read_bytes())
    (sym_dir / "artifact.json").unlink()
    os.symlink(outside, sym_dir / "artifact.json")
    with pytest.raises(ArtifactVerificationError):
        generations.verify_generation_metadata(sym_dir)

    # (b) '../' traversal in memberManifests[*].objectKey with valid forged root digest -> ArtifactVerificationError!
    trav_dir = tmp_path / "trav-gen"
    shutil.copytree(gen_dir, trav_dir)
    escape_manifest = tmp_path / "escape.json"
    escape_manifest.write_bytes((trav_dir / "members.json").read_bytes())
    root = json.loads((trav_dir / "artifact.json").read_bytes())
    root["memberManifests"][0]["objectKey"] = "../escape.json"
    root["logicalId"] = expected_logical_id(root)
    root["artifactDigest"] = expected_artifact_digest(root)
    (trav_dir / "artifact.json").write_bytes(canonical_json_bytes(root))
    with pytest.raises(ArtifactVerificationError):
        generations.verify_generation_metadata(trav_dir)


def test_warnings_etag_footer_control_tamper_input_proof_pool_and_rulespec_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Warnings #1-#7: weak/unquoted ETags, 0-byte/Content-Range/footer+12 Parquet checks, control tamper, input_proof, pool=16, rulespec cache."""
    # Warning #1 + #2: ETag normalization, weak ETag refusal, 0-byte parquet refusal, missing Content-Range, footer_len + 12 > byte_size.
    assert pub._etags_equal('"abc"', "abc")
    assert not pub._etags_equal('W/"abc"', '"abc"')
    with pytest.raises(pub.PublicationError, match="Weak or invalid ETag"):
        pub._quote_strong_etag('W/"weak"')
    with pytest.raises(pub.PublicationError, match="too small"):
        pub.verify_public_parquet_footer("https://data.spicygov.ai/empty.parquet", byte_size=0, etag='"abc"', attempts=1)

    pq_path = _make_parquet(tmp_path / "sample.parquet", rows=2)
    raw = pq_path.read_bytes()
    etag_unquoted = hashlib.md5(raw, usedforsecurity=False).hexdigest()

    # Missing Content-Range on 206 refuses fail-closed.
    def missing_cr(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(200, headers={"content-length": str(len(raw)), "etag": etag_unquoted})
        assert request.headers.get("if-match") == f'"{etag_unquoted}"'
        return httpx.Response(206, content=raw, headers={"content-length": str(len(raw)), "etag": etag_unquoted})

    client_cr = httpx.Client(transport=httpx.MockTransport(missing_cr))
    monkeypatch.setattr(httpx, "head", client_cr.head)
    monkeypatch.setattr(httpx, "get", client_cr.get)
    monkeypatch.setattr(pub.time, "sleep", lambda _: None)
    with pytest.raises(pub.PublicationError, match="Content-Range"):
        pub.verify_public_parquet_footer(
            "https://data.spicygov.ai/sample.parquet", byte_size=len(raw), etag=etag_unquoted, attempts=1
        )

    # footer_len + 12 > byte_size (e.g., byte_size=16, footer_len=8 -> 8+12=20 > 16) refuses fail-closed.
    bad_footer = b"PAR1" + b"\x00\x00\x00\x00" + (8).to_bytes(4, "little") + b"PAR1"
    bad_etag = f'"{hashlib.md5(bad_footer, usedforsecurity=False).hexdigest()}"'
    client_bad = httpx.Client(transport=_parquet_transport({"bad.parquet": (bad_footer, bad_etag)}, []))
    monkeypatch.setattr(httpx, "head", client_bad.head)
    monkeypatch.setattr(httpx, "get", client_bad.get)
    with pytest.raises(pub.PublicationError, match="invalid footer length"):
        pub.verify_public_parquet_footer(
            "https://data.spicygov.ai/bad.parquet", byte_size=len(bad_footer), etag=bad_etag, attempts=1
        )

    # Warning #3: verify_admitted_local_states(dir, artifact) without control_states catches tampered members.json.
    src = tmp_path / "ctrl-src"
    src.mkdir()
    _make_parquet(src / "a.parquet", rows=2)
    gen_dir = tmp_path / "ctrl-gen"
    artifact = generations.build_generation(gen_dir, family="test", files=[src / "a.parquet"], expected_keys=["a.parquet"])
    generations.verify_admitted_local_states(gen_dir, artifact)  # clean passes
    (gen_dir / "members.json").write_bytes((gen_dir / "members.json").read_bytes() + b" ")
    with pytest.raises(ArtifactVerificationError):
        generations.verify_admitted_local_states(gen_dir, artifact)

    # Warning #5: r2.get_r2_client() sets max_pool_connections=16.
    monkeypatch.setenv("R2_ENDPOINT", "https://example.r2.cloudflarestorage.com")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "s")
    assert r2.get_r2_client().meta.config.max_pool_connections == 16

    # Warning #7: validation_identity() invalidates cache when rulespec_artifacts.__file__ changes.
    import rulespec_artifacts

    base_vi = generations.validation_identity()
    fake_rs = tmp_path / "fake_rulespec"
    fake_rs.mkdir()
    (fake_rs / "__init__.py").write_text("# altered rulespec\n")
    monkeypatch.setattr(rulespec_artifacts, "__file__", str(fake_rs / "__init__.py"))
    altered_vi = generations.validation_identity()
    assert altered_vi["rulespec_artifacts"] != base_vi["rulespec_artifacts"]

