"""Hosted rollup receipts have permanent custody and catalog parity."""

import gzip
import hashlib
import json
import sys
from pathlib import Path

import pytest
import yaml
from spicy_docs.storage.raw_archive import CentralRawArchiveStore, iter_acquisition_receipts

from spicy_regs.source_catalog import hosted_receipts as hosted
from spicy_regs.source_catalog.importer import build
from spicy_regs.source_catalog.storage import connect
from spicy_regs.sources import publication
from tests.generation_fakes import Store, error


def _commit(root, outcome, body=None):
    archive = CentralRawArchiveStore(root)
    files = []
    if body is not None:
        digest = hashlib.sha256(body).hexdigest()
        archive.put_blob(digest, len(body), (body,))
        files = [{"sha256": digest, "bytes": len(body), "source_url": "https://example.test/report.json"}]
    return archive.record_receipt(
        files=files, receipt={"event": "run-outcome", "outcome": outcome, "run_id": outcome, "family": "fixture"}
    )["object"]


@pytest.mark.parametrize("outcome", ["complete", "failed", "unchanged"])
def test_hosted_persistence_is_additive_and_idempotent(tmp_path, outcome):
    store = Store()
    body = b"publisher original"
    original = hosted._blob_key(hashlib.sha256(body).hexdigest())
    receipt = hosted.HOSTED_PREFIX + _commit(tmp_path, outcome, body if outcome != "failed" else None)
    if outcome == "complete":
        store.objects[original] = body  # already uploaded by the generation publisher
    assert hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test") == 1
    assert store.writes == ([original, receipt] if outcome == "unchanged" else [receipt])
    assert json.loads(store.objects[receipt])["receipt"]["outcome"] == outcome
    assert hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test") == 1
    assert store.writes.count(receipt) == 1 and not store.deletes


@pytest.mark.parametrize("parallel", [False, True])
def test_corrupt_hosted_original_refuses_receipt_commit(tmp_path, parallel):
    store = Store()
    body = b"original"
    relative = _commit(tmp_path, "failed", body)
    key = hosted._blob_key(hashlib.sha256(body).hexdigest())
    store.objects[key] = b"corrupted"
    with pytest.raises(publication.PublicationError, match="differs from its pin"):
        hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test", parallel_transfer=parallel)
    assert hosted.HOSTED_PREFIX + relative not in store.objects


@pytest.mark.parametrize("parallel", [False, True])
def test_matching_local_and_remote_corruption_refuses_receipt_commit(tmp_path, parallel):
    store = Store()
    original, corrupt = b"original", b"corrupt!"
    relative = _commit(tmp_path, "complete", original)
    digest = hashlib.sha256(original).hexdigest()
    (tmp_path / f"objects/sha256/{digest[:2]}/{digest}").write_bytes(corrupt)
    store.objects[hosted._blob_key(digest)] = corrupt

    with pytest.raises(publication.PublicationError, match="Retained acquisition member differs from its pin"):
        hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test", parallel_transfer=parallel)
    assert hosted.HOSTED_PREFIX + relative not in store.objects
    assert not store.writes and not store.deletes


@pytest.mark.parametrize("parallel", [False, True])
def test_interrupted_persistence_reuses_existing_originals_before_receipt_commit(tmp_path, monkeypatch, parallel):
    bucket = Store()
    archive = CentralRawArchiveStore(tmp_path)
    files = []
    keys = {}
    bodies = (b"already hosted", b"acknowledgment lost", b"still missing")
    for body in bodies:
        digest = hashlib.sha256(body).hexdigest()
        archive.put_blob(digest, len(body), (body,))
        files.append({"sha256": digest, "bytes": len(body), "source_url": "https://example.test/original"})
        keys[digest] = (hosted._blob_key(digest), body)
    receipt = archive.record_receipt(files=files, receipt={"family": "cfr-sections"})["object"]
    [(_, document)] = list(iter_acquisition_receipts(tmp_path))
    (present, present_body), (interrupted, interrupted_body), (missing, missing_body) = (
        keys[obj["sha256"]] for obj in document["objects"]
    )
    remote_receipt = hosted.HOSTED_PREFIX + receipt
    bucket.objects[present] = present_body
    put = bucket.put_object

    def lose_acknowledgment(**kwargs):
        result = put(**kwargs)
        if kwargs["Key"] == interrupted:
            raise ConnectionError("lost upload acknowledgment")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(bucket, "put_object", lose_acknowledgment)
        with pytest.raises(ConnectionError, match="lost upload acknowledgment"):
            hosted.persist_hosted_receipts(tmp_path, client=bucket, bucket="test", parallel_transfer=parallel)
    expected = {present: present_body, interrupted: interrupted_body}
    if parallel:
        expected[missing] = missing_body  # Other originals in flight can finish.
    assert bucket.objects == expected

    assert hosted.persist_hosted_receipts(tmp_path, client=bucket, bucket="test", parallel_transfer=parallel) == 1
    assert bucket.objects[missing] == missing_body
    assert sorted(bucket.writes[:-1]) == sorted([interrupted, missing])
    assert bucket.writes[-1] == remote_receipt
    assert bucket.reads[present] == bucket.reads[interrupted] == 0
    assert bucket.sent[present] == 0 and bucket.sent[interrupted] == len(interrupted_body)
    assert not bucket.deletes


def test_parallel_cli_preserves_archive_and_reuses_shared_originals(tmp_path, monkeypatch, capsys):
    body = b"shared"
    receipts = [hosted.HOSTED_PREFIX + _commit(tmp_path, str(index), body) for index in range(9)]
    original = hosted._blob_key(hashlib.sha256(body).hexdigest())

    def snapshot():
        return {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}

    before = snapshot()
    store = Store()
    monkeypatch.setattr(hosted, "hosted_connection", lambda: (store, "test"))
    monkeypatch.setattr(sys, "argv", ["hosted_receipts", str(tmp_path), "--require-receipts", "--parallel-transfer"])
    for _ in range(2):
        hosted.main()
        assert "Durable hosted acquisition receipts: 9" in capsys.readouterr().out
        assert store.writes[0] == original
        assert sorted(store.writes[1:]) == sorted(receipts)
        assert store.objects == {original: body, **{
            key: before[Path(key.removeprefix(hosted.HOSTED_PREFIX))] for key in receipts
        }}
        assert not store.deletes
        assert snapshot() == before


def test_parallel_refuses_conflicting_original_created_during_upload(tmp_path):
    body = b"original"
    receipt = hosted.HOSTED_PREFIX + _commit(tmp_path, "complete", body)
    key = hosted._blob_key(hashlib.sha256(body).hexdigest())
    store = Store()

    def competing_write(target):
        assert target == key
        store.objects[key] = b"conflict"

    store.before_put = competing_write
    with pytest.raises(publication.PublicationError, match="Hosted acquisition member differs from its pin"):
        hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test", parallel_transfer=True)
    assert store.objects == {key: b"conflict"}
    assert receipt not in store.objects
    assert not store.writes and not store.deletes


def test_parallel_refuses_late_conflicting_original_size(tmp_path, monkeypatch):
    store = Store()
    for index in range(5):
        _commit(tmp_path, str(index), b"shared")
    verified = list(iter_acquisition_receipts(tmp_path))
    path, last = verified[-1]
    last["objects"][0]["bytes"] += 1
    monkeypatch.setattr(hosted, "iter_acquisition_receipts", lambda _: iter(verified))
    with pytest.raises(ValueError, match="Conflicting retained original sizes"):
        hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test", parallel_transfer=True)
    assert len(store.writes) == 5  # Shared original and four receipts from the completed batch.
    assert hosted.HOSTED_PREFIX + str(path.relative_to(tmp_path)) not in store.objects


@pytest.mark.parametrize("create_directory", [False, True])
def test_require_receipts_refuses_empty_archive(tmp_path, monkeypatch, create_directory):
    store = Store()
    if create_directory:
        (tmp_path / hosted.ACQUISITION_PREFIX).mkdir(parents=True)
    monkeypatch.setattr(hosted, "hosted_connection", lambda: (store, "test"))
    monkeypatch.setattr(sys, "argv", ["hosted_receipts", str(tmp_path), "--require-receipts"])
    with pytest.raises(SystemExit) as refused:
        hosted.main()
    assert refused.value.code == 2
    assert not store.writes


@pytest.mark.parametrize("legacy_gzip", [False, True])
def test_hosted_catalog_ingestion_has_local_parity(tmp_path, monkeypatch, legacy_gzip):
    body = b'{"source": "original"}'
    raw = tmp_path / "runner"
    remote = Store()
    success = _commit(raw, "complete", body)
    refusal = _commit(raw, "failed")
    hosted.persist_hosted_receipts(raw, client=remote, bucket="test")
    local = tmp_path / "local"
    digest = hashlib.sha256(body).hexdigest()
    remote.reads.clear()
    if legacy_gzip:
        path = local / f"objects/sha256/{digest[:2]}/{digest}.gz"
        path.parent.mkdir(parents=True)
        path.write_bytes(gzip.compress(body))
        _commit(local, "complete", body)
    _commit(local, "local-only")
    monkeypatch.setattr(hosted, "hosted_connection", lambda: (remote, "test"))
    first = build(local, tmp_path / "with-hosted.sqlite", include_hosted_acquisitions=True)
    local_rebuild = build(local, tmp_path / "only-local.sqlite")

    assert first["generation"] == local_rebuild["generation"]
    receipts = {doc["receipt"]["outcome"]: doc["receipt_object"] for _, doc in iter_acquisition_receipts(local)}
    assert set(receipts) == {"complete", "failed", "local-only"}
    assert receipts["failed"] == refusal
    if not legacy_gzip:
        assert receipts["complete"] == success
    assert len(list(local.glob("objects/sha256/*/*"))) == 1
    assert remote.reads[hosted._blob_key(digest)] == (0 if legacy_gzip else 1)
    with connect(tmp_path / "with-hosted.sqlite", readonly=True) as db:
        assert db.execute("SELECT count(*) FROM objects").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM evidence WHERE kind='acquisition-receipt'").fetchone()[0] == 3
    assert hosted.import_hosted_receipts(local, client=remote, bucket="test") == 2
    assert len(list(iter_acquisition_receipts(local))) == 3


def test_refused_hosted_receipt_read_cannot_become_an_empty_rebuild(tmp_path, monkeypatch):
    local = tmp_path / "local"
    _commit(local, "local-only")
    remote = Store()
    runner = tmp_path / "runner"
    _commit(runner, "failed")
    hosted.persist_hosted_receipts(runner, client=remote, bucket="test")

    def refused(**_):
        raise error("AccessDenied")

    monkeypatch.setattr(remote, "get_object", refused)
    monkeypatch.setattr(hosted, "hosted_connection", lambda: (remote, "test"))
    output = tmp_path / "refused.sqlite"
    with pytest.raises(Exception, match="AccessDenied"):
        build(local, output, include_hosted_acquisitions=True)
    assert not output.exists()


def test_skip_unchanged_omits_unchanged_receipts_and_probe_only_originals(tmp_path, monkeypatch, capsys):
    store = Store()
    probe_body = b"unchanged probe payload"
    changed_body = b"real changed payload"
    unchanged_receipt = hosted.HOSTED_PREFIX + _commit(tmp_path, "unchanged", probe_body)
    complete_receipt = hosted.HOSTED_PREFIX + _commit(tmp_path, "complete", changed_body)
    failed_receipt = hosted.HOSTED_PREFIX + _commit(tmp_path, "failed", None)

    assert hosted.persist_hosted_receipts(tmp_path, client=store, bucket="test", skip_unchanged=True) == 2
    assert unchanged_receipt not in store.objects
    assert hosted._blob_key(hashlib.sha256(probe_body).hexdigest()) not in store.objects
    assert complete_receipt in store.objects
    assert hosted._blob_key(hashlib.sha256(changed_body).hexdigest()) in store.objects
    assert failed_receipt in store.objects

    # CLI --skip-unchanged flag passes through cleanly.
    cli_store = Store()
    monkeypatch.setattr(hosted, "hosted_connection", lambda: (cli_store, "test"))
    monkeypatch.setattr(sys, "argv", ["hosted_receipts", str(tmp_path), "--skip-unchanged"])
    hosted.main()
    assert "Durable hosted acquisition receipts: 2" in capsys.readouterr().out
    assert unchanged_receipt not in cli_store.objects
    assert complete_receipt in cli_store.objects
    assert failed_receipt in cli_store.objects


def test_reusable_workflow_persists_receipts_except_before_cfr_qualification_is_retained():
    rollup_job = yaml.safe_load(
        (Path(__file__).parents[1] / ".github/workflows/_rollup.yml").read_text()
    )["jobs"]["rollup"]
    concurrency = rollup_job["concurrency"]
    assert concurrency == {
        "group": "${{ inputs.skip_upload && format('rollup-dryrun-{0}-{1}', inputs.command, github.run_id) || format('rollup-live-{0}', inputs.command) }}",
        "cancel-in-progress": False,
    }
    assert not any(
        fn in str(concurrency["group"]) for fn in ("success()", "failure()", "always()", "cancelled()")
    )
    steps = rollup_job["steps"]
    by_name = {step.get("name"): (i, step) for i, step in enumerate(steps)}
    outcome_index, outcome = by_name["Classify rollup outcome for audit and receipt uploads"]
    durable_index, durable = by_name["Persist hosted acquisition receipts to R2"]
    audit_index, audit = by_name["Retain invocation and transferred-input audit"]
    prune_index, prune = by_name["Drop already-uploaded raw source originals before audit upload"]
    assert by_name["Run rollup"][0] < outcome_index < durable_index < prune_index < audit_index
    assert outcome["id"] == "rollup_outcome" and outcome["if"] == "always()"
    assert "output/generations" in outcome["run"] and "changed=" in outcome["run"]
    # Skips passing unchanged runs and dry runs; runs on failures, CFR transfers, and changed live runs.
    assert durable["if"] == (
        "always() && ((inputs.cfr_custody_qualification && success() && inputs.resume_run_id != '') "
        "|| (!inputs.cfr_custody_qualification && (!success() || (!inputs.skip_upload && steps.rollup_outcome.outputs.changed == 'true'))))"
    )
    assert "-m spicy_regs.source_catalog.hosted_receipts output/raw-source-originals" in durable["run"]
    qualification, normal = durable["run"].split("elif")
    assert "--require-receipts --parallel-transfer" in qualification
    assert "set -o pipefail" in qualification and "tee output/cfr-transfer.txt" in qualification
    assert "COMMAND" not in durable["env"]
    assert durable["env"]["SKIP_UNCHANGED"] == "${{ job.status == 'success' && 'true' || 'false' }}"
    # GitHub Actions rejects status-check functions (success/failure/always/cancelled) inside step env:.
    for step in steps:
        for env_val in (step.get("env") or {}).values():
            assert not any(
                fn in str(env_val) for fn in ("success()", "failure()", "always()", "cancelled()")
            ), f"Status function disallowed in step env: {env_val}"
    assert "args=(--parallel-transfer)" in normal
    assert "run-rollup-cfr-sections" not in normal
    assert '''if [ "$SKIP_UNCHANGED" = 'true' ]; then
    args+=(--skip-unchanged)
  fi''' in normal
    assert '"${args[@]}"' in normal
    transfer_index, transfer = by_name["Retain completed CFR custody transfer audit"]
    assert durable_index < transfer_index
    assert transfer["if"] == "success() && inputs.cfr_custody_qualification && inputs.resume_run_id != ''"
    assert transfer["with"]["path"].splitlines() == ["output/invocation.json", "output/cfr-transfer.txt"]
    assert audit["if"] == (
        "always() && ((!inputs.cfr_custody_qualification && (!success() || inputs.skip_upload || steps.rollup_outcome.outputs.changed == 'true')) "
        "|| (inputs.cfr_custody_qualification && inputs.resume_run_id == ''))"
    )
    assert prune["if"] == "success() && !inputs.skip_upload"
    assert by_name["Run rollup"][1]["if"] == "inputs.cfr_custody_qualification == false || inputs.resume_run_id == ''"
    assert "inputs.cfr_custody_qualification && success() && inputs.resume_run_id == ''" in (
        by_name["Retain build-only outputs and failures"][1]["if"]
    )
    assert {"output/source-evidence/", "output/raw-source-originals/"} <= set(audit["with"]["path"].splitlines())


def test_cfr_custody_dispatch_forces_skip_upload():
    workflow = yaml.safe_load(
        (Path(__file__).parents[1] / ".github/workflows/rollup-cfr-sections.yml").read_text()
    )
    call = workflow["jobs"]["run"]["with"]
    assert call["skip_upload"] == (
        "${{ github.event_name == 'workflow_dispatch' && (inputs.skip_upload || inputs.custody_qualification) || false }}"
    )
    assert call["cfr_custody_qualification"] == (
        "${{ github.event_name == 'workflow_dispatch' && inputs.custody_qualification || false }}"
    )
    assert {"resume_run_id", "resume_run_attempt"} <= set(call)
