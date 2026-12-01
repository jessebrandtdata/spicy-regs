"""A replay-required CRS summary prior is rebuilt whole from every BILLSTATUS folder, or the run refuses (ss-aj7t)."""

import re

import pyarrow.parquet as pq
import pytest

from spicy_regs.policy_migrations import PriorReplayRequired
from spicy_regs.transforms import build_bill_family as build
from tests.test_bill_family import StubBodyAcquirer, StubBulkAcquirer, _members_from, _prior_from
from tests.test_bill_family import scoped as fixture_scope

scoped = fixture_scope
SUMMARIES = "bill_publisher_summaries"
FULL_DISPATCH = build.replay_dispatch(build.BULK_STATUS_FLOOR, max(build.default_congresses()))


def replay_priors(published):
    """The earlier run's outputs, except a summary prior selected under a replay-required policy."""
    plain = _prior_from(published)

    def download(key, target):
        if key == f"{SUMMARIES}.parquet":
            raise PriorReplayRequired(SUMMARIES, "legislative-documents/2", "fixture: clocks need the XML")
        return plain(key, target)

    return {"download_prior": download, "download_members": _members_from(published)}


def build_run(directory, bulk, **priors):
    directory.mkdir()
    paths = build.build_bill_family(directory, bulk_acquirer=bulk, body_acquirer=StubBodyAcquirer(), **priors)
    return {path.stem: path for path in paths}


def rows(path):
    return sorted(pq.read_table(path).to_pylist(), key=str)


def test_a_nightly_scope_refuses_before_restoring_anything_and_names_the_one_dispatch(tmp_path, scoped):
    build_run(tmp_path / "first", StubBulkAcquirer(), download_prior=lambda key, target: False)
    priors, asked = replay_priors(tmp_path / "first"), []
    download = priors["download_prior"]
    priors["download_prior"] = lambda key, target: asked.append(key) or download(key, target)
    bulk = StubBulkAcquirer()
    with pytest.raises(ValueError, match=re.escape(FULL_DISPATCH)):
        build_run(tmp_path / "second", bulk, **priors)
    assert asked == [f"{SUMMARIES}.parquet"] and bulk.calls == []


def test_a_full_scope_replay_rereads_unchanged_folders_and_bills_and_restates_every_summary(
    tmp_path, scoped, monkeypatch
):
    first = build_run(tmp_path / "first", StubBulkAcquirer(), download_prior=lambda key, target: False)
    assert rows(first[SUMMARIES])
    # An unchanged zip and bill would normally be skipped; the replay must read both.
    unchanged = build_run(tmp_path / "unchanged", StubBulkAcquirer(), **{
        "download_prior": _prior_from(tmp_path / "first"), "download_members": _members_from(tmp_path / "first")})
    assert rows(unchanged[SUMMARIES]) == rows(first[SUMMARIES])

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "108-119")
    monkeypatch.delenv("BILL_FAMILY_BILL_TYPES")
    bulk = StubBulkAcquirer()
    replayed = build_run(tmp_path / "replay", bulk, **replay_priors(tmp_path / "first"))
    assert len(bulk.zip_downloads) == 12 * 8, "every bulk folder is downloaded, unchanged or not"
    assert rows(replayed[SUMMARIES]) == rows(first[SUMMARIES]), "restated from the XML, not carried"
    assert rows(replayed["bill_versions"]) == rows(first["bill_versions"])


def test_rollup_retains_the_replaced_pair_then_writes_fresh_summary_receipts_only(tmp_path, monkeypatch):
    import json

    from spicy_regs import subject_catalog
    from spicy_regs.pipelines.rollups import subject_receipts
    from spicy_regs.pipelines.rollups.bill_family import BillFamilyRollup
    from spicy_regs.source_evidence import CaptureEvidence
    from spicy_regs.transforms.build_bill_family import build_bill_family
    from tests.test_receipts_retired import _pin, pin_archive
    from tests.test_subject_receipt_rollups import select_bundle

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    for key in ("GEMINI_API_KEY", "GOOGLE_API_KEY", "R2_PUBLIC_URL"):
        monkeypatch.delenv(key, raising=False)
    first_dir = tmp_path / "first"
    first_dir.mkdir()
    from tests.test_bill_family_receipt_switch import BillFamilyReceiptRoute, use_receipt_era

    first = BillFamilyReceiptRoute()
    with monkeypatch.context() as patch:
        use_receipt_era(patch)
        first.build_receipts(first_dir, build_bill_family, bulk_acquirer=StubBulkAcquirer(), body_acquirer=StubBodyAcquirer())
    index = select_bundle(monkeypatch, first_dir, first)
    family = index["families"][first.name]
    artifact_digest = "sha256:" + family["prefix"].rsplit("/", 1)[-1]
    family["artifactDigest"] = artifact_digest
    retired = subject_catalog.retired_receipt_datasets()
    pin_archive(monkeypatch, tmp_path, {
        dataset: _pin(first.name, artifact_digest)
        for dataset in family["etlReceipts"]["datasets"]
        if dataset in retired
    })
    # Treat the selected summary pair as replay-required, as a live /2 selection is.
    monkeypatch.setattr(subject_receipts, "replay_reason",
                        lambda policy: "fixture replay" if policy.dataset == SUMMARIES else None)

    def rollup(directory, *, evidence=True):
        directory.mkdir()
        pipeline = BillFamilyRollup()
        pipeline.source_evidence = (CaptureEvidence(directory, "bill-family", archive_root=tmp_path / "raw")
                                    if evidence else None)
        return pipeline, pipeline.build_tables(directory, build_bill_family, bulk_acquirer=StubBulkAcquirer(),
                                                 body_acquirer=StubBodyAcquirer(), evidence=pipeline.source_evidence)

    with pytest.raises(ValueError, match=re.escape(FULL_DISPATCH)):
        rollup(tmp_path / "nightly")
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "108-119")
    monkeypatch.delenv("BILL_FAMILY_BILL_TYPES")
    with pytest.raises(ValueError, match="retains source evidence"):
        rollup(tmp_path / "no-evidence", evidence=False)
    pipeline, _ = rollup(tmp_path / "replay")

    events = [json.loads(line) for line in (pipeline.source_evidence.artifact_dir / "journal.jsonl").open()]
    kept = [e for e in events if e.get("stage") == "replaced-prior"]
    assert [(e["dataset"], e["role"]) for e in kept] == [(SUMMARIES, "subject"), (SUMMARIES, "receipts")]
    [dropped] = [e for e in events if e.get("event") == "replay-dropped-rows"]
    assert (dropped["dataset"], dropped["count"], dropped["identities"]) == (SUMMARIES, 0, [])
    assert all(e["body_retained"] for e in kept)
    assert not (tmp_path / "replay" / "etl_receipts.parquet").exists()
    old_rows = rows(first_dir / f"{SUMMARIES}.parquet")
    assert rows(tmp_path / "replay" / f"{SUMMARIES}.parquet") == [
        row | {"source_sha256": None} for row in old_rows
    ]


def test_only_a_congress_scoped_dispatch_gets_the_hosted_maximum_timeout():
    from pathlib import Path

    import yaml

    workflow = yaml.safe_load((Path(__file__).parents[1] / ".github/workflows/rollup-bill-family.yml").read_text())
    assert workflow["jobs"]["run"]["with"]["timeout_minutes"] == (
        "${{ (github.event_name == 'workflow_dispatch' && inputs.congresses != '') && 360 || 180 }}")


def test_rows_a_replay_cannot_restate_are_journaled_and_refused_above_the_bound(tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace

    import pyarrow as pa

    from spicy_regs import policy_migrations
    from spicy_regs.pipelines.rollups.bill_family import BillFamilyRollup
    from spicy_regs.source_evidence import CaptureEvidence

    keys = ("bill_id", "summary_version_code", "action_date", "update_date")
    row = dict(zip(keys, ("119-hr-1", "00", "2025-01-03", "2025-02-01T00:00:00Z"), strict=True))
    prior, rebuilt = tmp_path / "prior.parquet", tmp_path / f"{SUMMARIES}.parquet"
    pq.write_table(pa.Table.from_pylist([row, row | {"update_date": "2025-01-05T00:00:00Z"}]), prior)
    pq.write_table(pa.Table.from_pylist([row | {"summary_html": "<p>x</p>"}]), rebuilt)
    scoped = tmp_path / "scoped.parquet"
    pq.write_table(pa.table({"dataset": [SUMMARIES]}), scoped)
    selected = SimpleNamespace(replaced={SUMMARIES: ((prior,), scoped, "g", "legislative-documents/2", "why")})

    def retain(bound):
        monkeypatch.setitem(policy_migrations.REPLAYS, SUMMARIES, policy_migrations.Replay(
            policy_migrations.REPLAYS[SUMMARIES].owner, bound, "fixture"))
        pipeline = BillFamilyRollup()
        pipeline.source_evidence = CaptureEvidence(tmp_path / f"out-{bound}", "bill-family", archive_root=tmp_path / "raw")
        monkeypatch.setattr("spicy_regs.pipelines.rollups.subject_receipts.REPLAYS", policy_migrations.REPLAYS)
        try:
            pipeline.retain_replaced_priors(selected, (rebuilt,))
        finally:
            journal = pipeline.source_evidence.artifact_dir / "journal.jsonl"
            events = [json.loads(line) for line in journal.open()]
            [event] = [e for e in events if e.get("event") == "replay-dropped-rows"]
            assert event["count"] == 1
            assert event["identities"] == [dict(row, update_date="2025-01-05T00:00:00Z")]

    retain(1)
    with pytest.raises(ValueError, match="drops 1 prior rows, above its bound of 0"):
        retain(0)
