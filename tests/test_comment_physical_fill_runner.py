"""Hosted control exercises the actual maintained stage/prepare/write/undo with offline storage."""

from contextlib import contextmanager
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from scripts import fill_comment_attachment_groups as run
from spicy_regs import etl_bulk
from spicy_regs.pipelines import comment_fields as cf, comment_fields_write as writer
from tests.test_comment_fields_write import LISTED, reads, row, seed, table
from tests.test_comment_fields_write import catalog as _catalog
from tests.test_read_comment_attachment_group import Store

catalog = _catalog


class JournalStore(Store):
    def download_file(self, bucket, key, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_bytes(self.objects[key])

    def upload_file(self, path, bucket, key):
        self.objects[key] = Path(path).read_bytes()

    def get_paginator(self, _):
        def paginate(**kwargs):
            return [{"Contents": [{"Key": key} for key in self.objects if key.startswith(kwargs["Prefix"])]}]
        return SimpleNamespace(paginate=paginate)


def setup_plan(tmp_path, catalog):
    seed(catalog, [row("A"), row("B", agency="CMS"), row("C", agency="FDA")])
    source, stage = tmp_path / "source", tmp_path / "stage"
    reads(source, [{"key": "a", "comment_id": "A", "attachments_json": LISTED},
                   {"key": "a(1)", "comment_id": "A", "attachments_json": None},
                   {"key": "b", "comment_id": "B", "attachments_json": LISTED},
                   {"key": "c", "comment_id": "C", "attachments_json": LISTED}])
    cf.stage(source, stage, profile="attachments")
    store = JournalStore({f"staging/aggregate/{name}": (stage / name).read_bytes() for name in ("staging.json", "reads.parquet")})
    config = {field: {"key": f"staging/aggregate/{name}", **run.pin(stage / name)}
              for field, name in (("staging", "staging.json"), ("reads", "reads.parquet"))}
    args = SimpleNamespace(workdir=tmp_path / "plan", config=config, runtime_ref="a" * 40, operation="plan")
    args.workdir.mkdir()
    run.make_plan(args, store, "test")
    return store, run.load(args.workdir / "result.json")["plan"]


def arguments(tmp_path, plan, operation="pilot", group=0):
    root = tmp_path / f"job-{group}"
    root.mkdir(exist_ok=True)
    return SimpleNamespace(workdir=root, config={"plan": plan, "group": group}, runtime_ref="a" * 40,
                           operation=operation, group=str(group))


def group_17_plan(tmp_path):
    plan_file = tmp_path / "earlier-plan.json"
    plan_key = "staging/test/plan.json"
    run.owner.durable(plan_file, {
        "format": "comment-physical-fill/1", "runtime_ref": "a" * 40, "journals": "staging/test/journals",
        "groups": [{"group_id": 17, "original_file": "group-17.parquet", "identities": 1, "read_value_bytes": 0}],
    })
    return JournalStore({plan_key: plan_file.read_bytes()}), {"key": plan_key, **run.pin(plan_file)}


def test_reconcile_matrix_selects_group_without_group_argument(tmp_path, monkeypatch, capsys):
    store, plan = group_17_plan(tmp_path)
    runtime_ref = run.subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    config = {"plan": plan, "group": 17, "recovery_sha256": "c" * 64, "recovery_runtime_ref": "a" * 40}
    monkeypatch.setattr(run, "verified_target_client", lambda: (store, "test"))
    monkeypatch.setattr(run.groups, "RESOURCES", run.groups.RESOURCES)
    monkeypatch.setattr(sys, "argv", [
        str(Path(run.__file__)), "--runtime-ref", runtime_ref, "--operation", "reconcile",
        "--config", json.dumps(config), "--workdir", str(tmp_path / "selection"), "--matrix",
    ])
    run.main()
    assert capsys.readouterr().out == "[17]\n"


@pytest.mark.parametrize("receipt_gap", ["journal", "tail", "preimage"])
def test_reconcile_refuses_pending_evidence_outside_pinned_receipt(tmp_path, monkeypatch, receipt_gap):
    store, plan = group_17_plan(tmp_path)
    args = arguments(tmp_path, plan, group=17)
    work = args.workdir / "writer"
    prepared = {"prepare_id": "earlier-prepare"}
    journal = writer._journal(work, prepared)
    journal.parent.mkdir(parents=True)
    run.owner.durable(journal.parent / "prepare.json", prepared)
    preimage = (tmp_path if receipt_gap == "preimage" else journal.parent) / "preimage.parquet"
    preimage.write_bytes(b"preimage for the pending batch")
    pending = {"state": "pending", "prepare_id": prepared["prepare_id"], "batch": "pending-batch",
               "preimage": str(preimage), "preimage_sha256": run.digest(preimage)}
    if receipt_gap == "tail":
        writer._append(journal, {"state": "verified", "batch": "earlier-batch"})
    elif receipt_gap == "preimage":
        writer._append(journal, pending)
    run.recovery(args)
    args.config.update(recovery_sha256=run.digest(args.workdir / "recovery.json"), recovery_runtime_ref=args.runtime_ref)
    args.operation, args.runtime_ref = "reconcile", "b" * 40
    extension = b"" if receipt_gap == "preimage" else (json.dumps(pending) + "\n").encode()
    merged = (journal.read_bytes() if journal.exists() else b"") + extension
    store.objects[f"staging/test/journals/{journal.name}"] = merged
    monkeypatch.setattr(writer, "reconcile_pending", lambda *a, **kw: pytest.fail("Unpinned evidence reached the writer"))
    problem = "preimage" if receipt_gap == "preimage" else "journal"
    with pytest.raises(ValueError, match=f"Pending {problem} differs from the pinned recovery receipt"):
        run.run_group(args, store, "test")
    assert journal.read_bytes() == merged


def test_reconcile_rejects_symlinked_recovery_receipt_before_catalog_connect(tmp_path, monkeypatch):
    store, plan = group_17_plan(tmp_path)
    args = arguments(tmp_path, plan, group=17)
    work = args.workdir / "writer"
    prepared = {"prepare_id": "earlier-prepare"}
    journal = writer._journal(work, prepared)
    journal.parent.mkdir(parents=True)
    run.owner.durable(journal.parent / "prepare.json", prepared)
    run.recovery(args)
    real_receipt = tmp_path / "outside-recovery.json"
    real_receipt.write_bytes((args.workdir / "recovery.json").read_bytes())
    (args.workdir / "recovery.json").unlink()
    (args.workdir / "recovery.json").symlink_to(real_receipt)
    args.config.update(recovery_sha256=run.digest(real_receipt), recovery_runtime_ref=args.runtime_ref)
    args.operation, args.runtime_ref = "reconcile", "b" * 40
    monkeypatch.setattr(run.iceberg, "_connect", lambda *a, **kw: pytest.fail("Symlinked receipt reached catalog connect"))
    with pytest.raises(ValueError, match="Recovery receipt differs"):
        run.run_group(args, store, "test")


def test_real_group_write_resume_and_undo_preserve_conflicting_copies(tmp_path, catalog, monkeypatch):
    store, plan = setup_plan(tmp_path, catalog)
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    args = arguments(tmp_path, plan)
    settings = "SELECT current_setting('threads'), current_setting('memory_limit'), current_setting('max_temp_directory_size')"
    expected_limits = (2, "1.8 GiB", "953.6 MiB")
    open_bulk = etl_bulk.bulk_connection

    def run_and_check_private_connections():
        observations = []

        @contextmanager
        def observe_bulk(*a, **kw):
            with open_bulk(*a, **kw) as (con, scratch):
                observations.append(con.execute(settings).fetchone())
                yield con, scratch

        with monkeypatch.context() as observed:
            observed.setattr(etl_bulk, "bulk_connection", observe_bulk)
            run.run_group(args, store, "test")
        assert observations
        assert set(observations) == {expected_limits}

    before_gets = len(store.gets)
    run_and_check_private_connections()
    assert table(catalog)["B"]["attachments_json"] == LISTED
    assert table(catalog)["A"]["attachments_json"] is None
    assert not any("aggregate/reads" in key for key in store.gets[before_gets:])
    result = run.load(args.workdir / "result.json")
    assert result["pilot"] and result["written"]["rows_changed"] == 1
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    args.operation = "resume"
    run.run_group(args, store, "test")
    result = run.load(args.workdir / "result.json")
    assert result["pilot"] and result["written"]["rows_changed"] == 1
    assert result["written"]["new_rows_changed"] == 0
    # Restored all-copy group remains quarantined by the existing writer's disagreement rule.
    blocked = arguments(tmp_path, plan, group=1)
    run.run_group(blocked, store, "test")
    assert run.load(blocked.workdir / "result.json")["written"]["rows_changed"] == 0
    assert table(catalog)["A"]["attachments_json"] is None
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    prepared = run.load(args.workdir / "writer/fill/prepare.json")
    line = writer._lines(writer._journal(args.workdir / "writer", prepared))[-1]
    args.operation = "undo"
    args.config.update(undo_batch=line["batch"], expected_snapshot=line["snapshot_after"]["snapshot_id"])

    main_connections = []
    replace = run.iceberg.replace_rows

    def observe_resources(con, *a, **kw):
        main_connections.append(con.execute(settings).fetchone())
        return replace(con, *a, **kw)

    monkeypatch.setattr(run.iceberg, "replace_rows", observe_resources)
    run_and_check_private_connections()
    assert main_connections == [expected_limits]
    assert table(catalog)["B"]["attachments_json"] is None
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    args.operation = "resume"
    with pytest.raises(ValueError, match="prepare was undone"):
        run.run_group(args, store, "test")


def test_retained_original_through_physical_group_to_native(tmp_path, catalog, monkeypatch):
    from spicy_regs.schemas import COMMENT
    original = Path(__file__).parent / "fixtures/comments_submitter_fields/EPA-HQ-OW-2022-0114-0017.source.json"
    payload = json.loads(original.read_text())
    extracted = COMMENT.extract(payload)
    identity = payload["data"]["id"]
    key = f"raw-data/EPA/EPA-HQ-OW-2022-0114/text-EPA-HQ-OW-2022-0114/comments/{identity}.json"
    part = cf._attachment_part_row(SimpleNamespace(key=key, payload=payload))
    source, stage = tmp_path / "source", tmp_path / "stage"
    reads(source, [part])
    cf.stage(source, stage, profile="attachments")
    seed(catalog, [row(identity, modify=extracted["modify_date"], title=extracted["title"], comment=extracted["comment"])])
    store = JournalStore({f"staging/aggregate/{name}": (stage / name).read_bytes() for name in ("staging.json", "reads.parquet")})
    config = {field: {"key": f"staging/aggregate/{name}", **run.pin(stage / name)}
              for field, name in (("staging", "staging.json"), ("reads", "reads.parquet"))}
    planning = SimpleNamespace(workdir=tmp_path / "plan", config=config, runtime_ref="a" * 40, operation="plan")
    planning.workdir.mkdir()
    run.make_plan(planning, store, "test")
    args = arguments(tmp_path, run.load(planning.workdir / "result.json")["plan"])
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    run.run_group(args, store, "test")
    final = table(catalog)[identity]
    assert final["attachments_json"] == extracted["attachments_json"]
    assert final["modify_date"] == "2022-05-05T00:43:20Z"
    (tmp_path / "native-output.json").write_text(json.dumps(final, indent=2) + "\n")
    (tmp_path / "original-pin.json").write_text(json.dumps({"path": str(original), **run.pin(original)}))


def test_committed_failure_blocks_other_group_and_retains_preimages(tmp_path, catalog, monkeypatch):
    store, plan = setup_plan(tmp_path, catalog)
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    original = writer._our_commit
    def bad(con, before, changed, **kwargs):
        actual, _ = original(con, before, changed, **kwargs)
        return actual, "planted verification failure"
    monkeypatch.setattr(writer, "_our_commit", bad)
    args = arguments(tmp_path, plan)
    with pytest.raises(writer.FillVerificationError, match="committed"):
        run.run_group(args, store, "test")
    run.recovery(args)
    assert list((args.workdir / "writer/fill/preimage").glob("*-written.parquet"))
    writer.sync_journals(args.workdir / "writer", "staging/aggregate/journals", push=True, client=store)
    other = arguments(tmp_path, plan, group=2)
    with pytest.raises(RuntimeError, match="committed and then failed"):
        run.run_group(other, store, "test")
    assert not (other.workdir / "writer/fill/prepare.json").exists()


def test_pending_without_recovery_and_divergent_journals_refuse(tmp_path):
    store = JournalStore({"staging/journals/write-journal-x.jsonl": b'{"state":"pending","prepare_id":"x"}\n'})
    run.pull_journals(tmp_path, "staging/journals", store)
    with pytest.raises(ValueError, match="exact earlier recovery"):
        run.pending_guard(tmp_path / "writer")
    store.objects["staging/journals/write-journal-x.jsonl"] = b'{"state":"other"}\n'
    with pytest.raises(ValueError, match="diverged"):
        run.pull_journals(tmp_path, "staging/journals", store)


def test_tampered_recovery_and_budget_admission_refuse(tmp_path, monkeypatch):
    args = arguments(tmp_path, {"sha256": "b" * 64})
    path = args.workdir / "writer/fill/prepare.json"
    path.parent.mkdir(parents=True)
    path.write_text("{}")
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    path.write_text("changed")
    with pytest.raises(ValueError, match="member differs"):
        run.recovery(args, verify=True)
    monkeypatch.setattr(run.shutil, "disk_usage", lambda p: SimpleNamespace(free=4 * run.GiB))
    with pytest.raises(ValueError, match="reserve admission"):
        run.admit(args.workdir, download=1)


def test_plan_refuses_before_aggregate_download_and_retains_admission(tmp_path, monkeypatch):
    receipt = tmp_path / "source-staging.json"
    receipt.write_text(json.dumps({"file": {"sha256": "b" * 64, "bytes": 668_371_805}}))
    store = JournalStore({"staging/aggregate/staging.json": receipt.read_bytes()})
    args = SimpleNamespace(workdir=tmp_path, config={
        "staging": {"key": "staging/aggregate/staging.json", **run.pin(receipt)},
        "reads": {"key": "staging/aggregate/reads.parquet", "sha256": "b" * 64},
    })
    # Planning needs the aggregate plus both spill and coexisting output capacity.
    held = 6 * run.GiB - 65536 - 668_371_805 - 5 * run.GiB
    monkeypatch.setattr(run.owner, "sizes", lambda *a: {"logical": 0, "allocated": held})
    monkeypatch.setattr(run.shutil, "disk_usage", lambda p: SimpleNamespace(free=20 * run.GiB))
    with pytest.raises(ValueError, match="Owned input/recovery/spill admission"):
        run.make_plan(args, store, "test")
    assert store.gets == ["staging/aggregate/staging.json"]
    evidence = run.load(tmp_path / "admission-plan.json")
    assert evidence["status"] == "refused" and evidence["phase"] == "plan"
    assert evidence["held_bytes"] == held and evidence["download_bytes"] == 668_371_805
    assert evidence["reserved_bytes"] == 5 * run.GiB
    assert not (tmp_path / "physical").exists()


@pytest.mark.parametrize("free_delta, admitted", [(0, True), (-1, False)])
def test_actual_aggregate_reservation_checks_free_disk_floor(tmp_path, monkeypatch, free_delta, admitted):
    monkeypatch.setattr(run.owner, "sizes", lambda *a: {"logical": 95_722, "allocated": 95_722})
    # Exact aggregate + receipt + 3GiB spill + 2GiB outputs; allocation is not measured fit.
    minimum_free = 668_371_805 + 5 * run.GiB + 4 * run.GiB
    monkeypatch.setattr(run.shutil, "disk_usage", lambda p: SimpleNamespace(free=minimum_free + free_delta))
    if admitted:
        result = run.admit(tmp_path, download=668_371_805, reserve=5 * run.GiB, phase="plan")
        assert sum(result.values()) == 6_037_176_647
    else:
        with pytest.raises(ValueError, match="Disk reserve admission"):
            run.admit(tmp_path, download=668_371_805, reserve=5 * run.GiB, phase="plan")
    evidence = run.load(tmp_path / "admission-plan.json")
    assert evidence["status"] == ("admitted" if admitted else "refused")


@pytest.mark.parametrize("held_delta, admitted", [(-1, True), (0, False)])
def test_each_stage_rechecks_actual_holdings_and_full_retained_spill(tmp_path, catalog, monkeypatch,
                                                                 held_delta, admitted):
    calls, staged = [], []
    # The exact boundary includes the unchanged 64KiB terminal reserve. Equality refuses.
    stage_held = 2_684_289_024 + held_delta
    def sizes(*a):
        held = 95_722 if not calls else stage_held
        calls.append(held)
        return {"logical": 0, "allocated": held}
    monkeypatch.setattr(run.owner, "sizes", sizes)
    monkeypatch.setattr(run.shutil, "disk_usage", lambda p: SimpleNamespace(free=20 * run.GiB))
    original = run.groups.stage_group
    def stage(workdir, group, out):
        assert run.load(workdir / "groups.json")["max_spill"] == "3GB"
        assert run.load(out.parent / f"admission-stage-{group}.json")["status"] == "admitted"
        staged.append(group)
        return original(workdir, group, out)
    monkeypatch.setattr(run.groups, "stage_group", stage)
    if admitted:
        setup_plan(tmp_path, catalog)
        assert len(staged) == 3 and len(calls) == 4
    else:
        with pytest.raises(ValueError, match="Owned input/recovery/spill admission"):
            setup_plan(tmp_path, catalog)
        assert not staged and len(calls) == 2
    controls = sorted((tmp_path / "plan").glob("admission-stage-*.json"))
    assert len(controls) == (3 if admitted else 1)
    for control in controls:
        evidence = run.load(control)
        assert evidence["held_bytes"] == stage_held and evidence["download_bytes"] == 0
        assert evidence["reserved_bytes"] == 3 * run.GiB + 512 * 2**20
        assert evidence["status"] == ("admitted" if admitted else "refused")


def test_hosted_planner_allocation_leaves_writer_and_outer_limits_unchanged(tmp_path, monkeypatch):
    import sys
    monkeypatch.setattr(run.groups, "RESOURCES", run.groups.RESOURCES)
    monkeypatch.setattr(sys, "argv", [str(run.__file__), "--runtime-ref", "a" * 40, "--config", "{}",
                                     "--operation", "plan", "--workdir", str(tmp_path), "--worker"])
    monkeypatch.setattr(run.subprocess, "check_output", lambda *a, **kw: "a" * 40)
    observed = []
    monkeypatch.setattr(run, "execute", lambda args: observed.append(run.groups.RESOURCES))
    run.main()
    assert len(observed) == 1 and observed[0].memory == "4GB" and observed[0].threads == 1
    assert run.RESOURCES.memory == "2GB" and run.RESOURCES.threads == 2
    assert run.SPILL_BYTES == run.GiB
    assert run.LIMITS["rss_bytes"] == 8 * run.GiB and run.LIMITS["output_bytes"] == 6 * run.GiB
    assert run.LIMITS["stop_free_bytes"] == 4 * run.GiB and run.LIMITS["wall_seconds"] == 300 * 60


@pytest.mark.parametrize("failure", ["supervisor", "suspend"])
def test_cleanup_restores_after_partial_suspend_or_watchdog_stop(tmp_path, monkeypatch, failure):
    args = arguments(tmp_path, {"sha256": "b" * 64})
    monkeypatch.setenv(run.iceberg.CATALOG_LOCK_ENV, "comments-catalog-write")
    calls = []
    def maintenance(operation, path):
        calls.append(operation)
        if operation == failure:
            raise RuntimeError("partial maintenance failure")
    monkeypatch.setattr(run.maintenance, "run", maintenance)
    def supervise(*a, **kw):
        assert Path(kw["command"][2]).name == "fill_comment_attachment_groups.py"
        raise RuntimeError("watchdog stopped writer")
    monkeypatch.setattr(run.runner, "supervise", supervise)
    with pytest.raises(RuntimeError):
        run.guarded(args)
    assert calls == ["suspend", "restore"]
    assert (args.workdir / "recovery.json").exists()


def test_whole_file_plan_refuses_split_and_fill_requires_successful_pilot(tmp_path, catalog, monkeypatch):
    monkeypatch.setattr(run, "MAX_ROWS", 1)
    seed(catalog, [row("A"), row("B")])
    # setup_plan gives each agency one candidate; force the planner to return a split-file descriptor.
    original = run.groups.plan
    def split(*a, **kw):
        plan = original(*a, **kw)
        plan["groups"][1]["original_file"] = plan["groups"][0]["original_file"]
        return plan
    monkeypatch.setattr(run.groups, "plan", split)
    with pytest.raises(ValueError, match="whole-file bounds"):
        setup_plan(tmp_path, catalog)


def test_remaining_fill_requires_exact_writing_pilot(tmp_path, catalog):
    store, plan = setup_plan(tmp_path, catalog)
    args = arguments(tmp_path, plan, operation="fill")
    pilot = {"pilot": True, "status": "complete", "written": {"rows_changed": 0}, "plan_sha256": plan["sha256"],
             "runtime_ref": args.runtime_ref, "group": 0,
             "stage_sha256": json.loads(store.objects[plan["key"]])["groups"][0]["reads"]["sha256"]}
    path = tmp_path / "pilot.json"
    def pinned():
        path.write_text(json.dumps(pilot))
        store.objects["staging/pilot.json"] = path.read_bytes()
        args.config["pilot"] = {"key": "staging/pilot.json", **run.pin(path)}
        (args.workdir / "pilot.json").unlink(missing_ok=True)
    pinned()
    with pytest.raises(ValueError, match="successful writing pilot"):
        run.choose(args, store, "test")
    pilot["written"]["rows_changed"] = 1
    pinned()
    assert run.choose(args, store, "test") == [1, 2]
    pilot["plan_sha256"] = "0" * 64
    pinned()
    with pytest.raises(ValueError, match="exact plan/runtime"):
        run.choose(args, store, "test")


def test_remaining_fill_uses_current_exact_pilot_journal_and_refuses_undo(tmp_path, catalog, monkeypatch):
    store, plan = setup_plan(tmp_path, catalog)
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    args = arguments(tmp_path, plan)
    run.run_group(args, store, "test")
    pilot = run.publish(store, "test", args.workdir / "result.json", "staging/pilot")
    remaining = arguments(tmp_path, plan, operation="fill", group=2)
    remaining.config["pilot"] = pilot
    with pytest.raises(ValueError, match="Pilot journal is missing"):
        run.run_group(remaining, store, "test")
    writer.sync_journals(args.workdir / "writer", "staging/aggregate/journals", push=True, client=store)
    run.run_group(remaining, store, "test")
    assert table(catalog)["C"]["attachments_json"] == LISTED
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    prepared = run.load(args.workdir / "writer/fill/prepare.json")
    line = writer._lines(writer._journal(args.workdir / "writer", prepared))[-1]
    from spicy_regs.schemas import COMMENT
    with catalog() as con:
        current = run.iceberg._read_snapshot(con, COMMENT).snapshot_id
    args.operation = "undo"
    args.config.update(undo_batch=line["batch"], expected_snapshot=current)
    run.run_group(args, store, "test")
    writer.sync_journals(args.workdir / "writer", "staging/aggregate/journals", push=True, client=store)
    other = arguments(tmp_path, plan, operation="fill", group=1)
    other.config["pilot"] = pilot
    with pytest.raises(ValueError, match="Pilot is undone"):
        run.run_group(other, store, "test")
    assert not (other.workdir / "writer/fill/prepare.json").exists()


def test_resume_verifies_old_settings_before_capturing_new_guard(tmp_path, catalog, monkeypatch):
    store, plan = setup_plan(tmp_path, catalog)
    args = arguments(tmp_path, plan)
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    run.run_group(args, store, "test")
    run.owner.durable(args.workdir / "maintenance-state.json", {"generation": "prior"})
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    args.operation = "resume"
    monkeypatch.setenv(run.iceberg.CATALOG_LOCK_ENV, "comments-catalog-write")
    monkeypatch.setattr(run, "verified_target_client", lambda: (store, "test"))
    calls = []
    def maintenance(operation, path):
        calls.append(operation)
        value = {"generation": "new"} if operation == "suspend" else run.load(path)
        run.owner.durable(path, {**value, "operation": operation, "observation": len(calls)})
    monkeypatch.setattr(run.maintenance, "run", maintenance)
    monkeypatch.setattr(run.runner, "supervise", lambda *a, **kw: run.run_group(args, store, "test"))
    run.guarded(args)
    assert calls == ["restore", "suspend", "verify", "restore"]
    assert run.load(args.workdir / "prior-maintenance-state.json")["generation"] == "prior"
    assert run.load(args.workdir / "maintenance-state.json")["generation"] == "new"
    assert run.load(args.workdir / "result.json")["written"]["new_rows_changed"] == 0
    assert (args.workdir / "published-result.json").exists()
    first = run.digest(args.workdir / "recovery.json")
    run.finalize(args)  # Workflow always cleanup sees a fresh maintenance observation.
    current = run.digest(args.workdir / "recovery.json")
    assert current != first
    published = run.load(args.workdir / "published-result.json")
    assert json.loads(store.objects[published["key"]])["recovery"]["sha256"] == current
    def failed_restore(operation, path):
        raise RuntimeError("restore needs retry")
    monkeypatch.setattr(run.maintenance, "run", failed_restore)
    with pytest.raises(RuntimeError, match="restore needs retry"):
        run.finalize(args)
    assert not (args.workdir / "published-result.json").exists()
    monkeypatch.setattr(run.maintenance, "run", maintenance)
    run.finalize(args)
    published = run.load(args.workdir / "published-result.json")
    assert json.loads(store.objects[published["key"]])["recovery"]["sha256"] == run.digest(args.workdir / "recovery.json")


def test_guarded_divergent_history_never_pushes_rejected_journals(tmp_path, catalog, monkeypatch):
    store, plan = setup_plan(tmp_path, catalog)
    args = arguments(tmp_path, plan)
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    run.run_group(args, store, "test")
    run.recovery(args)
    args.config["recovery_sha256"] = run.digest(args.workdir / "recovery.json")
    args.operation = "resume"
    journal = next((args.workdir / "writer/fill").glob("write-journal-*.jsonl"))
    remote_key = "staging/aggregate/journals/" + journal.name
    store.objects[remote_key] = b'{"state":"pending","prepare_id":"different-history"}\n'
    prior = store.objects.copy()
    calls = []
    monkeypatch.setenv(run.iceberg.CATALOG_LOCK_ENV, "comments-catalog-write")
    monkeypatch.setattr(run, "verified_target_client", lambda: (store, "test"))
    monkeypatch.setattr(run.maintenance, "run", lambda operation, path: calls.append(operation))
    monkeypatch.setattr(run.runner, "supervise", lambda *a, **kw: run.run_group(args, store, "test"))
    with pytest.raises(ValueError, match="histories diverged"):
        run.guarded(args)
    assert calls == ["suspend", "restore"]
    assert store.objects == prior
    assert not (args.workdir / "published-result.json").exists()
    with pytest.raises(ValueError, match="histories diverged"):
        run.finalize(args)
    assert store.objects == prior


def test_real_watchdog_stop_still_restores_maintenance(tmp_path, monkeypatch):
    import sys
    args = arguments(tmp_path, {"sha256": "b" * 64})
    monkeypatch.setenv(run.iceberg.CATALOG_LOCK_ENV, "comments-catalog-write")
    calls = []
    monkeypatch.setattr(run.maintenance, "run", lambda operation, path: calls.append(operation))
    original = run.runner.supervise
    def bounded(*a, **kw):
        return original(*a, command=[sys.executable, "-c", "import time; time.sleep(30)"],
                        limits={**run.LIMITS, "wall_seconds": .15, "rss_bytes": run.GiB})
    monkeypatch.setattr(run.runner, "supervise", bounded)
    with pytest.raises(ValueError, match="wall limit"):
        run.guarded(args)
    assert calls == ["suspend", "restore"]
    result = run.load(args.workdir / "execution.json")
    assert result["status"] == "failed" and result["remaining_processes"] == []


def test_always_cleanup_never_publishes_rejected_prior_recovery(tmp_path, monkeypatch):
    args = arguments(tmp_path, {"sha256": "b" * 64})
    monkeypatch.setenv("GITHUB_RUN_ID", "200")
    run.owner.durable(args.workdir / "authorized.json", {**run.ownership(args), "attempt": "199:1"})
    monkeypatch.setattr(run.maintenance, "run", lambda *a: pytest.fail("Unverified prior settings must not restore"))
    monkeypatch.setattr(run, "verified_target_client", lambda: pytest.fail("Unverified journals must not publish"))
    run.finalize(args)
    assert not (args.workdir / "recovery.json").exists()


def test_workflow_queues_writer_and_keeps_always_recovery():
    import yaml
    workflow = yaml.safe_load((Path(__file__).parents[1] / ".github/workflows/fill-comment-attachment-groups.yml").read_text())
    assert workflow["concurrency"]["group"] == "comments-catalog-write"
    assert workflow["concurrency"]["cancel-in-progress"] is False
    assert "reconcile" in workflow[True]["workflow_dispatch"]["inputs"]["operation"]["options"]
    job = workflow["jobs"]["fill"]
    assert job["strategy"]["max-parallel"] == 1 and job["strategy"]["fail-fast"] is True
    steps = job["steps"]
    assert any(s.get("if", "").startswith("always()") and "--finalize" in s.get("run", "") for s in steps)
    assert steps[-1]["if"] == "always()" and "writer/fill/" in steps[-1]["with"]["path"]
    assert "runner.temp" not in str(job["env"])
    assert all("--no-sync" in s["run"] for s in steps if "uv run" in s.get("run", ""))


def test_cross_runtime_reconcile_abandons_uncommitted_pending_and_unblocks_new_pilot(tmp_path, catalog, monkeypatch):
    store, old_plan = setup_plan(tmp_path, catalog)
    monkeypatch.setenv(run.iceberg.CATALOG_LOCK_ENV, "comments-catalog-write")
    monkeypatch.setattr(run, "verified_target_client", lambda: (store, "test"))
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})

    # Simulate an old runtime ("a"*40) crashing pre-commit after journaling "pending".
    old_args = arguments(tmp_path, old_plan, operation="pilot", group=0)
    from spicy_regs.sources import regulatory_catalog as native

    def crash_replace(*a, **kw):
        raise RuntimeError("simulated OOM before COMMIT")

    with monkeypatch.context() as mp:
        mp.setattr(native, "replace_native", crash_replace)
        with pytest.raises(writer.FillVerificationError, match="simulated OOM before COMMIT"):
            run.run_group(old_args, store, "test")
    # Remove the failed line to simulate an abrupt non-FillVerificationError (e.g. DuckDB OOM) leaving "pending" last.
    prepared = run.load(old_args.workdir / "writer/fill/prepare.json")
    journal = writer._journal(old_args.workdir / "writer", prepared)
    pending_only = [line for line in writer._lines(journal) if line["state"] == "pending"]
    assert len(pending_only) == 1
    journal.write_text(json.dumps(pending_only[0]) + "\n")
    writer.sync_journals(old_args.workdir / "writer", "staging/aggregate/journals", push=True, client=store)
    run.owner.durable(old_args.workdir / "maintenance-state.json", {"generation": "old"})
    run.recovery(old_args)
    old_rec_sha = run.digest(old_args.workdir / "recovery.json")

    # Build a fresh plan for the new runtime ("b"*40).
    new_plan_dir = tmp_path / "plan-new"
    new_plan_dir.mkdir()
    agg_config = {field: {"key": f"staging/aggregate/{name}", **run.pin(tmp_path / "stage" / name)}
                  for field, name in (("staging", "staging.json"), ("reads", "reads.parquet"))}
    plan_args = SimpleNamespace(workdir=new_plan_dir, config=agg_config, runtime_ref="b" * 40, operation="plan")
    run.make_plan(plan_args, store, "test")
    new_plan = run.load(new_plan_dir / "result.json")["plan"]

    # Before reconcile, new pilot is blocked by the pending remote journal.
    blocked = SimpleNamespace(workdir=tmp_path / "blocked-pilot", config={"plan": new_plan, "group": 0},
                              runtime_ref="b" * 40, operation="pilot", group="0")
    blocked.workdir.mkdir()
    with pytest.raises(ValueError, match="exact earlier recovery"):
        run.run_group(blocked, store, "test")

    # Wrong recovery_runtime_ref refuses fail-closed.
    bad_rec = SimpleNamespace(
        workdir=old_args.workdir,
        config={"plan": old_plan, "group": 0, "recovery_sha256": old_rec_sha, "recovery_runtime_ref": "c" * 40},
        runtime_ref="b" * 40, operation="reconcile", group="0",
    )
    with pytest.raises(ValueError, match="Plan runtime/format differs"):
        run.run_group(bad_rec, store, "test")

    # Cross-runtime reconcile verifies old recovery artifact, appends "abandoned", never calls _write_batch.
    rec_args = SimpleNamespace(
        workdir=old_args.workdir,
        config={"plan": old_plan, "group": 0, "recovery_sha256": old_rec_sha, "recovery_runtime_ref": "a" * 40},
        runtime_ref="b" * 40, operation="reconcile", group="0",
    )
    with monkeypatch.context() as mp:
        mp.setattr(writer, "_write_batch", lambda *a, **kw: pytest.fail("reconcile must never start new batches"))
        mp.setattr(run.runner, "supervise", lambda *a, **kw: run.run_group(rec_args, store, "test"))
        run.guarded(rec_args)
    res = run.load(old_args.workdir / "result.json")
    assert res["operation"] == "reconcile" and res["status"] == "complete"
    assert res["reconciled"]["outcome"] == "abandoned"
    assert (old_args.workdir / "published-result.json").exists()

    # Reconciling again refuses both with the old receipt (journal changed) and with the updated receipt (no pending).
    rec_path = old_args.workdir / "recovery.json"
    with pytest.raises(RuntimeError, match="recovery receipt is missing or differs"):
        writer.reconcile_pending(
            old_args.workdir / "writer",
            receipt_path=rec_path,
            receipt_sha256=old_rec_sha,
            resources=run.RESOURCES,
        )
    with pytest.raises(ValueError, match="no pending write to reconcile"):
        writer.reconcile_pending(
            old_args.workdir / "writer",
            receipt_path=rec_path,
            receipt_sha256=run.digest(rec_path),
            resources=run.RESOURCES,
        )

    # Now fresh pilot on new runtime ("b"*40) runs cleanly and fills row B!
    new_pilot = SimpleNamespace(workdir=tmp_path / "new-pilot", config={"plan": new_plan, "group": 0},
                                runtime_ref="b" * 40, operation="pilot", group="0")
    new_pilot.workdir.mkdir()
    run.run_group(new_pilot, store, "test")
    assert table(catalog)["B"]["attachments_json"] == LISTED
    assert run.load(new_pilot.workdir / "result.json")["written"]["rows_changed"] == 1


@pytest.fixture
def committed_pending_group(tmp_path, catalog, monkeypatch):
    from tests.test_comment_fields_write import Proxy, _recorded

    store, old_plan = setup_plan(tmp_path, catalog)
    monkeypatch.setenv(run.iceberg.CATALOG_LOCK_ENV, "comments-catalog-write")
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    old_args = arguments(tmp_path, old_plan, operation="pilot", group=0)
    run.run_group(old_args, store, "test")
    # Rewind journal to just the "pending" line (simulating crash right after COMMIT, before journaling "verified").
    prepared = run.load(old_args.workdir / "writer/fill/prepare.json")
    journal = writer._journal(old_args.workdir / "writer", prepared)
    pending_only = [line for line in writer._lines(journal) if line["state"] == "pending"]
    assert len(pending_only) == 1
    journal.write_text(json.dumps(pending_only[0]) + "\n")
    writer.sync_journals(old_args.workdir / "writer", "staging/aggregate/journals", push=True, client=store)
    run.recovery(old_args)
    old_rec_sha = run.digest(old_args.workdir / "recovery.json")

    rec_args = SimpleNamespace(
        workdir=old_args.workdir,
        config={"plan": old_plan, "group": 0, "recovery_sha256": old_rec_sha, "recovery_runtime_ref": "a" * 40},
        runtime_ref="b" * 40, operation="reconcile", group="0",
    )
    # Plain DuckDB catalog stand-in lacks Iceberg AT (VERSION => ...) and snapshot history; strip AT and stub commit_record.
    from contextlib import contextmanager
    import re as _re
    real_connect = run.iceberg._connect

    @contextmanager
    def _proxy_connect():
        con = real_connect()
        try:
            yield Proxy(con, rewrite=lambda sql: _re.sub(r" AT \(VERSION => \d+\)", "", sql))
        finally:
            con.close()

    monkeypatch.setattr(run.iceberg, "_connect", _proxy_connect)
    monkeypatch.setattr(writer, "commit_record", _recorded({"added-records": "1", "added-position-deletes": "1"}))
    monkeypatch.setattr(writer, "_write_batch", lambda *a, **kw: pytest.fail("reconcile must never start new batches"))
    return rec_args, store, journal


def test_cross_runtime_reconcile_verifies_committed_pending_batch(committed_pending_group):
    rec_args, store, journal = committed_pending_group
    run.run_group(rec_args, store, "test")
    res = run.load(rec_args.workdir / "result.json")
    assert res["reconciled"]["outcome"] == "verified"
    assert writer._lines(journal)[-1]["recovered"] is True


def test_retained_committed_reconcile_failure_can_feed_undo(committed_pending_group, catalog, monkeypatch):
    rec_args, store, journal = committed_pending_group
    pending = writer._lines(journal)[-1]
    postimage = Path(pending["preimage"]).with_name(Path(pending["preimage"]).stem + "-written.parquet")
    postimage.unlink()  # Require reconcile itself to capture the committed rows for undo.
    run.recovery(rec_args)
    rec_args.config["recovery_sha256"] = run.digest(rec_args.workdir / "recovery.json")
    check = writer._check

    def check_with_wrong_expected_fill(con, table_name, columns, filled, *args, **kwargs):
        check(con, table_name, columns, [], *args, **kwargs)

    monkeypatch.setenv("GITHUB_RUN_ID", "200")
    monkeypatch.setattr(run, "verified_target_client", lambda: (store, "test"))
    with monkeypatch.context() as mp:
        mp.setattr(writer, "_check", check_with_wrong_expected_fill)
        mp.setattr(run.runner, "supervise", lambda *a, **kw: run.run_group(rec_args, store, "test"))
        with pytest.raises(writer.FillVerificationError, match="rows differ from the pre-image"):
            run.guarded(rec_args)

    failed = writer._lines(journal)[-1]
    assert failed["state"] == "failed" and failed["committed"] is True
    assert failed["postimage"] == str(postimage) and failed["postimage_sha256"] == run.digest(postimage)
    assert table(catalog)["B"]["attachments_json"] == LISTED
    assert not (rec_args.workdir / "published-result.json").exists()
    run.finalize(rec_args)  # The workflow's always step retains the artifact again before upload.
    receipt = rec_args.workdir / "recovery.json"
    assert run.load(receipt)["identity"]["runtime_ref"] == rec_args.config["recovery_runtime_ref"]
    undo_args = SimpleNamespace(
        workdir=rec_args.workdir, operation="undo", group=rec_args.group,
        runtime_ref=rec_args.config["recovery_runtime_ref"],
        config={"plan": rec_args.config["plan"], "group": rec_args.config["group"], "recovery_sha256": run.digest(receipt),
                "undo_batch": failed["batch"], "expected_snapshot": failed["snapshot_after"]["snapshot_id"]},
    )
    assert run.choose(undo_args, store, "test") == [0]
    monkeypatch.setenv("GITHUB_RUN_ID", "201")
    monkeypatch.setattr(run.iceberg, "_connect", catalog)
    monkeypatch.setattr(run.runner, "supervise", lambda *a, **kw: run.run_group(undo_args, store, "test"))
    run.guarded(undo_args)
    assert run.load(undo_args.workdir / "result.json")["undo"]["rows_restored"] == 1
    assert writer._lines(journal)[-1]["state"] == "undone"
    assert json.loads(store.objects[f"staging/aggregate/journals/{journal.name}"].splitlines()[-1])["state"] == "undone"
    assert table(catalog)["B"]["attachments_json"] is None


def test_reconcile_row_count_failure_before_postimage_records_original_error(committed_pending_group):
    rec_args, store, journal = committed_pending_group
    preimage = Path(writer._lines(journal)[-1]["preimage"])
    postimage = preimage.with_name(preimage.stem + "-written.parquet")
    postimage.unlink()
    # Simulate recovery after the batch committed with a different row count from prepare.
    prepared_path = journal.parent / "prepare.json"
    prepared = run.load(prepared_path)
    prepared["table_rows"] += 1
    run.owner.durable(prepared_path, prepared)
    run.recovery(rec_args)
    rec_args.config["recovery_sha256"] = run.digest(rec_args.workdir / "recovery.json")

    with pytest.raises(writer.FillVerificationError, match="the table holds 3 rows, not the 4 it held at prepare") as error:
        run.run_group(rec_args, store, "test")
    assert isinstance(error.value.__cause__, writer.FillVerificationError)
    pending, failed = writer._lines(journal)
    assert pending["state"] == "pending" and failed["state"] == "failed" and failed["committed"] is True
    assert failed["reason"] == f"recovered commit: {error.value.__cause__}"
    assert failed["postimage"] is None and failed["postimage_sha256"] is None
    assert not postimage.exists()
    with pytest.raises(RuntimeError, match="no recorded postimage"):
        writer.undo(rec_args.workdir / "writer", failed["batch"], expected_snapshot=failed["snapshot_after"]["snapshot_id"])


@pytest.mark.parametrize("fault", [None, "moved_receipts", "overwrite", "gap", "new_deletes", "rewrite_rows", "first_rewrite", "rollback"])
def test_reviewed_history_only_abandons_proven_unmodified_subjects(tmp_path, monkeypatch, fault):
    before = {"table_uuid": "comments-id", "snapshot_id": 1, "schema_id": 1}
    current = {**before, "snapshot_id": 3}
    receipt = {"table_uuid": "receipts-id", "snapshot_id": 40, "schema_id": 0}
    totals = {"total-data-files": 10, "total-records": 100, "total-delete-files": 2, "total-position-deletes": 5}
    grown = {**totals, "total-data-files": 11, "total-records": 103}
    added = {**grown, "operation": "append", "added-data-files": 1, "added-records": 3}
    rewritten = {**grown, "operation": "replace", "manifests-replaced": 2}
    snaps = [
        {"snapshot-id": 1, "sequence-number": 10, "summary": totals},
        {"snapshot-id": 2, "sequence-number": 11, "parent-snapshot-id": 1, "summary": added},
        {"snapshot-id": 3, "sequence-number": 12, "parent-snapshot-id": 2, "summary": rewritten},
    ]
    reviewed = {"comments": current, "receipts": receipt, "batch": "test-batch"}
    history = [{"snapshot-id": i} for i in (1, 2, 3)]
    if fault == "overwrite":
        added["operation"] = "overwrite"
    elif fault == "gap":
        snaps[1]["sequence-number"] += 1
    elif fault == "new_deletes":
        added["total-position-deletes"] = totals["total-position-deletes"] + 1
    elif fault == "rewrite_rows":
        rewritten["added-data-files"] = 1
    elif fault == "first_rewrite":
        added.update(operation="replace", **{"manifests-replaced": 2})
    elif fault == "rollback":
        history.insert(2, {"snapshot-id": 1})
    comments = {"table-uuid": "comments-id", "current-schema-id": 1, "current-snapshot-id": 3,
                "last-sequence-number": 12, "snapshots": snaps, "snapshot-log": history}
    receipts = {"table-uuid": "receipts-id", "current-schema-id": 0, "current-snapshot-id": 41 if fault == "moved_receipts" else 40}
    monkeypatch.setattr(run.iceberg, "_catalog_metadata", lambda con, namespace, table:
                        {"comments": comments, "etl_receipts": receipts}[table])
    journal = tmp_path / "journal.jsonl"
    pending = {"state": "pending", "snapshot_before": before, "planned": 2, "batch": "test-batch", "files": ["a"], "prepare_id": "p"}
    writer._append(journal, pending)
    original = journal.read_bytes()
    import duckdb

    with duckdb.connect() as con:
        if fault is None:
            assert writer._reconcile_append_history(con, journal, pending, reviewed) == current
            assert journal.read_bytes().startswith(original)
            assert writer._lines(journal)[-1]["state"] == "abandoned"
        else:
            with pytest.raises(RuntimeError):
                writer._reconcile_append_history(con, journal, pending, reviewed)
            assert journal.read_bytes() == original


def test_pilot_checks_exact_prepared_values_before_writing(tmp_path, catalog, monkeypatch):
    store, plan = setup_plan(tmp_path, catalog)
    monkeypatch.setattr(run.maintenance, "run", lambda *a: {})
    with catalog() as con:
        subject = run.iceberg._read_snapshot(con, writer.COMMENT)
    receipts = run.iceberg.CatalogSnapshot("receipts", 41, 0)
    receipt_metadata = {"table-uuid": "receipts", "current-snapshot-id": 41, "current-schema-id": 0}
    monkeypatch.setattr(run.iceberg, "_receipt_metadata", lambda *a, **kw: receipt_metadata)
    args = arguments(tmp_path, plan)
    args.config["expected_pilot"] = {"comments": subject.__dict__, "receipts": receipts.__dict__,
                                     "fill": {"rows": 1, "sha256": "0" * 64}}
    with pytest.raises(ValueError, match="Prepared rows or attachment values differ"):
        run.run_group(args, store, "test")
    assert table(catalog)["B"]["attachments_json"] is None
    with catalog() as con:
        observed = run.pilot_fill_pin(con, args.workdir / "writer/fill/fill.parquet")
    # Reprepare in a fresh worker. The prepare nonce and filesystem location can change.
    args.workdir = tmp_path / "next-attempt"
    args.workdir.mkdir()
    args.config["expected_pilot"]["fill"] = observed
    receipt_metadata["current-snapshot-id"] += 1
    with pytest.raises(RuntimeError, match="Receipt snapshot differs"):
        run.run_group(args, store, "test")
    assert table(catalog)["B"]["attachments_json"] is None
    assert not list((args.workdir / "writer/fill").glob("write-journal-*.jsonl"))
    receipt_metadata["current-snapshot-id"] -= 1
    args.workdir = tmp_path / "approved-attempt"
    args.workdir.mkdir()
    run.run_group(args, store, "test")
    assert run.load(args.workdir / "result.json")["written"]["rows_changed"] == observed["rows"] == 1


@pytest.mark.parametrize(
    "bad_case",
    [
        "planned_zero",
        "table_uuid_drift",
        "schema_id_drift",
        "missing_before_in_log",
        "expired_before_snapshot",
        "forked_parent",
        "zero_row_append",
        "replace_with_deleted",
        "last_sequence_mismatch",
        "malformed_reviewed",
    ],
)
def test_reconcile_append_history_additional_guards(tmp_path, monkeypatch, bad_case):
    before = {"table_uuid": "comments-id", "snapshot_id": 1, "schema_id": 1}
    current = {**before, "snapshot_id": 3}
    receipt = {"table_uuid": "receipts-id", "snapshot_id": 40, "schema_id": 0}
    totals = {"total-data-files": 10, "total-records": 100, "total-delete-files": 2, "total-position-deletes": 5}
    grown = {**totals, "total-data-files": 11, "total-records": 103}
    added = {**grown, "operation": "append", "added-data-files": 1, "added-records": 3}
    rewritten = {**grown, "operation": "replace", "manifests-replaced": 2}
    snaps = [
        {"snapshot-id": 1, "sequence-number": 10, "summary": totals},
        {"snapshot-id": 2, "sequence-number": 11, "parent-snapshot-id": 1, "summary": added},
        {"snapshot-id": 3, "sequence-number": 12, "parent-snapshot-id": 2, "summary": rewritten},
    ]
    reviewed = {"comments": current, "receipts": receipt, "batch": "test-batch"}
    history = [{"snapshot-id": i} for i in (1, 2, 3)]
    last_seq = 12
    pending = {"state": "pending", "snapshot_before": before, "planned": 2, "batch": "test-batch", "files": ["a"], "prepare_id": "p"}
    if bad_case == "planned_zero":
        pending["planned"] = 0
    elif bad_case == "table_uuid_drift":
        before["table_uuid"] = "other-id"
    elif bad_case == "schema_id_drift":
        before["schema_id"] = 0
    elif bad_case == "missing_before_in_log":
        history = [{"snapshot-id": 2}, {"snapshot-id": 3}]
    elif bad_case == "expired_before_snapshot":
        snaps = snaps[1:]
    elif bad_case == "forked_parent":
        snaps[2]["parent-snapshot-id"] = 1
    elif bad_case == "zero_row_append":
        added["added-records"] = 0
        grown["total-records"] = 100
    elif bad_case == "replace_with_deleted":
        rewritten["deleted-records"] = 0
    elif bad_case == "last_sequence_mismatch":
        last_seq = 13
    elif bad_case == "malformed_reviewed":
        reviewed = {"batch": "test-batch"}
    comments = {
        "table-uuid": current["table_uuid"], "current-schema-id": current["schema_id"], "current-snapshot-id": 3,
        "last-sequence-number": last_seq, "snapshots": snaps, "snapshot-log": history,
    }
    receipts = {"table-uuid": "receipts-id", "current-schema-id": 0, "current-snapshot-id": 40}
    monkeypatch.setattr(run.iceberg, "_catalog_metadata", lambda con, namespace, table:
                        {"comments": comments, "etl_receipts": receipts}[table])
    journal = tmp_path / "journal.jsonl"
    writer._append(journal, pending)
    original = journal.read_bytes()
    import duckdb

    with duckdb.connect() as con:
        with pytest.raises(RuntimeError):
            writer._reconcile_append_history(con, journal, pending, reviewed)
        assert journal.read_bytes() == original


def test_reconcile_pending_with_reviewed_history_end_to_end_and_direct_limits(tmp_path, catalog, monkeypatch):
    """End-to-end reconcile_pending(..., reviewed_history=...) appends abandoned and direct writer calls apply resources."""
    from spicy_regs.duckdb_settings import ExportResources

    with pytest.raises(ValueError, match="max_spill"):
        with etl_bulk.bulk_limits(threads=1, memory_limit="1GB", max_spill=" "):
            pass

    observed_limits: list[etl_bulk.BulkLimits | None] = []
    from spicy_regs.sources import regulatory_catalog as native
    real_processing = native.processing_table

    def spy_processing(*args, **kwargs):
        observed_limits.append(etl_bulk._limits.get())
        return real_processing(*args, **kwargs)

    monkeypatch.setattr(native, "processing_table", spy_processing)
    seed(catalog, [row("A", agency="EPA")])
    reads(tmp_path, [{"key": "a", "comment_id": "A", "attachments_json": LISTED}])
    res = ExportResources(memory="2GB", threads=2, max_spill="1GB")
    observed_limits.clear()
    with catalog() as con:
        writer.prepare(tmp_path, con=con, resources=res)
        written = writer.write(tmp_path, con=con, resources=res)
        assert written["rows_changed"] == 1
        verified_line = [ln for ln in writer._lines(next((tmp_path / "fill").glob("write-journal-*.jsonl")))
                         if ln["state"] == "verified"][-1]
        writer.undo(tmp_path, verified_line["batch"], expected_snapshot=verified_line["snapshot_after"]["snapshot_id"],
                    resources=res, con=con)
    assert len(observed_limits) >= 3
    assert observed_limits == [etl_bulk.BulkLimits(2, "2GB", False, "1GB")] * len(observed_limits)

    # Now test reconcile_pending(..., reviewed_history=...) end-to-end via mocked catalog metadata.
    out = writer.fill_dir(tmp_path)
    jpath = next(out.glob("write-journal-*.jsonl"))
    prepare_json = json.loads((out / "prepare.json").read_text())
    pre = out / "preimage" / "pending-pre.parquet"
    pre.write_bytes(b"preimage-bytes")
    before = {"table_uuid": "comments-id", "snapshot_id": 1, "schema_id": 1}
    current = {**before, "snapshot_id": 2}
    pending = {"state": "pending", "batch": "p-batch", "files": ["EPA"], "prepare_id": prepare_json["prepare_id"],
               "planned": 1, "snapshot_before": before, "preimage": str(pre), "preimage_sha256": run.digest(pre)}
    writer._append(jpath, pending)
    receipt = out / "recovery.json"
    receipt.write_text(json.dumps({
        "files": {
            "prepare.json": {"sha256": run.digest(out / "prepare.json"), "bytes": (out / "prepare.json").stat().st_size},
            jpath.name: {"sha256": run.digest(jpath), "bytes": jpath.stat().st_size},
            "preimage/pending-pre.parquet": {"sha256": pending["preimage_sha256"], "bytes": pre.stat().st_size},
        }
    }))
    reviewed = {"comments": current, "receipts": {"table_uuid": "r-id", "snapshot_id": 9, "schema_id": 0}, "batch": "p-batch"}
    totals = {"total-data-files": 1, "total-records": 1, "total-delete-files": 0, "total-position-deletes": 0}
    comments_meta = {
        "table-uuid": "comments-id", "current-schema-id": 1, "current-snapshot-id": 2, "last-sequence-number": 2,
        "snapshot-log": [{"snapshot-id": 1}, {"snapshot-id": 2}],
        "snapshots": [
            {"snapshot-id": 1, "sequence-number": 1, "summary": totals},
            {"snapshot-id": 2, "sequence-number": 2, "parent-snapshot-id": 1,
             "summary": {**totals, "operation": "append", "added-data-files": 1, "added-records": 2,
                         "total-data-files": 2, "total-records": 3}},
        ],
    }
    receipts_meta = {"table-uuid": "r-id", "current-schema-id": 0, "current-snapshot-id": 9}
    monkeypatch.setattr(writer.iceberg, "_catalog_metadata", lambda con, ns, tbl:
                        {"comments": comments_meta, "etl_receipts": receipts_meta}[tbl])
    with catalog() as con:
        outcome = writer.reconcile_pending(
            tmp_path, reviewed_history=reviewed, receipt_path=receipt, receipt_sha256=run.digest(receipt),
            resources=res, con=con,
        )
    assert outcome["outcome"] == "abandoned"
    assert outcome["snapshot_after"] == current
    assert writer._lines(jpath)[-1]["state"] == "abandoned"
