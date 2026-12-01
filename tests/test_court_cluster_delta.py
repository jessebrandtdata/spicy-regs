"""A bounded additive search precedes all full-prior processing."""

from datetime import UTC, date, datetime
from contextlib import nullcontext
from functools import partial
import hashlib
import importlib
import json

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import LocalMemberSource, canonical_json_bytes, iter_member_descriptors
from spicy_docs.sources.courtlistener.search import OPINION_STATUSES, CourtListenerTraversalBudget, search_url

from spicy_regs import court_bulk
from spicy_regs.court_subjects import SUBJECT_SCHEMAS, normalize_court_row
from spicy_regs.generations import build_generation, verify_generation
from spicy_regs.native_types import described_schema
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import courtlistener, courtlistener_resume, publication

delta = importlib.import_module("spicy_regs.transforms.catch_up_court_opinion_clusters")


def digest(path):
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def selected(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICY_REGS_DISK_FLOOR_GIB", "0")
    monkeypatch.setattr(courtlistener, "MIN_REQUEST_INTERVAL_SECONDS", 0)
    from spicy_regs.transforms.build_court_opinion_clusters import _SCHEMA

    rows = [
        {
            "cluster_id": "2",
            "case_name": "prior literal \\u001f",
            "attorneys": [None, "", "one"],
            "date_created": "2026-06-30T08:00:00Z",
            "ingest_source": "bulk",
        },
        {"cluster_id": "1", "case_name": "older", "date_filed": "2025-01-01"},
        {"cluster_id": "3", "citation_count": "unsupported"},
    ]
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    staged = source_dir / "staged.parquet"
    pq.write_table(pa.Table.from_pylist(
        [{name: row.get(name) for name in _SCHEMA.names} for row in rows], schema=_SCHEMA), staged)
    subject = source_dir / delta.OUTPUT
    court_bulk.write_table(
        delta.DATASET, staged, subject, constants={}, exceptions=source_dir / "exceptions.parquet",
        attempt=partial(normalize_court_row, delta.DATASET),
    )
    prior = tmp_path / "prior"
    artifact = build_generation(
        prior, family=delta.FAMILY, files=[subject], expected_keys=[delta.OUTPUT],
        schemas={delta.DATASET: described_schema(SUBJECT_SCHEMAS[delta.DATASET])},
    )
    members = iter_member_descriptors(artifact, LocalMemberSource(prior))
    snapshot = publication.empty_index()
    snapshot["families"][delta.FAMILY] = publication.generation_entry(artifact, members)
    work = tmp_path / "work"
    evidence = CaptureEvidence(work, delta.FAMILY)
    evidence.inherit_pinned_root(snapshot, canonical_json_bytes(artifact.root))
    edition = tmp_path / "edition.json"
    edition.write_text(json.dumps({"source_edition": "2026-06-30", "prior": artifact.pin.artifact_digest}))
    courts = tmp_path / "courts.csv"
    courts.write_text("id,jurisdiction\nca9,F\n")
    # Only the already maintained parser is replaced here; this fixture's tiny
    # courts bytes remain pinned, and the caller must select their edition.
    monkeypatch.setattr(delta, "court_jurisdictions", lambda **kwargs: {"ca9": "F"})
    kwargs = dict(
        prior_directory=prior,
        expected_prior=artifact.pin.artifact_digest,
        source_edition=date(2026, 6, 30),
        source_edition_evidence=edition,
        source_edition_sha256=digest(edition),
        courts_local_file=courts,
        courts_sha256=digest(courts),
        search_through=6,
        search_budget=CourtListenerTraversalBudget(2, 0),
        evidence=evidence,
    )
    return work, kwargs


def usage(*windows):
    """A CourtListener api-usage body; the default is an idle account at the documented free limits."""
    windows = windows or (("5/min", 5, 60), ("50/hour", 50, 3600), ("125/day", 125, 86400))
    rows = [{"scope": "api_usage", "rate": "10/min", "used": 0, "limit": 10, "remaining": 10,
             "window_seconds": 60, "reset_at": None, "blocked": False}]
    for rate, remaining, seconds in windows:
        limit = int(rate.split("/")[0])
        rows.append({"scope": "user", "rate": rate, "used": limit - remaining, "limit": limit,
                     "remaining": remaining, "window_seconds": seconds,
                     "reset_at": None if remaining == limit else "2026-11-08T15:03:52.762401+00:00",
                     "blocked": limit == 0})
    return {"current_usage": rows, "historical_usage": {"total": 0}, "membership": None}


def serving_usage(handle, body=None, reads=None):
    """Answer the continuation's usage read; ``handle`` sees only Search requests."""
    def serve(request):
        if str(request.url) == courtlistener_resume.USAGE_URL:
            if reads is not None:
                reads.append(request)
            return httpx.Response(200, json=usage() if body is None else body)
        return handle(request)
    return httpx.MockTransport(serve)


def transport(monkeypatch, *pages, usage_body=None, reads=None):
    queued = iter(pages)
    calls = []

    def handle(request):
        calls.append(request)
        response = next(queued)
        return httpx.Response(
            response if isinstance(response, int) else 200,
            json=response if isinstance(response, dict) else {"detail": "refused"},
        )

    # SpicyDocs 0.66.6 refuses keyless live search; the catch-up requires the token before any work.
    monkeypatch.setenv("COURTLISTENER_API_TOKEN", "fixture-token")
    monkeypatch.setattr(
        delta,
        "CourtListenerOpinionSearchReader",
        lambda **kwargs: courtlistener.CourtListenerOpinionSearchReader(
            transport=serving_usage(handle, usage_body, reads), api_token="fixture-token", **kwargs
        ),
    )
    return calls


def page(ids, *, total=None, next_url=None):
    return {
        "count": len(ids) if total is None else total,
        "next": next_url,
        "previous": None,
        "results": [{"cluster_id": identity, "court_id": "ca9", "caseName": "new", "attorney": []} for identity in ids],
    }


def test_disjoint_append_preserves_prior_values_and_ordinary_admission(selected, monkeypatch):
    work, kwargs = selected
    prior = kwargs["prior_directory"]
    original = (prior / delta.OUTPUT).read_bytes()
    assert not (prior / "etl_receipts.parquet").exists()
    old_rows = pq.read_table(prior / delta.OUTPUT).to_pylist()
    calls = transport(monkeypatch, page([6, 4]))  # Search order is filing date, not cluster ID.
    monkeypatch.setattr(
        "spicy_regs.court_receipts.restore_processing_input",
        lambda *args, **kwargs: pytest.fail("Native append must not restore the prior"),
    )
    result = delta.catch_up_court_opinion_clusters(work, **kwargs)
    assert pq.read_table(result).to_pylist()[: len(old_rows)] == old_rows
    assert pq.read_table(result)["cluster_id"].to_pylist() == ["2", "1", "6", "4"]
    assert pq.read_table(result)["ingest_source"].to_pylist() == ["bulk", None, "search", "search"]
    captures = [json.loads(line) for line in (kwargs["evidence"].artifact_dir / "journal.jsonl").read_text().splitlines()]
    [capture] = [event for event in captures if event.get("stage") == "courtlistener-response"
                 and event.get("response_complete")]
    assert pq.read_table(result)["source_sha256"].to_pylist() == [None, None, capture["sha256"], capture["sha256"]]
    assert not (result.parent / "etl_receipts.parquet").exists()
    assert (prior / delta.OUTPUT).read_bytes() == original
    assert calls[0].url.params["q"] == "cluster_id:[3 TO 6]"
    assert not (work / delta.OUTPUT).exists()  # No public local selection before admission.
    generation = work / "generation"
    build_generation(
        generation,
        family=delta.FAMILY,
        files=[result],
        expected_keys=[delta.OUTPUT],
        schemas={delta.DATASET: described_schema(SUBJECT_SCHEMAS[delta.DATASET])},
        read_snapshot=kwargs["evidence"].read_snapshot,
        inputs=kwargs["evidence"].inputs(),
    )
    verified = verify_generation(generation)
    assert verified.root["spec"]["tables"][delta.OUTPUT]["rows"] == 4
    assert "etlReceipts" not in verified.root["spec"]


@pytest.mark.parametrize("failure", ["http", "budget", "range"])
def test_incomplete_search_refuses_before_conversion_or_prior_copy(selected, monkeypatch, failure):
    work, kwargs = selected
    kwargs["search_budget"] = CourtListenerTraversalBudget(1, 0)
    next_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES) + "&cursor=next"  # a continuation keeps its selection
    calls = transport(
        monkeypatch,
        429 if failure == "http" else page([7]) if failure == "range" else page([4], total=2, next_url=next_url),
    )
    monkeypatch.setattr(delta.court_bulk, "write_table", lambda *args, **kwargs: pytest.fail("Source must complete first"))
    monkeypatch.setattr(delta, "_append_native", lambda *args, **kwargs: pytest.fail("Source must complete first"))
    with pytest.raises((ValueError, httpx.HTTPError)):
        delta.catch_up_court_opinion_clusters(work, **kwargs)
    assert len(calls) == 1
    assert not list(work.glob(".clusters-delta-*.parquet"))
    events = [json.loads(line) for line in (kwargs["evidence"].artifact_dir / "journal.jsonl").read_text().splitlines()]
    assert any(event["event"] == "refusal" for event in events)


@pytest.mark.parametrize("pin", ["expected_prior", "source_edition_sha256", "courts_sha256"])
def test_wrong_input_pins_refuse_before_search(selected, monkeypatch, pin):
    work, kwargs = selected
    kwargs[pin] = "sha256:" + "0" * 64
    calls = transport(monkeypatch, page([4]))
    with pytest.raises(ValueError, match="differs|differ"):
        delta.catch_up_court_opinion_clusters(work, **kwargs)
    assert calls == []


def test_overlap_is_refused_without_replacing_prior(selected, tmp_path):
    _, kwargs = selected
    prior = kwargs["prior_directory"] / delta.OUTPUT
    original = prior.read_bytes()
    fresh = tmp_path / "overlap.parquet"
    pq.write_table(pq.read_table(prior).slice(0, 1), fresh)
    with pytest.raises(ValueError, match="overlaps"):
        delta._append_native(prior, fresh, tmp_path / "combined.parquet", guard=lambda: None)
    assert prior.read_bytes() == original


def test_append_adds_null_link_to_exact_earlier_native_rows(selected, tmp_path):
    _, kwargs = selected
    earlier = tmp_path / "before-link.parquet"
    current = pq.read_table(kwargs["prior_directory"] / delta.OUTPUT)
    pq.write_table(current.drop_columns(["source_sha256"]), earlier)
    source = "sha256:" + "b" * 64
    fresh = tmp_path / "delta.parquet"
    pq.write_table(pa.Table.from_pylist(
        [{"cluster_id": "50", "source_sha256": source}], schema=SUBJECT_SCHEMAS[delta.DATASET],
    ), fresh)
    added = tmp_path / "combined.parquet"
    delta._append_native(earlier, fresh, added, guard=lambda: None)
    result = pq.read_table(added)
    assert result.slice(0, current.num_rows).equals(current)
    assert result["source_sha256"].to_pylist() == [None] * current.num_rows + [source]


@pytest.mark.parametrize("member", ["subject", "edition"])
def test_input_mutation_during_search_refuses_before_conversion(selected, monkeypatch, member):
    work, kwargs = selected
    monkeypatch.setenv("COURTLISTENER_API_TOKEN", "fixture-token")
    target = {
        "subject": kwargs["prior_directory"] / delta.OUTPUT,
        "edition": kwargs["source_edition_evidence"],
    }[member]

    def changed(self):
        yield {"cluster_id": 4}
        target.write_bytes(target.read_bytes() + b"changed")

    monkeypatch.setattr(delta.CourtListenerOpinionSearchReader, "iter_records", changed)
    monkeypatch.setattr(
        delta.court_bulk, "write_table", lambda *args, **kwargs: pytest.fail("Changed input must refuse before conversion")
    )
    with pytest.raises(ValueError, match="changed"):
        delta.catch_up_court_opinion_clusters(work, **kwargs)
    assert not list(work.glob(".clusters-delta-*.parquet"))


def test_catch_up_requires_token_before_reading_its_prior(selected, monkeypatch):
    """SpicyDocs 0.66.6 refuses keyless live search; the weekly catch-up says so before any work."""
    work, kwargs = selected
    monkeypatch.delenv("COURTLISTENER_API_TOKEN", raising=False)
    monkeypatch.setattr(delta.publication, "table_owner", lambda *_: pytest.fail("prior read before the token check"))
    with pytest.raises(courtlistener.CourtListenerError, match="requires COURTLISTENER_API_TOKEN"):
        delta.catch_up_court_opinion_clusters(work, **kwargs)


@pytest.fixture
def local_cli(selected, tmp_path, monkeypatch):
    """Exercise the real console app and generation admission; replace only remote inputs."""
    from spicy_regs.pipelines.rollups.court_opinion_clusters import app

    work, kwargs = selected
    snapshot = kwargs["evidence"].read_snapshot
    artifact = verify_generation(kwargs["prior_directory"])
    monkeypatch.setenv("R2_PUBLIC_URL", "https://fixture.invalid")
    monkeypatch.setenv("COURTLISTENER_API_TOKEN", "fixture-token")
    monkeypatch.setattr(publication, "snapshot", lambda _: nullcontext(snapshot))
    monkeypatch.setattr(publication, "load_family_root", lambda *args: (canonical_json_bytes(artifact.root), artifact.root))
    monkeypatch.setattr("dotenv.load_dotenv", lambda: None)
    retained = tmp_path / "retained-search"
    options = {key: value for key, value in kwargs.items() if key not in {"search_budget", "evidence"}}
    options.update(output_dir=work, retained_search_directory=retained, max_requests=2, max_wait_seconds=0)

    def run(**changes):
        arguments = ["catch-up"]
        for key, value in (options | changes).items():
            arguments.extend(["--" + key.replace("_", "-"), str(value)])
        try:
            app(arguments)
        except SystemExit as error:
            assert error.code == 0

    return run, retained, work, kwargs


@pytest.mark.parametrize("option", ["output_dir", "retained_search_directory"])
@pytest.mark.parametrize("nested", [False, True], ids=["prior", "inside-prior"])
def test_catch_up_preserves_prior_when_writable_directory_aliases_it(local_cli, monkeypatch, tmp_path, option, nested):
    run, _, _, options = local_cli
    prior = options["prior_directory"]
    alias = tmp_path / "prior-alias"
    alias.symlink_to(prior, target_is_directory=True)
    calls = transport(monkeypatch, 503)
    with pytest.raises(ValueError, match="outside the selected prior"):
        run(**{option: alias / "new-child" if nested else alias})
    assert not calls
    assert verify_generation(prior).pin.artifact_digest == options["expected_prior"]


@pytest.mark.parametrize("child", ["source-evidence", ".builds", "generation-inputs/court-opinion-clusters"])
def test_catch_up_refuses_when_an_output_child_points_to_the_prior(local_cli, monkeypatch, child):
    run, _, work, kwargs = local_cli
    prior = kwargs["prior_directory"]
    output = work / "aliased-output"
    target = output / child
    target.parent.mkdir(parents=True, exist_ok=True)
    target.symlink_to(prior, target_is_directory=True)
    calls = transport(monkeypatch, page([4]))

    with pytest.raises(ValueError, match="output must be outside the selected prior"):
        run(output_dir=output)

    assert not calls
    assert verify_generation(prior).pin.artifact_digest == kwargs["expected_prior"]


@pytest.mark.parametrize("lost", ["checkpoint", "selection", "both", "page-record"])
def test_catch_up_refuses_when_a_retained_control_is_lost(local_cli, monkeypatch, lost):
    run, retained, work, kwargs = local_cli
    next_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES) + "&cursor=next"
    transport(monkeypatch, page([4], total=2, next_url=next_url), 429)
    with pytest.raises(ValueError, match="incomplete"):
        run()
    checkpoint = retained / "checkpoint.json"
    if lost == "page-record":
        checkpoint.write_bytes(checkpoint.read_bytes().splitlines(keepends=True)[0])
    if lost in {"checkpoint", "both"}:
        checkpoint.unlink()
    if lost in {"selection", "both"}:
        (retained / "selection.json").unlink()
    remaining = {path: path.read_bytes() for path in retained.rglob("*") if path.is_file()}
    calls = transport(monkeypatch, page([4]))

    with pytest.raises(ValueError, match="controls are missing|captures outside its checkpoint"):
        run()

    assert not calls
    assert {path: path.read_bytes() for path in retained.rglob("*") if path.is_file()} == remaining
    assert verify_generation(kwargs["prior_directory"]).pin.artifact_digest == kwargs["expected_prior"]
    assert not (work / "generations").exists()


def test_catch_up_can_resume_an_initialization_interrupted_before_the_journal(local_cli, monkeypatch):
    from spicy_docs.transport import resume

    run, retained, _, _ = local_cli
    calls = transport(monkeypatch, page([4]))

    def interrupted(*args, **kwargs):
        raise OSError("interrupted before writing the checkpoint header")

    with monkeypatch.context() as patch:
        patch.setattr(resume, "TraversalCheckpoint", interrupted)
        with pytest.raises(OSError, match="interrupted before writing"):
            run()
    assert (retained / "selection.json").is_file()
    assert not (retained / "checkpoint.json").exists()
    assert not calls

    run()

    assert len(calls) == 1


def test_normal_cli_retains_interruption_and_resumes_only_missing_page(local_cli, monkeypatch, tmp_path):
    from types import SimpleNamespace
    from spicy_docs.transport import capture

    run, retained, work, kwargs = local_cli
    clock, sleeps = [0.0], []

    def sleep(delay):
        sleeps.append(delay)
        clock[0] += delay

    monkeypatch.setattr(capture, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep))
    monkeypatch.setattr(courtlistener, "MIN_REQUEST_INTERVAL_SECONDS", 12)
    first_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES)
    next_url = first_url + "&cursor=next"
    original_subject = (kwargs["prior_directory"] / delta.OUTPUT).read_bytes()
    calls = transport(monkeypatch, page([4], total=2, next_url=next_url), 429)
    with pytest.raises(ValueError, match="incomplete"):
        run(max_wait_seconds=30)
    assert len(calls) == 2
    assert sleeps == [12]
    assert not (work / "generations").exists()
    records = [json.loads(line) for line in (retained / "checkpoint.json").read_text().splitlines()]
    first = next(record["page"] for record in records if "page" in record)
    assert first["next_url"] == next_url
    assert (retained / "captures" / "sha256" / first["sha256"][7:]).is_file()
    assert not any(record.get("complete") for record in records)

    calls = transport(monkeypatch, page([6], total=2))
    run(max_wait_seconds=30)
    assert [str(request.url) for request in calls] == [next_url]
    assert sleeps == [12]  # Retained prefix is replayed without live pacing.
    records = [json.loads(line) for line in (retained / "checkpoint.json").read_text().splitlines()]
    assert next(record["page"] for record in records if "page" in record) == first
    assert any(record.get("complete") for record in records)
    (generation,) = (work / "generations").iterdir()
    rows = pq.read_table(generation / delta.OUTPUT).to_pylist()
    assert [row["cluster_id"] for row in rows] == ["2", "1", "4", "6"]
    assert not (generation / "etl_receipts.parquet").exists()
    assert (kwargs["prior_directory"] / delta.OUTPUT).read_bytes() == original_subject
    replay = [json.loads(line) for path in (work / "source-evidence").glob("*/artifact/journal.jsonl")
              for line in path.read_text().splitlines() if 'courtlistener-replayed-response' in line]
    assert len(replay) == 1 and replay[0]["observed_at"] == first["observed_at"]

    # An independent clean invocation produces exactly the same native values.
    calls = transport(monkeypatch, page([4], total=2, next_url=next_url), page([6], total=2))
    clean = tmp_path / "clean"
    run(output_dir=clean, retained_search_directory=tmp_path / "clean-search", max_wait_seconds=30)
    (clean_generation,) = (clean / "generations").iterdir()
    assert len(calls) == 2
    assert sleeps == [12, 12]
    assert pq.read_table(clean_generation / delta.OUTPUT).to_pylist() == rows


@pytest.mark.parametrize("change", ["parent", "edition", "query", "status", "missing", "corrupt"])
def test_normal_cli_changed_selection_or_capture_refuses_before_live_or_append(local_cli, monkeypatch, change):
    run, retained, work, kwargs = local_cli
    prior_bytes = {delta.OUTPUT: (kwargs["prior_directory"] / delta.OUTPUT).read_bytes()}
    next_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES) + "&cursor=next"
    transport(monkeypatch, page([4], total=2, next_url=next_url), 429)
    with pytest.raises(ValueError, match="incomplete"):
        run()
    changes = {}
    if change == "parent":
        changes["expected_prior"] = "sha256:" + "0" * 64
    elif change == "edition":
        changes["source_edition"] = "2026-09-30"
    elif change == "query":
        changes["search_through"] = 7
    elif change == "status":
        monkeypatch.setattr("spicy_docs.sources.courtlistener.search.OPINION_STATUSES", ("Published",))
    else:
        (body,) = (retained / "captures" / "sha256").iterdir()
        if change == "missing":
            body.unlink()
        else:
            body.write_bytes(b"changed")
    calls = transport(monkeypatch, page([6], total=2))
    monkeypatch.setattr(delta, "_append_native", lambda *a, **k: pytest.fail("Refused source cannot copy prior"))
    monkeypatch.setattr(delta.court_bulk, "write_table", lambda *a, **k: pytest.fail("Refused source cannot convert delta"))
    with pytest.raises((ValueError, FileNotFoundError)):
        run(**changes)
    assert calls == [] and not (work / "generations").exists()
    assert all((kwargs["prior_directory"] / name).read_bytes() == value for name, value in prior_bytes.items())


def test_normal_cli_keeps_saved_retry_after_before_live_dispatch(local_cli, monkeypatch):
    from datetime import UTC, datetime, timedelta
    from spicy_regs.sources import courtlistener_resume

    run, retained, work, _ = local_cli
    clock = [datetime(2026, 10, 19, 12, tzinfo=UTC)]
    monkeypatch.setattr(courtlistener_resume, "_now", lambda: clock[0])
    calls = []
    responses = iter([
        httpx.Response(429, headers={"Retry-After": "60"}, json={"detail": "throttled"}),
        httpx.Response(200, json=page([4])),
    ])

    def handle(request):
        calls.append(request)
        clock[0] += timedelta(seconds=7)  # Response latency must not shorten Retry-After.
        return next(responses)

    monkeypatch.setattr(delta, "CourtListenerOpinionSearchReader", lambda **kwargs:
                        courtlistener.CourtListenerOpinionSearchReader(
                            transport=serving_usage(handle), api_token="fixture-token", **kwargs))
    with pytest.raises(ValueError, match="incomplete"):
        run()
    saved = (retained / "not-before.json").read_bytes()
    assert json.loads(saved)["not_before"] == "2026-10-19T12:01:07+00:00"
    clock[0] = datetime(2026, 10, 19, 12, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="deadline has not elapsed"):
        run()
    assert len(calls) == 1 and not (work / "generations").exists()
    assert (retained / "not-before.json").read_bytes() == saved
    clock[0] += timedelta(seconds=7)
    run()
    assert len(calls) == 2


def test_normal_cli_does_not_checkpoint_invalid_page_or_share_live_checkpoint(local_cli, monkeypatch):
    import fcntl

    run, retained, work, _ = local_cli
    calls = transport(monkeypatch, page([4, 4]))
    with pytest.raises(ValueError, match="repeated identity"):
        run()
    assert len(calls) == 1
    records = [json.loads(line) for line in (retained / "checkpoint.json").read_text().splitlines()]
    assert not any("page" in record for record in records)
    calls = transport(monkeypatch, page([4]))
    with (retained / "run.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ValueError, match="already in use"):
            run()
    assert not calls and not (work / "generations").exists()


@pytest.mark.parametrize("fault", ["duplicate", "range", "count", "foreign-cursor"])
def test_normal_cli_bad_resumed_membership_preserves_good_prefix(local_cli, monkeypatch, fault):
    run, retained, work, kwargs = local_cli
    next_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES) + "&cursor=next"
    original = {delta.OUTPUT: (kwargs["prior_directory"] / delta.OUTPUT).read_bytes()}
    transport(monkeypatch, page([4], total=2, next_url=next_url), 429)
    with pytest.raises(ValueError, match="incomplete"):
        run()
    checkpoint = retained / "checkpoint.json"
    before = [record["page"] for line in checkpoint.read_text().splitlines()
              if "page" in (record := json.loads(line))]
    invalid = {
        "duplicate": page([4], total=2), "range": page([7], total=2), "count": page([6], total=3),
        "foreign-cursor": page([6], total=2, next_url="https://foreign.invalid/search/"),
    }[fault]
    calls = transport(monkeypatch, invalid)
    monkeypatch.setattr(delta.court_bulk, "write_table", lambda *a, **k: pytest.fail("Incomplete source cannot convert"))
    monkeypatch.setattr(delta, "_append_native", lambda *a, **k: pytest.fail("Incomplete source cannot append"))
    with pytest.raises(ValueError):
        run()
    after = [record["page"] for line in checkpoint.read_text().splitlines()
             if "page" in (record := json.loads(line))]
    assert after == before
    assert [str(request.url) for request in calls] == [next_url]
    assert all((kwargs["prior_directory"] / name).read_bytes() == value for name, value in original.items())
    assert not (work / "generations").exists()


def test_normal_cli_restarts_in_a_fresh_process_after_keyboard_interrupt(local_cli, tmp_path):
    """Only source/publication responses are fixtures; checkpoint and admission are real."""
    import os
    import subprocess
    import sys

    _, retained, work, kwargs = local_cli
    options = {key: str(value) for key, value in kwargs.items() if key not in {"search_budget", "evidence"}}
    options.update(output_dir=str(work), retained_search_directory=str(retained), max_requests="2", max_wait_seconds="0")
    first_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES)
    next_url = first_url + "&cursor=next"
    fixture = tmp_path / "process-input.json"
    fixture.write_text(json.dumps({"options": options, "snapshot": kwargs["evidence"].read_snapshot,
                                  "first_url": first_url, "next_url": next_url,
                                  "first": page([4], total=2, next_url=next_url), "last": page([6], total=2)}))
    program = '''
from contextlib import nullcontext
import importlib, json, sys
from pathlib import Path
import httpx
from rulespec_artifacts import canonical_json_bytes
from spicy_regs.generations import verify_generation
from spicy_regs.sources import courtlistener, publication
from spicy_regs.pipelines.rollups.court_opinion_clusters import app
import dotenv
fixture, phase, log = sys.argv[1:]
config = json.loads(Path(fixture).read_text())
delta = importlib.import_module("spicy_regs.transforms.catch_up_court_opinion_clusters")
snapshot = config["snapshot"]
artifact = verify_generation(Path(config["options"]["prior_directory"]))
publication.snapshot = lambda _: nullcontext(snapshot)
publication.load_family_root = lambda *args: (canonical_json_bytes(artifact.root), artifact.root)
dotenv.load_dotenv = lambda: None
delta.court_jurisdictions = lambda **kwargs: {"ca9": "F"}
courtlistener.MIN_REQUEST_INTERVAL_SECONDS = 0
def handle(request):
    if str(request.url).endswith("/api-usage/"):
        return httpx.Response(200, json={"current_usage": [{"scope": "user", "rate": "5/min", "used": 0, "limit": 5,
            "remaining": 5, "window_seconds": 60, "reset_at": None, "blocked": False}]})
    with Path(log).open("a") as output:
        output.write(str(request.url) + "\\n")
    if phase == "interrupt":
        if str(request.url) == config["next_url"]:
            raise KeyboardInterrupt()
        assert str(request.url) == config["first_url"]
        return httpx.Response(200, json=config["first"])
    assert str(request.url) == config["next_url"], "successful page requested again"
    return httpx.Response(200, json=config["last"])
original = courtlistener.CourtListenerOpinionSearchReader
delta.CourtListenerOpinionSearchReader = lambda **kwargs: original(transport=httpx.MockTransport(handle), **kwargs)
arguments = ["catch-up"]
for key, value in config["options"].items():
    arguments.extend(["--" + key.replace("_", "-"), value])
app(arguments)
'''
    env = {**os.environ, "COURTLISTENER_API_TOKEN": "fixture-token", "R2_PUBLIC_URL": "https://fixture.invalid"}
    prior_bytes = {delta.OUTPUT: (kwargs["prior_directory"] / delta.OUTPUT).read_bytes()}
    log = tmp_path / "requests.jsonl"
    interrupted = subprocess.run([sys.executable, "-B", "-c", program, str(fixture), "interrupt", str(log)],
                                 env=env, capture_output=True, text=True)
    assert interrupted.returncode == 130  # Cyclopts turns KeyboardInterrupt into this process exit.
    assert not (work / "generations").exists()
    prefix = [json.loads(line)["page"] for line in (retained / "checkpoint.json").read_text().splitlines()
              if '"page"' in line]
    assert len(prefix) == 1
    resumed = subprocess.run([sys.executable, "-B", "-c", program, str(fixture), "resume", str(log)],
                             env=env, capture_output=True, text=True)
    assert resumed.returncode == 0, resumed.stderr
    assert log.read_text().splitlines() == [first_url, next_url, next_url]
    (generation,) = (work / "generations").iterdir()
    assert pq.read_table(generation / delta.OUTPUT)["cluster_id"].to_pylist() == ["2", "1", "4", "6"]
    assert all((kwargs["prior_directory"] / name).read_bytes() == value for name, value in prior_bytes.items())
    records = [json.loads(line) for line in (retained / "checkpoint.json").read_text().splitlines()]
    assert next(record["page"] for record in records if "page" in record) == prefix[0]
    assert any(record.get("complete") for record in records)


@pytest.mark.parametrize(("windows", "reason"), [
    ((("5/min", 5, 60), ("50/hour", 0, 3600), ("125/day", 70, 86400)), "50/hour quota is exhausted until 2026-11-08"),
    ((("5/min", 5, 60), ("50/hour", 50, 3600), ("125/day", 0, 86400)), "125/day quota is exhausted"),
    ((("0/day", 0, 86400),), "account is blocked"),
])
def test_quota_defers_when_any_simultaneous_window_cannot_take_a_request(windows, reason):
    body = json.dumps(usage(*windows)).encode()
    with pytest.raises(ValueError, match=reason):
        courtlistener_resume.fit_quota(body, 50, request_interval=12)


@pytest.mark.parametrize("body", [
    b"not json", b"{}", json.dumps({"current_usage": []}).encode(),
    json.dumps({"current_usage": usage()["current_usage"][:1]}).encode(),  # only the usage endpoint's own scope
    json.dumps({"current_usage": [{**usage()["current_usage"][1], "remaining": True}]}).encode(),
    json.dumps({"current_usage": [{**usage()["current_usage"][1], "window_seconds": 0}]}).encode(),
    json.dumps({"current_usage": [{**usage()["current_usage"][1], "reset_at": 7}]}).encode(),
    json.dumps({"current_usage": [{key: value for key, value in usage()["current_usage"][1].items()
                                   if key != "blocked"}]}).encode(),
])
def test_quota_defers_on_missing_or_malformed_usage(body):
    with pytest.raises(ValueError, match="usage response is unusable"):
        courtlistener_resume.fit_quota(body, 50, request_interval=12)


@pytest.mark.parametrize(("windows", "wanted", "interval", "expected"), [
    ((), 50, 12, 50),  # idle account; an unused window's null reset is not a block
    ((("5/min", 1, 60), ("50/hour", 50, 3600), ("125/day", 125, 86400)), 50, 12, 50),  # pacing refills the minute
    ((("5/min", 5, 60), ("50/hour", 30, 3600), ("125/day", 125, 86400)), 50, 12, 30),  # reset_at is one slot
    ((("5/min", 2, 60), ("50/hour", 4, 3600), ("125/day", 125, 86400)), 50, 12, 2),  # short run: minute caps too
    ((("5/min", 5, 60), ("50/hour", 50, 3600), ("125/day", 9, 86400)), 3, 12, 3),
    ((("5/min", 3, 60), ("50/hour", 50, 3600), ("125/day", 125, 86400)), 50, 0, 3),  # unpaced: every window caps
])
def test_quota_sizes_live_attempts_to_windows_that_cannot_refill(windows, wanted, interval, expected):
    live, observed = courtlistener_resume.fit_quota(json.dumps(usage(*windows)).encode(), wanted,
                                                    request_interval=interval)
    assert live == expected
    assert all(window.keys() == {"rate", "used", "limit", "remaining", "window_seconds", "reset_at", "blocked"}
               for window in observed)


DAY_SPENT = (("5/min", 5, 60), ("50/hour", 50, 3600))
NOON = datetime(2026, 11, 8, 12, tzinfo=UTC)
SOON = datetime(2026, 11, 8, 15, tzinfo=UTC)  # 3 min 52.762401 s before the helper's reset_at
RESET = datetime(2026, 11, 8, 15, 3, 52, 762401, tzinfo=UTC)


@pytest.mark.parametrize(("windows", "now", "expected"), [
    ((), NOON, (105, None)),  # an idle account
    ((*DAY_SPENT, ("125/day", 112, 86400)), NOON, (105, None)),  # room for 105 and the docket job's 7
    ((*DAY_SPENT, ("125/day", 13, 86400)), SOON, (105, RESET)),  # yesterday's run is leaving: keep step with it
    ((*DAY_SPENT, ("125/day", 0, 86400)), SOON, (105, RESET)),
    ((*DAY_SPENT, ("125/day", 13, 86400)), NOON, (6, None)),  # spent at another hour: what is free, less 7
    ((*DAY_SPENT, ("125/day", 5, 86400)), NOON, (0, None)),
    ((("5/min", 0, 60), ("50/hour", 0, 3600), ("125/day", 125, 86400)), NOON, (105, None)),  # shorter windows refill
])
def test_daily_allowance_follows_a_rolling_day(monkeypatch, windows, now, expected):
    monkeypatch.setattr(courtlistener_resume, "_now", lambda: now)
    allowed, not_before, observed = courtlistener_resume.daily_allowance(
        json.dumps(usage(*windows)).encode(), 105, request_interval=75.0, reserve=7, lock_step_seconds=5400.0)
    assert (allowed, not_before) == expected
    assert len(observed) == 3


def test_daily_allowance_refuses_a_blocked_account_instead_of_reporting_nothing_to_do():
    with pytest.raises(ValueError, match="account is blocked"):
        courtlistener_resume.daily_allowance(json.dumps(usage(("0/day", 0, 86400))).encode(), 105,
                                             request_interval=75.0, reserve=7, lock_step_seconds=5400.0)


EXHAUSTED_HOUR = usage(("5/min", 5, 60), ("50/hour", 0, 3600), ("125/day", 75, 86400))


def test_exhausted_quota_defers_a_fresh_catch_up_before_any_search(local_cli, monkeypatch):
    run, retained, work, _ = local_cli
    reads = []
    calls = transport(monkeypatch, page([4]), usage_body=EXHAUSTED_HOUR, reads=reads)
    with pytest.raises(ValueError, match="deferred before live Search: CourtListener 50/hour quota is exhausted"):
        run()
    assert len(reads) == 1 and not calls and not (work / "generations").exists()
    assert reads[0].headers["Authorization"] == "Token fixture-token"
    assert not any("page" in line for line in (retained / "checkpoint.json").read_text().splitlines())


def test_exhausted_quota_defers_continuation_and_keeps_checkpoint(local_cli, monkeypatch):
    run, retained, work, _ = local_cli
    next_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES) + "&cursor=next"
    transport(monkeypatch, page([4], total=2, next_url=next_url), 429)
    with pytest.raises(ValueError, match="incomplete"):
        run()
    checkpoint = (retained / "checkpoint.json").read_bytes()
    reads = []
    calls = transport(monkeypatch, page([6], total=2), usage_body=EXHAUSTED_HOUR, reads=reads)
    with pytest.raises(ValueError, match="quota is exhausted"):
        run()
    assert len(reads) == 1 and not calls
    assert (retained / "checkpoint.json").read_bytes() == checkpoint

    reads = []
    calls = transport(monkeypatch, page([6], total=2), reads=reads)
    run()
    assert len(reads) == 1 and [str(request.url) for request in calls] == [next_url]
    assert (work / "generations").exists()


def test_short_quota_shrinks_the_run_to_a_clean_checkpointed_stop(local_cli, monkeypatch):
    run, retained, work, _ = local_cli
    next_url = search_url(kind="o", q="cluster_id:[3 TO 6]", opinion_statuses=OPINION_STATUSES) + "&cursor=next"
    one_left = usage(("5/min", 5, 60), ("50/hour", 1, 3600), ("125/day", 75, 86400))
    calls = transport(monkeypatch, page([4], total=2, next_url=next_url), page([6], total=2), usage_body=one_left)
    with pytest.raises(ValueError, match="allocation is exhausted"):
        run(max_requests=5)
    assert len(calls) == 1  # The second page is never requested into an exhausted hour.
    events = [json.loads(line) for path in (work / "source-evidence").glob("*/artifact/journal.jsonl")
              for line in path.read_text().splitlines() if "quota-preflight" in line]
    assert [(event["requested_live"], event["allowed_live"]) for event in events] == [(5, 1)]

    reads = []
    calls = transport(monkeypatch, page([6], total=2), reads=reads)
    run(max_requests=5)
    assert len(reads) == 1 and [str(request.url) for request in calls] == [next_url]


def test_complete_replay_and_saved_retry_after_make_no_usage_read(local_cli, monkeypatch, tmp_path):
    from datetime import UTC, datetime
    from spicy_regs.sources import courtlistener_resume

    run, retained, work, _ = local_cli
    calls = transport(monkeypatch, page([4]))
    run()
    reads = []
    calls = transport(monkeypatch, reads=reads)
    run(output_dir=tmp_path / "replayed")
    assert not reads and not calls

    # A later 429 overrides the optimistic reading; its deadline refuses before another usage read.
    other = tmp_path / "other-search"
    monkeypatch.setattr(courtlistener_resume, "_now", lambda: datetime(2026, 11, 8, 12, tzinfo=UTC))
    reads = []

    def throttled(request):
        return httpx.Response(429, headers={"Retry-After": "600"}, json={"detail": "throttled"})

    monkeypatch.setattr(delta, "CourtListenerOpinionSearchReader", lambda **kwargs:
                        courtlistener.CourtListenerOpinionSearchReader(
                            transport=serving_usage(throttled, reads=reads), api_token="fixture-token", **kwargs))
    with pytest.raises(ValueError, match="incomplete"):
        run(output_dir=tmp_path / "throttled", retained_search_directory=other)
    assert len(reads) == 1 and (other / "not-before.json").exists()
    with pytest.raises(ValueError, match="deadline has not elapsed"):
        run(output_dir=tmp_path / "throttled-again", retained_search_directory=other)
    assert len(reads) == 1
