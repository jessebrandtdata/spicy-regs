"""Rulemaking receipt cutover, from stage output to the MCP relationship views."""

import gzip
from hashlib import sha256
import json
from pathlib import Path
import shutil
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import generation_retention, mcp_server, subject_catalog
from spicy_regs.data_dictionary import RULEMAKING_TABLES
from spicy_regs.etl_receipts import combine_receipts
from spicy_regs.ontology.common import RunContext
from spicy_regs.pipelines.rulemaking_dataset import RulemakingDatasetPipeline
from spicy_regs.sources import publication, r2
from spicy_regs.sources import cloudflare
from spicy_regs.transforms.regulations_receipts import policy
from tests.regulations_receipt_fixtures import write_held_dataset
from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS, TYPES
from tests.test_generation_mcp import connection_fixture
from tests.test_receipt_archive_pins import (
    RULEMAKING_MANIFEST,
    RULEMAKING_MANIFEST_SHA256,
    RULEMAKING_PREFIX,
    RULEMAKING_SNAPSHOT_ID,
)
from tests.test_rulemaking_publication_guard import Store, raw

DOCKET = "EPA-HQ-OAR-2020-0001"
RECEIPT_KEY = "etl_receipts.parquet"


def _source_tables(output_dir: Path) -> None:
    sources = {
        "dockets": {"docket_id": DOCKET, "agency_code": "EPA", "docket_type": "Rulemaking",
                    "title": "Air quality standards", "rin": "2060-AA01"},
        "documents": {"document_id": f"{DOCKET}-0001", "docket_id": DOCKET, "agency_code": "EPA",
                      "document_type": "Proposed Rule", "title": "Proposed air quality standards",
                      "posted_date": "2020-01-02", "modify_date": "2020-01-02", "comment_end_date": "2020-03-01"},
        "federal_register": {"document_number": "2020-00001", "publication_date": "2020-01-02",
                             "document_type": "Proposed Rule", "title": "Proposed air quality standards",
                             "docket_ids_json": json.dumps([DOCKET]), "comments_close_on": "2020-03-01",
                             "regulation_id_numbers_json": '["2060-AA01"]',
                             "cfr_references_json": '[{"title":40,"part":"60"}]', "agencies_json": "[]"},
        "unified_agenda": {"rin": "2060-AA01", "agenda_edition": "202010", "title": "Air quality standards",
                           "rule_stage": "Proposed Rule Stage", "priority_category": "Other Significant",
                           "legal_authority_json": '["5 U.S.C. 301"]', "cfr_references_json": '["40 CFR 60"]'},
        "fr_docket_links": {"document_number": "2020-00001", "publication_date": "2020-01-02",
                            "docket_id": DOCKET, "link_source": "printed"},
    }
    for name, row in sources.items():
        schema = pa.schema([(column, TYPES[kind]) for column, kind in SOURCE_COLUMNS[name]])
        pq.write_table(pa.Table.from_pylist([row], schema=schema), output_dir / f"{name}.parquet")


@pytest.fixture
def build_and_publish(tmp_path, monkeypatch):
    """Build against a receipted test snapshot with one known proceeding ID."""
    prior_dir = tmp_path / "prior"
    prior_dir.mkdir()
    _source_tables(prior_dir)
    pipeline = RulemakingDatasetPipeline(
        output_dir=tmp_path / "candidate", skip_upload=False,
        run_id="new-rulemaking", asserted_at="2020-12-01T00:00:00Z",
    )
    stages = pipeline._ordered_stages(pipeline.stages())
    context = RunContext.resolve(run_id="legacy-rulemaking", asserted_at=pipeline.asserted_at, prefix="test")
    # Seed an ID that would not be picked by a bootstrap.
    proceedings = pa.table({"proceeding_id": ["retained-proceeding-id"], "docket_ids_json": [json.dumps([DOCKET])]})
    pq.write_table(proceedings, prior_dir / "_proceedings_native_prior.parquet")
    for stage in stages[:-1]:
        stage.build(prior_dir, context)
    receipts = []
    for key in pipeline.published_outputs:
        name = Path(key).stem
        subject, receipt = write_held_dataset(name, prior_dir / key, tmp_path / name, generation_id=context.run_id)
        receipts.append(receipt)
        shutil.copyfile(subject, prior_dir / key)
    combined = combine_receipts(receipts, prior_dir / RECEIPT_KEY)
    receipt_bytes = combined.read_bytes()
    old_manifest, old_pointer, _ = pipeline._write_publication_files(
        prior_dir, context=context, stages=stages[:-1], input_snapshot={})
    prior = json.loads(old_manifest.read_bytes())
    pointer = json.loads(old_pointer.read_bytes())
    prefix = pointer["manifest_key"].removesuffix("/manifest.json")
    prior["artifacts"][RECEIPT_KEY] = {
        "remote_key": f"{prefix}/{RECEIPT_KEY}", "sha256": sha256(receipt_bytes).hexdigest(),
        "bytes": len(receipt_bytes), "rows": pq.ParquetFile(combined).metadata.num_rows, "visibility": "internal",
    }
    prior["etlReceipts"] = {
        "key": RECEIPT_KEY, "generationId": context.run_id,
        "policies": [policy(Path(key).stem).descriptor() for key in pipeline.published_outputs],
    }
    prior_bytes = raw(prior)
    store = Store()
    store.objects.update({
        publication.SNAPSHOT_POINTER: old_pointer.read_bytes(), pointer["manifest_key"]: prior_bytes,
        f"{prefix}/proceedings.parquet": (prior_dir / "proceedings.parquet").read_bytes(),
        f"{prefix}/{RECEIPT_KEY}": receipt_bytes,
    })
    pin = {
        "family": "rulemaking", "snapshotId": pointer["snapshot_id"],
        "manifestSha256": "sha256:" + sha256(prior_bytes).hexdigest(),
        "publishedAt": context.asserted_at, "receipts": f"{prefix}/{RECEIPT_KEY}",
    }
    def stage_sources(directory):
        for key in pipeline.source_inputs:
            shutil.copyfile(prior_dir / key, directory / key)
        monkeypatch.setattr(pipeline, "_selected_priors",
                            SimpleNamespace(selections={}, selected=SimpleNamespace(index=None)), raising=False)

    reads, uploads = [], []

    def download(key, destination):
        reads.append(key)
        destination.write_bytes(store.objects[key])
        return True

    def upload(path, *, remote_key):
        uploads.append(remote_key)
        store.objects[remote_key] = path.read_bytes()

    monkeypatch.setattr(pipeline, "_prime_sources", stage_sources)
    monkeypatch.setattr(r2, "download", download)
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "upload_file", upload)
    monkeypatch.setattr(cloudflare, "purge_urls", lambda _: None)
    for name in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT", "R2_PUBLIC_URL"):
        monkeypatch.setenv(name, "https://fixture.invalid")
    with monkeypatch.context() as archive:
        archive.setattr(generation_retention, "receipt_archive_pins", lambda: dict.fromkeys(RULEMAKING_TABLES, pin))
        pipeline.run()
    return pipeline, prior_dir, store, reads, uploads


def test_the_eight_retired_policies_pin_the_live_receipted_snapshot():
    assert set(RULEMAKING_TABLES) <= subject_catalog.retired_receipt_datasets()
    pins = generation_retention.receipt_archive_pins()
    assert {pins[name]["snapshotId"] for name in RULEMAKING_TABLES} == {RULEMAKING_SNAPSHOT_ID}
    assert {pins[name]["manifestSha256"] for name in RULEMAKING_TABLES} == {RULEMAKING_MANIFEST_SHA256}
    assert {pins[name]["receipts"] for name in RULEMAKING_TABLES} == {f"{RULEMAKING_PREFIX}/{RECEIPT_KEY}"}
    archived = json.loads(gzip.decompress(RULEMAKING_MANIFEST.read_bytes()))
    for descriptor in archived["etlReceipts"]["policies"]:
        installed = subject_catalog.policies()[descriptor["dataset"]].descriptor()
        assert installed["subject_schema"] == descriptor["subject_schema"], descriptor["dataset"]


def test_build_and_publish_preserves_all_eight_public_tables(build_and_publish):
    pipeline, prior, store, reads, uploads = build_and_publish
    pointer = json.loads(store.objects[publication.SNAPSHOT_POINTER])
    manifest = json.loads(store.objects[pointer["manifest_key"]])
    assert set(manifest["artifacts"]) == set(pipeline.published_outputs)
    assert "etlReceipts" not in manifest
    assert not list(pipeline.output_dir.rglob(RECEIPT_KEY))
    assert all(RECEIPT_KEY not in key for key in [*reads, *uploads])
    assert set(uploads) == {pointer["manifest_key"], *(v["remote_key"] for v in manifest["artifacts"].values())}
    assert len(store.conditions) == 1 and "IfMatch" in store.conditions[0]
    for key, record in manifest["artifacts"].items():
        actual = pq.read_table(pa.BufferReader(store.objects[record["remote_key"]]))
        expected = pq.read_table(prior / key)
        assert actual.num_rows > 0, key
        assert actual.equals(expected, check_metadata=True), key
    assert pq.read_table(pipeline.output_dir / "proceedings.parquet")["proceeding_id"].to_pylist() == [
        "retained-proceeding-id"]


@pytest.mark.parametrize("receipted", [False, True])
def test_mcp_and_regulatory_views_read_both_snapshot_formats(build_and_publish, monkeypatch, receipted):
    pipeline, _, store, _, _ = build_and_publish
    base = mcp_server.R2_BASE_URL
    pointer = json.loads(store.objects[publication.SNAPSHOT_POINTER])
    manifest_raw = store.objects[pointer["manifest_key"]]
    if receipted:
        manifest_raw = gzip.decompress(RULEMAKING_MANIFEST.read_bytes())
        pointer = {"dataset": "rulemaking", "format_version": 2, "snapshot_id": RULEMAKING_SNAPSHOT_ID,
                   "manifest_key": f"{RULEMAKING_PREFIX}/manifest.json"}
    objects = {publication.SNAPSHOT_POINTER: raw(pointer), pointer["manifest_key"]: manifest_raw}
    locations = {
        record["remote_key"]: pipeline.output_dir / key
        for key, record in json.loads(manifest_raw)["artifacts"].items() if record["visibility"] == "public"
    }
    # Use the real archived manifest with local representative Parquet payloads for the SQL reader.
    built = connection_fixture(monkeypatch, publication.empty_index(), locations, tables=RULEMAKING_TABLES)
    reads = []

    def read(url, *, allow_missing, **_):
        reads.append(url)
        key = url.removeprefix(base + "/")
        return objects.get(key) if allow_missing else objects[key]

    monkeypatch.setattr(publication, "_bounded_get", read)
    snapshot = publication.load_rulemaking_snapshot(base)
    assert snapshot is not None and set(snapshot["tables"]) == set(pipeline.published_outputs)
    receipt = publication.rulemaking_receipt(snapshot)
    if receipted:
        assert receipt is not None and set(receipt["datasets"]) == set(RULEMAKING_TABLES)
    else:
        assert receipt is None
    mcp_server._build_connection()
    [connection] = built
    assert mcp_server._connection_rulemaking(connection)["snapshot_id"] == pointer["snapshot_id"]
    for table in RULEMAKING_TABLES:
        assert connection.inner.table(table).count("*").fetchone() == (
            pq.ParquetFile(pipeline.output_dir / f"{table}.parquet").metadata.num_rows,)
    assert connection.inner.sql("SELECT target_key FROM proceeding_dockets_pairs").fetchall() == [(DOCKET,)]
    assert connection.inner.sql("SELECT target_key FROM proceeding_rins_pairs").fetchall() == [("2060-AA01",)]
    assert all(RECEIPT_KEY not in url for url in [*reads, *connection.seen, *connection.allowed_paths])


@pytest.mark.parametrize("damage", [None, "manifest", "pin", "stripped_receipts"])
def test_publication_guard_binds_all_pins_to_the_exact_archived_manifest(build_and_publish, monkeypatch, damage):
    pipeline, _, store, _, uploads = build_and_publish
    prior_bytes = gzip.decompress(RULEMAKING_MANIFEST.read_bytes())
    if damage == "manifest":
        prior_bytes += b"\n"
    if damage == "stripped_receipts":
        prior = json.loads(prior_bytes)
        del prior["etlReceipts"]
        del prior["artifacts"][RECEIPT_KEY]
        prior_bytes = raw(prior)
    if damage == "pin":
        pins = generation_retention.receipt_archive_pins()
        del pins["proceedings"]
        monkeypatch.setattr(generation_retention, "receipt_archive_pins", lambda: pins)
    pointer = raw({"dataset": "rulemaking", "format_version": 2, "snapshot_id": RULEMAKING_SNAPSHOT_ID,
                   "manifest_key": f"{RULEMAKING_PREFIX}/manifest.json"})
    output = pipeline.output_dir
    manifest_key = f"{RULEMAKING_PREFIX}/manifest.json"
    store.objects.update({publication.SNAPSHOT_POINTER: pointer, manifest_key: prior_bytes})
    (output / "_rulemaking_latest.json").write_bytes(pointer)
    (output / "_rulemaking_previous_manifest.json").write_bytes(prior_bytes)
    uploads.clear()
    store.conditions.clear()
    args = {"manifest_path": output / "rulemaking-dataset-manifest.json",
            "pointer_path": output / "rulemaking-dataset-latest.json",
            "artifact_paths": {key: output / key for key in pipeline.published_outputs}}
    if damage:
        with pytest.raises(publication.PublicationError, match="Pin the live rulemaking receipt archive"):
            pipeline._publish(**args)
        assert uploads == []
        assert store.conditions == []
        assert store.objects[publication.SNAPSHOT_POINTER] == pointer
    else:
        pipeline._publish(**args)
        assert len(uploads) == len(RULEMAKING_TABLES) + 1
        assert store.objects[manifest_key] == prior_bytes
