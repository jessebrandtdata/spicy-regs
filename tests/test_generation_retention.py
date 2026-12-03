"""Decision 36 & ss-cn90: keep each family's last three generations and explicitly pinned items; plan the rest."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import ClassVar

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import generation_retention as retention
from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication as pub, r2
from tests.test_receipt_archive_pins import RULEMAKING_MANIFEST_SHA256, RULEMAKING_PREFIX, RULEMAKING_SNAPSHOT_ID

LATER = datetime.now(timezone.utc) + timedelta(days=2)


def _table(path: Path) -> Path:
    pq.write_table(pa.table({"id": [path.parent.name]}), path, store_schema=False)
    return path


class _Base(RollupPipeline):
    name: ClassVar[str] = "base"
    output: ClassVar[str] = "base.parquet"

    def build(self, output_dir: Path) -> Path:
        return _table(output_dir / self.output)


class _Derived(RollupPipeline):
    name: ClassVar[str] = "derived"
    inputs: ClassVar[tuple[str, ...]] = ("base.parquet",)
    output: ClassVar[str] = "derived.parquet"

    def build(self, output_dir: Path) -> Path:
        return _table(output_dir / self.output)


def _publish(pipeline: type[RollupPipeline], tmp_path: Path, store, runs: int) -> list[str]:
    """Run ``pipeline`` ``runs`` times and return each generation's digest, oldest first."""
    digests = []
    for run in range(runs):
        pipeline(output_dir=tmp_path / f"{pipeline.name}-{run}", skip_upload=False).run()
        entry = pub.parse_index(store.objects[pub.INDEX_V2_KEY])["families"][pipeline.name]
        digests.append(entry["artifactDigest"].removeprefix("sha256:"))
    return digests


def _plan(
    store,
    *,
    pins=None,
    docspec=None,
    archive=None,
    ddk_locks=None,
    ddk_lock_snapshots=None,
    ddk_lock_releases=None,
    now=LATER,
) -> dict:
    return retention.plan(
        store,
        "spicy-regs",
        pins=pins,
        docspec=docspec or {},
        archive=archive or {},
        ddk_locks=ddk_locks or {},
        ddk_lock_snapshots=ddk_lock_snapshots or {},
        ddk_lock_releases=ddk_lock_releases or {},
        now=now,
    )


def _kept(record: dict, family: str) -> dict[str, list[str]]:
    return {g["digest"]: g["keep"] for g in record["families"][family]["generations"] if g["keep"]}


def test_a_family_keeps_its_current_and_two_predecessors_along_the_prior_chain(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    record = _plan(remote)
    assert set(_kept(record, "base")) == set(digests[2:])
    assert record["delete"] == sorted(f"generations/base/{d}" for d in digests[:2])
    assert record["totals"]["delete_bytes"] == sum(
        len(raw) for key, raw in remote.objects.items() if key.startswith(tuple(record["delete"])))


def test_explicit_allowlist_and_docspec_pin_keep_older_generations(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    pins_doc = {
        "format": retention.EXPLICIT_PINS_FORMAT,
        "version": 1,
        "generations": [
            {"family": "base", "artifactDigest": f"sha256:{digests[0]}", "reason": "explicit hold"},
        ],
    }
    explicit = retention.load_explicit_pins(json.dumps(pins_doc).encode())
    record = _plan(remote, pins=explicit, docspec={digests[1]: "DocSpec evidence pin (a receipt)"})
    kept = _kept(record, "base")
    assert kept[digests[0]] == ["explicit pin (pins.json: explicit hold)"]
    assert kept[digests[1]] == ["DocSpec evidence pin (a receipt)"]
    assert record["delete"] == []


def test_docs_pins_json_is_valid_and_code_cited_and_receipt_archive_are_unpinned(tmp_path, remote):
    """ss-cn90: code-cited-generations.json is removed; receipt-archive.json and docs/ prose no longer pin R2."""
    assert retention.EXPLICIT_PINS.is_file()
    assert not (retention.DOCS / "pins/code-cited-generations.json").exists()
    explicit = retention.load_explicit_pins()
    assert explicit.generations == {}
    assert explicit.materialized_snapshots == {}
    assert explicit.ddk_releases == {}

    # Even if a generation digest appears in docs/pins/receipt-archive.json, docs/local-family-refresh.md,
    # or the output ledger, plan() with the live docs/pins/pins.json allowlist does NOT keep it past KEEP_LAST.
    _publish(_Base, tmp_path, remote, 1)
    archived_digest = next(
        pin["artifactDigest"].removeprefix("sha256:")
        for pin in retention.receipt_archive_pins().values()
        if "artifactDigest" in pin
    )
    archived_family = next(
        pin["family"]
        for pin in retention.receipt_archive_pins().values()
        if pin.get("artifactDigest") == f"sha256:{archived_digest}"
    )
    # Seed 4 older generations for that family so the archived digest falls outside KEEP_LAST.
    extra_digests = [f"{i:064x}" for i in range(1, 5)]
    old_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for idx, dig in enumerate([archived_digest, *extra_digests]):
        key = f"generations/{archived_family}/{dig}/data.parquet"
        remote.objects[key] = b"old-bytes"
        remote.modified[key] = old_time + timedelta(hours=idx)

    record = _plan(remote, pins=explicit)
    assert f"generations/{archived_family}/{archived_digest}" in record["delete"]


def test_explicit_pins_schema_validation_fails_closed(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 1)
    # Missing file and symlink refuse fail-closed.
    with pytest.raises(pub.PublicationError, match="unreadable"):
        retention.load_explicit_pins(path=tmp_path / "missing-pins.json")
    real_pins = tmp_path / "real-pins.json"
    real_pins.write_text(json.dumps({"format": retention.EXPLICIT_PINS_FORMAT, "version": 1, "generations": []}))
    link_pins = tmp_path / "link-pins.json"
    link_pins.symlink_to(real_pins)
    with pytest.raises(pub.PublicationError, match="symlink"):
        retention.load_explicit_pins(path=link_pins)

    valid_gen = {"family": "base", "artifactDigest": f"sha256:{digests[0]}", "reason": "audit"}
    valid_snap = {"snapshotId": RULEMAKING_SNAPSHOT_ID, "reason": "audit"}
    valid_ddk = {"releaseId": "a" * 64, "reason": "audit"}
    base_doc = {"format": retention.EXPLICIT_PINS_FORMAT, "version": 1, "generations": [valid_gen]}
    parsed = retention.load_explicit_pins(json.dumps({
        **base_doc,
        "description": "optional note",
        "materialized_snapshots": [{**valid_snap, "addedAt": "2026-12-01T00:00:00Z", "ticket": "ss-cn90"}],
        "ddk_releases": [{**valid_ddk, "addedAt": "2026-12-01T00:00:00Z", "ticket": "ss-cn90"}],
    }).encode())
    assert digests[0] in parsed.generations
    assert RULEMAKING_SNAPSHOT_ID in parsed.materialized_snapshots
    assert "a" * 64 in parsed.ddk_releases

    bad_docs = [
        b"not json",
        json.dumps({"format": "wrong", "version": 1, "generations": []}).encode(),
        json.dumps({"format": retention.EXPLICIT_PINS_FORMAT, "version": 2, "generations": []}).encode(),
        json.dumps({"format": retention.EXPLICIT_PINS_FORMAT, "version": True, "generations": []}).encode(),
        json.dumps({**base_doc, "description": 123}).encode(),
        json.dumps({**base_doc, "unknownKey": True}).encode(),
        json.dumps({**base_doc, "generations": [{**valid_gen, "addedAt": 2026}]}).encode(),
        json.dumps({**base_doc, "generations": [{**valid_gen, "ticket": ["ss-cn90"]}]}).encode(),
        json.dumps({**base_doc, "generations": [{**valid_gen, "reason": "   "}]}).encode(),
        json.dumps({**base_doc, "generations": [{**valid_gen, "artifactDigest": "deadbeef"}]}).encode(),
        json.dumps({**base_doc, "generations": [{**valid_gen, "family": "Bad Family"}]}).encode(),
        json.dumps({**base_doc, "generations": [valid_gen, {**valid_gen, "reason": "conflict"}]}).encode(),
        json.dumps({**base_doc, "materialized_snapshots": [{"snapshotId": "bad", "reason": "x"}]}).encode(),
        json.dumps({**base_doc, "materialized_snapshots": [{**valid_snap, "ticket": 99}]}).encode(),
        json.dumps({**base_doc, "ddk_releases": [{"releaseId": "short", "reason": "x"}]}).encode(),
        json.dumps({**base_doc, "ddk_releases": [{**valid_ddk, "addedAt": None}]}).encode(),
    ]
    for raw in bad_docs:
        with pytest.raises(pub.PublicationError):
            retention.load_explicit_pins(raw)

    # Family mismatch against bucket refuses fail-closed.
    wrong_family = retention.load_explicit_pins(json.dumps({
        "format": retention.EXPLICIT_PINS_FORMAT,
        "version": 1,
        "generations": [{"family": "other-family", "artifactDigest": f"sha256:{digests[0]}", "reason": "mismatch"}],
    }).encode())
    with pytest.raises(pub.PublicationError, match="names family"):
        _plan(remote, pins=wrong_family)


def test_unpinned_receipt_archive_snapshot_is_not_auto_kept_outside_rollback_and_pins(tmp_path, remote):
    """Receipt-archive snapshot is no longer permanently pinned; live + KEEP_LAST + pins.json govern snapshots."""
    _publish(_Base, tmp_path, remote, 1)
    snapshot_member = f"{RULEMAKING_PREFIX}/etl_receipts.parquet"
    remote.objects[snapshot_member] = b"archived snapshot member"
    remote.modified[snapshot_member] = datetime(2026, 1, 1, tzinfo=timezone.utc)
    # Seed 3 newer snapshots so the old receipt-archive snapshot falls outside KEEP_LAST.
    for idx in range(1, 4):
        sid = f"snapshot_{idx:032x}"
        mkey = f"materialized/rulemaking/snapshots/{sid}/manifest.json"
        remote.objects[mkey] = json.dumps({"inputs": {"sources": {}}}).encode()
        remote.modified[mkey] = datetime(2026, 1, 10 + idx, tzinfo=timezone.utc)
    remote.objects[pub.SNAPSHOT_POINTER] = json.dumps({
        "snapshot_id": f"snapshot_{3:032x}",
        "manifest_key": f"materialized/rulemaking/snapshots/snapshot_{3:032x}/manifest.json",
    }).encode()

    snapshot_digits = RULEMAKING_SNAPSHOT_ID.removeprefix("snapshot_")
    digests = [snapshot_digits.ljust(64, "0"), RULEMAKING_MANIFEST_SHA256.removeprefix("sha256:")]
    prefixes = sorted(f"generations/base/{digest}" for digest in digests)
    for prefix in prefixes:
        remote.objects[f"{prefix}/base.parquet"] = b"superseded generation member"

    record = _plan(remote, pins=retention.load_explicit_pins())
    assert RULEMAKING_PREFIX not in record["keep_materialized_snapshots"]
    assert RULEMAKING_PREFIX in record["delete_auxiliary"]
    assert record["delete"] == prefixes
    # Default execute() (prune_auxiliary=False) deletes only generations/ and spares auxiliary prefixes.
    executed = retention.execute(remote, "spicy-regs", record, record)
    assert executed["deleted"] == prefixes
    assert executed["deleted_auxiliary"] == []
    assert remote.objects[snapshot_member] == b"archived snapshot member"


def test_archive_pins_keep_generations_from_s3_or_path_and_report_unlisted_pins(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    unlisted = "b" * 64
    document = {
        "format": retention.DOCSPEC_PINS_FORMAT,
        "version": 1,
        "pins": [
            {
                "family": "base",
                "artifactDigest": f"sha256:{digests[0]}",
                "role": "archive",
                "cites": "viewer-publications/releases/2026-10-29/manifest.json",
            },
            {
                "family": "base",
                "artifactDigest": f"sha256:{unlisted}",
                "role": "archive",
                "cites": "viewer-publications/releases/2026-09-01/manifest.json",
            },
        ],
    }
    raw = json.dumps(document).encode()
    remote.objects["viewer-publications/pins/spicy-generations.json"] = raw
    loaded = retention._read_pin_source(retention.ARCHIVE_S3_PINS, client=remote)
    parsed = retention.archive_pins(loaded)
    assert parsed[digests[0]] == "Archive archive pin (viewer-publications/releases/2026-10-29/manifest.json)"
    record = _plan(remote, archive=parsed)
    assert _kept(record, "base")[digests[0]] == [
        "Archive archive pin (viewer-publications/releases/2026-10-29/manifest.json)"
    ]
    assert record["unlisted_archive_pins"] == [unlisted]
    assert record["delete"] == [f"generations/base/{digests[1]}"]
    assert any("Archive pins no longer stored: bbbbbbbb" in line for line in retention.summary(record))


def test_archive_pins_read_the_archives_own_shape_as_a_list_or_mapping():
    a, b = "a" * 64, "c" * 64
    listed = {"version": 1, "generations": [{"family": "amendments", "digest": a},
                                             {"family": "members", "digest": f"sha256:{b}"}]}
    assert retention.archive_pins(json.dumps(listed).encode()) == {
        a: "Archive archive pin (amendments)", b: "Archive archive pin (members)"}
    mapped = {"version": 1, "generations": {"amendments": a, "members": {"artifactDigest": f"sha256:{b}"}}}
    assert retention.archive_pins(json.dumps(mapped).encode()) == retention.archive_pins(json.dumps(listed).encode())


@pytest.mark.parametrize("document", [
    {"version": 2, "generations": []},
    {"version": 1, "format": "other", "generations": []},
    {"version": 1},
    {"version": 1, "generations": "a" * 64},
    {"version": 1, "generations": [{"family": "members", "digest": "a" * 63}]},
    {"version": 1, "generations": [{"family": "", "digest": "a" * 64}]},
    {"version": 1, "generations": ["a" * 64]},
    [],
])
def test_archive_pins_outside_the_stated_shapes_refuse(document):
    with pytest.raises(pub.PublicationError, match="spicy-generations v1"):
        retention.archive_pins(json.dumps(document).encode())


def test_archive_pins_fall_back_between_the_s3_and_https_homes(remote, monkeypatch):
    import httpx
    from botocore.exceptions import ClientError

    raw = json.dumps({"version": 1, "generations": [{"family": "base", "digest": "a" * 64}]}).encode()
    fetched: list[str] = []

    def https_down(url, *, allow_missing=False):
        fetched.append(url)
        raise httpx.HTTPStatusError("503", request=httpx.Request("GET", url), response=httpx.Response(503))

    # HTTPS fails with a status error: the S3 home is read with the R2 client.
    remote.objects["viewer-publications/pins/spicy-generations.json"] = raw
    monkeypatch.setattr(pub, "_bounded_get", https_down)
    assert retention._read_pin_source(retention.ARCHIVE_PINS, client=remote) == raw
    assert fetched == [retention.ARCHIVE_PINS]

    # S3 is missing or denied: the HTTPS home is read.
    monkeypatch.setattr(pub, "_bounded_get", lambda url, *, allow_missing=False: fetched.append(url) or raw)
    del remote.objects["viewer-publications/pins/spicy-generations.json"]
    assert retention._read_pin_source(retention.ARCHIVE_S3_PINS, client=remote) == raw

    def denied(*, Bucket, Key):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    monkeypatch.setattr(remote, "get_object", denied, raising=False)
    assert retention._read_pin_source(retention.ARCHIVE_S3_PINS, client=remote) == raw
    assert fetched[1:] == [retention.ARCHIVE_PINS, retention.ARCHIVE_PINS]

    # Both homes down: the second failure surfaces; other pin sources never fall back.
    monkeypatch.setattr(pub, "_bounded_get", https_down)
    with pytest.raises(httpx.HTTPStatusError):
        retention._read_pin_source(retention.ARCHIVE_S3_PINS, client=remote)
    with pytest.raises(httpx.HTTPStatusError):
        retention._read_pin_source("https://example.invalid/pins.json", client=remote)


def test_a_kept_generation_keeps_the_parent_it_read(tmp_path, monkeypatch, remote):
    def download(remote_key, local_path):
        location = pub.single_member(pub.parse_index(remote.objects[pub.INDEX_V2_KEY]), remote_key).path
        local_path.write_bytes(remote.objects[location])
        return True

    monkeypatch.setattr(r2, "download", download)
    read = _publish(_Base, tmp_path, remote, 1)[0]
    _publish(_Derived, tmp_path, remote, 1)
    newer = _publish(_Base, tmp_path / "later", remote, 4)
    record = _plan(remote)
    assert _kept(record, "base")[read] == [f"parent of derived/{record['families']['derived']['current'][7:15]} "
                                           "(base.parquet)"]
    assert record["delete"] == [f"generations/base/{newer[0]}"]


def test_a_generation_stays_for_the_grace_after_it_stops_being_current(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    within = _plan(remote, now=datetime.now(timezone.utc) + retention.GRACE - timedelta(minutes=5))
    assert within["delete"] == []
    assert [reason[:13] for reason in _kept(within, "base")[digests[0]]] == ["current until"]


def test_an_upload_off_the_chain_is_kept_only_while_newer_than_current(tmp_path, remote):
    """A publish that has not swapped yet may be in flight; one older than current lost its swap."""
    first = _publish(_Base, tmp_path / "first", remote, 1)[0]
    pointers = {pub.INDEX_V2_KEY: remote.objects[pub.INDEX_V2_KEY]}
    pending = _publish(_Base, tmp_path / "pending", remote, 1)[0]
    remote.objects.update(pointers)  # as if its swap had not happened yet
    assert _kept(_plan(remote), "base")[pending] == ["written after the current generation: a publish may be in flight"]

    current = _publish(_Base, tmp_path / "after", remote, 1)[0]
    record = _plan(remote)
    assert set(_kept(record, "base")) == {first, current}
    assert record["delete"] == [f"generations/base/{pending}"]


def test_docspec_pins_refuse_a_document_outside_the_stated_shape():
    pin = {"family": "documents", "artifactDigest": "sha256:" + "a" * 64, "role": "evidence", "cites": "r.json"}
    document = {"format": retention.DOCSPEC_PINS_FORMAT, "version": 1, "pins": [pin]}
    assert retention.docspec_pins(json.dumps(document).encode()) == {"a" * 64: "DocSpec evidence pin (r.json)"}
    for broken in ({**document, "version": 2}, {**document, "pins": [{**pin, "artifactDigest": "aaaa"}]}, {}):
        with pytest.raises(pub.PublicationError, match="DocSpec pins"):
            retention.docspec_pins(json.dumps(broken).encode())


def test_execution_deletes_only_what_a_fresh_plan_agrees_on_and_keeps_each_root(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    approved = _plan(remote)
    newly_pinned = {digests[1]: "pinned after review"}
    record = retention.execute(remote, "spicy-regs", approved, _plan(remote, pins=newly_pinned))

    assert record["deleted"] == [f"generations/base/{digests[0]}"]
    assert record["spared"] == [f"generations/base/{digests[1]}"]
    left = [key for key in remote.objects if key.startswith(record["deleted"][0])]
    assert left == [f"{record['deleted'][0]}/artifact.json"], "the root stays as the chain's link"
    assert any(key.startswith(record["deleted"][0]) for key in remote.deletes)
    assert any(key.startswith(record["spared"][0] + "/base.parquet") for key in remote.objects)
    stored = json.loads(remote.objects[f"retention/{LATER.isoformat()}.json"])
    assert stored["deleted"] == record["deleted"]

    after = _plan(remote, pins=newly_pinned)
    assert after["delete"] == []
    assert after["totals"]["pruned_generations"] == 1
    assert [g["pruned"] for g in after["families"]["base"]["generations"] if g["digest"] == digests[0]] == [True]


def test_execution_refuses_a_plan_for_another_bucket_or_boolean_version(remote):
    with pytest.raises(pub.PublicationError, match="approved plan"):
        retention.execute(remote, "spicy-regs", {"format": retention.PLAN_FORMAT, "version": 1, "bucket": "other"},
                          {})
    with pytest.raises(pub.PublicationError, match="approved plan"):
        retention.execute(
            remote,
            "spicy-regs",
            {"format": retention.PLAN_FORMAT, "version": True, "bucket": "spicy-regs", "delete": []},
            {"delete": []},
        )


def test_a_generation_holding_a_rulemaking_snapshot_input_is_kept(tmp_path, remote):
    """The snapshot names its inputs by table sha256, not generation; any generation holding those bytes stays."""
    digests = _publish(_Base, tmp_path, remote, 5)
    manifest = "materialized/rulemaking/snapshots/snapshot_abc/manifest.json"
    table = hashlib.sha256(remote.objects[f"generations/base/{digests[0]}/base.parquet"]).hexdigest()
    remote.objects[manifest] = json.dumps({"inputs": {"sources": {"base.parquet": {"sha256": table}}}}).encode()
    remote.objects[pub.SNAPSHOT_POINTER] = json.dumps(
        {"snapshot_id": "snapshot_abc", "manifest_key": manifest}).encode()
    record = _plan(remote)
    assert _kept(record, "base")[digests[0]] == ["input of rulemaking snapshot_abc (base.parquet)"]
    assert record["delete"] == [f"generations/base/{digests[1]}"]


def test_native_snapshot_keeps_exact_source_generation_despite_restored_file_hash(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    manifest = 'materialized/rulemaking/snapshots/native/manifest.json'
    remote.objects[manifest] = json.dumps({'inputs': {
        'sources': {'base.parquet': {'sha256': '0' * 64}},
        'native_inputs': {'base': {'publication': {'family': 'base', 'artifactDigest': 'sha256:' + digests[0]}}},
    }}).encode()
    remote.objects[pub.SNAPSHOT_POINTER] = json.dumps({'snapshot_id': 'native', 'manifest_key': manifest}).encode()
    record = _plan(remote)
    assert _kept(record, 'base')[digests[0]] == ['native input of rulemaking native (base)']
    assert record['delete'] == [f'generations/base/{digests[1]}']
    remote.objects[manifest] = json.dumps({'inputs': {'native_inputs': {'base': {'publication': {
        'family': 'base', 'artifactDigest': 'sha256:' + '0' * 64}}}}}).encode()
    with pytest.raises(pub.PublicationError, match='Native rulemaking input generation is missing'):
        _plan(remote)


def _seed_ddk_release(
    remote,
    *,
    release_id: str,
    family: str,
    digest: str,
    snapshot_id: str | None = None,
    write_pointer: bool = True,
    modified: datetime | None = None,
) -> dict[str, str]:
    lock_bytes = json.dumps({"release_id": release_id, "family": family}).encode()
    lock_sha = hashlib.sha256(lock_bytes).hexdigest()
    lock_key = f"ddk-catalogs/spicy-regs/releases/{release_id}/catalog/catalog.lock.json"
    remote.objects[lock_key] = lock_bytes
    if modified is not None:
        remote.modified[lock_key] = modified

    tables = [
        {
            "table_name": family,
            "members": [
                {
                    "remote_key": f"generations/{family}/{digest}/{family}.parquet",
                    "url": f"https://data.spicygov.ai/generations/{family}/{digest}/{family}.parquet",
                }
            ],
        }
    ]
    if snapshot_id is not None:
        tables.append({
            "table_name": "proceedings",
            "members": [
                {
                    "remote_key": f"materialized/rulemaking/snapshots/{snapshot_id}/proceedings.parquet",
                    "url": f"https://data.spicygov.ai/materialized/rulemaking/snapshots/{snapshot_id}/proceedings.parquet",
                }
            ],
        })
    manifest = {
        "release_id": release_id,
        "catalog_artifacts": [
            {"name": "catalog.lock.json", "remote_key": lock_key, "sha256": lock_sha, "size": len(lock_bytes)}
        ],
        "logical_tables": tables,
    }
    manifest_bytes = json.dumps(manifest).encode()
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    manifest_key = f"ddk-catalogs/spicy-regs/releases/{release_id}/catalog/release.manifest.json"
    remote.objects[manifest_key] = manifest_bytes
    if modified is not None:
        remote.modified[manifest_key] = modified

    if write_pointer:
        pointer = {
            "release_id": release_id,
            "release_manifest": {
                "remote_key": manifest_key,
                "sha256": manifest_sha,
                "size": len(manifest_bytes),
            },
        }
        remote.objects[retention.DDK_BRIDGE_POINTER] = json.dumps(pointer).encode()
    return {
        "release_id": release_id,
        "manifest_key": manifest_key,
        "manifest_sha256": manifest_sha,
        "lock_key": lock_key,
        "lock_sha256": lock_sha,
    }


def test_ddk_bridge_current_pointer_keeps_referenced_generation_past_keep_last(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    release_id = "1" * 64
    _seed_ddk_release(remote, release_id=release_id, family="base", digest=digests[0], write_pointer=True)

    record = _plan(remote)
    assert _kept(record, "base")[digests[0]] == [f"referenced by DDK catalog release {release_id[:12]}"]
    assert record["delete"] == [f"generations/base/{digests[1]}"]
    assert record["stray_keys"] == []
    assert record["unlisted_ddk_pins"] == []
    assert not any(key.startswith("ddk-catalogs/") for key in record["delete"])


def test_ddk_bridge_missing_or_tampered_manifest_fails_closed(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    release_id = "2" * 64
    seeded = _seed_ddk_release(remote, release_id=release_id, family="base", digest=digests[0], write_pointer=True)

    # Missing release.manifest.json aborts prune planning.
    del remote.objects[seeded["manifest_key"]]
    with pytest.raises(pub.PublicationError, match="missing manifest"):
        _plan(remote)

    # Digest mismatch on release.manifest.json aborts prune planning.
    remote.objects[seeded["manifest_key"]] = b'{"release_id": "tampered"}'
    with pytest.raises(pub.PublicationError, match="sha256"):
        _plan(remote)

    # Compact pointer omitting release_manifest.sha256 fails closed.
    remote.objects[retention.DDK_BRIDGE_POINTER] = json.dumps(
        {"release_id": release_id, "release_manifest": {"remote_key": seeded["manifest_key"]}}
    ).encode()
    with pytest.raises(pub.PublicationError, match="missing manifest sha256"):
        _plan(remote)


def test_ddk_release_lock_pins_keep_bound_and_retained_generations_and_fail_closed(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    rel_bound = _seed_ddk_release(remote, release_id="3" * 64, family="base", digest=digests[0], write_pointer=False)
    rel_retained = _seed_ddk_release(remote, release_id="4" * 64, family="base", digest=digests[1], write_pointer=False)

    pin_doc = {
        "format": retention.DDK_LOCK_PINS_FORMAT,
        "version": 1,
        "updated_at": "2026-11-28T06:00:00Z",
        "catalogs": {
            "spicy-regs": {
                "catalog_id": retention.DDK_BRIDGE_CATALOG_ID,
                "audience": "public",
                "catalog_base_url": "https://data.spicygov.ai/ddk-catalogs/spicy-regs",
                "bound": {
                    "release_id": rel_bound["release_id"],
                    "release_manifest_sha256": rel_bound["manifest_sha256"],
                    "lock_sha256": rel_bound["lock_sha256"],
                },
                "retained": [
                    {
                        "release_id": rel_bound["release_id"],
                        "release_manifest_sha256": rel_bound["manifest_sha256"],
                        "lock_sha256": rel_bound["lock_sha256"],
                    },
                    {
                        "release_id": rel_retained["release_id"],
                        "release_manifest_sha256": rel_retained["manifest_sha256"],
                        "lock_sha256": rel_retained["lock_sha256"],
                    },
                ],
            }
        },
    }
    resolved = retention.ddk_release_lock_pins(json.dumps(pin_doc).encode(), client=remote, bucket="spicy-regs")
    assert set(resolved) == {digests[0], digests[1]}
    record = _plan(remote, ddk_locks=resolved)
    assert record["delete"] == []
    assert _kept(record, "base")[digests[0]] == [f"DDK release-lock pin (spicy-regs {rel_bound['release_id'][:12]})"]
    assert _kept(record, "base")[digests[1]] == [f"DDK release-lock pin (spicy-regs {rel_retained['release_id'][:12]})"]

    # Repeated release_id in retained[] with conflicting digests fails closed instead of silently skipping.
    conflict_retained = json.loads(json.dumps(pin_doc))
    conflict_retained["catalogs"]["spicy-regs"]["retained"][0]["lock_sha256"] = "e" * 64
    with pytest.raises(pub.PublicationError, match="conflicting"):
        retention.ddk_release_lock_pins(json.dumps(conflict_retained).encode(), client=remote, bucket="spicy-regs")

    # Tampered lock_sha256 fails closed.
    bad_lock = json.loads(json.dumps(pin_doc))
    bad_lock["catalogs"]["spicy-regs"]["bound"]["lock_sha256"] = "f" * 64
    with pytest.raises(pub.PublicationError, match="lock_sha256"):
        retention.ddk_release_lock_pins(json.dumps(bad_lock).encode(), client=remote, bucket="spicy-regs")

    # Wrong format version fails closed.
    with pytest.raises(pub.PublicationError, match="ddk-release-lock-pins v1"):
        retention.ddk_release_lock_pins(b'{"format": "wrong", "version": 1}', client=remote, bucket="spicy-regs")


def test_auxiliary_prefix_retention_protects_live_pointers_and_spares_all_source_evidence(tmp_path, remote):
    """Metadata-only retention prunes generation-inputs, materialized snapshots, and DDK releases; source-evidence is report-only."""
    # Publish a live generation backed by a real source-evidence artifact so its root cites source-evidence/<ev>.
    ev = CaptureEvidence(tmp_path / "ev-live", "base")
    ev.retain_bytes(b"live-original", stage="bulk", raw_source=True)
    ev.finish()
    from spicy_regs.generations import build_generation

    (tmp_path / "live").mkdir()
    live_table = _table(tmp_path / "live" / "base.parquet")
    live_dir = tmp_path / "live-gen"
    live_art = build_generation(
        live_dir, family="base", files=[live_table], expected_keys=["base.parquet"], inputs=ev.inputs()
    )
    pub.publish_generation(
        live_dir, client=remote, bucket="spicy-regs", prior_index=pub.empty_index(), evidence_directories=(ev.artifact_dir,)
    )
    live_digest = live_art.pin.artifact_digest.removeprefix("sha256:")
    assert ev.artifact is not None
    live_ev_digest = ev.artifact.pin.artifact_digest.removeprefix("sha256:")

    old_ts = datetime(2026, 1, 1, tzinfo=timezone.utc)

    # 1. generation-inputs/: live kept, stale orphaned old prefix deleted, within-grace orphan kept.
    stale_gi_digest = "a" * 64
    stale_gi_key = f"generation-inputs/base/{stale_gi_digest}/inputs.json"
    remote.objects[stale_gi_key] = b"{}"
    remote.modified[stale_gi_key] = old_ts
    grace_gi_digest = "b" * 64
    grace_gi_key = f"generation-inputs/base/{grace_gi_digest}/inputs.json"
    remote.objects[grace_gi_key] = b"{}"
    remote.modified[grace_gi_key] = LATER - timedelta(hours=1)

    # 2. source-evidence/: STRICTLY REPORT-ONLY / SPARED (even when unreferenced by 1-hop generations/!),
    # and shared blobs/ + indexes/ are NEVER scanned or deleted.
    unreferenced_ev_digest = "c" * 64
    for name in ("artifact.json", "members.json", "journal.jsonl"):
        k = f"source-evidence/{unreferenced_ev_digest}/{name}"
        remote.objects[k] = b"transitive-or-standalone-ev"
        remote.modified[k] = old_ts
    cas_blob = "source-evidence/blobs/sha256/" + ("9" * 64)
    cas_index = "source-evidence/indexes/regulations-mirrulations/idx.parquet"
    remote.objects[cas_blob] = b"shared-cas-blob"
    remote.objects[cas_index] = b"shared-cas-index"
    remote.modified[cas_blob] = old_ts
    remote.modified[cas_index] = old_ts

    # 3. materialized/rulemaking/snapshots/: 5 snapshots (live + 2 rollback + 1 DDK-referenced kept; 1 oldest deleted).
    snaps = [f"snapshot_{i:032x}" for i in range(1, 6)]
    for idx, sid in enumerate(snaps):
        prev = snaps[idx - 1] if idx > 0 else None
        mkey = f"materialized/rulemaking/snapshots/{sid}/manifest.json"
        pkey = f"materialized/rulemaking/snapshots/{sid}/proceedings.parquet"
        remote.objects[mkey] = json.dumps({"inputs": {"previous_snapshot_id": prev, "sources": {}}}).encode()
        remote.objects[pkey] = b"parquet-bytes"
        remote.modified[mkey] = old_ts + timedelta(days=idx)
        remote.modified[pkey] = old_ts + timedelta(days=idx)
    remote.objects[pub.SNAPSHOT_POINTER] = json.dumps({
        "snapshot_id": snaps[-1],
        "manifest_key": f"materialized/rulemaking/snapshots/{snaps[-1]}/manifest.json",
    }).encode()

    # 4. ddk-catalogs/spicy-regs/releases/: 5 releases (live + 2 newest rollback + 1 explicitly pinned kept; 1 deleted).
    # Live DDK release also references snaps[0], keeping snaps[0] alive while snaps[1] gets pruned!
    ddk_ids = [f"{i:064x}" for i in range(10, 15)]
    for idx, rid in enumerate(ddk_ids):
        _seed_ddk_release(
            remote,
            release_id=rid,
            family="base",
            digest=live_digest,
            snapshot_id=snaps[0] if idx == 4 else None,
            write_pointer=(idx == 4),
            modified=old_ts + timedelta(days=idx),
        )
    explicit = retention.load_explicit_pins(json.dumps({
        "format": retention.EXPLICIT_PINS_FORMAT,
        "version": 1,
        "generations": [],
        "ddk_releases": [{"releaseId": ddk_ids[0], "reason": "pinned consumer release"}],
    }).encode())

    record = _plan(remote, pins=explicit, now=LATER)
    aux = record["auxiliary"]

    # Verify exact keep/delete decisions: source-evidence/ is strictly report-only (delete == []).
    assert aux["generation_inputs"]["delete"] == [f"generation-inputs/base/{stale_gi_digest}"]
    assert aux["source_evidence"]["delete"] == []
    assert aux["materialized_snapshots"]["delete"] == [f"materialized/rulemaking/snapshots/{snaps[1]}"]
    assert aux["ddk_releases"]["delete"] == [f"ddk-catalogs/spicy-regs/releases/{ddk_ids[1]}"]
    assert record["delete_auxiliary"] == sorted([
        f"generation-inputs/base/{stale_gi_digest}",
        f"materialized/rulemaking/snapshots/{snaps[1]}",
        f"ddk-catalogs/spicy-regs/releases/{ddk_ids[1]}",
    ])
    assert not any(prefix.startswith("source-evidence/") for prefix in record["delete_auxiliary"])
    unreferenced_item = next(
        item for item in aux["source_evidence"]["items"] if item["identity"] == unreferenced_ev_digest
    )
    assert any("report-only" in reason for reason in unreferenced_item["keep"])
    assert f"generation-inputs/base/{live_digest}" not in record["delete_auxiliary"]
    assert f"generation-inputs/base/{grace_gi_digest}" not in record["delete_auxiliary"]
    assert f"materialized/rulemaking/snapshots/{snaps[0]}" in record["keep_materialized_snapshots"]
    assert f"materialized/rulemaking/snapshots/{snaps[-1]}" in record["keep_materialized_snapshots"]
    assert any("auxiliary prefix" in line for line in retention.summary(record))

    # Execute with prune_auxiliary=True deletes ONLY the 3 validated non-source-evidence auxiliary prefixes.
    done = retention.execute(remote, "spicy-regs", record, record, prune_auxiliary=True)
    assert done["deleted_auxiliary"] == record["delete_auxiliary"]
    assert stale_gi_key not in remote.objects
    assert f"materialized/rulemaking/snapshots/{snaps[1]}/manifest.json" not in remote.objects
    assert f"ddk-catalogs/spicy-regs/releases/{ddk_ids[1]}/catalog/release.manifest.json" not in remote.objects

    # Live pointers, live data, rollback buffers, explicit pins, and ALL source-evidence/ objects are 100% intact!
    assert pub.INDEX_V2_KEY in remote.objects
    assert pub.SNAPSHOT_POINTER in remote.objects
    assert retention.DDK_BRIDGE_POINTER in remote.objects
    assert remote.objects[cas_blob] == b"shared-cas-blob"
    assert remote.objects[cas_index] == b"shared-cas-index"
    assert f"source-evidence/{live_ev_digest}/journal.jsonl" in remote.objects
    assert f"source-evidence/{unreferenced_ev_digest}/journal.jsonl" in remote.objects
    assert f"generations/base/{live_digest}/base.parquet" in remote.objects
    assert f"generation-inputs/base/{live_digest}/inputs.json" in remote.objects
    assert f"materialized/rulemaking/snapshots/{snaps[0]}/proceedings.parquet" in remote.objects
    assert f"materialized/rulemaking/snapshots/{snaps[-1]}/proceedings.parquet" in remote.objects
    assert f"ddk-catalogs/spicy-regs/releases/{ddk_ids[0]}/catalog/release.manifest.json" in remote.objects
    assert f"ddk-catalogs/spicy-regs/releases/{ddk_ids[-1]}/catalog/release.manifest.json" in remote.objects


def test_in_flight_auxiliary_uploads_do_not_consume_rollback_slots_and_nonstandard_snapshot_keeps_rollback(
    tmp_path, remote
):
    """In-flight materialized snapshots and DDK releases stay separate from KEEP_LAST rollback slots."""
    digests = _publish(_Base, tmp_path, remote, 1)
    old_ts = datetime(2026, 1, 1, tzinfo=timezone.utc)

    # Materialized snapshots without previous_snapshot_id chain: 3 prior + 1 live + 2 in-flight newer than live.
    snaps = [f"snapshot_{i:032x}" for i in range(1, 7)]
    # snaps[0]..snaps[2] older than live (snaps[3]); snaps[4], snaps[5] newer than live (in-flight!).
    for idx, sid in enumerate(snaps):
        mkey = f"materialized/rulemaking/snapshots/{sid}/manifest.json"
        remote.objects[mkey] = json.dumps({"inputs": {"sources": {}}}).encode()
        remote.modified[mkey] = old_ts + timedelta(days=idx)
    remote.objects[pub.SNAPSHOT_POINTER] = json.dumps({
        "snapshot_id": snaps[3],
        "manifest_key": f"materialized/rulemaking/snapshots/{snaps[3]}/manifest.json",
    }).encode()

    # DDK releases: 3 prior (0..2) + 1 live (3) + 2 in-flight newer than live (4..5).
    ddk_ids = [f"{i:064x}" for i in range(20, 26)]
    for idx, rid in enumerate(ddk_ids):
        _seed_ddk_release(
            remote,
            release_id=rid,
            family="base",
            digest=digests[0],
            write_pointer=(idx == 3),
            modified=old_ts + timedelta(days=idx),
        )

    record = _plan(remote, now=LATER)
    # Kept snapshots: live (snaps[3]), 2 rollback predecessors (snaps[2], snaps[1]), AND 2 in-flight (snaps[4], snaps[5]).
    # Only snaps[0] is pruned — in-flight snaps[4]/snaps[5] did NOT evict rollback snaps[1]/snaps[2]!
    assert record["auxiliary"]["materialized_snapshots"]["delete"] == [
        f"materialized/rulemaking/snapshots/{snaps[0]}"
    ]
    # Kept DDK releases: live (3), 2 rollback predecessors (2, 1), AND 2 in-flight (4, 5). Only 0 is pruned!
    assert record["auxiliary"]["ddk_releases"]["delete"] == [
        f"ddk-catalogs/spicy-regs/releases/{ddk_ids[0]}"
    ]

    # Non-standard live snapshot_id (not matching snapshot_*) still retains KEEP_LAST snapshot_* entries.
    legacy_manifest = "materialized/rulemaking/snapshots/20261128t000000z-legacy/manifest.json"
    remote.objects[legacy_manifest] = json.dumps({"inputs": {"sources": {}}}).encode()
    remote.objects[pub.SNAPSHOT_POINTER] = json.dumps({
        "snapshot_id": "20261128t000000z-legacy",
        "manifest_key": legacy_manifest,
    }).encode()
    legacy_record = _plan(remote, now=LATER)
    assert legacy_record["auxiliary"]["materialized_snapshots"]["totals"]["keep_prefixes"] == retention.KEEP_LAST
    assert legacy_record["auxiliary"]["materialized_snapshots"]["delete"] == sorted(
        f"materialized/rulemaking/snapshots/{sid}" for sid in snaps[:3]
    )


def test_ddk_releases_fails_closed_when_live_bridge_release_missing_from_listing(tmp_path, remote, monkeypatch):
    digests = _publish(_Base, tmp_path, remote, 1)
    live_rid = "f" * 64
    _seed_ddk_release(remote, release_id=live_rid, family="base", digest=digests[0], write_pointer=True)
    # Simulate listing inconsistency where current.json's release_manifest exists on GET but is absent from listing.
    monkeypatch.setattr(retention, "_inventory_ddk_releases", lambda client, bucket: ({}, []))
    with pytest.raises(pub.PublicationError, match="Current DDK bridge release"):
        _plan(remote, now=LATER)


@pytest.mark.parametrize("unsafe_prefix", [
    pub.INDEX_V2_KEY,
    pub.SNAPSHOT_POINTER,
    retention.DDK_BRIDGE_POINTER,
    "source-evidence/" + "c" * 64,
    "source-evidence/blobs/sha256/" + "a" * 64,
    "source-evidence/indexes/regulations-mirrulations",
    "generations/base/" + "a" * 64,
    "comments.parquet",
    "raw-source-originals/acquisitions",
])
def test_execute_refuses_unsafe_auxiliary_delete_prefixes(remote, unsafe_prefix):
    bad_plan = {
        "format": retention.PLAN_FORMAT,
        "version": 1,
        "bucket": "spicy-regs",
        "planned_at": LATER.isoformat(),
        "delete": [],
        "delete_auxiliary": [unsafe_prefix],
    }
    with pytest.raises(pub.PublicationError, match="validated auxiliary prefixes"):
        retention.execute(remote, "spicy-regs", bad_plan, bad_plan, prune_auxiliary=True)


def test_cli_dry_run_and_flag_guards(tmp_path, remote, monkeypatch):
    assert not hasattr(retention, "DOCSPEC_PINS")
    digests = _publish(_Base, tmp_path, remote, 4)
    old_ts = datetime.now(timezone.utc) - timedelta(days=2)
    for key in list(remote.modified):
        remote.modified[key] = old_ts
    out = tmp_path / "plan.json"
    archive_file = tmp_path / "archive.json"
    archive_file.write_text(json.dumps({"version": 1, "generations": []}))
    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    monkeypatch.setattr(r2, "get_r2_client", lambda: remote)
    monkeypatch.setattr(
        pub,
        "_bounded_get",
        lambda url, *args, **kwargs: pytest.fail(f"unexpected HTTP pin fetch: {url}"),
    )

    # --dry-run runs offline without --docspec-pins (default DocSpec GitHub fetch retired).
    assert retention.main([
        "--output", str(out),
        "--pins", str(retention.EXPLICIT_PINS),
        "--archive-pins", str(archive_file),
        "--dry-run",
    ]) == 0
    assert out.is_file()
    assert not remote.deletes
    written = json.loads(out.read_text())
    assert written["delete"] == [f"generations/base/{digests[0]}"]

    # Explicit --docspec-pins opt-in continues to protect listed generations offline.
    docspec_file = tmp_path / "docspec.json"
    docspec_file.write_text(json.dumps({
        "format": retention.DOCSPEC_PINS_FORMAT,
        "version": 1,
        "pins": [{
            "family": "base",
            "artifactDigest": f"sha256:{digests[0]}",
            "role": "evidence",
            "cites": "local-fixture.json",
        }],
    }))
    out_pinned = tmp_path / "plan-pinned.json"
    assert retention.main([
        "--output", str(out_pinned),
        "--pins", str(retention.EXPLICIT_PINS),
        "--docspec-pins", str(docspec_file),
        "--archive-pins", str(archive_file),
        "--dry-run",
    ]) == 0
    assert json.loads(out_pinned.read_text())["delete"] == []

    # Conflicting flags refuse.
    with pytest.raises(SystemExit):
        retention.main(["--output", str(out), "--dry-run", "--execute", str(out)])
    with pytest.raises(SystemExit):
        retention.main(["--output", str(out), "--prune-auxiliary"])
