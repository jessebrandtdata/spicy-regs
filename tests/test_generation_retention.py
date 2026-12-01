"""Decision 36: keep each family's last three generations and everything cited, and plan the rest for deletion."""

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


def _plan(store, *, notes=(), docspec=None, archive=None, ddk_locks=None, now=LATER) -> dict:
    return retention.plan(
        store,
        "spicy-regs",
        notes=notes,
        docspec=docspec or {},
        archive=archive or {},
        ddk_locks=ddk_locks or {},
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


def test_a_note_or_docspec_pin_keeps_an_older_generation(tmp_path, remote):
    digests = _publish(_Base, tmp_path, remote, 5)
    notes = [("docs/ledger.md", f"qualified at `{digests[0][:8]}…` (2026-09-26)")]
    record = _plan(remote, notes=notes, docspec={digests[1]: "DocSpec evidence pin (a receipt)"})
    kept = _kept(record, "base")
    assert kept[digests[0]] == ["named in docs/ledger.md"]
    assert kept[digests[1]] == ["DocSpec evidence pin (a receipt)"]
    assert record["delete"] == []


def test_the_receipt_archive_snapshot_does_not_keep_unrelated_generations(tmp_path, remote):
    _publish(_Base, tmp_path, remote, 1)
    snapshot_member = f"{RULEMAKING_PREFIX}/etl_receipts.parquet"
    remote.objects[snapshot_member] = b"archived snapshot member"
    snapshot_digits = RULEMAKING_SNAPSHOT_ID.removeprefix("snapshot_")
    digests = [snapshot_digits.ljust(64, "0"), RULEMAKING_MANIFEST_SHA256.removeprefix("sha256:")]
    prefixes = sorted(f"generations/base/{digest}" for digest in digests)
    for prefix in prefixes:
        remote.objects[f"{prefix}/base.parquet"] = b"superseded generation member"

    record = _plan(remote, notes=retention._notes())
    assert RULEMAKING_PREFIX in record["keep_materialized_snapshots"]
    assert record["delete"] == prefixes
    executed = retention.execute(remote, "spicy-regs", record, record)
    assert executed["deleted"] == prefixes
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
        retention._read_pin_source(retention.DOCSPEC_PINS, client=remote)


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
    cited = [("docs/ledger.md", f"`{digests[1][:8]}…`")]  # cited after the review
    record = retention.execute(remote, "spicy-regs", approved, _plan(remote, notes=cited))

    assert record["deleted"] == [f"generations/base/{digests[0]}"]
    assert record["spared"] == [f"generations/base/{digests[1]}"]
    left = [key for key in remote.objects if key.startswith(record["deleted"][0])]
    assert left == [f"{record['deleted'][0]}/artifact.json"], "the root stays as the chain's link"
    assert any(key.startswith(record["deleted"][0]) for key in remote.deletes)
    assert any(key.startswith(record["spared"][0] + "/base.parquet") for key in remote.objects)
    stored = json.loads(remote.objects[f"retention/{LATER.isoformat()}.json"])
    assert stored["deleted"] == record["deleted"]

    after = _plan(remote, notes=cited)
    assert after["delete"] == []
    assert after["totals"]["pruned_generations"] == 1
    assert [g["pruned"] for g in after["families"]["base"]["generations"] if g["digest"] == digests[0]] == [True]


def test_execution_refuses_a_plan_for_another_bucket(remote):
    with pytest.raises(pub.PublicationError, match="approved plan"):
        retention.execute(remote, "spicy-regs", {"format": retention.PLAN_FORMAT, "version": 1, "bucket": "other"},
                          {})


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


def test_the_generations_the_hand_refresh_runbook_keeps_are_found_by_the_docs_scan():
    """A docs edit that drops or mangles one of these rows would let retention delete that generation's tables."""
    import re

    runbook = (retention.DOCS / "local-family-refresh.md").read_text()
    section = runbook.split("## Generations kept by name", 1)[1].split("\n## ", 1)[0]
    kept = dict(re.findall(r"^\| `([a-z-]+)` \| `([0-9a-f]{64})` \|$", section, flags=re.MULTILINE))
    assert set(kept) == {"treasury-fiscal", "administration-policy", "ofac-sanctions", "grants-opportunities"}
    stored = {digest: retention.Generation(family, digest) for family, digest in kept.items()}
    named = retention.note_pins(retention._notes(), stored)
    assert set(named) == set(kept.values())
    assert all("docs/local-family-refresh.md" in names for names in named.values())
    # The family pages name their own as well, so one page's edit alone does not unpin a generation.
    assert "docs/ofac-sanctions.md" in named[kept["ofac-sanctions"]]
    assert "docs/grants-opportunities.md" in named[kept["grants-opportunities"]]


def test_the_output_ledger_is_scanned_like_a_docs_note():
    """The ledger lives beside the dictionary inputs, outside ``docs/``; its audit pins still keep their generations."""
    from spicy_regs import output_ledger

    names = [name for name, _ in retention._notes()]
    assert output_ledger.LEDGER_NAME in names
    assert all(name.startswith("docs/") for name in names if name != output_ledger.LEDGER_NAME)


def test_every_generation_code_names_is_pinned_under_docs():
    """Retention keeps only what a docs/ note names, so a generation code still reads must be named there.

    The source catalog's required rebuild baselines and the inputs of recorded join measurements name stored
    generations; ``docs/pins/code-cited-generations.json`` names each one in full, and drops one only when nothing
    names it any more.
    """
    import re

    root = retention.DOCS.parent
    named: dict[str, str] = {}

    def baselines(value):
        if isinstance(value, dict):
            for key, item in value.items():
                if key == "required_baselines":
                    for seed in item:
                        if match := re.fullmatch(r"rebuild-seeds/([a-z][a-z0-9_-]*)/([0-9a-f]{64})", seed):
                            named[match[2]] = match[1]
                baselines(item)
        elif isinstance(value, list):
            for item in value:
                baselines(item)

    baselines(json.loads((root / "src/spicy_regs/source_catalog/config/registry.v1.json").read_text()))
    for name in ("join_measurements.json", "table_joins.json"):
        text = (root / "src/spicy_regs" / name).read_text()
        named.update((digest, family) for family, digest in retention._KEY.findall(text))
    pins = json.loads((retention.DOCS / "pins/code-cited-generations.json").read_text())
    pinned = {pin["artifactDigest"].removeprefix("sha256:"): pin["family"] for pin in pins["generations"]}
    assert pinned == named
    for pin in pins["generations"]:
        assert pin["storedAtListing"] in {"members", "root only", "absent"}, pin
        assert (pin["storedBytes"] is None) == (pin["storedAtListing"] != "members"), pin
    stored = {digest: retention.Generation(family, digest) for digest, family in named.items()}
    assert set(retention.note_pins(retention._notes(), stored)) == set(named)


def _seed_ddk_release(remote, *, release_id: str, family: str, digest: str, write_pointer: bool = True) -> dict[str, str]:
    lock_bytes = json.dumps({"release_id": release_id, "family": family}).encode()
    lock_sha = hashlib.sha256(lock_bytes).hexdigest()
    lock_key = f"ddk-catalogs/spicy-regs/releases/{release_id}/catalog/catalog.lock.json"
    remote.objects[lock_key] = lock_bytes

    manifest = {
        "release_id": release_id,
        "catalog_artifacts": [
            {"name": "catalog.lock.json", "remote_key": lock_key, "sha256": lock_sha, "size": len(lock_bytes)}
        ],
        "logical_tables": [
            {
                "table_name": family,
                "members": [
                    {
                        "remote_key": f"generations/{family}/{digest}/{family}.parquet",
                        "url": f"https://data.spicygov.ai/generations/{family}/{digest}/{family}.parquet",
                    }
                ],
            }
        ],
    }
    manifest_bytes = json.dumps(manifest).encode()
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    manifest_key = f"ddk-catalogs/spicy-regs/releases/{release_id}/catalog/release.manifest.json"
    remote.objects[manifest_key] = manifest_bytes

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

