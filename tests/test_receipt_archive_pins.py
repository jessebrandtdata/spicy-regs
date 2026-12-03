"""Historical receipt-archive pin records for retired tables (ss-ag1j, unpinned from R2 retention under ss-cn90).

``docs/pins/receipt-archive.json`` records the last generation or rulemaking snapshot each retired dataset published
with per-row ETL receipts. Under ``ss-cn90``, R2 retention reads only ``docs/pins/pins.json`` (no ``docs/`` regex
scanning), so ``receipt-archive.json`` no longer pins superseded R2 generations. These tests still validate its
historical structure against the archived root fixtures until retired receipt modules are removed.
"""

import gzip
from hashlib import sha256
from itertools import combinations
import json
from pathlib import Path

import pytest

from spicy_regs import generation_retention as retention
from spicy_regs import subject_catalog
from spicy_regs.sources import publication

DIGEST = "ab" * 32


def _pin(family="federal-register", digest=DIGEST, **changed):
    return {"family": family, "artifactDigest": f"sha256:{digest}", "publishedAt": "2026-11-10T21:30:00+00:00",
            "receipts": f"generations/{family}/{digest}/etl_receipts.parquet", **changed}


def _document(archives, **sections):
    return json.dumps({"format": retention.RECEIPT_ARCHIVE_FORMAT, "version": 1,
                       "archives": archives, **sections}).encode()


#: Datasets whose families were unpublished after receipt retirement (ss-e95i); their historical pin in
#: ``docs/pins/receipt-archive.json`` stays intact while their installed policy file is removed.
UNPUBLISHED_ARCHIVED = frozenset({"court_opinion_pdf_extractions"})


def test_every_installed_policy_is_retired_and_accounted_for_by_the_archive():
    groups = (set(retention.receipt_archive_pins()),
              set(retention.receipt_archive_never_published()),
              set(retention.shared_log_archive_pins()))
    assert tuple(map(len, groups)) == (143, 4, 2)
    assert all(left.isdisjoint(right) for left, right in combinations(groups, 2))
    assert UNPUBLISHED_ARCHIVED <= groups[0]
    assert UNPUBLISHED_ARCHIVED.isdisjoint(subject_catalog.descriptors())
    assert set.union(*groups) - UNPUBLISHED_ARCHIVED == subject_catalog.retired_receipt_datasets() == set(subject_catalog.descriptors())


def test_never_published_with_receipts_refuses_overlap_or_blank_reason():
    overlap = json.dumps({
        "format": retention.RECEIPT_ARCHIVE_FORMAT,
        "version": 1,
        "archives": {"federal_register": _pin()},
        "never_published_with_receipts": {
            "federal_register": {"family": "federal-register", "reason": "duplicate"},
        },
    }).encode()
    with pytest.raises(ValueError, match="both archives"):
        retention.receipt_archive_never_published(overlap)
    blank = json.dumps({
        "format": retention.RECEIPT_ARCHIVE_FORMAT,
        "version": 1,
        "archives": {},
        "never_published_with_receipts": {
            "court_opinion_texts": {"family": "court-opinion-texts", "reason": "   "},
        },
    }).encode()
    with pytest.raises(ValueError, match="Invalid never_published_with_receipts"):
        retention.receipt_archive_never_published(blank)


#: Each pinned generation's own root (artifact.json, gzipped, fetched once from the public bucket when it was pinned).
ROOTS = Path(__file__).parent / "fixtures/receipt_archive"
SHARED_ROOTS = ROOTS / "shared_logs"
RULEMAKING_SNAPSHOT_ID = "snapshot_c655e67ba7117875b975f0004f6fc670"
RULEMAKING_MANIFEST_SHA256 = "sha256:bd6b495eb3c781215000da2fce445b3530d48540ebdf637a88e7b543734fd5c3"
RULEMAKING_PREFIX = f"materialized/rulemaking/snapshots/{RULEMAKING_SNAPSHOT_ID}"
RULEMAKING_MANIFEST = ROOTS / f"{RULEMAKING_SNAPSHOT_ID}.manifest.json.gz"


def test_each_pin_names_a_generation_that_holds_that_tables_receipts():
    """Checked against the pinned generation's own root, not against the pin file: the root's digest is recomputed
    from its content, so a pin edited to any other generation finds no root of that digest, or one that does not
    state receipts for the table.

    What it cannot see: that the bucket still holds that generation (retention deletes members it does not keep), and
    that it is the family's last generation with receipts (publication checks that when they are dropped).
    """
    for dataset, pin in retention.receipt_archive_pins().items():
        if "snapshotId" not in pin:
            assert dataset in _archived_receipt_policies(pin, ROOTS)


def _archived_receipt_policies(pin, fixture_dir):
    from rulespec_artifacts import expected_artifact_digest, parse_canonical_json

    digest = pin["artifactDigest"]
    stem = digest.removeprefix("sha256:")
    path = fixture_dir / f"{stem}.json.gz"
    assert path.is_file(), f"Missing pinned generation root {path.name}"
    root = parse_canonical_json(gzip.decompress(path.read_bytes()))
    assert root["artifactDigest"] == expected_artifact_digest(root) == digest
    receipts = root["spec"]["etlReceipts"]
    assert root["spec"]["family"] == pin["family"]
    assert pin["receipts"] == f"generations/{pin['family']}/{stem}/{receipts['key']}"
    return {policy["dataset"]: policy for policy in receipts["policies"]}


def test_shared_log_pins_cover_every_archived_family():
    logs = retention.shared_log_archive_pins()
    assert logs.keys() == subject_catalog.shared_receipt_logs()
    archives = retention.receipt_archive_pins()
    assert logs.keys().isdisjoint(archives)
    assert logs.keys().isdisjoint(retention.receipt_archive_never_published())
    ordinary = {pin["artifactDigest"]: pin for pin in archives.values() if "artifactDigest" in pin}
    shared = {pin["artifactDigest"]: pin for families in logs.values() for pin in families.values()}
    extra = shared.keys() - ordinary.keys()
    assert {p.name for p in SHARED_ROOTS.glob("*.json.gz")} == {
        digest.removeprefix("sha256:") + ".json.gz" for digest in extra
    }
    policies = {digest: _archived_receipt_policies(pin, SHARED_ROOTS if digest in extra else ROOTS)
                for digest, pin in (ordinary | shared).items()}
    present = {(log, pin["family"]) for digest, pin in (ordinary | shared).items()
               for log in policies[digest].keys() & logs.keys()}
    assert {(log, family) for log, families in logs.items() for family in families} == present
    for log, families in logs.items():
        for pin in families.values():
            assert policies[pin["artifactDigest"]][log]["receipt_only"] is True


@pytest.mark.parametrize(("shared", "error"), [
    ([], "installed shared receipt logs"),
    ({"federal_register": {"federal-register": "federal_register"}}, "installed shared receipt logs"),
    ({"congress_acquisition": {}}, "by family"),
    ({"congress_acquisition": {"federal-register": "missing"}}, "Unknown receipt archive reference"),
    ({"congress_acquisition": {"bill-family": "federal_register"}}, "same family"),
    ({"congress_acquisition": {"bill-family": _pin()}}, "same family"),
    ({"congress_acquisition": {"federal-register": _pin(digest="ab")}}, "Invalid receipt archive pin"),
])
def test_bad_shared_log_archive_refs_are_refused(shared, error):
    raw = _document({"federal_register": _pin()}, shared_log_archives=shared)
    with pytest.raises(ValueError, match=error):
        retention.shared_log_archive_pins(raw)


def test_rulemaking_pins_match_the_archived_manifest():
    from spicy_regs.data_dictionary import RULEMAKING_TABLES

    raw = gzip.decompress(RULEMAKING_MANIFEST.read_bytes())
    assert "sha256:" + sha256(raw).hexdigest() == RULEMAKING_MANIFEST_SHA256
    manifest = json.loads(raw)
    receipt = publication.rulemaking_receipt({
        "snapshot_id": RULEMAKING_SNAPSHOT_ID, "manifest_key": f"{RULEMAKING_PREFIX}/manifest.json",
        "manifest": manifest,
    })
    assert receipt is not None and set(receipt["datasets"]) == set(RULEMAKING_TABLES)
    assert receipt["generationId"] == "rulemaking-20261127T090906Z"
    assert receipt["remote_key"] == f"{RULEMAKING_PREFIX}/etl_receipts.parquet"
    pins = {name: pin for name, pin in retention.receipt_archive_pins().items() if "snapshotId" in pin}
    assert pins == dict.fromkeys(RULEMAKING_TABLES, {
        "family": "rulemaking", "snapshotId": RULEMAKING_SNAPSHOT_ID, "manifestSha256": RULEMAKING_MANIFEST_SHA256,
        "publishedAt": manifest["asserted_at"], "receipts": receipt["remote_key"],
    })


def test_receipt_archive_is_unpinned_from_retention_under_ss_cn90():
    """Receipt archive entries stay valid as a historical record, but docs/pins/pins.json is the sole local pin file."""
    explicit = retention.load_explicit_pins()
    archived_digests = {
        pin["artifactDigest"].removeprefix("sha256:")
        for pin in retention.receipt_archive_pins().values()
        if "artifactDigest" in pin
    }
    archived_digests |= {
        pin["artifactDigest"].removeprefix("sha256:")
        for families in retention.shared_log_archive_pins().values()
        for pin in families.values()
    }
    assert archived_digests.isdisjoint(explicit.generations)
    assert RULEMAKING_SNAPSHOT_ID not in explicit.materialized_snapshots


def test_generation_retention_cannot_delete_the_archived_snapshot_via_generation_delete():
    plan = {"format": retention.PLAN_FORMAT, "version": 1, "bucket": "test", "delete": [RULEMAKING_PREFIX]}
    with pytest.raises(publication.PublicationError, match="only managed generation prefixes"):
        retention.execute(None, "test", plan, plan)


def test_receipt_archive_reader_still_validates_synthetic_pin_shape():
    assert retention.receipt_archive_pins(_document({"federal_register": _pin()})) == {"federal_register": _pin()}


@pytest.mark.parametrize("pin", [
    _pin(digest="ab" * 16),
    _pin(receipts=f"generations/federal-register/{'cd' * 32}/etl_receipts.parquet"),
    _pin(family="Federal Register"),
    _pin(publishedAt="last night"),
    {key: value for key, value in _pin().items() if key != "publishedAt"},
])
def test_a_pin_that_would_not_keep_the_receipts_it_names_is_refused(pin):
    with pytest.raises(ValueError):
        retention.receipt_archive_pins(_document({"federal_register": pin}))


@pytest.mark.parametrize("change", [
    {"snapshotId": "snapshot_" + "0" * 32},
    {"manifestSha256": "sha256:0000"},
    {"receipts": f"{RULEMAKING_PREFIX}/manifest.json"},
    {"family": "proceedings"},
])
def test_invalid_snapshot_pins_are_refused(change):
    pin = {**retention.receipt_archive_pins()["proceedings"], **change}
    with pytest.raises(ValueError, match="Invalid receipt archive pin"):
        retention.receipt_archive_pins(_document({"proceedings": pin}))
