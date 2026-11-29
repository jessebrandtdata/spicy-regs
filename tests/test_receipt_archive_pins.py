"""Every retired table pins the last snapshot or generation holding its receipts (ss-ag1j).

Weekly retention keeps a family's last three generations and any generation a ``docs/`` file cites by eight or more
hex digits (``generation_retention.note_pins``). The last generation a family published with per-row receipts holds
the only complete copy of them, so ``docs/pins/receipt-archive.json`` cites it, in the same change that retires them.
Publication checks the pin at cutover. These tests match every pin to its archived root.
"""

import gzip
from hashlib import sha256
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


def _document(archives):
    return json.dumps({"format": retention.RECEIPT_ARCHIVE_FORMAT, "version": 1, "archives": archives}).encode()


def test_every_retired_table_has_an_archive_pin_and_every_pin_a_retired_table():
    subject_catalog.retired_receipt_datasets.cache_clear()
    pins = retention.receipt_archive_pins()
    never = retention.receipt_archive_never_published()
    assert set(pins).isdisjoint(never)
    assert set(pins) | set(never) == subject_catalog.retired_receipt_datasets()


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
    from rulespec_artifacts import expected_artifact_digest, parse_canonical_json

    for dataset, pin in retention.receipt_archive_pins().items():
        if "snapshotId" in pin:
            continue
        digest = pin["artifactDigest"]
        path = ROOTS / (digest.removeprefix("sha256:") + ".json.gz")
        assert path.is_file(), f"{dataset}: commit the pinned generation's artifact.json as {path.name}"
        root = parse_canonical_json(gzip.decompress(path.read_bytes()))
        assert expected_artifact_digest(root) == digest, dataset
        receipts = root["spec"]["etlReceipts"]
        assert root["spec"]["family"] == pin["family"], dataset
        assert dataset in [policy["dataset"] for policy in receipts["policies"]], dataset
        assert pin["receipts"] == f"generations/{pin['family']}/{digest.removeprefix('sha256:')}/{receipts['key']}"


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


def test_retention_keeps_every_pinned_generation():
    pins = retention.receipt_archive_pins()
    identities = {pin["snapshotId"] if "snapshotId" in pin else pin["artifactDigest"].removeprefix("sha256:")
                  for pin in pins.values()}
    named = retention.note_pins(retention._notes(), identities)
    pin_file = str(retention.RECEIPT_ARCHIVE.relative_to(retention.DOCS.parent))
    assert all(pin_file in named.get(identity, ()) for identity in identities)


def test_generation_retention_cannot_delete_the_archived_snapshot():
    plan = {"format": retention.PLAN_FORMAT, "version": 1, "bucket": "test", "delete": [RULEMAKING_PREFIX]}
    with pytest.raises(publication.PublicationError, match="only managed generation prefixes"):
        retention.execute(None, "test", plan, plan)


def test_the_docs_scan_finds_a_pin_written_in_this_shape():
    """The mechanism on a synthetic entry, so it is proven before any table retires."""
    text = _document({"federal_register": _pin()}).decode()
    named = retention.note_pins([("docs/pins/receipt-archive.json", text)],
                                {DIGEST: retention.Generation("federal-register", DIGEST)})
    assert named == {DIGEST: {"docs/pins/receipt-archive.json"}}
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
