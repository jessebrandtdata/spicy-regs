"""Pin a family's live generation as the last with receipts, for its tables whose receipts are retired (ss-vse3).

    uv run --frozen --extra comments-reader python scripts/pin_receipt_archive.py comment-attributes

Run it in the change that retires them, as late as possible before it merges: publication refuses the first
receipts-free generation unless docs/pins/receipt-archive.json pins the live one. For every dataset the family's live
receipts list that its installed policy marks retired, it writes the entry (family, digest, publication instant,
receipts key) and stages that generation's root as tests/fixtures/receipt_archive/<digest>.json.gz, which
tests/test_receipt_archive_pins.py checks the entry against; a root no entry names any more is removed. It refuses
when the family publishes no receipts: then its pin is already the last receipts generation and must not move.
For rulemaking, it reads the materialized pointer and pins the exact snapshot manifest bytes.
"""

from __future__ import annotations

import argparse
import gzip
from hashlib import sha256
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PINS = ROOT / "docs/pins/receipt-archive.json"
ROOTS = ROOT / "tests/fixtures/receipt_archive"


def _live_archive(family: str, base_url: str) -> tuple[list[str], dict, str, bytes]:
    from spicy_regs.sources import publication

    if family == "rulemaking":
        documents = {}

        def read(url, **kwargs):
            documents[url] = publication._bounded_get(url, **kwargs)
            return documents[url]

        snapshot = publication.load_rulemaking_snapshot(base_url, read=read)
        receipt = publication.rulemaking_receipt(snapshot) if snapshot is not None else None
        if snapshot is None or receipt is None:
            raise SystemExit(f"{family} publishes no receipts: its last receipted snapshot is pinned already")
        raw = documents[f"{base_url.rstrip('/')}/{snapshot['manifest_key']}"]
        snapshot_id = snapshot["snapshot_id"]
        return receipt["datasets"], {
            "family": family, "snapshotId": snapshot_id, "manifestSha256": "sha256:" + sha256(raw).hexdigest(),
            "publishedAt": snapshot["manifest"]["asserted_at"], "receipts": receipt["remote_key"],
        }, f"{snapshot_id}.manifest.json.gz", raw
    entry = publication.current_index(base_url)["families"][family]
    receipts = entry.get("etlReceipts")
    if receipts is None:
        raise SystemExit(f"{family} publishes no receipts: its last receipts generation is pinned already")
    raw, root = publication.load_family_root(base_url, entry)
    digest = entry["artifactDigest"].removeprefix("sha256:")
    if root["artifactDigest"] != entry["artifactDigest"]:
        raise SystemExit(f"{family}: the root read back is {root['artifactDigest']}, not the live {digest}")
    return receipts["datasets"], {
        "family": family, "artifactDigest": entry["artifactDigest"], "publishedAt": entry["publishedAt"],
        "receipts": f"generations/{family}/{digest}/{receipts['key']}",
    }, f"{digest}.json.gz", raw


def _fixture_name(item: dict) -> str:
    if "snapshotId" in item:
        return f"{item['snapshotId']}.manifest.json.gz"
    return f"{item['artifactDigest'].removeprefix('sha256:')}.json.gz"


def pin(family: str, base_url: str) -> dict[str, dict]:
    """Write archive pins for retired datasets with live receipts."""
    from spicy_regs.subject_catalog import retired_receipt_datasets

    datasets, archive, fixture, raw = _live_archive(family, base_url)
    retired = set(datasets) & retired_receipt_datasets()
    if not retired:
        raise SystemExit(f"{family}: none of {datasets} is marked receipts_retired")
    document = json.loads(PINS.read_text())
    prior_for_datasets = {
        _fixture_name(document["archives"][name])
        for name in retired
        if name in document["archives"]
    }
    written = dict.fromkeys(sorted(retired), archive)
    document["archives"] = dict(sorted({**document["archives"], **written}.items()))
    PINS.write_text(json.dumps(document, indent=2) + "\n")
    (ROOTS / fixture).write_bytes(gzip.compress(raw, mtime=0))
    named = {_fixture_name(item) for item in document["archives"].values()}
    test_text = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in (ROOT / "tests").rglob("*.py"))
    for stale_name in prior_for_datasets - named:
        stem = stale_name.removesuffix(".manifest.json.gz").removesuffix(".json.gz")
        if stem not in test_text:
            (ROOTS / stale_name).unlink(missing_ok=True)
    return written


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Pin a family's live generation as its last with receipts.")
    parser.add_argument("family")
    parser.add_argument("--base-url", default="https://data.spicygov.ai")
    args = parser.parse_args(argv)
    print(json.dumps(pin(args.family, args.base_url), indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
