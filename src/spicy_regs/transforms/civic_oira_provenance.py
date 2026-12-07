"""Bind legacy Civic OIRA rows to verified review XML without replacing the selected member."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq

FORMAT = "civic-oira-xml-provenance/v1"
SHA256 = re.compile(r"[0-9a-f]{64}")
# Agency names and acronyms come from a separate agency directory. These
# columns are all review-file-derived values in the published schema.
XML_FIELDS = (
    "source_file", "rin", "title", "stage", "review_status", "received_date", "concluded_date",
    "review_days", "review_outcome", "economically_significant", "major", "legal_deadline",
    "review_extended", "published_date", "flags_json",
)


def _key(row):
    values = [row[name] for name in XML_FIELDS]
    if values[-1]:
        values[-1] = json.dumps(json.loads(values[-1]), sort_keys=True)
    return tuple(values)


def reconcile(member: Path, manifests: list[dict]) -> dict:
    from spicy_docs.sources.oira import parse_reviews_xml
    from spicy_regs.transforms.build_oira import _shape_review

    sources = {}
    for record in manifests:
        name = record["name"]
        if name in sources:
            raise ValueError(f"Ambiguous original version for {name}")
        digest = record["sha256"]
        blob = Path(record["path"]).read_bytes()
        if hashlib.sha256(blob).hexdigest() != digest:
            raise ValueError(f"Original XML digest mismatch for {name}")
        rows = parse_reviews_xml(blob, source_file=name)
        sources[name] = digest, Counter(_key(_shape_review(row, {})) for row in rows)

    by_key = defaultdict(list)
    with member.open("rb") as stream:
        member_sha = hashlib.file_digest(stream, "sha256").hexdigest()
        stream.seek(0)
        table = pq.read_table(stream, columns=list(XML_FIELDS))
        for ordinal, row in enumerate(table.to_pylist()):
            by_key[_key(row)].append(ordinal)
    held = []
    for key, ordinals in by_key.items():
        original = sources.get(key[0])
        if original is None or original[1][key] < len(ordinals):
            held.extend(ordinals)
    return {
        "format": FORMAT, "member_sha256": member_sha, "row_count": table.num_rows,
        "source_files": {k: v[0] for k, v in sorted(sources.items())}, "unmatched_rows": sorted(held),
    }


def load_proof(path: Path, member_sha: str, rows: int) -> tuple[dict[str, str], set[int]]:
    proof = json.loads(path.read_text())
    if (proof.get("format"), proof.get("member_sha256"), proof.get("row_count")) != (FORMAT, member_sha, rows):
        raise ValueError("OIRA provenance receipt does not cover this exact selected member")
    files = proof["source_files"]
    held = proof["unmatched_rows"]
    if not isinstance(files, dict) or not all(isinstance(v, str) and SHA256.fullmatch(v) for v in files.values()):
        raise ValueError("Invalid OIRA original XML digests")
    if not isinstance(held, list) or any(type(i) is not int or i < 0 or i >= rows for i in held):
        raise ValueError("Invalid OIRA row dispositions")
    return files, {int(i) for i in held}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("member", type=Path)
    parser.add_argument("originals_manifest", type=Path, help="JSON array with XML name, local path and SHA-256")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    proof = reconcile(args.member, json.loads(args.originals_manifest.read_text()))
    args.output.write_text(json.dumps(proof, indent=2) + "\n")


if __name__ == "__main__":
    main()
