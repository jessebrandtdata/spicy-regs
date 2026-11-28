"""Build bounded derived opinion text from captured, literally offered PDF URLs."""
from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable, Mapping, Sequence
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.generations import build_generation, verify_generation
from spicy_regs.native_types import described_schema
from spicy_regs.sources import publication, r2
from spicy_regs.court_subjects import REFUSED, SUBJECT_SCHEMAS, normalize_court_row, pdf_failure
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.pdf_text import PdfTextResult, extract_pdf_text

INPUT_COLUMNS = (
    'opinion_id', 'cluster_id', 'source_url', 'resolved_url', 'source_sha256',
    'native_sha1', 'actual_sha1', 'sha1_matches', 'text_content',
    'pdf_extraction_results_json', 'observed_at', 'extractor', 'extractor_version',
    'parent_opinion_publication_json',
)
SCHEMA = SUBJECT_SCHEMAS['court_opinion_pdf_extractions']
COLUMNS = tuple(SCHEMA.names)
FAMILY = 'court-opinion-pdf-extractions'
KEY = 'court_opinion_pdf_extractions.parquet'


def shape_captured_opinion(
    opinion: Mapping[str, Any], capture: Any, *, parent: Mapping[str, Any],
    extract: Callable[[bytes], PdfTextResult] = extract_pdf_text,
) -> dict:
    """A mismatched native digest records refusal and never supplies opinion text."""
    identity = str(opinion.get('opinion_id', ''))
    cluster = str(opinion.get('cluster_id', ''))
    if not identity.isdecimal() or int(identity) <= 0 or not cluster.isdecimal() or int(cluster) <= 0:
        raise ValueError('Expected positive native opinion and cluster IDs')
    if capture.url != opinion.get('download_url'):
        raise ValueError('Capture is not the literal offered opinion URL')
    native = opinion.get('sha1')
    if not isinstance(native, str) or len(native) != 40 or any(c not in '0123456789abcdef' for c in native):
        raise ValueError('Native opinion SHA-1 is absent or unsupported')
    actual = hashlib.sha1(capture.body).hexdigest()
    digest = 'sha256:' + hashlib.sha256(capture.body).hexdigest()
    matches = actual == native
    result = extract(capture.body) if matches else None
    diagnostic = {
        'url': capture.url, 'source_sha256': digest,
        'status': result.status.value if result else 'native_digest_mismatch',
        'page_count': result.page_count if result else None,
        'error': result.error if result else 'Captured bytes differ from held native SHA-1',
    }
    return dict(zip(INPUT_COLUMNS, (
        identity, cluster, capture.url, capture.resolved_url, digest, native, actual,
        str(matches).lower(), result.text if result and result.ok else None,
        json.dumps([diagnostic]), capture.observed_at, 'spicy_regs.transforms.pdf_text/pypdf',
        version('pypdf'), json.dumps(dict(parent), sort_keys=True),
    ), strict=True))



def merge_extractions(prior: pa.Table, fresh: pa.Table) -> pa.Table:
    """Keep distinct captured bodies; replace only the same opinion/body extraction."""
    rows = {}
    for table in (prior, fresh):
        seen = set()
        for row in table.to_pylist():
            key = (row['opinion_id'], row['source_sha256'])
            if any(value is None for value in key) or key in seen:
                raise ValueError('Missing or duplicate opinion/body identity in one input')
            seen.add(key)
            rows[key] = row
    return pa.Table.from_pylist([rows[key] for key in sorted(rows)], schema=SCHEMA)


def qualify_parent_opinions(parent: Mapping, paths: Sequence[Path], opinions: Sequence[Mapping]) -> None:
    """Prove each requested observation belongs to all exact selected parent bytes.

    URLs and digests are compared only after complete member hash/row admission.
    A duplicate native ID never supplies a singular parent, even with equal values.
    No acquisition, current pointer lookup or receipt decoding happens here.
    """
    declared = parent.get("tables", {}).get("court_opinions.parquet")
    if not isinstance(declared, Mapping) or not paths:
        raise ValueError("Exact selected parent opinion members are required")
    members = declared.get("members") or [declared]
    if len(paths) != len(members):
        raise ValueError("Selected parent opinion member count differs")
    wanted = {str(opinion.get("opinion_id")): opinion for opinion in opinions}
    matches = {key: [] for key in wanted}
    fields = ("opinion_id", "cluster_id", "download_url", "sha1")
    for path, member in zip(paths, members):
        before = path.stat()
        def stamp(stat):
            return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
        with path.open("rb") as body:
            digest = "sha256:" + hashlib.file_digest(body, "sha256").hexdigest()
        if digest != member.get("sha256") or before.st_size != member.get("byteSize"):
            raise ValueError("Parent opinion bytes differ from selected publication")
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != member.get("rows") or not set(fields) <= set(parquet.schema_arrow.names):
            raise ValueError("Selected parent opinion rows or capture qualification fields differ")
        for batch in parquet.iter_batches(columns=list(fields), batch_size=4096):
            for row in batch.to_pylist():
                if row["opinion_id"] in wanted:
                    matches[row["opinion_id"]].append(row)
        if stamp(before) != stamp(path.stat()):
            raise ValueError("Selected parent opinion changed during qualification")
    for key, opinion in wanted.items():
        if len(matches[key]) != 1 or any(matches[key][0][field] != opinion.get(field) for field in fields):
            raise ValueError("Requested opinion is missing, ambiguous or differs from selected native parent")


def prepare_captured_opinions(
    output: Path, items: Sequence[tuple[Mapping[str, Any], Any]], *,
    read_snapshot: dict, public_url: str, max_records: int = 10,
    max_capture_bytes: int = 16 * 1024 * 1024,
    parent_subjects: Sequence[Path] = (),
    offline: bool = False,
) -> dict:
    """Seal an explicit bounded cohort using existing generation/evidence APIs.

    New body digests remain separate versions. A repeated opinion/body pair
    replaces only its extraction, retaining all other captured versions and opinions.
    The caller acquires through the supported provider and passes retained captures.
    """
    if not items or len(items) > max_records:
        raise ValueError('Opinion extraction cohort exceeds its explicit record bound')
    ids = [str(item[0].get('opinion_id')) for item in items]
    if len(set(ids)) != len(ids):
        raise ValueError('Repeated opinion IDs require explicit version selection')
    if any(len(capture.body) > max_capture_bytes for _, capture in items):
        raise ValueError('Opinion capture exceeds its explicit byte bound')
    publication.preflight_receipt_cutover(
        [KEY.removesuffix(".parquet")],
        public_url=public_url,
        offline=offline,
        read_snapshot=read_snapshot,
    )
    if (offline or not public_url.strip()) and FAMILY in read_snapshot.get("families", {}):
        raise ValueError("Offline PDF preparation cannot carry a remote prior extraction generation")
    parent = read_snapshot['families']['court-opinions']
    qualify_parent_opinions(parent, parent_subjects, [opinion for opinion, _ in items])
    output.mkdir(parents=True, exist_ok=False)
    evidence = CaptureEvidence(output, FAMILY)
    evidence.inherit(read_snapshot, public_url=public_url)
    rows = []
    for opinion, capture in items:
        row = shape_captured_opinion(opinion, capture, parent=parent)
        evidence.retain_bytes(capture.body, stage='opinion-pdf-retained-input',
                              requested_url=capture.url, resolved_url=capture.resolved_url,
                              observed_at=capture.observed_at, media_type=capture.media_type)
        evidence.event('opinion-pdf-capture', opinion=dict(opinion),
                       requested_url=capture.url, resolved_url=capture.resolved_url,
                       observed_at=capture.observed_at, media_type=capture.media_type,
                       sha256=row['source_sha256'], byte_size=len(capture.body),
                       parent_opinion_generation=parent, extraction=row)
        try:
            mapped = normalize_court_row(KEY.removesuffix(".parquet"), row)
            if reason := pdf_failure(mapped):
                raise ValueError(f"Opinion body unavailable: {reason}")
        except REFUSED as error:
            evidence.event("opinion-pdf-extraction-refused", opinion_id=row["opinion_id"],
                           source_sha256=row["source_sha256"], error=str(error))
        else:
            rows.append(mapped)
    path = output / KEY
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    if FAMILY in read_snapshot['families']:
        prior_member = publication.single_member(read_snapshot, KEY)
        if prior_member.byte_size is None or prior_member.byte_size > 256 * 1024 * 1024:
            raise ValueError('Prior extraction table exceeds its explicit byte bound')
        prior_path = output / 'prior.parquet'
        r2.get_r2_client().download_file(os.getenv('R2_BUCKET', 'spicy-regs'), prior_member.path, str(prior_path))
        with prior_path.open('rb') as stream:
            digest = 'sha256:' + hashlib.file_digest(stream, 'sha256').hexdigest()
        if prior_path.stat().st_size != prior_member.byte_size or digest != prior_member.sha256:
            raise ValueError('Prior extraction bytes differ from selected publication')
        with pq.ParquetFile(prior_path) as prior:
            if prior.metadata.num_rows > 10000:
                raise ValueError('Prior extraction table exceeds row bound')
            if prior.metadata.num_rows != prior_member.rows:
                raise ValueError("Prior extraction row count differs from selected publication")
            if not prior.schema_arrow.equals(SCHEMA):
                raise ValueError("Prior extraction table must use the native subject schema")
            prior_table = prior.read()
        table = merge_extractions(prior_table, table)
        evidence.event('preserving-extraction-merge', prior_sha256=digest, prior_rows=len(prior_table),
                       fresh_rows=len(rows), output_rows=len(table),
                       identity=['opinion_id', 'source_sha256'],
                       meaning='Different bodies retain separate versions; same opinion/body replaces extraction only.')
    pq.write_table(table, path, compression="zstd")
    # Contextual snapshot shim: spicygov/scripts/congress_coverage.py:463 reads
    # spec.readSnapshot.families["court-opinion-clusters"] from this family's root even though only
    # court-opinions is a declared parent. Retire once congress_coverage.py drops that lookup.
    artifact = build_generation(output / 'generation', family=FAMILY, files=[path], expected_keys=[KEY],
                                schemas={KEY.removesuffix(".parquet"): described_schema(SCHEMA)},
                                read_snapshot=read_snapshot, inputs=evidence.inputs(),
                                extra_snapshot_families=('court-opinion-clusters',),
                                parents={'court_opinions.parquet': {
                                    'sha256': parent['tables']['court_opinions.parquet']['sha256'],
                                    'byteSize': parent['tables']['court_opinions.parquet']['byteSize'],
                                    'family': 'court-opinions', 'artifactDigest': parent['artifactDigest'],
                                }})
    verify_generation(output / 'generation', expected_pin=artifact.pin)
    evidence.finish()
    return {'candidate_pin': artifact.pin.as_dict(), 'generation_directory': str(output / 'generation'),
            'evidence_directory': str(evidence.artifact_dir), 'rows': pq.ParquetFile(path).metadata.num_rows,
            'parent_opinion_generation': parent, 'status': 'verified_local_candidate_not_published'}
