"""Prepare a pinned legacy rulemaking snapshot locally, preserving exact inputs.

This explicit import keeps the source files and writes receipt-free public
tables. It runs locally and leaves the selected snapshot pointer in place.
"""
from __future__ import annotations

from hashlib import file_digest, sha256
import json
from pathlib import Path
import shutil

import pyarrow.parquet as pq

from spicy_regs.ontology.common import RunContext
from spicy_regs.pipelines.rulemaking_dataset import RulemakingDatasetPipeline
from spicy_regs.sources.publication import INDEX_LIMIT, SNAPSHOT_FORMAT_VERSIONS, SNAPSHOT_ID


def digest(path: Path) -> str:
    with path.open('rb') as stream:
        return file_digest(stream, 'sha256').hexdigest()


def _object(raw: bytes) -> dict:
    def unique(pairs):
        result = {}
        for name, value in pairs:
            if name in result:
                raise ValueError('Snapshot JSON repeats a property')
            result[name] = value
        return result

    if len(raw) > INDEX_LIMIT:
        raise ValueError('Snapshot JSON exceeds reader limit')
    value = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(value, dict):
        raise ValueError('Snapshot JSON must be an object')
    return value


def prepare_snapshot(*, pointer: Path, manifest: Path, sources: Path, destination: Path,
                     expected_pointer_sha256: str, expected_manifest_sha256: str,
                     generation_id: str, asserted_at: str) -> Path:
    """Admit only the named, hash-pinned complete legacy snapshot; never reset IDs."""
    pointer_bytes, manifest_bytes = pointer.read_bytes(), manifest.read_bytes()
    if sha256(pointer_bytes).hexdigest() != expected_pointer_sha256 or sha256(manifest_bytes).hexdigest() != expected_manifest_sha256:
        raise ValueError('Pinned rulemaking pointer or manifest changed')
    old_pointer, old = _object(pointer_bytes), _object(manifest_bytes)
    snapshot = old_pointer.get('snapshot_id', '')
    prefix = f'materialized/rulemaking/snapshots/{snapshot}/'
    if (not SNAPSHOT_ID.fullmatch(snapshot) or old_pointer.get('dataset') != 'rulemaking'
            or old_pointer.get('format_version') not in SNAPSHOT_FORMAT_VERSIONS
            or old_pointer.get('manifest_key') != prefix + 'manifest.json'
            or old.get('dataset') != 'rulemaking' or old.get('snapshot_id') != snapshot
            or old.get('format_version') != old_pointer['format_version'] or old.get('etlReceipts') is not None):
        raise ValueError('Expected one coherent legacy rulemaking snapshot')
    pipeline = RulemakingDatasetPipeline(skip_upload=True)
    if set(old.get('artifacts', {})) != set(pipeline.published_outputs):
        raise ValueError('Legacy rulemaking artifact membership differs from producer outputs')
    for name in pipeline.published_outputs:
        path, record = sources / name, old['artifacts'][name]
        if (record.get('remote_key') != prefix + name or record.get('visibility') != 'public'
                or path.stat().st_size != record.get('bytes') or digest(path) != record.get('sha256')
                or pq.ParquetFile(path).metadata.num_rows != record.get('rows')):
            raise ValueError(f'{name}: pinned legacy artifact differs')
    destination.mkdir(parents=True, exist_ok=False)
    retained = destination / 'retained'
    retained.mkdir()
    (retained / 'latest.json').write_bytes(pointer_bytes)
    (retained / 'manifest.json').write_bytes(manifest_bytes)
    if digest(retained / 'latest.json') != expected_pointer_sha256 or digest(retained / 'manifest.json') != expected_manifest_sha256:
        raise ValueError('Retained pointer or manifest changed during capture')
    for name in pipeline.published_outputs:
        shutil.copyfile(sources / name, retained / name)
        if digest(retained / name) != old['artifacts'][name]['sha256']:
            raise ValueError(f'{name}: artifact changed during capture')
        shutil.copyfile(retained / name, destination / name)
    context = RunContext.resolve(run_id=generation_id, asserted_at=asserted_at, prefix='rulemaking-migration')
    pipeline.write_public_outputs(destination)
    checks = {}
    for name in pipeline.published_outputs:
        rows = pq.ParquetFile(destination / name).metadata.num_rows
        if rows != old['artifacts'][name]['rows']:
            raise ValueError(f'{name}: mapped row count differs from pinned legacy artifact')
        checks[name] = {'published_rows': rows, 'retained_sha256': old['artifacts'][name]['sha256']}
    inputs = {**old.get('inputs', {}), 'legacy_snapshot': {'pointer_sha256': expected_pointer_sha256,
                                  'manifest_sha256': expected_manifest_sha256,
                                  'snapshot_id': snapshot, 'manifest': old},
              'previous_snapshot_id': snapshot}
    result, _, _ = pipeline._write_publication_files(destination, context=context, stages=(), input_snapshot=inputs)
    (destination / 'migration-checks.json').write_text(json.dumps(checks, indent=2) + '\n')
    return result
