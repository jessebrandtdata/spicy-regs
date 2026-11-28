"""Court receipts bind native rows, retries and internal processing reads."""
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.court_receipts import (
    POLICIES, build_court_generation, local_receipt_selection, read_court_rows, write_court_rows,
)
from spicy_regs.court_subjects import SUBJECT_SCHEMAS
from spicy_regs.etl_receipts import exact_json, validate_receipt_bundle
from spicy_regs.generations import verify_generation
from spicy_regs.transforms.build_court_opinion_clusters import held_export

WITNESS = {'source_id': 'retained-source', 'source_uri': None,
           'sha256': 'sha256:' + 'a' * 64, 'locator': None, 'body_version': None}


def write(tmp_path, dataset, rows, generation='chosen-build'):
    return write_court_rows(dataset, rows, tmp_path, witnesses=[WITNESS, WITNESS], generation_id=generation)


def test_lists_and_processing_evidence_roundtrip_and_invalid_row_is_receipt_only(tmp_path):
    good = {'cl_docket_id': '1', 'parties_json': '["Agency",null,"","Agency"]',
            'attorneys_json': None, 'firms_json': '[]', 'absolute_url': 'https://example.test/docket/1'}
    bad = {'cl_docket_id': '2', 'parties_json': '[invalid'}
    path = write(tmp_path, 'court_dockets', [good, bad])
    assert pq.read_table(path).to_pylist()[0]['parties'] == ['Agency', None, '', 'Agency']
    assert 'absolute_url' not in pq.read_schema(path).names
    receipt_path, generation = local_receipt_selection(path)
    receipts = pq.read_table(receipt_path).to_pylist()
    assert [r['outcome'] for r in receipts] == ['accepted', 'refused']
    assert receipts[0]['witnesses'][0] == receipts[0]['witnesses'][1]
    assert receipts[0]['witnesses'] == [WITNESS, WITNESS]
    assert receipts[1]['processing_json'] == exact_json({'raw_source_record': bad})
    restored, = read_court_rows(path, dataset='court_dockets')
    assert restored['parties_json'] == good['parties_json']
    assert restored['absolute_url'] == good['absolute_url']
    validate_receipt_bundle({'court_dockets': [path]}, [receipt_path], [POLICIES['court_dockets']], generation_id=generation)


def test_partial_stream_and_duplicate_identity_preserve_the_complete_prior_pair(tmp_path):
    path = write(tmp_path, 'court_citation_map', [{'citing_opinion_id': '1', 'cited_opinion_id': '2', 'depth': '3'}])
    previous = path.resolve()
    previous_bytes = path.read_bytes()
    def interrupted():
        yield {'citing_opinion_id': '1', 'cited_opinion_id': '2', 'depth': '4'}
        raise RuntimeError('source stopped midway')
    with pytest.raises(RuntimeError, match='midway'):
        write(tmp_path, 'court_citation_map', interrupted())
    assert path.resolve() == previous and path.read_bytes() == previous_bytes
    failure_files = list((tmp_path / '.court-etl').glob('failed-*/etl_receipts.parquet'))
    assert len(failure_files) == 1
    assert pq.read_table(failure_files[0]).to_pylist()[0]['outcome'] == 'error'
    with pytest.raises(ValueError, match='Duplicate|ambiguous'):
        write(tmp_path, 'court_citation_map', [{'citing_opinion_id': '1', 'cited_opinion_id': '2'}] * 2)
    assert path.resolve() == previous


def test_cluster_incremental_watermark_reads_native_and_rejects_empty_legacy_generation(tmp_path):
    native = tmp_path / 'court_opinion_clusters.parquet'
    schema = SUBJECT_SCHEMAS['court_opinion_clusters']
    row_defaults = {name: (False if pa.types.is_boolean(schema.field(name).type) else None) for name in schema.names}
    pq.write_table(pa.Table.from_pylist([
        {**row_defaults, 'cluster_id': '10', 'date_created': '2026-06-30T08:00:00Z', 'ingest_source': 'bulk'},
        {**row_defaults, 'cluster_id': '20', 'date_created': '2026-07-01T08:00:00Z', 'ingest_source': 'search'},
    ], schema=schema), native)
    assert 'ingest_source' in pq.read_schema(native).names
    assert held_export(native) == (10, '2026-06-30')
    path = write(tmp_path, 'court_dockets', [{'cl_docket_id': '10', 'parties_json': '[]'}])
    receipt, _ = local_receipt_selection(path)
    with pytest.raises(ValueError, match='generation'):
        held_export(native, receipt_path=receipt, generation_id='')
    copied = tmp_path / 'unbound.parquet'
    copied.write_bytes(path.read_bytes())
    with pytest.raises(ValueError, match='no selected receipt'):
        list(read_court_rows(copied, dataset='court_dockets'))


def _pdf(body=b'pdf', text='Retained opinion', status='ok'):
    return {'opinion_id': '1', 'cluster_id': '2', 'source_sha256': 'sha256:' + hashlib.sha256(body).hexdigest(),
            'sha1_matches': 'true', 'text_content': text,
            'pdf_extraction_results_json': json.dumps([{'status': status}])}


def test_missing_body_has_only_receipt_and_failed_retry_preserves_good_text(tmp_path):
    good = _pdf()
    missing = _pdf(text=None, status='empty')
    path = write(tmp_path, 'court_opinion_pdf_extractions', [good, missing])
    subject, = pq.read_table(path).to_pylist()
    assert subject['text_content'] == 'Retained opinion'
    receipts = pq.read_table(local_receipt_selection(path)[0]).to_pylist()
    assert [r['outcome'] for r in receipts] == ['accepted', 'refused']
    failed_path = write(tmp_path / 'no-prior', 'court_opinion_pdf_extractions', [missing])
    assert pq.ParquetFile(failed_path).metadata.num_rows == 0


def test_distinct_pdf_bodies_keep_distinct_business_keys_and_valid_receipt_generation(tmp_path, monkeypatch):
    path = write(tmp_path, 'court_opinion_pdf_extractions', [_pdf(b'a'), _pdf(b'b')])
    rows = pq.read_table(path).to_pylist()
    assert len({r['opinion_body_id'] for r in rows}) == 2
    assert pq.read_schema(path) == SUBJECT_SCHEMAS['court_opinion_pdf_extractions']
    unretire(monkeypatch, 'court_opinion_pdf_extractions')
    artifact = build_court_generation(tmp_path / 'generation', family='court-opinion-pdf-extractions', files=[path])
    verified = verify_generation(tmp_path / 'generation', expected_pin=artifact.pin)
    assert verified.pin == artifact.pin
    assert artifact.root['spec']['etlReceipts']['generationId'] == 'chosen-build'


def test_prior_pdf_refusal_requires_the_same_proven_opinion_and_body_to_resolve(tmp_path):
    dataset = 'court_opinion_pdf_extractions'
    missing = _pdf(text=None, status='empty')
    failures = [missing, {**missing, 'opinion_id': '2'}, _pdf(b'other', text=None, status='empty'),
                {**missing, 'opinion_id': '01'}, {key: value for key, value in missing.items() if key != 'source_sha256'},
                {**missing, 'opinion_body_id': 'conflicting-declared-key'}]
    first = write(tmp_path / 'first', dataset, failures, generation='first')
    prior, _ = local_receipt_selection(first)
    before = prior.read_bytes()
    expected = pq.read_table(prior).to_pylist()
    assert all(row['outcome'] == 'refused' for row in expected)

    def next_run(name, rows, selected):
        output = write_court_rows(dataset, rows, tmp_path / name, witnesses=[WITNESS, WITNESS],
                                 generation_id=name, prior_receipts=selected)
        return local_receipt_selection(output)[0]

    unanswered = next_run('unanswered', [], prior)
    assert pq.read_table(unanswered).to_pylist() == expected
    repeated = next_run('repeated', failures, unanswered)
    assert pq.read_table(repeated).to_pylist() == expected
    resolved = next_run('resolved', [_pdf()], repeated)
    receipts = pq.read_table(resolved).to_pylist()
    assert receipts[0]['outcome'] == 'accepted'
    assert receipts[1:] == expected[1:]
    assert prior.read_bytes() == before


def test_processing_inputs_cannot_be_used_as_native_prior(tmp_path):
    path = tmp_path / 'old.parquet'
    pq.write_table(pa.Table.from_pylist([{'cluster_id': '1', 'ingest_source': 'bulk'}]), path)
    with pytest.raises(ValueError, match='native subject schema'):
        list(read_court_rows(path, dataset='court_opinion_clusters'))


def test_installed_court_policies_keep_historical_descriptors_and_refuse_new_receipts(tmp_path):
    from spicy_regs.etl_policy_registry import installed_policies
    from spicy_regs.generations import build_generation

    installed = installed_policies()
    for name, policy in POLICIES.items():
        assert installed[name].descriptor() == policy.descriptor()
    path = write(tmp_path, 'court_dockets', [{'cl_docket_id': '1', 'parties_json': '[]'}])
    build_generation(tmp_path / 'plain', family='courtlistener', files=[path], expected_keys=[path.name])
    with pytest.raises(ValueError, match='Receipts are retired'):
        build_court_generation(tmp_path / 'refused', family='courtlistener', files=[path])


def test_generation_moves_owned_combined_receipts_and_preserves_selected_shards(tmp_path, monkeypatch):
    from spicy_regs import court_receipts

    path = write(tmp_path, 'court_dockets', [{'cl_docket_id': '1', 'parties_json': '[]'}])
    shard, _ = local_receipt_selection(path)
    original_bytes = shard.read_bytes()
    combined = []
    combine = court_receipts.combine_receipts

    def tracked(paths, destination):
        combined.append(destination)
        return combine(paths, destination)

    monkeypatch.setattr(court_receipts, 'combine_receipts', tracked)
    unretire(monkeypatch, "court_dockets")
    build_court_generation(tmp_path / 'generation', family='courtlistener', files=[path])
    assert combined and not combined[0].exists()
    assert shard.read_bytes() == original_bytes
    assert (tmp_path / 'generation' / 'etl_receipts.parquet').is_file()


def unretire(monkeypatch, *datasets):
    """Replay behavior from before a historical receipt policy was retired."""
    from spicy_regs import subject_catalog

    old = subject_catalog.retired_receipt_datasets() - set(datasets)
    monkeypatch.setattr(subject_catalog, "retired_receipt_datasets", lambda: old)
