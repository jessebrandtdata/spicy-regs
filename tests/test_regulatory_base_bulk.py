"""Original regulatory base inputs keep the row producer's exact evidence on bulk restore."""
import json
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import etl_bulk, regulations_bulk
from spicy_regs.etl_receipts import exact_json, validate_receipt_bundle
from spicy_regs.transforms import regulations_receipts
from spicy_regs.transforms.regulations_receipts import ReceiptInput, materialize_internal, policy
from tests.duckdb_faults import FAILURES, assert_raised_as, fail_streams_after
from tests.regulations_receipt_fixtures import write_held_dataset


@pytest.mark.parametrize('dataset', ['dockets', 'documents'])
@pytest.mark.parametrize('own_witness', [True, False])
def test_held_base_bulk_restore_and_validation_match_row_authority(tmp_path, monkeypatch, dataset, own_witness):
    identity = policy(dataset).identity_fields[0]
    rows = [{identity: f'{dataset}-{i}', 'title': value} for i, value in enumerate([
        'plain', '007', 'é😀', 'line\nNUL\x00escape\x1b', '', None,
    ])]
    if dataset == 'documents':
        for i, row in enumerate(rows):
            row.update(attachments_json=['null', '[]', '[null]',
                '[{"url":"u","format":"PDF","size":7}]', None, '[]'][i],
                attachment_records_json='[{"id":"a","type":"attachments","attributes":{"title":"t","fileFormats":[{"fileUrl":"u","format":"PDF","size":7}]}}]',
                additional_rins='["007",null,"007"]', withdrawn=['true', 'False', None, 'True', 'false', None][i],
                file_url='url', text_extraction_status='retained', pdf_extraction_results_json=' {"k":1} ')
    names = list(dict.fromkeys(name for row in rows for name in row))
    schema = pa.schema([(name, pa.string()) for name in names], metadata={b'placement': b'\x00\xff', b'clock': b'2026'})
    source = tmp_path/'original.parquet'
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), source, row_group_size=2)
    witness = [{'source_id': 'pinned', 'source_uri': None, 'sha256': 'a'*64, 'locator': 'source', 'body_version': 'v'}]
    actual = write_held_dataset(dataset, source, tmp_path/'row',
        generation_id='g', processor='kept-processor', witnesses=witness, include_source_witness=own_witness)
    monkeypatch.setattr(regulations_bulk, '_BATCH', 2)
    for bulk in [True, False]:
        validate_receipt_bundle({dataset: [actual[0]]}, [actual[1]], [policy(dataset)], generation_id='g', bulk=bulk)
    selected = ReceiptInput(dataset, (actual[0],), actual[1], 'g')
    row_restore = materialize_internal(selected, tmp_path/'row-restore.parquet', bulk=False)
    routes = []
    restore_route = regulations_bulk.materialize_internal
    def restored(*args, **kwargs):
        routes.append('restore')
        return restore_route(*args, **kwargs)
    monkeypatch.setattr(regulations_bulk, 'materialize_internal', restored)
    bulk_restore = materialize_internal(selected, tmp_path/'bulk-restore.parquet', bulk=True)
    assert routes == ['restore']
    assert pq.read_table(row_restore).equals(pq.read_table(bulk_restore), check_metadata=True)
    assert pq.read_table(bulk_restore).select(names).equals(pq.read_table(source), check_metadata=True)


def test_late_processing_corruption_preserves_destination_and_refuses(tmp_path):
    source = tmp_path/'source.parquet'
    pq.write_table(pa.table({'docket_id': ['a', 'b'], 'title': ['first', 'last']}), source)
    subject, receipts = write_held_dataset('dockets', source, tmp_path/'native', generation_id='g')
    # Re-seal a valid receipt digest holding a changed processor input. Public
    # admission alone allows receipt-only evidence; reproduction must reject it.
    from spicy_regs.etl_receipts import decode_exact_json, _digest
    table = pq.read_table(receipts)
    rows = table.to_pylist()
    held = decode_exact_json(rows[1]['processing_json'])
    held['raw_conversion_inputs']['title'] = 'changed'
    rows[1]['processing_json'] = exact_json(held)
    rows[1]['receipt_id'] = _digest({k: v for k, v in rows[1].items() if k != 'receipt_id'})
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), receipts)
    selected = ReceiptInput('dockets', (subject,), receipts, 'g')
    destination = tmp_path/'existing.parquet'
    destination.write_bytes(b'preserve')
    with pytest.raises(ValueError, match='retained processor input differs'):
        materialize_internal(selected, destination, bulk=True)
    assert destination.read_bytes() == b'preserve'


@pytest.mark.parametrize('rows', [[], [{'document_id': None, 'title': 'keep refused'}]])
def test_empty_and_all_refused_keep_observed_metadata_and_exact_order(tmp_path, rows):
    source = tmp_path/'source.parquet'
    schema = pa.schema([('document_id', pa.string()), ('title', pa.string())], metadata={b'placement': b'\xff'})
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), source)
    actual = write_held_dataset('documents', source, tmp_path/'native', generation_id='original')
    assert pq.read_table(actual[1])['outcome'].to_pylist() == ['observed'] + ['refused']*len(rows)
    selected = ReceiptInput('documents', (actual[0],), actual[1], 'later-publisher')
    expected_restore = materialize_internal(selected, tmp_path/'row-restored', bulk=False)
    actual_restore = materialize_internal(selected, tmp_path/'bulk-restored', bulk=True)
    assert pq.read_table(expected_restore).equals(pq.read_table(actual_restore), check_metadata=True)


def test_shared_receipts_and_immutable_prior_generations_are_scoped(tmp_path, monkeypatch):
    from spicy_regs.etl_receipts import combine_receipts
    dockets = tmp_path/'dockets.parquet'
    documents = tmp_path/'documents.parquet'
    pq.write_table(pa.table({'docket_id': ['a'], 'title': ['after']}), dockets)
    pq.write_table(pa.table({'document_id': ['d']}), documents)
    actual = write_held_dataset('dockets', dockets, tmp_path/'docket-pair', generation_id='next')
    document_pair = write_held_dataset('documents', documents, tmp_path/'doc-pair', generation_id='separate')
    shared = combine_receipts([actual[1], document_pair[1]], tmp_path/'shared.parquet')
    selected = ReceiptInput('dockets', (actual[0],), shared, 'publisher-different-from-receipts')
    expected_restore = materialize_internal(selected, tmp_path/'row-restore', bulk=False)
    def no_row_restore(*args, **kwargs):
        raise AssertionError('Qualified shared receipts must use batch restore')
    monkeypatch.setattr(regulations_receipts, '_qualified_rows', no_row_restore)
    actual_restore = materialize_internal(selected, tmp_path/'bulk-restore', bulk=True)
    assert pq.read_table(expected_restore).equals(pq.read_table(actual_restore), check_metadata=True)


def test_unchanged_callers_keep_row_authority_until_explicit_bulk_opt_in(tmp_path, monkeypatch):
    source = tmp_path/'source.parquet'
    pq.write_table(pa.table({'docket_id': ['a'], 'title': ['retained']}), source)
    def candidate_not_selected(*args, **kwargs):
        raise AssertionError('Unchanged callers must not activate an unqualified candidate')
    monkeypatch.setattr(regulations_bulk, 'materialize_internal', candidate_not_selected)
    pair = write_held_dataset('dockets', source, tmp_path/'native', generation_id='g')
    selected = ReceiptInput('dockets', (pair[0],), pair[1], 'g')
    restored = materialize_internal(selected, tmp_path/'restored')
    assert pq.read_table(restored)['title'].to_pylist() == ['retained']


@pytest.mark.parametrize('bulk', [False, True])
def test_existing_native_attachment_policy_keeps_all_classified_source_attributes(tmp_path, bulk):
    # Same ten attributes already classified in the reviewed native converter
    # cohort (5892f5bf, FAA-2016-6907-0001 from original generation232d654a).
    attrs = {'title': 't', 'fileFormats': None, 'restrictReason': None, 'restrictReasonType': 'Restricted',
             'agencyNote': None, 'authors': ['source author'], 'docAbstract': None, 'docOrder': 1,
             'modifyDate': '2016-05-13T10:59:51Z', 'publication': None}
    records = [{'id': 'a', 'type': 'attachments', 'attributes': attrs}]
    literal = json.dumps(records, ensure_ascii=False, indent=2)
    source = tmp_path/'source.parquet'
    pq.write_table(pa.table({'document_id': ['supported', 'unknown'],
                            'attachment_records_json': [literal, json.dumps([{'id': 'u', 'type': 'attachments',
                                'attributes': {**attrs, 'unclassified': 'do not drop'}}])]}), source)
    subject, receipts = write_held_dataset('documents', source, tmp_path/'native', generation_id='g')
    assert pq.read_table(subject)['document_id'].to_pylist() == ['supported']
    from spicy_regs.etl_receipts import decode_exact_json
    rows = pq.read_table(receipts).to_pylist()
    assert [row['outcome'] for row in rows] == ['accepted', 'observed', 'refused']
    raw = decode_exact_json(rows[0]['processing_json'])['raw_conversion_inputs']
    assert raw['attachment_records_json'] == literal
    restored = materialize_internal(ReceiptInput('documents', (subject,), receipts, 'g'), tmp_path/'restored', bulk=bulk)
    assert pq.read_table(restored)['attachment_records_json'].to_pylist() == [literal]


@pytest.mark.parametrize('bulk', [False, True])
def test_explicit_original_schema_preserves_absent_fields_and_refuses_null_substitution(tmp_path, bulk):
    source = tmp_path / 'source.parquet'
    schema = pa.schema([('title', pa.string()), ('document_id', pa.string())], metadata={b'keep': b'\xff'})
    pq.write_table(pa.Table.from_pylist([{'title': 'literal', 'document_id': 'D'}], schema=schema), source)
    subject, receipts = write_held_dataset('documents', source, tmp_path / 'native', generation_id='g')
    selected = ReceiptInput('documents', (subject,), receipts, 'g')
    restored = materialize_internal(selected, tmp_path / 'exact.parquet', bulk=bulk, source_schema=schema)
    assert pq.read_table(source).equals(pq.read_table(restored), check_metadata=True)
    canonical = pq.read_table(materialize_internal(selected, tmp_path / 'canonical.parquet', bulk=bulk))
    assert 'publisher_status' in canonical.column_names
    assert canonical['publisher_status'].to_pylist() == [None]
    with pytest.raises(ValueError, match='field presence differs'):
        materialize_internal(selected, tmp_path / 'invented.parquet', bulk=bulk,
                             source_schema=pa.schema(list(schema) + [pa.field('publisher_status', pa.string())]))


def _no_row_path(monkeypatch):
    """Both reference paths fail the test: a bulk failure must not be redone by row."""
    def row(*args, **kwargs):
        pytest.fail('a bulk failure was retried by row')
    monkeypatch.setattr(regulations_receipts, 'write_records', row)
    monkeypatch.setattr(regulations_receipts, '_qualified_rows', row)


def _dockets(tmp_path, rows=5):
    source = tmp_path / 'source.parquet'
    pq.write_table(pa.table({'docket_id': [f'd{i}' for i in range(rows)], 'title': ['t'] * rows}), source)
    return source


@pytest.mark.parametrize('failure, invalid', FAILURES)
def test_duckdb_failure_after_partial_restore_fails_fast_without_row_fallback(tmp_path, monkeypatch, failure, invalid):
    subject, receipts = write_held_dataset('dockets', _dockets(tmp_path), tmp_path / 'native', generation_id='g')
    destination = tmp_path / 'existing.parquet'
    destination.write_bytes(b'preserve')
    monkeypatch.setattr(regulations_bulk, '_BATCH', 2)
    _no_row_path(monkeypatch)
    delivered = fail_streams_after(monkeypatch, failure)
    with pytest.raises(etl_bulk.BulkValidationError) as caught:
        materialize_internal(ReceiptInput('dockets', (subject,), receipts, 'g'), destination, bulk=True)
    assert delivered == [2]
    assert_raised_as(caught, failure, invalid)
    assert destination.read_bytes() == b'preserve'
    assert not list(tmp_path.glob('.regulatory-restore-*'))


def test_mapper_rejecting_a_retained_input_still_leaves_the_exact_first_error_to_the_row_reader(tmp_path, monkeypatch):
    from spicy_regs.etl_receipts import _digest, decode_exact_json

    source = tmp_path / 'source.parquet'
    pq.write_table(pa.table({'document_id': ['a'], 'attachments_json': ['[]']}), source)
    subject, receipts = write_held_dataset('documents', source, tmp_path / 'native', generation_id='g')
    table = pq.read_table(receipts)
    rows = table.to_pylist()
    accepted = next(row for row in rows if row['outcome'] == 'accepted')
    held = decode_exact_json(accepted['processing_json'])
    held['raw_conversion_inputs']['attachments_json'] = '{bad'
    accepted['processing_json'] = exact_json(held)
    accepted['receipt_id'] = _digest({k: v for k, v in accepted.items() if k != 'receipt_id'})
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), receipts)
    calls = []
    reference = regulations_receipts._qualified_rows

    def row_reader(*args, **kwargs):
        calls.append('row')
        yield from reference(*args, **kwargs)

    monkeypatch.setattr(regulations_receipts, '_qualified_rows', row_reader)
    with pytest.raises(ValueError) as caught:
        materialize_internal(ReceiptInput('documents', (subject,), receipts, 'g'), tmp_path / 'out.parquet', bulk=True)
    assert calls == ['row']
    assert not isinstance(caught.value, etl_bulk.BulkValidationError)


def test_mapper_output_the_schema_cannot_hold_goes_to_the_row_reader_not_a_failure(tmp_path, monkeypatch):
    from spicy_regs.transforms import regulations_shape

    subject, receipts = write_held_dataset('dockets', _dockets(tmp_path), tmp_path / 'native', generation_id='g')
    real = regulations_shape.shape_records
    drifted = lambda dataset, rows: [dict(row, title=5) for row in real(dataset, rows)]  # noqa: E731
    monkeypatch.setattr(regulations_shape, 'shape_records', drifted)
    calls = []
    reference = regulations_receipts._qualified_rows

    def row_reader(*args, **kwargs):
        calls.append('row')
        yield from reference(*args, **kwargs)

    monkeypatch.setattr(regulations_receipts, '_qualified_rows', row_reader)
    batch, refused = [], []
    proof = regulations_bulk._materialize_selected

    def observed(*args, **kwargs):
        batch.append(1)
        try:
            return proof(*args, **kwargs)
        except etl_bulk.NotBulkEligible as error:
            refused.append(str(error))
            raise

    monkeypatch.setattr(regulations_bulk, '_materialize_selected', observed)
    materialize_internal(ReceiptInput('dockets', (subject,), receipts, 'g'), tmp_path / 'out.parquet', bulk=True)
    assert batch == [1] and 'does not fit its schema' in refused[0]
    assert calls == ['row']


def test_arrow_type_errors_are_input_errors():
    error = etl_bulk.bulk_failure('x', pa.ArrowTypeError('Expected bytes, got int'))
    assert isinstance(error, etl_bulk.BulkInputError)
