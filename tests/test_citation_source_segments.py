import json
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_engine_citations import main


def test_repeated_split_citations_emit_one_occurrence_each_and_native_source_marks(tmp_path):
    cite = '[18 U.S.C. § 922](https://example.test/section)(g)(2)'
    body = f'😀 {cite}; {cite}. Compare 5 U.S.C. 552.'
    source = tmp_path / 'court_opinion_texts.parquet'
    pq.write_table(pa.Table.from_pylist([{
        'opinion_id': '100',
        'source_column': 'html_with_citations',
        'source_text_sha256': 'sha256:' + '1' * 64,
        'dump_date': '2026-09-30',
        'markdown': body,
    }]), source)
    dest = tmp_path / 'out'
    assert main(['--selected-table', f'court_opinion_texts={source}', '--workers', '1',
                 '--output-dir', str(dest)]) == 0
    row, = pq.read_table(dest/'documents.parquet').to_pylist()
    occurrences = json.loads(row['citation_occurrences'])
    split = [o for o in occurrences if o['cited_reference']=='usc_section:18-922']
    assert len(split) == 2
    assert split[0]['span_end'] < split[1]['span_start']
    for hit in split:
        parts = hit['source_segments']
        assert hit['matched_text'] == ''.join(body[q['start']:q['end']] for q in parts) == '18 U.S.C. § 922(g)(2)'
        assert hit['span_start'] == parts[0]['start'] and hit['span_end'] == parts[-1]['end']
        url = parse_qs(urlparse(hit['source_record_href']).query)
        assert url['mark'] == [f"{hit['span_start']}-{hit['span_end']}"]
        assert url['markSegments'] == [','.join(f"{q['start']}-{q['end']}" for q in parts)]
        assert url['markField'] == ['markdown'] and url['mt'] == [hit['matched_text']]
    single, = [o for o in occurrences if o['cited_reference']=='usc_section:5-552']
    assert 'source_segments' not in single and 'markSegments' not in single['source_record_href']


def test_parallel_field_chunk_offsets_segments_into_native_field(monkeypatch):
    from spicy_regs.transforms import _citation_workers as workers

    citation = '[18 U.S.C. § 922](https://example.test/section)(g)(2)'
    prefix = 'Earlier field content 😀. '
    chunk = f'Next paragraph. {citation}.'
    body = prefix + chunk
    policy = workers.ExtractionPolicy(rigor='balanced')
    kinds = ('usc_section',)
    digest = workers.policy_digest(
        kinds=kinds, policy=policy, max_row_bytes=10000, max_references=None,
        include_pinpoints=True, allow_document_fallback=False,
        act_names_mode='prose', act_names_digest=None,
    )
    monkeypatch.setattr(workers, '_WORKER_CONFIG', None)
    workers.init_citation_worker(kinds, policy.to_policy_dict(), None, None, 10000, None, False, digest)
    hits, misses, truncated = workers.extract_field_chunk_worker(
        ('body', chunk, len(prefix), len(prefix), len(body), None)
    )
    assert not misses and not truncated
    hit, = hits
    first = body.index('18 U.S.C.')
    second = body.index('(g)(2)')
    assert hit['source_segments'] == [
        {'start': first, 'end': first + len('18 U.S.C. § 922')},
        {'start': second, 'end': second + len('(g)(2)')},
    ]
    assert (hit['span_start'], hit['span_end']) == (first, second + len('(g)(2)'))
