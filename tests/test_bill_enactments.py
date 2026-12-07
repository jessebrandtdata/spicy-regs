import json

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_engine_citations import main


def test_attached_enactment_requires_matching_measure_unique_law_and_native_type(tmp_path):
    source = tmp_path / "lobbying_activities.parquet"
    events = tmp_path / "enactments.parquet"
    inputs = [
        "Implementation of H.R. 5376 (P.L. 117-169).",
        "H.R. 5376. Other legislation (P.L. 117-169).",
        "S. 5376 (P.L. 117-169).",
        "H.R. 5376 (P.L. 118-11).",
        "H.R. 5376 (P.L. 118-12).",
        "H.R. 5376 (P.L. 119-1).",
        "Legislation: -- H.R. 1 (PL 119-21): Oppose limitations on broadband deployment.",
        "H.R. 1 (regarding PL 119-21).",
        "H.R. 1 (PL 119-21 and PL 117-169).",
        "H.R. 2 (PL 119-21).",
        "P.L. 119-21 (H.R. 1): One Big Beautiful Bill implementation.",
        "P.L. 119-21 (see H.R. 1).",
        "P.L. 119-21 (H.R. 1 and H.R. 2).",
        "P.L. 119-21 (S. 1).",
        "P.L. 119-21. Other legislation (H.R. 1).",
        "H.R.1/P.L.119-21, appropriations.",
        "H.R. 2/P.L.119-21, appropriations.",
        "H.R. 1/other legislation P.L.119-21.",
        "H.R. 1/P.L.119-21/P.L. 117-169.",
        'Under Public Law 119-21, EPA was authorized to use money "for monitoring," (H.R. 1 at H1234).',
        'Public Law 119-21. EPA was authorized to use money "for monitoring," (H.R. 1 at H1234).',
        'Under Public Law 119-21, EPA discussed an unrelated measure "for monitoring," (H.R. 1 at H1234).',
        'Under Public Law 119-21, EPA was authorized to use money "for monitoring," (S. 1 at S1234).',
        'Under Public Law 119-21, EPA was authorized to use money "for monitoring," (H.R. 1).',
        'Under Public Law 119-21, EPA was authorized to use money "for monitoring," (H.R. 1 at H1234). P.L. 117-169 (H.R. 5376).',
    ]
    pq.write_table(pa.Table.from_pylist([
        {"filing_uuid":"filing","activity_index":i,"description":v,"filing_year":2025} for i,v in enumerate(inputs)
    ]), source)
    pq.write_table(pa.Table.from_pylist([
        {"bill_id":"117-hr-5376","law_type":"Public Law","public_law_number":"117-169"},
        {"bill_id":"119-hr-1","law_type":"Public Law","public_law_number":"119-21"},
        {"bill_id":"118-hr-5376","law_type":"Private Law","public_law_number":"118-11"},
        {"bill_id":"118-hr-5376","law_type":"Public Law","public_law_number":"118-12"},
        {"bill_id":"118-hr-277","law_type":"Public Law","public_law_number":"118-12"},
        {"bill_id":"117-hr-5376","law_type":"Public Law","public_law_number":"119-1"},
    ]), events)
    out=tmp_path/'out'
    assert main(["--selected-table",f"lobbying_activities={source}","--bill-enactments",str(events),
                 "--output-dir",str(out),"--workers","1"])==0
    rows=pq.read_table(out/'documents.parquet').to_pylist()
    assert len(rows)==len(inputs)
    for r in rows:
        hits=[o for o in json.loads(r['citation_occurrences']) if o['cited_reference'].startswith('bill_number:')]
        if r['body'] == inputs[-1]:
            assert {o['cited_reference'] for o in hits} == {'bill_number:119-hr-1', 'bill_number:117-hr-5376'}
        elif r['body'] in {inputs[0], inputs[6], inputs[10], inputs[15], inputs[19]}:
            h,=hits
            expected = ('H.R. 5376', 'bill_number:117-hr-5376') if r['body'] == inputs[0] else ('H.R.1' if r['body'] == inputs[15] else 'H.R. 1', 'bill_number:119-hr-1')
            assert (h['matched_text'], h['cited_reference']) == expected
            assert r['body'][h['span_start']:h['span_end']]==h['matched_text']
        else:
            assert not hits
