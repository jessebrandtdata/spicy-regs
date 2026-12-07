import json
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_engine_citations import main


def test_selected_bill_identity_joins_and_preserves_native_highlight(tmp_path):
    source = tmp_path / "lobbying_activities.parquet"
    catalog = tmp_path / "congress_bills.parquet"
    target = tmp_path / "out"
    body = "H.R. 5376, Build Back Better Act. Separately, H.R. 5376."
    pq.write_table(pa.Table.from_pylist([{
        "filing_uuid": "kept", "activity_index": 2, "description": body, "filing_year": 2025,
    }]), source)
    pq.write_table(pa.Table.from_pylist([
        {"bill_id": "117-hr-5376", "title": "Inflation Reduction Act of 2022",
         "title_history": [{"title": "Build Back Better Act"}]},
        {"bill_id": "119-hr-5376", "title": "Other Measure"},
    ]), catalog)
    assert main(["--selected-table", f"lobbying_activities={source}", "--bill-catalog", str(catalog),
                 "--output-dir", str(target), "--workers", "1"]) == 0
    doc, = pq.read_table(target / "documents.parquet").to_pylist()
    hit, = [o for o in json.loads(doc["citation_occurrences"]) if o["cited_reference"].startswith("bill_number:")]
    assert doc["body"] == body and doc["source_field_path"] == "description"
    assert (hit["cited_reference"], hit["span_start"], hit["span_end"]) == ("bill_number:117-hr-5376", 0, 9)
    link = parse_qs(urlsplit(hit["source_record_href"]).query)
    assert link["markField"] == ["description"] and link["mt"] == ["H.R. 5376"] and link["mark"] == ["0-9"]


def test_native_completed_actions_anchor_only_complete_current_cross_references(tmp_path):
    bills = tmp_path / "congress_bills.parquet"
    records = [
        ("98-hr-3422","98","Similar Provisions Included in H.R.3678."),
        ("98-hr-3678","98",None),
        ("100-hr-1255","100","Provisions of Measure Incorporated Into H.R.1720."),
        ("100-hr-1720","100",None),
        ("119-hr-24","119","Provisions of Measure Incorporated Into H.R.1720 in the 100th Congress."),
        ("119-hr-25","119","Similar Provisions Included in H.R.39."),
        ("119-hr-26","119","A witness recalled similar provisions included in H.R.1720."),
        ("119-hr-1720","119",None),
    ]
    pq.write_table(pa.Table.from_pylist([{"bill_id":i,"congress":c,"title":"Example","latest_action_text":a} for i,c,a in records]), bills)
    out=tmp_path/'out'
    assert main(["--selected-table",f"congress_bills={bills}","--output-dir",str(out),"--workers","1"])==0
    rows={json.loads(r['source_record_id'])['bill_id']:json.loads(r['citation_occurrences']) for r in pq.read_table(out/'documents.parquet').to_pylist() if r['source_field_path']=='latest_action_text'}
    for bid,confirmed in (("98-hr-3422","98-hr-3678"),("100-hr-1255","100-hr-1720"),("119-hr-24","100-hr-1720")):
        assert [o['cited_reference'] for o in rows[bid] if o['cited_reference'].startswith('bill_number:')]==['bill_number:'+confirmed]
    for other in ("119-hr-25","119-hr-26"):
        assert not [o for o in rows[other] if o['cited_reference'].startswith('bill_number:')]
