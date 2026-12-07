"""Exercise Civic native publication inputs, including legacy JSON lists and physical OIRA keys."""
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.build_engine_citations import iter_native_publication
from spicy_regs.transforms.civic_oira_provenance import FORMAT, load_proof
from spicy_regs.transforms.native_citation_cells import iter_cells


def write_rows(directory, name, rows):
    path = directory / (name + ".parquet")
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def test_civic_native_fields_keep_paths_and_separate_repeated_text(tmp_path):
    path = write_rows(tmp_path, "lobbying_filings", [{
        "filing_uuid": "x", "url": "https://example.org/f/x",
        "lobbying_activities_json": json.dumps([None, {"description": "5 USC 552"}, {"description": "5 USC 552"}]),
    }])
    docs = list(iter_native_publication({"lobbying_filings": path}, catalog="civictechdc"))
    assert [d.native_cell.field_path for d in docs] == [
        "lobbying_activities_json[1].description", "lobbying_activities_json[2].description",
    ]
    assert len({d.member_key for d in docs}) == 2
    assert all(d.body == "5 USC 552" and d.source_url == "https://example.org/f/x" for d in docs)
    assert all(json.loads(d.native_cell.record_id) == {"filing_uuid": "x"} for d in docs)


def test_civic_jurisdiction_owns_ids_and_document_role(tmp_path):
    path = write_rows(tmp_path, "state_stages", [
        {"jurisdiction": state, "stage_id": "1", "documents_json": json.dumps([
            {"title": "Agency memo"}, {"title": "Public Comments"}, {"title": "Final Report"},
        ])} for state in ("VA", "MD")
    ])
    cells = list(iter_cells("state_stages", path, catalog="civictechdc"))
    assert [c.text for c in cells] == ["Agency memo", "Final Report"] * 2
    assert len({c.record_id for c in cells}) == 2
    path = write_rows(tmp_path, "state_actions", [{"jurisdiction": None, "action_id": "42", "title": "Decision"}])
    with pytest.raises(ValueError, match="incomplete Civic"):
        list(iter_cells("state_actions", path, catalog="civictechdc"))


def test_civic_oira_uses_physical_source_and_preserves_held_rows(tmp_path):
    path = write_rows(tmp_path, "oira_reviews", [
        {"source_file": "year.xml", "rin": "xx", "received_date": "2020-01-01", "title": "5 USC 552"}
        for _ in range(2)
    ])
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    proof = tmp_path / "proof.json"
    proof.write_text(json.dumps(dict(format=FORMAT, member_sha256=digest, row_count=2,
                                     source_files={"year.xml": "f" * 64}, unmatched_rows=[0])))
    [doc] = iter_native_publication({"oira_reviews": path}, catalog="civictechdc", oira_provenance=proof)
    assert json.loads(doc.native_cell.record_id) == {"member_sha256": digest, "row_ordinal": 1}
    assert {"xx", "2020-01-01", "sha256:" + "f" * 64} <= set(doc.identifiers)
    with pytest.raises(ValueError, match="exact selected member"):
        load_proof(proof, "a" * 64, 2)


def test_civic_excludes_citizen_comment_cards_but_indexes_agency_notices(tmp_path):
    path = write_rows(tmp_path, "documents", [
        {"document_id": "EPA-1", "document_type": "Supporting & Related Material",
         "title": "Anonymous Citizen 2, Public Hearing Comment Card: Proposed Repeal of Clean Power Plan"},
        {"document_id": "EPA-2", "document_type": "Supporting & Related Material",
         "title": "Federal Register Notice: Extension of Comment Period, 58 FR 67389"},
    ])
    [cell] = iter_cells("documents", path, catalog="civictechdc")
    assert cell.row["document_id"] == "EPA-2"


@pytest.mark.parametrize(("text", "expected"), [
    ("Regulatory review pursuant to Executive Order 15 (94)", False),
    ("The Governor's Executive Order 19 (EO-19)", False),
    ("Presidential Executive Order 19", True),
    ("Executive Order 19 issued by the President of the United States", True),
    ("Federal law applies. Executive Order 19", False),
])
def test_state_record_requires_federal_issuer_for_executive_order(text, expected):
    from spicy_regs.transforms.build_engine_citations import _state_record_federal_order

    start = text.index("Executive Order ")
    end = start + len("Executive Order 19")
    assert _state_record_federal_order({"span_start": start, "span_end": end}, text) is expected


def test_state_writer_filters_each_order_occurrence_before_indexing_passages(tmp_path):
    from spicy_regs.transforms.build_engine_citations import build_engine_citations

    text = ("Regulatory review pursuant to Executive Order 15 (94). "
            "The Governor's Executive Order 19 and Presidential Executive Order 19 differ. "
            "See 40 CFR 261.4.")
    path = write_rows(tmp_path, "state_actions", [{"jurisdiction": "VA", "action_id": 24, "summary": text}])
    docs = iter_native_publication({"state_actions": path}, catalog="civictechdc")
    out = tmp_path / "index"
    build_engine_citations(docs, out, release_id="test-state-orders", use_refspec_act_names=False)
    [row] = pq.read_table(out / "documents.parquet").to_pylist()
    assert row["body"] == text
    assert set(row["cited_reference"]) == {"executive_order:19", "cfr_section:40-261.4"}
    [order] = [x for x in json.loads(row["citation_occurrences"]) if x["cited_reference"] == "executive_order:19"]
    assert order["span_start"] == text.rindex("Executive Order 19")
    for passage in pq.read_table(out / "passages.parquet").to_pylist():
        assert "executive_order:15" not in passage["cited_reference"]
