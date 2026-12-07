import json

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_engine_citations import build_engine_citations, iter_native_publication
from spicy_regs.transforms.citation_parent_dates import parent_dates


def test_parent_dates_require_a_single_certain_value_and_preserve_child_order(tmp_path):
    child = tmp_path / "court_opinion_texts.parquet"
    parent = tmp_path / "court_opinion_clusters.parquet"
    pq.write_table(pa.table({"cluster_id": ["7", "2", "4", "7", "5"]}), child)
    pq.write_table(
        pa.table(
            {
                "cluster_id": ["2", "2", "4", "7", "7"],
                "date_filed": ["2007-01-01", "2008-01-01", "1980-01-01", "1983-11-29", "1983-11-29"],
                "date_filed_is_approximate": [False, False, True, False, False],
            }
        ),
        parent,
    )
    assert list(parent_dates("court_opinion_texts", child, parent, None)) == [
        "1983-11-29",
        None,
        None,
        "1983-11-29",
        None,
    ]
    assert list(parent_dates("court_opinion_texts", child, parent, 2)) == ["1983-11-29", None]


def test_selected_enacted_names_use_publisher_date_and_obey_enabled_families(tmp_path):
    text = "Known Act and Early Act."

    class Index:
        def occurrences(self, source, *, source_field, as_of):
            assert source == text
            assert source_field == "body" and as_of == "2020"
            return (
                {
                    "cited_reference": "public_law:116-public-1",
                    "source_field": "body",
                    "span_start": 0,
                    "span_end": 9,
                    "matched_text": "Known Act",
                },
                {
                    "cited_reference": "statutes_at_large:52-1040",
                    "source_field": "body",
                    "span_start": 14,
                    "span_end": 23,
                    "matched_text": "Early Act",
                },
            )

    source = tmp_path / "filings.parquet"
    pq.write_table(
        pa.table(
            {
                "filing_uuid": ["uuid-a"],
                "filing_year": ["2020"],
                "lobbying_activities_json": [json.dumps([{"description": text}])],
            }
        ),
        source,
    )
    for kind, expected in [
        ("public_law", ["public_law:116-public-1"]),
        ("statutes_at_large", ["statutes_at_large:52-1040"]),
        ("bill_number", []),
    ]:
        output = tmp_path / kind
        rows = iter_native_publication({"lobbying_filings": source}, catalog="civictechdc", enacted_names=Index())
        build_engine_citations(rows, output, kinds=(kind,), enacted_index_digest="proof", workers=1)
        (doc,) = pq.read_table(output / "documents.parquet").to_pylist()
        assert [x["cited_reference"] for x in json.loads(doc["citation_occurrences"])] == expected


def test_enacted_names_passes_sibling_record_title_for_abstract_acronyms(tmp_path):
    title = "Collecting Counts for Workforce Investment Act (WIA) Title IB"
    abstract = "Under the WIA youth program, States report counts."
    seen = []

    class Index:
        def occurrences(self, source, *, source_field, as_of, context_title=None):
            seen.append((source, as_of, context_title))
            if source == abstract and context_title == title:
                start = abstract.index("WIA")
                return (
                    {
                        "cited_reference": "public_law:105-public-220",
                        "source_field": source_field,
                        "span_start": start,
                        "span_end": start + 3,
                        "matched_text": "WIA",
                    },
                )
            return ()

    source = tmp_path / "federal_register.parquet"
    pq.write_table(
        pa.table(
            {
                "document_number": ["E9-14082"],
                "publication_date": ["2009-06-16"],
                "title": [title],
                "abstract": [abstract],
            }
        ),
        source,
    )
    output = tmp_path / "out"
    rows = iter_native_publication({"federal_register": source}, catalog="civictechdc", enacted_names=Index())
    build_engine_citations(rows, output, kinds=("public_law",), enacted_index_digest="proof", workers=1)
    docs = {d["source_field_path"]: d for d in pq.read_table(output / "documents.parquet").to_pylist()}
    assert (title, "2009-06-16", None) in seen
    assert (abstract, "2009-06-16", title) in seen
    assert [x["cited_reference"] for x in json.loads(docs["abstract"]["citation_occurrences"])] == [
        "public_law:105-public-220"
    ]


def test_congress_bills_falls_back_to_latest_action_date_when_introduced_date_absent(tmp_path):
    title = "A bill to amend the Social Security Act."
    seen = []

    class Index:
        def occurrences(self, source, *, source_field, as_of, context_title=None):
            seen.append((source, as_of))
            start = source.index("Social Security Act")
            return (
                {
                    "cited_reference": "statutes_at_large:49-620",
                    "source_field": source_field,
                    "span_start": start,
                    "span_end": start + len("Social Security Act"),
                    "matched_text": "Social Security Act",
                },
            )

    source = tmp_path / "congress_bills.parquet"
    pq.write_table(
        pa.table(
            {
                "bill_id": ["96-s-2278"],
                "congress": ["96"],
                "title": [title],
                "latest_action_date": ["1980-02-07"],
            }
        ),
        source,
    )
    output = tmp_path / "out"
    rows = iter_native_publication({"congress_bills": source}, catalog="civictechdc", enacted_names=Index())
    build_engine_citations(rows, output, kinds=("statutes_at_large",), enacted_index_digest="proof", workers=1)
    (doc,) = pq.read_table(output / "documents.parquet").to_pylist()
    assert seen == [(title, "1979-01-03")]
    assert [x["cited_reference"] for x in json.loads(doc["citation_occurrences"])] == ["statutes_at_large:49-620"]


def test_context_title_allowlist_blocks_disallowed_tables_and_nested_child_fields(tmp_path):
    seen = []

    class Index:
        def occurrences(self, source, *, source_field, as_of, context_title=None):
            seen.append((source, context_title))
            return ()

    # congress_bills.latest_action_text and crs_reports.related_materials[].title must NOT receive host row title.
    bills = tmp_path / "congress_bills.parquet"
    pq.write_table(
        pa.table(
            {
                "bill_id": ["119-hr-1"],
                "congress": ["119"],
                "title": ["Workforce Investment Act (WIA)"],
                "latest_action_date": ["2025-02-01"],
                "latest_action_text": ["Referred to committee under WIA."],
            }
        ),
        bills,
    )
    crs = tmp_path / "crs_reports.parquet"
    pq.write_table(
        pa.table(
            {
                "report_id": ["R12345"],
                "update_date": ["2025-02-01"],
                "version": [1],
                "published_date": ["2025-02-01"],
                "title": ["Workforce Investment Act (WIA)"],
                "summary": ["Overview of WIA programs."],
                "related_materials": [[{"title": "Related WIA report"}]],
            }
        ),
        crs,
    )
    rows = iter_native_publication({"congress_bills": bills, "crs_reports": crs}, catalog="spicygov", enacted_names=Index())
    list(rows)
    assert ("Referred to committee under WIA.", None) in seen
    assert ("Overview of WIA programs.", "Workforce Investment Act (WIA)") in seen
    assert ("Related WIA report", None) in seen
