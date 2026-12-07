"""Tests for Wave 2D Part C (Lane B HTML/XML/entity hygiene, USCode pruning, OFAC names, and 3VL view filters)."""

from __future__ import annotations

from datetime import date
import hashlib
import json
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms import build_engine_citations as engine_mod
from spicy_regs.transforms.engine_citation_fields import TEXT_FIELDS
from spicy_regs.transforms.html_text import register_strip_html_xml, strip_html_xml
from spicy_regs.transforms.native_citation_cells import HTML_FIELDS, iter_cells
from spicy_regs.transforms.search_hygiene import (
    NON_PUBLIC_COMMENT_TEXT_FIELDS,
    extract_ofac_primary_names,
)
from spicy_regs.transforms.search_views import (
    FEC_RECEIPTS_VIEW_FILTERS,
    HOUSE_DISBURSEMENTS_VIEW_FILTERS,
    build_collection_manifest,
    build_fec_receipts_manifest,
    build_federal_register_bodies_manifest,
    build_house_disbursements_manifest,
    build_spicy_entities_manifest,
    build_state_comments_manifest,
    build_fcc_filings_manifest,
    compile_view_filters_sql,
    validate_dataset_manifest,
    validate_input_options,
)

# Real sample shapes from inventory-audit/samples.md
_UNIFIED_AGENDA_HTML = (
    "<!DOCTYPE html>\n<html>\n<head>\n<title>Agenda Entry</title>\n<style>.x{color:red}</style>\n</head>\n"
    "<body>\n<p>The Office of the National Cyber Director&apos;s rule implements 42 U.S.C. § 7411&#160;standards.</p>"
    "\n\n\n<p>Further details &amp;#39;preserved&amp;#39;.</p>\n</body>\n</html>"
)
_BILL_SUMMARY_HTML = (
    '<p><em>The following analysis is based on <a href="https://docs.house.gov/draft">draft bill text</a> '
    "amending 5 U.S.C. § 552 and CDC&apos;s authority.</em></p><br/><p>Second paragraph.</p>"
)
_COURT_CLUSTER_XML = (
    '<docketnumber data-order="0" data-type="docketnumber" id="b437-8">\n    [Civ. No. 546.\n   </docketnumber>'
    '<court data-order="1">Court of Appeal</court>'
    '<parties data-order="2">Zone v. Zone</parties>'
    '<p>Where the language of a will cites 42 U.S.C. § 1983.<footnotemark>1</footnotemark> '
    '<page-number label="437">*437</page-number></p>'
)
_COURT_MARKDOWN_RAW = (
    "&#32;         United States Court of Appeals\\n&#32;                      For the First Circuit\n\n"
    "No. 08-2575 — **Held** under 42 U.S.C. § 1983 and petitioner&apos;s claim."
)
_CONGRESS_CONST_AUTH_HTML = (
    "<pre>[Congressional Record Volume 172, Number 76 (Thursday, April 30, 2026)]\n"
    "From the Congressional Record Online: authority under 42 U.S.C. § 1395.</pre>"
)
_GRANTS_ENTITY_TEXT = "CDC&apos;s collaboration&#160;initiative implementing 42 U.S.C. § 247b."
_GAO_ABSTRACT_ENTITY_TEXT = "What GAO Found\n\nDOD&apos;s&#160;oversight of 10 U.S.C. § 101."

_FORBIDDEN_LEAKS = ("<html", "<p>", "<br", "<pre", "<docketnumber", "<court", "&#32;", "&#160;", "&apos;", "\\n")


def _write_table(path: Path, rows: list[dict[str, Any]]) -> Path:
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _assert_no_hygiene_leaks(text: str) -> None:
    lowered = text.lower()
    for token in _FORBIDDEN_LEAKS:
        assert token not in lowered, f"Forbidden markup/entity leak {token!r} found in {text!r}"


def test_strip_html_xml_and_duckdb_udf_hygiene_and_single_decode() -> None:
    # Unified agenda full HTML document + hidden <head>/<style> + single decode of double-escaped entity.
    ua_clean = strip_html_xml(_UNIFIED_AGENDA_HTML)
    assert ua_clean is not None
    _assert_no_hygiene_leaks(ua_clean)
    assert "Agenda Entry" not in ua_clean
    assert ".x{color:red}" not in ua_clean
    assert "National Cyber Director's rule implements 42 U.S.C. § 7411 standards." in ua_clean
    assert "&#39;preserved&#39;" in ua_clean
    assert "\n\n\n" not in ua_clean

    # Bill summary HTML fragment.
    bill_clean = strip_html_xml(_BILL_SUMMARY_HTML)
    assert bill_clean is not None
    _assert_no_hygiene_leaks(bill_clean)
    assert "draft bill text amending 5 U.S.C. § 552 and CDC's authority." in bill_clean

    # Court cluster Harvard Caselaw XML.
    cluster_clean = strip_html_xml(_COURT_CLUSTER_XML)
    assert cluster_clean is not None
    _assert_no_hygiene_leaks(cluster_clean)
    assert "[Civ. No. 546." in cluster_clean
    assert "Court of Appeal" in cluster_clean
    assert "Zone v. Zone" in cluster_clean
    assert "42 U.S.C. § 1983." in cluster_clean

    # Court opinion markdown entity-only + literal \n decode preserves Markdown formatting.
    md_clean = strip_html_xml(_COURT_MARKDOWN_RAW, unescape_literal_newlines=True)
    assert md_clean is not None
    _assert_no_hygiene_leaks(md_clean)
    assert "United States Court of Appeals\n" in md_clean
    assert "**Held**" in md_clean
    assert "petitioner's claim." in md_clean

    # Congress constitutional authority <pre> & Grants/GAO entities.
    for raw in (_CONGRESS_CONST_AUTH_HTML, _GRANTS_ENTITY_TEXT, _GAO_ABSTRACT_ENTITY_TEXT):
        cleaned = strip_html_xml(raw)
        assert cleaned is not None
        _assert_no_hygiene_leaks(cleaned)
    assert "CDC's collaboration initiative" in (strip_html_xml(_GRANTS_ENTITY_TEXT) or "")
    assert "DOD's oversight" in (strip_html_xml(_GAO_ABSTRACT_ENTITY_TEXT) or "")

    assert strip_html_xml(None) is None

    # Unclosed <head> before <body> must never drop body text.
    unclosed_head = "<html><head><title>Hidden Title</title><body><p>Visible Body Text</p></body></html>"
    assert strip_html_xml(unclosed_head) == "Visible Body Text"
    unclosed_nested = "<head><template>Ignored<body><p>Still Visible</p></body>"
    assert strip_html_xml(unclosed_nested) == "Still Visible"

    # DuckDB Arrow UDF parity with NULL pass-through.
    with duckdb.connect() as con:
        register_strip_html_xml(con)
        rows = con.execute(
            "SELECT strip_html_xml(v) FROM (VALUES ($1), ($2), (NULL)) t(v)",
            [_UNIFIED_AGENDA_HTML, _GRANTS_ENTITY_TEXT],
        ).fetchall()
    assert rows == [(ua_clean,), (strip_html_xml(_GRANTS_ENTITY_TEXT),), (None,)]


def test_lane_b_iterators_hygiene_digests_roles_and_raw_retention(tmp_path: Path) -> None:
    """Exit Gate #4: zero markup/entity leaks across all 6 tables while raw source files stay untouched."""
    inputs = tmp_path / "inputs"
    inputs.mkdir()

    ua_path = _write_table(
        inputs / "unified_agenda.parquet",
        [
            {
                "rin": "2060-AV12",
                "agenda_edition": "202510",
                "agency_code": "EPA",
                "agency_name": "Environmental Protection Agency",
                "title": "Cyber &amp; Air Rule",
                "abstract": _UNIFIED_AGENDA_HTML,
                "rin_status": "Active",
                "rule_stage": "Proposed Rule",
                "priority_category": "Economically Significant",
                "first_action_date": "2025-11-01",
                "next_action_date": None,
                "url": "https://www.reginfo.gov/public/do/eAgendaViewRule?RIN=2060-AV12",
            }
        ],
    )
    bps_path = _write_table(
        inputs / "bill_publisher_summaries.parquet",
        [
            {
                "bill_id": "119-hr-42",
                "summary_version_code": "00",
                "action_date": "2025-02-10",
                "action_desc": "Introduced in House",
                "update_date": "2025-02-11T00:00:00Z",
                "summary_html": _BILL_SUMMARY_HTML,
            }
        ],
    )
    cot_path = _write_table(
        inputs / "court_opinion_texts.parquet",
        [
            {
                "opinion_id": "9001",
                "cluster_id": "5001",
                "markdown": _COURT_MARKDOWN_RAW,
                "date_modified": "2024-04-01",
                "source_column": "html_with_citations",
                "source_text_sha256": "sha256:" + "a" * 64,
                "dump_date": "2026-09-30",
            }
        ],
    )
    coc_path = _write_table(
        inputs / "court_opinion_clusters.parquet",
        [
            {
                "cluster_id": "5001",
                "cl_docket_id": "777",
                "court_id": "ca1",
                "court_jurisdiction": "F",
                "case_name": "Zone v. Zone",
                "case_name_full": "Zone v. Zone Full",
                "date_filed": "2009-05-15",
                "precedential_status": "Published",
                "absolute_url": "/opinion/5001/zone-v-zone/",
                "syllabus": "<p>Syllabus citing 5 U.S.C. § 553.</p>",
                "headnotes": _COURT_CLUSTER_XML,
                "summary": "<p>Summary &apos;clean&apos;.</p>",
                "headmatter": "<court>First Circuit</court>",
            }
        ],
    )
    grants_path = _write_table(
        inputs / "grants_opportunity_observations.parquet",
        [
            {
                "opportunity_id": "355001",
                "opportunity_number": "CDC-RFA-2025-01",
                "version": "1",
                "title": "CDC&apos;s Public Health Grant",
                "agency_code": "HHS-CDC",
                "agency_name": "CDC",
                "opportunity_category": "Discretionary",
                "notice_type": "posted",
                "description": _GRANTS_ENTITY_TEXT,
                "eligibility_text": "States&#160;&amp;&#160;tribes under 42 U.S.C. § 247b.",
                "close_date_explanation": None,
                "post_date": date(2025, 3, 1),
                "last_updated_date": date(2025, 3, 2),
                "source_record_id": "rec-1",
                "source_release_digest": "sha256:" + "b" * 64,
                "source_ordinal": 1,
            }
        ],
    )
    gao_path = _write_table(
        inputs / "gao_reports.parquet",
        [
            {
                "report_id": "gao-25-100001",
                "report_number": "GAO-25-100001",
                "citation_product_id": "GAO-25-100001",
                "title": "Defense Oversight",
                "abstract": _GAO_ABSTRACT_ENTITY_TEXT,
                "body_text": None,
                "text_content": None,
                "report_type": "Report",
                "product_type": "Report",
                "published_date": date(2025, 4, 1),
                "agencies": ["DOD"],
                "url": "https://www.gao.gov/products/gao-25-100001",
                "major_rule_agency": None,
                "major_rule_rins": [],
            }
        ],
    )

    raw_digests_before = {p.name: _file_sha256(p) for p in (ua_path, bps_path, cot_path, coc_path, grants_path, gao_path)}

    out = tmp_path / "engine_out"
    result = engine_mod.build_engine_citations(
        engine_mod.iter_selected_corpora(
            input_dir=inputs,
            corpora=("unified_agenda", "bill_publisher_summaries", "court_opinions", "grants_opportunities", "gao_reports"),
        ),
        out,
        use_refspec_act_names=False,
        workers=1,
    )

    # Raw archival source files remain 100% untouched.
    assert {p.name: _file_sha256(p) for p in (ua_path, bps_path, cot_path, coc_path, grants_path, gao_path)} == raw_digests_before

    docs = pq.read_table(result.documents_path).to_pylist()
    assert len(docs) == 5
    by_source = {row["source_id"]: row for row in docs}

    for source_id, row in by_source.items():
        for col in ("title", "summary", "body"):
            val = row[col]
            if val is not None:
                _assert_no_hygiene_leaks(val)
        # Verify source_digests and 4-tier citation_roles invariants.
        expected_summary_sha = hashlib.sha256(row["summary"].encode("utf-8")).hexdigest() if row["summary"] else None
        expected_body_sha = hashlib.sha256(row["body"].encode("utf-8")).hexdigest() if row["body"] else None
        assert row["summary_sha256"] == expected_summary_sha
        assert row["body_sha256"] == expected_body_sha
        assert row["cited_guard"] == row["cited_reference"]
        assert row["cited_defining"] == []
        for occ in json.loads(row["citation_occurrences"]):
            field_text = row[occ["source_field"]]
            assert field_text[occ["span_start"] : occ["span_end"]] == occ["matched_text"]
            expected_sha = expected_summary_sha if occ["source_field"] == "summary" else expected_body_sha
            assert occ["text_sha256"] == expected_sha
            assert occ["citation_role"] == "guard"

    # Spot-check joined court opinion metadata, cleaned prose, and per-field provenance.
    court = by_source["court_opinions"]
    assert court["title"] == "Zone v. Zone"
    assert court["agency_code"] == ["ca1"]
    assert court["document_date"] == date(2009, 5, 15)
    assert "Published" in court["document_type"]
    assert court["source_url"] == "https://www.courtlistener.com/opinion/5001/zone-v-zone/"
    assert {"usc_section:5-553", "usc_section:42-1983"} <= set(court["cited_reference"])
    assert court["source_table"] == "court_opinion_texts"

    court_occs = json.loads(court["citation_occurrences"])
    summary_occs = [o for o in court_occs if o["source_field"] == "summary"]
    body_occs = [o for o in court_occs if o["source_field"] == "body"]
    assert summary_occs and body_occs
    assert all(o["source_table"] == "court_opinion_clusters" for o in summary_occs)
    assert all(o["source_field_path"] == "summary" for o in summary_occs)
    assert all(o["source_role"] == "rendered_html" for o in summary_occs)
    assert all(o["source_table"] == "court_opinion_texts" for o in body_occs)
    assert all(o["source_field_path"] == "markdown" for o in body_occs)
    assert all(o["source_role"] == "opinion_rendition" for o in body_occs)

    grants_occs = json.loads(by_source["grants_opportunities"]["citation_occurrences"])
    grants_sum_occs = [o for o in grants_occs if o["source_field"] == "summary"]
    grants_body_occs = [o for o in grants_occs if o["source_field"] == "body"]
    assert grants_sum_occs and grants_body_occs
    assert all(o["source_field_path"] == "description" for o in grants_sum_occs)
    assert all(o["source_field_path"] == "eligibility_text" for o in grants_body_occs)

    assert "CDC's collaboration initiative" in by_source["grants_opportunities"]["summary"]
    assert "DOD's oversight" in by_source["gao_reports"]["summary"]
    assert "usc_section:42-7411" in by_source["unified_agenda"]["cited_reference"]
    assert "usc_section:5-552" in by_source["bill_publisher_summaries"]["cited_reference"]

    # Check manifest carries source_digests, citation_roles, and text_storage="source".
    manifest = json.loads(result.dataset_manifest_path.read_text(encoding="utf-8"))
    assert manifest["text_storage"] == "source"
    assert manifest["fields"]["source_digests"] == {"summary": "summary_sha256", "body": "body_sha256"}
    assert manifest["fields"]["citation_roles"] == {
        "defining": "cited_defining",
        "value": "cited_value",
        "amending": "cited_amending",
        "guard": "cited_guard",
    }


def test_native_citation_cells_html_fields_and_audit_1_3_allowlist(tmp_path: Path) -> None:
    # Verify expanded HTML_FIELDS and Audit §1.3 TEXT_FIELDS registration.
    expected_html = {
        ("bill_publisher_summaries", "summary_html"),
        ("congress_bills", "constitutional_authority_statement_text"),
        ("court_opinion_clusters", "headmatter"),
        ("court_opinion_clusters", "headnotes"),
        ("court_opinion_clusters", "summary"),
        ("court_opinion_clusters", "syllabus"),
        ("press_releases", "description"),
        ("unified_agenda", "abstract"),
    }
    assert expected_html <= HTML_FIELDS

    for table, field in NON_PUBLIC_COMMENT_TEXT_FIELDS:
        assert field in TEXT_FIELDS[table].split()

    # Exercise native_citation_cells on congress_bills <pre>, unified_agenda full HTML, and Audit §1.3 tables.
    bills_p = _write_table(
        tmp_path / "congress_bills.parquet",
        [{"bill_id": "119-hr-99", "constitutional_authority_statement_text": _CONGRESS_CONST_AUTH_HTML}],
    )
    ua_p = _write_table(
        tmp_path / "unified_agenda.parquet",
        [{"rin": "2060-AV12", "agenda_edition": "202510", "abstract": _UNIFIED_AGENDA_HTML}],
    )
    doc_attr_p = _write_table(
        tmp_path / "document_attributes.parquet",
        [{"document_id": "FAA-2015-4566-0001", "comment": "Attach grant letter under 49 U.S.C. § 40101."}],
    )
    gao_rec_p = _write_table(
        tmp_path / "gao_recommendations.parquet",
        [{"recommendation_id": "rec-1", "comments": "Agency concurred under 31 U.S.C. § 720."}],
    )
    sam_excl_p = _write_table(
        tmp_path / "sam_exclusion_observations.parquet",
        [{"snapshot_id": "snap-1", "source_ordinal": 1, "additional_comments_raw": "Verify via 48 CFR 9.406."}],
    )

    bill_cells = list(iter_cells("congress_bills", bills_p))
    assert len(bill_cells) == 1
    assert bill_cells[0].role == "rendered_html"
    _assert_no_hygiene_leaks(bill_cells[0].text)
    assert "42 U.S.C. § 1395" in bill_cells[0].text

    ua_cells = list(iter_cells("unified_agenda", ua_p))
    assert len(ua_cells) == 1
    assert ua_cells[0].role == "rendered_html"
    _assert_no_hygiene_leaks(ua_cells[0].text)
    assert "Agenda Entry" not in ua_cells[0].text

    assert [c.field_path for c in iter_cells("document_attributes", doc_attr_p)] == ["comment"]
    assert [c.field_path for c in iter_cells("gao_recommendations", gao_rec_p)] == ["comments"]
    assert [c.field_path for c in iter_cells("sam_exclusion_observations", sam_excl_p)] == ["additional_comments_raw"]


def test_uscode_sections_never_reads_source_observation_json_and_joins_edition_heading(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sections_p = _write_table(
        tmp_path / "uscode_edition_sections.parquet",
        [
            {
                "observation_id": "obs-usc-1-1",
                "edition_id": "ed-2024-t1",
                "source_kind": "release_point",
                "source_position": "0",
                "native_identifier": "/us/usc/t1/s1",
                "source_context": "Title 1 Chapter 1",
                "body_text": "In determining the meaning of any Act of Congress, see 5 U.S.C. § 552.",
                "source_observation_json": json.dumps(
                    {"giant_payload": "X" * 50_000, "fake_cite_must_not_be_read": "99 U.S.C. § 9999"}
                ),
            }
        ],
    )
    editions_p = _write_table(
        tmp_path / "uscode_editions.parquet",
        [
            {
                "edition_id": "ed-2024-t1",
                "requested_year": "2024",
                "release_point": "118-274",
                "title": "1",
                "native_publication_year": "2024",
            }
        ],
    )
    structure_p = _write_table(
        tmp_path / "uscode_edition_structure.parquet",
        [
            {
                "observation_id": "struct-1",
                "edition_id": "ed-2024-t1",
                "observation_kind": "section",
                "native_identifier": "/us/usc/t1/s1",
                "native_label": "§ 1. Words denoting number, gender, and so forth",
                "source_observation_json": '{"must_not_be_read": true}',
            }
        ],
    )
    raw_sections_sha = _file_sha256(sections_p)

    # Spy on ParquetFile.iter_batches to prove source_observation_json is never even read from disk!
    requested_columns: list[list[str] | None] = []
    real_iter_batches = pq.ParquetFile.iter_batches

    def spy_iter_batches(self, *args: Any, **kwargs: Any):
        requested_columns.append(kwargs.get("columns"))
        return real_iter_batches(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", spy_iter_batches)

    out = tmp_path / "uscode_out"
    result = engine_mod.build_engine_citations(
        engine_mod.iter_uscode_sections(sections_p, editions_path=editions_p, structure_path=structure_p),
        out,
        use_refspec_act_names=False,
        workers=1,
    )

    assert len(requested_columns) == 3
    for cols in requested_columns:
        assert cols is not None
        assert "source_observation_json" not in cols

    # Raw archival table stayed 100% untouched.
    assert _file_sha256(sections_p) == raw_sections_sha

    (doc,) = pq.read_table(result.documents_path).to_pylist()
    assert doc["source_id"] == "uscode_sections"
    assert doc["title"] == "§ 1. Words denoting number, gender, and so forth"
    assert doc["document_date"] == date(2024, 1, 1)
    assert "118-274" in doc["identifiers"]
    assert "usc_section:5-552" in doc["cited_reference"]
    assert "usc_section:99-9999" not in doc["cited_reference"]
    assert doc["source_table"] == "uscode_edition_sections"
    assert doc["source_field_path"] == "body_text"
    assert doc["source_role"] == "uscode_statutory_text"


def test_ofac_primary_names_extraction_ignores_xml_ast_blobs() -> None:
    assert extract_ofac_primary_names('["AEROCARIBBEAN AIRLINES"]') == ("AEROCARIBBEAN AIRLINES",)
    assert extract_ofac_primary_names('["ALPHA CORP", "ALPHA  CORP", "BETA LTD"]') == ("ALPHA CORP", "BETA LTD")
    assert extract_ofac_primary_names(None) == ()
    assert extract_ofac_primary_names("") == ()
    assert extract_ofac_primary_names("not-json") == ()
    # Raw XML-to-JSON AST blob (names_json / programs_json) must return empty tuple, never leak AST dicts.
    xml_ast = json.dumps(
        [
            {
                "attributes": [],
                "content": [
                    {
                        "attributes": [["id", "19574"]],
                        "name": "{https://sanctionslistservice.ofac.treas.gov/api}name",
                    }
                ],
            }
        ]
    )
    assert extract_ofac_primary_names(xml_ast) == ()


def test_view_filter_3vl_fec_receipts_and_house_disbursements_duckdb() -> None:
    """Exit Gate #5: SQL 3VL verification of fec_receipts and house_disbursements view filters."""
    fec_manifest = build_fec_receipts_manifest()
    assert fec_manifest["view_filters"] == list(FEC_RECEIPTS_VIEW_FILTERS)
    assert fec_manifest["view_filters"] == [
        {"column": "correction_operation", "op": "is_distinct_from", "value": "deletion"}
    ]
    fec_where = compile_view_filters_sql(fec_manifest["view_filters"])
    assert fec_where == "\"correction_operation\" IS DISTINCT FROM 'deletion'"

    house_manifest = build_house_disbursements_manifest()
    assert house_manifest["view_filters"] == list(HOUSE_DISBURSEMENTS_VIEW_FILTERS)
    assert house_manifest["view_filters"] == [{"column": "row_kind", "op": "=", "value": "transaction"}]
    house_where = compile_view_filters_sql(house_manifest["view_filters"])
    assert house_where == "\"row_kind\" = 'transaction'"

    with duckdb.connect() as con:
        # FEC 3VL fixture: NULL, 'none', 'insertion', 'other_correction' kept; ONLY 'deletion' excluded!
        # Also proves current_record_status='unqualified' rows are NOT dropped.
        con.execute(
            """
            CREATE TABLE fec_fixture AS SELECT * FROM (VALUES
                ('r1', NULL::VARCHAR, 'unqualified'),
                ('r2', 'none', 'unqualified'),
                ('r3', 'insertion', 'unqualified'),
                ('r4', 'other_correction', 'unqualified'),
                ('r5', 'deletion', 'unqualified')
            ) t(record_id, correction_operation, current_record_status)
            """
        )
        kept_fec = [
            row[0]
            for row in con.execute(f"SELECT record_id FROM fec_fixture WHERE {fec_where} ORDER BY record_id").fetchall()
        ]
        assert kept_fec == ["r1", "r2", "r3", "r4"]

        # House disbursements fixture: 'transaction' kept; 'subtotal', 'total', NULL excluded.
        con.execute(
            """
            CREATE TABLE house_fixture AS SELECT * FROM (VALUES
                ('h1', 'transaction', 'OFFICE SUPPLIES'),
                ('h2', 'subtotal', 'SUPPLIES AND MATERIALS TOTALS:'),
                ('h3', 'total', 'GRAND TOTAL:'),
                ('h4', NULL::VARCHAR, 'UNKNOWN')
            ) t(id, row_kind, description)
            """
        )
        kept_house = [
            row[0]
            for row in con.execute(f"SELECT id FROM house_fixture WHERE {house_where} ORDER BY id").fetchall()
        ]
        assert kept_house == ["h1"]


def test_search_views_canary_manifests_storage_tiers_and_fail_closed_validation() -> None:
    # Wave 3 canaries: locked payload-tiered text_storage policy from Stream 1D Probe A.
    fr = build_federal_register_bodies_manifest()
    assert fr["text_storage"] == "source"
    assert fr["excerpt_key"] == "text_sha256"
    assert fr["input"]["parquet"].startswith("r2://spicy-regs/")
    assert fr["fields"]["date_default"] == "publication_date"

    # Overriding text_storage away from 'source' automatically drops excerpt_key.
    fr_uncomp = build_federal_register_bodies_manifest(text_storage="uncompressed", row_group_size=2048)
    assert fr_uncomp["text_storage"] == "uncompressed"
    assert "excerpt_key" not in fr_uncomp
    assert fr_uncomp["row_group_size"] == 2048

    # Short-text entity/directory tables default to text_storage="auto" (INCLUDE) and match live columns.
    org = build_spicy_entities_manifest("organizations")
    assert org["text_storage"] == "auto"
    assert org["fields"]["identifiers"] == "org_id"
    assert org["fields"]["labels"] == {"audience": "Audience", "org_kind": "Organization kind"}
    assert "entity_id" not in str(org["fields"])
    assert "entity_type" not in str(org["fields"])

    people = build_spicy_entities_manifest("people")
    assert people["text_storage"] == "auto"
    assert people["fields"]["identifiers"] == "person_id"
    assert people["fields"]["labels"] == {"audience": "Audience"}

    elabels = build_spicy_entities_manifest("entity_labels")
    assert elabels["text_storage"] == "auto"
    assert elabels["fields"]["identifiers"] == "entity_id"
    assert elabels["fields"]["labels"] == {"label_kind": "Label kind", "entity_kind": "Entity kind"}
    assert "audience" not in elabels["fields"]["labels"]

    for table in ("organizations", "entity_labels", "people"):
        ent = build_spicy_entities_manifest(table)
        assert ent["input"]["parquet"] == f"r2://spicy-regs/spicyentities/releases/current/{table}.parquet"

    # Civic Tech DC state_comments & fcc_filings default to text_storage="source".
    sc = build_state_comments_manifest()
    assert sc["text_storage"] == "source"
    assert sc["input"]["parquet"] == "https://data.spicy-regs.dev/state_comments.parquet"

    fcc = build_fcc_filings_manifest()
    assert fcc["text_storage"] == "source"
    assert fcc["input"]["parquet"] == "https://data.spicy-regs.dev/fcc_filings.parquet"
    assert "date_default" not in fcc["fields"]
    fcc_typed = build_fcc_filings_manifest(date_default="date_submission")
    assert fcc_typed["fields"]["date_default"] == "date_submission"

    # Registry dispatch works for every registered view.
    assert build_collection_manifest("comments_search")["text_storage"] == "source"
    assert build_collection_manifest("comment_attachment_passages")["text_storage"] == "source"
    assert build_collection_manifest("spicy_entities_people")["text_storage"] == "auto"

    # Fail-closed checks aligned strictly with spicyengine.indexing.dataset.manifest().
    with pytest.raises(ValueError, match="union_by_name"):
        validate_input_options({"union_by_name": True})
    with pytest.raises(ValueError, match="non-empty"):
        validate_input_options({})
    with pytest.raises(ValueError, match="parquet"):
        validate_input_options({"hive_partitioning": False}, kind="iceberg")
    with pytest.raises(ValueError, match="1 to 16"):
        validate_input_options({"hive_types": {f"col_{i}": "VARCHAR" for i in range(17)}})
    with pytest.raises(ValueError, match="credentials"):
        validate_dataset_manifest(
            {"input": {"parquet": "r2://user:pass@spicy-regs/file.parquet"}, "fields": {"title": "t"}}
        )
    with pytest.raises(ValueError, match="credentials"):
        validate_dataset_manifest(
            {"input": {"parquet": "r2://@spicy-regs/file.parquet"}, "fields": {"title": "t"}}
        )
    with pytest.raises(ValueError, match="host or bucket"):
        validate_dataset_manifest(
            {"input": {"parquet": "r2:///no-bucket/file.parquet"}, "fields": {"title": "t"}}
        )
    with pytest.raises(ValueError, match="two roles"):
        validate_dataset_manifest(
            {"input": {"parquet": "r2://spicy-regs/f.parquet"}, "fields": {"title": "x", "text": ["x"]}}
        )
    with pytest.raises(ValueError, match="128 to 1048576"):
        validate_dataset_manifest(
            {"input": {"parquet": "r2://spicy-regs/f.parquet"}, "fields": {"title": "x"}, "row_group_size": 64}
        )
    with pytest.raises(ValueError, match="128 to 1048576"):
        validate_dataset_manifest(
            {"input": {"parquet": "r2://spicy-regs/f.parquet"}, "fields": {"title": "x"}, "row_group_size": 2_000_000}
        )
    with pytest.raises(ValueError, match="Invalid view_filters op"):
        compile_view_filters_sql([{"column": "row_kind", "op": "LIKE", "value": "%x%"}])
    with pytest.raises(ValueError, match="Invalid view_filters op"):
        compile_view_filters_sql([{"column": "row_kind", "op": "is_null"}])
    with pytest.raises(ValueError, match="exact keys"):
        compile_view_filters_sql([{"column": "row_kind", "op": "is_not_null", "value": None}])
    with pytest.raises(ValueError, match="1000"):
        compile_view_filters_sql([{"column": "row_kind", "op": "=", "value": "x" * 1001}])
    assert compile_view_filters_sql([{"column": "row_kind", "op": "!=", "value": "total"}]) == "\"row_kind\" <> 'total'"
    with pytest.raises(ValueError, match="citation_occurrences"):
        validate_dataset_manifest(
            {
                "input": {"parquet": "r2://spicy-regs/f.parquet"},
                "fields": {"title": "t"},
                "cited_reference_coverage": ["usc_section:*"],
            }
        )
    with pytest.raises(ValueError, match="source_links"):
        validate_dataset_manifest(
            {
                "input": {"parquet": "r2://spicy-regs/f.parquet"},
                "fields": {"title": "t", "pdf_url": "u"},
                "source_links": "/abs/links.parquet",
            }
        )
    with pytest.raises(ValueError, match="source_links"):
        validate_dataset_manifest(
            {
                "input": {"parquet": "r2://spicy-regs/f.parquet"},
                "fields": {"title": "t"},
                "source_links": "relative/links.parquet",
            }
        )

    # validate_dataset_manifest returns normalized view_filters and input_options.
    normalized = validate_dataset_manifest(
        {
            "input": {"parquet": "r2://spicy-regs/f.parquet"},
            "fields": {"title": "t"},
            "view_filters": ({"column": "row_kind", "op": "is_not_null"},),
            "input_options": {"hive_partitioning": False},
            "row_group_size": 128,
        }
    )
    assert normalized["view_filters"] == [{"column": "row_kind", "op": "is_not_null"}]
    assert normalized["input_options"] == {"hive_partitioning": False}


def test_court_opinions_missing_cluster_id_fallback_and_empty_after_cleaning_normalization(tmp_path: Path) -> None:
    """Missing cluster_id falls back cleanly to texts-only without Binder Error; blank HTML normalizes to None."""
    cot_path = _write_table(
        tmp_path / "court_opinion_texts.parquet",
        [{"opinion_id": "op-1", "markdown": "Opinion under 42 U.S.C. § 1983.", "date_modified": "2024-05-01"}],
    )
    coc_no_key = _write_table(
        tmp_path / "court_opinion_clusters.parquet",
        [{"case_name": "Missing Key v. State", "summary": "<p>Unjoinable</p>"}],
    )
    court_docs = list(engine_mod.iter_court_opinions(opinion_texts_path=cot_path, opinion_clusters_path=coc_no_key))
    assert len(court_docs) == 1
    assert court_docs[0].member_key == "op-1"
    assert court_docs[0].body == "Opinion under 42 U.S.C. § 1983."
    assert court_docs[0].source_table == "court_opinion_texts"

    # Empty-after-cleaning HTML/entities normalize to None before picking fallback provenance.
    ua_path = _write_table(
        tmp_path / "unified_agenda.parquet",
        [
            {
                "rin": "2060-ZZ01",
                "agenda_edition": "202510",
                "agency_code": "EPA",
                "agency_name": "EPA",
                "title": "Fallback Title Rule",
                "abstract": "<p>&nbsp;   </p>",
                "rin_status": "Active",
                "rule_stage": "Proposed Rule",
                "priority_category": None,
                "first_action_date": "2025-11-01",
                "next_action_date": None,
                "url": None,
            }
        ],
    )
    (ua_doc,) = list(engine_mod.iter_unified_agenda(ua_path))
    assert ua_doc.summary == "Fallback Title Rule"
    assert ua_doc.source_field_path == "title"
    assert ua_doc.source_role == "publication_text"

    bps_path = _write_table(
        tmp_path / "bill_publisher_summaries.parquet",
        [
            {
                "bill_id": "119-hr-77",
                "summary_version_code": "00",
                "action_date": "2025-02-01",
                "action_desc": "Introduced in House",
                "update_date": "2025-02-02",
                "summary_html": "<p>   &#160; </p>",
            }
        ],
    )
    (bps_doc,) = list(engine_mod.iter_bill_publisher_summaries(bps_path))
    assert bps_doc.summary == "Introduced in House"
    assert bps_doc.source_field_path == "action_desc"
    assert bps_doc.source_role == "publication_text"

    grants_path = _write_table(
        tmp_path / "grants_opportunity_observations.parquet",
        [
            {
                "opportunity_id": "opp-empty-1",
                "opportunity_number": "OPP-1",
                "version": "1",
                "title": "Clean Grant Title",
                "agency_code": "HHS",
                "agency_name": "HHS",
                "opportunity_category": "Discretionary",
                "notice_type": "posted",
                "description": "&#160;  ",
                "eligibility_text": "  &#32; ",
                "close_date_explanation": "Rolling deadline",
                "post_date": date(2025, 3, 1),
                "last_updated_date": date(2025, 3, 2),
                "source_record_id": "rec-2",
                "source_release_digest": "sha256:" + "c" * 64,
                "source_ordinal": 2,
            }
        ],
    )
    (grant_doc,) = list(engine_mod.iter_grants_opportunities(grants_path))
    assert grant_doc.summary == "Clean Grant Title"
    assert grant_doc.body == "Rolling deadline"
    assert grant_doc.field_provenance is not None
    assert grant_doc.field_provenance["summary"]["source_field_path"] == "title"
    assert grant_doc.field_provenance["body"]["source_field_path"] == "close_date_explanation"


def test_all_lane_a_manifests_validate_against_sibling_spicyengine_live_schemas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Validate EVERY Lane A manifest against sibling spicyengine dataset.manifest() & prepared_fields.from_schema()."""
    spicyengine_src = Path("/Users/mikewolfd/Work/spicy-stack/spicyengine/src")
    if not spicyengine_src.is_dir():
        pytest.skip("Sibling spicyengine checkout not present")

    import importlib
    import sys
    import types

    if "psycopg" not in sys.modules:
        try:
            importlib.import_module("psycopg")
        except ModuleNotFoundError:
            fake_psycopg = types.ModuleType("psycopg")
            setattr(fake_psycopg, "Error", RuntimeError)
            fake_rows = types.ModuleType("psycopg.rows")
            setattr(fake_rows, "dict_row", object())
            fake_pool = types.ModuleType("psycopg_pool")
            setattr(fake_pool, "AsyncConnectionPool", object)
            monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)
            monkeypatch.setitem(sys.modules, "psycopg.rows", fake_rows)
            monkeypatch.setitem(sys.modules, "psycopg_pool", fake_pool)

    monkeypatch.syspath_prepend(str(spicyengine_src))
    se_dataset = importlib.import_module("spicyengine.indexing.dataset")
    se_prepared_fields = importlib.import_module("spicyengine.prepared_fields")

    table_meta_path = Path(__file__).resolve().parents[1] / "src" / "spicy_regs" / "table_metadata.json"
    table_meta = json.loads(table_meta_path.read_text(encoding="utf-8"))

    def live_cols(table_name: str) -> dict[str, str]:
        cols: dict[str, str] = {"source_id": "VARCHAR", "member_key": "VARCHAR"}
        for item in table_meta[table_name]["columns"]:
            cols[item["column_name"]] = item["column_type"]
        return cols

    schema_cases: list[tuple[str, dict[str, Any], dict[str, str]]] = [
        (
            "comments_search",
            build_collection_manifest("comments_search"),
            {
                "source_id": "VARCHAR",
                "member_key": "VARCHAR",
                "comment_id": "VARCHAR",
                "title": "VARCHAR",
                "source_url": "VARCHAR",
                "identifiers": "VARCHAR[]",
                "comment_text": "VARCHAR",
                "organization": "VARCHAR",
                "agency_code": "VARCHAR[]",
                "docket_id": "VARCHAR[]",
                "document_type": "VARCHAR[]",
                "has_attachments": "VARCHAR[]",
                "posted_date": "DATE",
                "duplicate_comments": "INTEGER",
            },
        ),
        (
            "comment_attachment_passages",
            build_collection_manifest("comment_attachment_passages"),
            {
                "source_id": "VARCHAR",
                "member_key": "VARCHAR",
                "comment_id": "VARCHAR",
                "passage_index": "INTEGER",
                "char_start": "INTEGER",
                "char_end": "INTEGER",
                "title": "VARCHAR",
                "source_url": "VARCHAR",
                "identifiers": "VARCHAR[]",
                "text": "VARCHAR",
                "excerpt": "VARCHAR",
                "source_text_sha256": "VARCHAR",
                "raw_text_sha256": "VARCHAR",
                "collapsed_duplicate_blocks": "INTEGER",
                "passages_truncated": "BOOLEAN",
                "agency_code": "VARCHAR[]",
                "docket_id": "VARCHAR[]",
                "attachment_formats": "VARCHAR[]",
                "extraction_status": "VARCHAR[]",
                "document_date": "DATE",
                "cited_reference": "VARCHAR[]",
                "cited_defining": "VARCHAR[]",
                "cited_value": "VARCHAR[]",
                "cited_amending": "VARCHAR[]",
                "cited_guard": "VARCHAR[]",
                "citation_occurrences": "VARCHAR",
                "citation_versions": "VARCHAR[]",
                "source_table": "VARCHAR",
                "source_record_id": "VARCHAR",
                "source_field_path": "VARCHAR",
                "source_role": "VARCHAR",
            },
        ),
        ("fec_receipts", build_fec_receipts_manifest(), live_cols("fec_receipts")),
        ("house_disbursements", build_house_disbursements_manifest(), live_cols("house_disbursements")),
        (
            "federal_register_document_bodies",
            build_federal_register_bodies_manifest(),
            live_cols("federal_register_document_bodies"),
        ),
        (
            "spicy_entities_organizations",
            build_spicy_entities_manifest("organizations"),
            {
                "source_id": "VARCHAR",
                "member_key": "VARCHAR",
                "org_id": "VARCHAR",
                "canonical_name": "VARCHAR",
                "org_kind": "VARCHAR",
                "parent_org_id": "VARCHAR",
                "state": "VARCHAR",
                "country": "VARCHAR",
                "status": "VARCHAR",
                "audience": "VARCHAR",
            },
        ),
        (
            "spicy_entities_entity_labels",
            build_spicy_entities_manifest("entity_labels"),
            {
                "source_id": "VARCHAR",
                "member_key": "VARCHAR",
                "entity_id": "VARCHAR",
                "entity_kind": "VARCHAR",
                "label": "VARCHAR",
                "label_kind": "VARCHAR",
            },
        ),
        (
            "spicy_entities_people",
            build_spicy_entities_manifest("people"),
            {
                "source_id": "VARCHAR",
                "member_key": "VARCHAR",
                "person_id": "VARCHAR",
                "canonical_name": "VARCHAR",
                "primary_role": "VARCHAR",
                "birth_year": "INTEGER",
                "status": "VARCHAR",
                "audience": "VARCHAR",
            },
        ),
        (
            "state_comments",
            build_state_comments_manifest(),
            {
                "source_id": "VARCHAR",
                "member_key": "VARCHAR",
                "comment_id": "VARCHAR",
                "title": "VARCHAR",
                "url": "VARCHAR",
                "comment": "VARCHAR",
            },
        ),
        ("fcc_filings_raw", build_fcc_filings_manifest(), live_cols("fcc_filings")),
        (
            "fcc_filings_typed_date",
            build_fcc_filings_manifest(date_default="date_submission"),
            {**live_cols("fcc_filings"), "date_submission": "DATE"},
        ),
    ]

    for name, manifest_obj, columns in schema_cases:
        se_dataset.manifest(manifest_obj)
        descriptors = se_prepared_fields.from_schema(columns, manifest_obj["fields"])
        fields = se_prepared_fields.Fields(
            descriptors,
            cited_reference_coverage=manifest_obj.get("cited_reference_coverage"),
        )
        se_dataset.validate_view_filters(manifest_obj.get("view_filters"), columns)
        sql = se_dataset.view_sql(
            manifest_obj["input"],
            fields,
            view_filters=manifest_obj.get("view_filters"),
            input_options=manifest_obj.get("input_options"),
        )
        assert "FROM read_parquet(" in sql, f"Unexpected SQL for {name}: {sql}"
