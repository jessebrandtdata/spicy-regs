"""End-to-end tests for SpicyRegs bulk-text SpicyEngine citation and passage tables (`ss-dtro`)."""

from __future__ import annotations

import asyncio
from datetime import date
import gzip
from hashlib import sha256
import json
from pathlib import Path
import tomllib
from typing import Any, cast

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs_citations import BULK_CITATION_KINDS
from spicy_docs_citations.engine_evidence import ExtractionPolicy

from spicy_regs.citation_resolution import (
    ENGINE_BULK_CITATION_KINDS,
    ENGINE_CITED_REFERENCE_COVERAGE,
    STATUTORY_ROUTES,
    resolve_citations,
    selector_to_resolution_occurrence,
)
from spicy_regs.gao_citation_keys import citation_product_id
from spicy_regs.relationship_views.sql_views import install_sql_views
from spicy_regs.relationship_views.uscode import USCODE_VIEWS
from spicy_regs.transforms import build_engine_citations as mod

REPO_ROOT = Path(__file__).resolve().parents[1]
SPICYENGINE_SRC = Path("/Users/mikewolfd/Work/spicy-stack-worktrees/ss-1typ/spicyengine/src")


def test_real_fr_summary_and_body_keep_three_occurrences_of_one_reference(tmp_path):
    # Federal Register 2026-16414 repeats its summary under SUPPLEMENTARY INFORMATION.
    excerpt = "the Adoption and Foster Care Analysis and Reporting System (AFCARS) regulations at 45 CFR 1355.40"
    body = f"SUMMARY: {excerpt}\n\nSUPPLEMENTARY INFORMATION: {excerpt}"
    source = tmp_path / "source"
    source.mkdir()
    identity = {"document_number": "2026-16414", "publication_date": "2026-08-12"}
    pq.write_table(pa.Table.from_pylist([{**identity, "abstract": excerpt}]), source / "federal_register.parquet")
    pq.write_table(
        pa.Table.from_pylist([{**identity, "body_text": body, "body_status": "acquired"}]),
        source / "federal_register_document_bodies.parquet",
    )
    result = mod.build_engine_citations(
        mod.iter_selected_corpora(input_dir=source, corpora=("federal_register_bodies",)),
        tmp_path / "search",
        workers=1,
    )
    doc, = pq.read_table(result.documents_path).to_pylist()
    selector = "cfr_section:45-1355.40"
    assert doc["cited_reference"] == [selector]
    occurrences = json.loads(doc["citation_occurrences"])
    assert sorted(occ["source_field"] for occ in occurrences) == ["body", "body", "summary"]
    assert len({(occ["source_field"], occ["span_start"]) for occ in occurrences}) == 3
    for occ in occurrences:
        exact = doc[occ["source_field"]][occ["span_start"]:occ["span_end"]]
        assert exact == occ["matched_text"] == "45 CFR 1355.40"
    assert result.passages_path is not None
    assert {
        passage["source_field"]
        for passage in pq.read_table(result.passages_path).to_pylist()
        if selector in passage["cited_reference"]
    } == {"summary", "body"}


def test_real_secretary_order_number_does_not_become_a_docket(tmp_path):
    # The order number immediately precedes a real Federal Register citation in 2026-11093.
    body = "Secretary of Labor's Order No. 07-2025 (90 FR 27878)."
    result = mod.build_engine_citations(
        [mod.SourceDocument("federal_register_bodies", "2026-11093@2026-06-03", body=body)],
        tmp_path,
        workers=1,
    )
    doc, = pq.read_table(result.documents_path).to_pylist()
    assert doc["cited_reference"] == ["federal_register_cite:90-27878"]
    occurrence, = json.loads(doc["citation_occurrences"])
    assert occurrence["matched_text"] == "90 FR 27878"


def test_real_hearing_late_reference_survives_parallel_writer(tmp_path):
    package = "CHRG-119shrg64617"
    fixture = Path(__file__).parent / "fixtures" / "engine_citations" / f"{package}.utf8.txt.gz"
    body_bytes = gzip.decompress(fixture.read_bytes())
    assert sha256(body_bytes).hexdigest() == "70fd51ce6214ccc9ad7de8bca4564ec23e456578569f168fb084d884301bc281"
    body = body_bytes.decode("utf-8")
    source = tmp_path / "hearing_transcripts.parquet"
    pq.write_table(pa.Table.from_pylist([{"package_id": package, "congress": 119, "body_text": body}]), source)

    result = mod.build_engine_citations(mod.iter_hearing_transcripts(source), tmp_path / "search", workers=2)
    doc, = pq.read_table(result.documents_path).to_pylist()
    selector = "cfr_section:14-91.176"
    occurrence, = [occ for occ in json.loads(doc["citation_occurrences"]) if occ["cited_reference"] == selector]
    start, end = occurrence["span_start"], occurrence["span_end"]
    assert start == 292679
    assert 0.85 < start / len(body) < 0.86
    assert body[start:end] == occurrence["matched_text"] == "14 CFR 91.176"
    assert result.passages_path is not None
    assert any(
        passage["source_field"] == "body"
        and passage["char_start"] <= start < end <= passage["char_end"]
        and selector in passage["cited_reference"]
        for passage in pq.read_table(result.passages_path).to_pylist()
    )


def test_real_committee_report_keeps_repeated_cites_from_one_body_revision(tmp_path):
    # Sections 27 and 31 of CRPT-118srpt10 each cite the law in both retained revisions.
    package = "CRPT-118srpt10"
    snippets = (
        (27, "P.L. 117-58                            The Infrastructure Investment and\n(H.R. 3684)"),
        (31, "P.L. 117-58                            To authorize funds for Federal-\n(H.R. 3684)"),
    )
    revisions = ("2026-10-30T05:44:23Z", "2026-09-30T15:22:30Z")
    sections_path = tmp_path / "report_sections.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {"package_id": package, "part_id": package, "last_modified": revision, "seq": seq, "body": body}
            for revision in revisions for seq, body in snippets
        ]),
        sections_path,
    )
    result = mod.build_engine_citations(
        mod.iter_committee_reports(report_sections_path=sections_path), tmp_path / "search", workers=1,
    )
    doc, = pq.read_table(result.documents_path).to_pylist()
    assert doc["body"] == "\n\n".join(body for _, body in snippets)
    citations = [
        occ for occ in json.loads(doc["citation_occurrences"])
        if occ["cited_reference"] == "public_law:117-public-58"
    ]
    assert len(citations) == 2
    assert [occ["matched_text"] for occ in citations] == ["P.L. 117-58", "P.L. 117-58"]


def test_real_fiscal_year_first_defense_title_resolves_only_with_an_indexed_year(tmp_path):
    from spicy_regs.ontology import act_resolution

    # CHRG-119hhrg64330 cites section 866 of Public Law 118-159 with the fiscal year first.
    excerpt = "Section 866 of the Fiscal Year 2025\nNational Defense Authorization Act"
    out = mod.build_engine_citations(
        [mod.SourceDocument("hearing_transcripts", "CHRG-119hhrg64330", body=excerpt)],
        tmp_path,
        workers=1,
    )
    row, = pq.read_table(out.documents_path).to_pylist()
    occurrence, = json.loads(row["citation_occurrences"])
    name = "fiscal year 2025 national defense authorization act"
    assert occurrence["cited_reference"] == f"act_relative:{name}:866"
    assert occurrence["matched_text"] == excerpt

    index = act_resolution.load_act_index()
    citation = act_resolution.ActRelativeCitation(name, name, "866")
    resolved = act_resolution.resolve_act_relative_citation(citation, index=index)
    assert resolved.table3_key == "118-159"
    assert resolved.citation.section == "866"
    assert act_resolution.resolve_act_name("National Defense Authorization Act", index) is None
    assert act_resolution.resolve_act_name("Fiscal Year 1918 National Defense Authorization Act", index) is None
    competing = act_resolution.ActIndex(table3_key_by_name={
        "servicemember quality of life improvement and national defense authorization act for fiscal year 2025": "118-159",
        "another national defense authorization act for fiscal year 2025": "118-999",
    })
    assert act_resolution.resolve_act_name(name, competing) is None


def _write_fixture_corpora(root: Path) -> Path:
    """Write realistic hermetic Parquet fixtures across all SpicyRegs bulk-text corpora."""
    root.mkdir(parents=True, exist_ok=True)

    # 1. Federal Register metadata + full text (with multi-byte UTF-8 § and — plus page_offsets)
    page1 = (
        "SUMMARY: Pursuant to 42 U.S.C. § 7411(d) and section 111(d) of the Clean Air Act, "
        "EPA revises 40 CFR 60.1(a) under Executive Order 14096.\n\n"
    )
    page2 = (
        "SUPPLEMENTARY INFORMATION — See also Public Law 117-328, 136 Stat. 4459, "
        "Docket No. EPA-HQ-OAR-2021-0317, RIN 2060-AV12, and FR Doc. 2024-01234. "
        "Compare GAO-23-105520 and CRS Report R47101; also 410 U.S. 113 and 88 FR 12345."
    )
    fr_body_text = page1 + page2
    fr_page_offsets = [0, len(page1.encode("utf-8"))]

    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "document_number": "2024-09999",
                    "publication_date": "2024-05-15",
                    "document_type": "Rule",
                    "title": "New Source Performance Standards for Power Plants",
                    "abstract": "Implements section 107(a) of CERCLA and 42 U.S.C. 7411.",
                    "action": "Final rule.",
                    "disposition_notes": None,
                    "executive_order_notes": None,
                    "agency_slugs": ["environmental-protection-agency"],
                    "docket_ids": ["EPA-HQ-OAR-2021-0317"],
                    "regulation_id_numbers": ["2060-AV12"],
                    "rin": "2060-AV12",
                    "html_url": "https://www.federalregister.gov/d/2024-09999",
                    "body_html_url": "https://www.federalregister.gov/documents/full_text/html/2024/05/15/2024-09999.html",
                    "pdf_url": None,
                }
            ]
        ),
        root / "federal_register.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "document_number": "2024-09999",
                    "publication_date": date(2024, 5, 15),
                    "document_type": "Rule",
                    "title": "New Source Performance Standards for Power Plants",
                    "source_record_id": "2024-09999@2024-05-15",
                    "body_status": "acquired",
                    "body_url": "https://www.federalregister.gov/documents/full_text/xml/2024/05/15/2024-09999.xml",
                    "body_text": fr_body_text,
                    "page_offsets": fr_page_offsets,
                },
                {
                    "document_number": "2024-09998",
                    "publication_date": date(2024, 5, 14),
                    "document_type": "Proposed Rule",
                    "title": "Refused Body Rule",
                    "source_record_id": "2024-09998@2024-05-14",
                    "body_status": "refused",
                    "body_url": None,
                    "body_text": None,
                    "page_offsets": None,
                },
            ],
            schema=pa.schema(
                [
                    ("document_number", pa.string()),
                    ("publication_date", pa.date32()),
                    ("document_type", pa.string()),
                    ("title", pa.string()),
                    ("source_record_id", pa.string()),
                    ("body_status", pa.string()),
                    ("body_url", pa.string()),
                    ("body_text", pa.string()),
                    ("page_offsets", pa.list_(pa.int32())),
                ]
            ),
        ),
        root / "federal_register_document_bodies.parquet",
    )

    # 2. Regulations.gov dockets, documents (rules/docket documents), and partitioned comments
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "docket_id": "EPA-HQ-OAR-2021-0317",
                    "agency_code": "EPA",
                    "title": "Oil and Natural Gas Sector Emissions",
                    "docket_type": "Rulemaking",
                    "modify_date": "2024-03-08T12:00:00Z",
                    "abstract": "Rulemaking under 42 U.S.C. 7411 and 40 CFR 60.1.",
                    "rin": "2060-AV12",
                }
            ]
        ),
        root / "dockets.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "document_id": "EPA-HQ-OAR-2021-0317-0001",
                    "docket_id": "EPA-HQ-OAR-2021-0317",
                    "agency_code": "EPA",
                    "title": "Proposed Methane Emissions Rule",
                    "document_type": "Proposed Rule",
                    "posted_date": "2023-12-02T05:00:00Z",
                    "modify_date": "2024-03-08T05:00:00Z",
                    "fr_doc_num": "2023-27000",
                    "additional_rins": ["2060-AV12"],
                    "text_content": (
                        "This rule implements 42 U.S.C. 7411-7415 and OMB Circular A-4. "
                        "See H.R. 2617 (117th Cong.) and 5 U.S.C. 553."
                    ),
                    "file_url": "https://downloads.regulations.gov/EPA-HQ-OAR-2021-0317-0001/content.pdf",
                }
            ]
        ),
        root / "documents.parquet",
    )
    comments_dir = root / "comments" / "year=2024"
    comments_dir.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "comment_id": "EPA-HQ-OAR-2021-0317-0500",
                    "docket_id": "EPA-HQ-OAR-2021-0317",
                    "comment_on_document_id": "EPA-HQ-OAR-2021-0317-0001",
                    "agency_code": "EPA",
                    "title": "Public Comment on Methane Rule",
                    "comment": "We urge EPA to follow 5 U.S.C. 553.",
                    "comment_text": "We urge EPA to follow 5 U.S.C. 553.",
                    "text_content": "Attached technical brief cites 40 CFR 60.1 and EPA-HQ-OAR-2021-0317-0001.",
                    "document_type": "Public Submission",
                    "subtype": "Comment",
                    "posted_date": "2024-01-15T10:00:00Z",
                    "receive_date": "2024-01-14T10:00:00Z",
                    "modify_date": "2024-01-15T10:00:00Z",
                }
            ]
        ),
        comments_dir / "part-0.parquet",
    )

    # 3. GAO reports & decisions (exercising gao_citation_keys alignment)
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "report_id": "gao-23-105520",
                    "report_number": "GAO-23-105520",
                    "citation_product_id": None,
                    "title": "EPA Clean Air Rule Oversight",
                    "abstract": "GAO reviewed EPA's implementation of 42 U.S.C. 7411 and decision B-424477.",
                    "report_type": "Report",
                    "product_type": "Report",
                    "published_date": date(2023, 9, 12),
                    "agencies": ["EPA"],
                    "url": "https://www.gao.gov/products/gao-23-105520",
                    "major_rule_agency": "EPA",
                    "major_rule_rins": ["2060-AV12"],
                }
            ],
            schema=pa.schema(
                [
                    ("report_id", pa.string()),
                    ("report_number", pa.string()),
                    ("citation_product_id", pa.string()),
                    ("title", pa.string()),
                    ("abstract", pa.string()),
                    ("report_type", pa.string()),
                    ("product_type", pa.string()),
                    ("published_date", pa.date32()),
                    ("agencies", pa.list_(pa.string())),
                    ("url", pa.string()),
                    ("major_rule_agency", pa.string()),
                    ("major_rule_rins", pa.list_(pa.string())),
                ]
            ),
        ),
        root / "gao_reports.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "decision_number": "B-424477",
                    "b_numbers": ["B-424477"],
                    "decision_type": "Bid Protest",
                    "title": "Protest citing 31 U.S.C. 3553 and GAO-23-105520",
                    "url": "https://www.gao.gov/products/b-424477",
                    "released_date": date(2026, 8, 28),
                    "decided_date": date(2026, 8, 7),
                }
            ]
        ),
        root / "gao_decisions.parquet",
    )

    # 4. CRS reports & full PDF/HTML text files
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "report_id": "R47101",
                    "title": "Clean Air Act Litigation Overview",
                    "report_type": "CRS Report",
                    "status": "Active",
                    "published_date": "2024-02-01T00:00:00Z",
                    "update_date": "2024-04-01T00:00:00Z",
                    "summary": "Analyzes section 111 of the Clean Air Act and S. Rept. 118-12.",
                    "url": "https://crsreports.congress.gov/product/pdf/R/R47101",
                }
            ]
        ),
        root / "crs_reports.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "report_id": "R47101",
                    "metadata_update_date": "2024-04-01T00:00:00Z",
                    "rendition": "pdf",
                    "publisher_version": "4",
                    "source_url": "https://crsreports.congress.gov/product/pdf/R/R47101",
                    "resolved_url": "https://crsreports.congress.gov/product/pdf/R/R47101",
                    "text_content": (
                        "Full CRS report body discusses 42 U.S.C. 7411, Public Law 117-58, and S. Treaty Doc. 117-1."
                    ),
                    "text_state": "ok",
                }
            ]
        ),
        root / "crs_report_files.parquet",
    )

    # 5. Hearing transcripts & committee reports/sections
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "package_id": "CHRG-118shrg55123",
                    "congress": "118",
                    "hearing_type": "shrg",
                    "chamber": "senate",
                    "title": "Oversight of EPA Air Regulations",
                    "date_issued": "2024-06-10",
                    "held_date": "2024-06-10",
                    "last_modified": "2024-06-20T00:00:00Z",
                    "event_id": "117001",
                    "mods_event_id": "117001",
                    "committee_system_codes": ["ssev00"],
                    "body_text": (
                        "Chairman opening statement on H.R. 2617 (117th Cong.) and 42 U.S.C. 7411. "
                        "Separately, the Senate considered nomination PN123-118. "
                        "Also notes ambiguous bare bill H.R. 9999 without Congress."
                    ),
                }
            ]
        ),
        root / "hearing_transcripts.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "package_id": "CRPT-118hrpt42",
                    "part_id": "pt1",
                    "congress": "118",
                    "report_type": "hrpt",
                    "chamber": "house",
                    "title": "Energy Innovation Act Report",
                    "date_issued": "2024-05-01",
                    "bill_id": "118-hr-100",
                }
            ]
        ),
        root / "committee_reports.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "package_id": "CRPT-118hrpt42",
                    "part_id": "pt1",
                    "seq": 1,
                    "heading": "Purpose and Summary",
                    "body": "Amends 42 U.S.C. 7411 and references Executive Order 14096.",
                }
            ]
        ),
        root / "report_sections.parquet",
    )

    return root


def test_pyproject_registers_build_engine_citations_script() -> None:
    scripts = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["scripts"]
    assert scripts["build-engine-citations"] == "spicy_regs.transforms.build_engine_citations:main"


def test_all_bulk_corpora_emit_engine_columns_passages_and_manifest(tmp_path: Path) -> None:
    inputs = _write_fixture_corpora(tmp_path / "inputs")
    out = tmp_path / "out"

    exit_code = mod.main(
        [
            "--input-dir",
            str(inputs),
            "--output-dir",
            str(out),
            "--release-id",
            "spicy-regs-test-v1",
        ]
    )
    assert exit_code == 0

    docs_table = pq.read_table(out / "documents.parquet")
    passages_table = pq.read_table(out / "passages.parquet")
    manifest = json.loads((out / "dataset.json").read_text(encoding="utf-8"))
    metadata = json.loads((out / "build_metadata.json").read_text(encoding="utf-8"))

    # Schema & coverage assertions
    assert docs_table.schema.names == mod.DOCUMENT_SCHEMA.names
    assert passages_table.schema.names == mod.PASSAGE_SCHEMA.names
    assert manifest["cited_reference_coverage"] == list(ENGINE_CITED_REFERENCE_COVERAGE)
    assert len(manifest["cited_reference_coverage"]) == len(BULK_CITATION_KINDS)
    assert manifest["fields"]["citation_occurrences"] == "citation_occurrences"
    assert manifest["fields"]["citation_versions"] == "citation_versions"
    assert metadata["rigor"] == "balanced"
    assert metadata["act_names_mode"] == "vocab"
    assert metadata["act_names_digest"] is not None
    assert metadata["policy_digest"].startswith("sha256:")

    # Parquet KV metadata carries policy_digest
    kv_raw = docs_table.schema.metadata[mod.ENGINE_CITATIONS_METADATA_KEY.encode("utf-8")]
    kv = json.loads(kv_raw.decode("utf-8"))
    assert kv["policy_digest"] == metadata["policy_digest"]

    docs_by_id = {(r["source_id"], r["member_key"]): r for r in docs_table.to_pylist()}
    expected_corpora = set(mod.CORPORA)
    assert {r["source_id"] for r in docs_by_id.values()} == expected_corpora

    # Verify Federal Register full text citations (incl. RefSpec CERCLA & Clean Air Act, FR Doc., pagination)
    fr_doc = docs_by_id[("federal_register_bodies", "2024-09999@2024-05-15")]
    fr_refs = set(fr_doc["cited_reference"])
    assert {
        "usc_section:42-7411",
        "usc_section:42-7411(d)",
        "cfr_section:40-60.1",
        "cfr_section:40-60.1(a)",
        "executive_order:14096",
        "public_law:117-public-328",
        "statutes_at_large:136-4459",
        "docket_number:EPA-HQ-OAR-2021-0317",
        "rin:2060-AV12",
        "federal_register_document:2024-01234",
        "gao_product_id:GAO-23-105520",
        "crs_report_id:R47101",
        "us_reports_cite:410-113",
        "federal_register_cite:88-12345",
        "act_relative:clean air act",
        "act_relative:clean air act:111",
        "act_relative:clean air act:111(d)",
        "act_relative:cercla",
        "act_relative:cercla:107",
        "act_relative:cercla:107(a)",
    } <= fr_refs
    assert fr_doc["citation_versions"] == [metadata["policy_digest"]]

    # Verify paginated occurrence coordinates on page 1 and page 2
    fr_occs = json.loads(fr_doc["citation_occurrences"])
    body_pages = {occ["page"] for occ in fr_occs if occ["source_field"] == "body"}
    assert body_pages == {1, 2}
    summary_pages = {occ["page"] for occ in fr_occs if occ["source_field"] == "summary"}
    assert summary_pages == {None}

    # Verify Regulations.gov comment captures both inline (summary) and attachment (body) citations
    comment_doc = docs_by_id[("regulations_comments", "EPA-HQ-OAR-2021-0317-0500")]
    assert {
        "usc_section:5-553",
        "cfr_section:40-60.1",
        "regulations_gov_document:EPA-HQ-OAR-2021-0317-0001",
    } <= set(comment_doc["cited_reference"])

    # Verify GAO report uses gao_citation_keys.citation_product_id and captures GAO decision + USC
    gao_doc = docs_by_id[("gao_reports", "gao-23-105520")]
    assert (
        citation_product_id({"report_number": "GAO-23-105520", "report_id": "gao-23-105520"}) in gao_doc["identifiers"]
    )
    assert {"usc_section:42-7411", "gao_decision:B-424477"} <= set(gao_doc["cited_reference"])

    # Verify CRS report full text + summary citations
    crs_doc = docs_by_id[("crs_reports", "R47101:pdf:4")]
    assert {
        "act_relative:clean air act:111",
        "committee_report:118-srpt-12",
        "usc_section:42-7411",
        "public_law:117-public-58",
        "treaty_cite:S. Treaty Doc.:117-1",
    } <= set(crs_doc["cited_reference"])

    # Verify Hearing transcript citations
    hearing_doc = docs_by_id[("hearing_transcripts", "CHRG-118shrg55123")]
    assert {"bill_number:117-hr-2617", "nomination_id:118-PN123", "usc_section:42-7411"} <= set(
        hearing_doc["cited_reference"]
    )

    # Verify passage-local cited_reference is strictly a subset of parent doc cited_reference
    passages_rows = passages_table.to_pylist()
    assert len(passages_rows) >= len(docs_by_id)
    for prow in passages_rows:
        parent = docs_by_id[(prow["source_id"], prow["member_key"])]
        assert set(prow["cited_reference"]) <= set(parent["cited_reference"])
        assert prow["agency_code"] == parent["agency_code"]
        assert prow["corpus"] == parent["corpus"]
        assert prow["document_date"] == parent["document_date"]
        assert len(prow["text"]) == prow["char_end"] - prow["char_start"]
        assert prow["excerpt"] in prow["text"]


def test_rigor_tiers_and_zero_overhead_opt_in_triage_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="2024-rigor-test",
        title="Rigor Test Rule",
        body=("Under 42 U.S.C. 7411-15 and FR Doc. 2024-01234, see also H.R. 9999 and 5 U.S.C. 553."),
        corpus=("federal_register_bodies",),
    )

    observed_record_misses: list[bool] = []
    real_extract = mod.extract_document_citation_evidence

    def spy_extract(*args: Any, **kwargs: Any) -> Any:
        pol = kwargs.get("policy")
        observed_record_misses.append(bool(pol.record_misses) if pol is not None else bool(kwargs.get("record_misses")))
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(mod, "extract_document_citation_evidence", spy_extract)

    # 1. Balanced WITHOUT triage report -> record_misses is False (zero overhead)
    res_balanced = mod.build_engine_citations(
        [doc], tmp_path / "balanced_no_triage", citation_rigor="balanced", use_refspec_act_names=False
    )
    assert observed_record_misses == [False]
    assert res_balanced.triage_report_path is None
    assert res_balanced.total_misses == 0

    # 2. Balanced WITH triage report -> populates misses AND emits identical Parquet rows & policy_digest!
    triage_file = tmp_path / "triage" / "misses.json"
    res_triage = mod.build_engine_citations(
        [doc],
        tmp_path / "balanced_with_triage",
        citation_rigor="balanced",
        citation_triage_report=triage_file,
        use_refspec_act_names=False,
    )
    assert observed_record_misses == [False, True]
    assert res_triage.triage_report_path == triage_file
    assert triage_file.is_file()
    assert res_triage.total_misses > 0
    assert res_triage.policy_digest == res_balanced.policy_digest

    row_no_triage = pq.read_table(res_balanced.documents_path).to_pylist()[0]
    row_with_triage = pq.read_table(res_triage.documents_path).to_pylist()[0]
    assert row_no_triage["cited_reference"] == row_with_triage["cited_reference"]
    assert row_no_triage["citation_occurrences"] == row_with_triage["citation_occurrences"]
    assert row_no_triage["citation_versions"] == row_with_triage["citation_versions"]

    triage_data = json.loads(triage_file.read_text(encoding="utf-8"))
    assert triage_data["rigor"] == "balanced"
    assert triage_data["policy_digest"] == res_balanced.policy_digest
    assert triage_data["diagnostic_policy_digest"] != res_balanced.policy_digest
    miss_reasons = {(item["kind"], item["reason"]) for item in triage_data["miss_summary"]}
    assert ("usc_section", "abbreviated_range_disabled") in miss_reasons
    assert ("bill_number", "ambiguous_coordinates") in miss_reasons

    # 3. Strict vs Balanced vs Permissive behavior and distinct policy_digests
    res_strict = mod.build_engine_citations(
        [doc], tmp_path / "strict", citation_rigor="strict", use_refspec_act_names=False
    )
    res_permissive = mod.build_engine_citations(
        [doc], tmp_path / "permissive", citation_rigor="permissive", use_refspec_act_names=False
    )
    assert len({res_strict.policy_digest, res_balanced.policy_digest, res_permissive.policy_digest}) == 3

    strict_refs = set(pq.read_table(res_strict.documents_path).to_pylist()[0]["cited_reference"])
    balanced_refs = set(row_no_triage["cited_reference"])
    permissive_refs = set(pq.read_table(res_permissive.documents_path).to_pylist()[0]["cited_reference"])

    # Balanced admits labeled FR Doc. numbers. Permissive expands 42 U.S.C. 7411-15.
    assert "federal_register_document:2024-01234" not in strict_refs
    assert "federal_register_document:2024-01234" in balanced_refs
    assert "usc_section:42-7411" in balanced_refs
    assert "usc_section:42-7415" not in balanced_refs
    assert {"usc_section:42-7411", "usc_section:42-7415"} <= permissive_refs

    # Tier comparison helper matches
    diff = mod.compare_document_rigor_tiers(doc, use_refspec_act_names=False)
    assert "federal_register_document:2024-01234" in diff["pairwise"]["strict->balanced"]["added_selectors"]
    assert "usc_section:42-7415" in diff["pairwise"]["balanced->permissive"]["added_selectors"]

    # Explicit ExtractionPolicy with per-kind override changes policy_digest and selectively expands usc_section
    custom_policy = ExtractionPolicy(rigor="strict", kind_rigor={"usc_section": "permissive"})
    res_custom = mod.build_engine_citations(
        [doc], tmp_path / "custom_policy", policy=custom_policy, use_refspec_act_names=False
    )
    assert res_custom.policy_digest not in {
        res_strict.policy_digest,
        res_balanced.policy_digest,
        res_permissive.policy_digest,
    }
    custom_refs = set(pq.read_table(res_custom.documents_path).to_pylist()[0]["cited_reference"])
    assert "federal_register_document:2024-01234" not in custom_refs
    assert {"usc_section:42-7411", "usc_section:42-7415"} <= custom_refs


def test_selective_recomputation_and_citation_versions_carry_forward(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs = [
        mod.SourceDocument(
            source_id="regulations_documents",
            member_key="EPA-1",
            title="Doc 1",
            body="See 42 U.S.C. 7411.",
        ),
        mod.SourceDocument(
            source_id="regulations_documents",
            member_key="EPA-2",
            title="Doc 2",
            body="See 40 CFR 60.1.",
        ),
    ]
    prior_cfg = "a" * 64
    r1 = mod.build_engine_citations(
        docs,
        tmp_path / "run1",
        citation_rigor="balanced",
        prior_config_versions=[prior_cfg],
        use_refspec_act_names=False,
    )
    assert r1.reused_document_count == 0

    calls = 0
    real_extract = mod.extract_document_citation_evidence

    def count_extract(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(mod, "extract_document_citation_evidence", count_extract)

    # Same policy + unchanged EPA-1, modified EPA-2 -> only EPA-2 rescans!
    docs_v2 = [
        docs[0],
        mod.SourceDocument(
            source_id="regulations_documents",
            member_key="EPA-2",
            title="Doc 2",
            body="See 40 CFR 60.1 and 5 U.S.C. 553.",
        ),
    ]
    r2 = mod.build_engine_citations(
        docs_v2,
        tmp_path / "run2",
        citation_rigor="balanced",
        prior_documents_path=r1.documents_path,
        use_refspec_act_names=False,
    )
    assert calls == 1
    assert r2.reused_document_count == 1
    rows_v2 = {r["member_key"]: r for r in pq.read_table(r2.documents_path).to_pylist()}
    assert prior_cfg in rows_v2["EPA-1"]["citation_versions"]
    assert prior_cfg not in rows_v2["EPA-2"]["citation_versions"]
    assert "usc_section:5-553" in rows_v2["EPA-2"]["cited_reference"]

    # Policy upgrade (balanced -> permissive) triggers recomputation but carries forward compatible prior versions
    calls = 0
    r3 = mod.build_engine_citations(
        docs_v2,
        tmp_path / "run3",
        citation_rigor="permissive",
        prior_documents_path=r2.documents_path,
        use_refspec_act_names=False,
    )
    assert calls == 2
    assert r3.reused_document_count == 0
    rows_v3 = {r["member_key"]: r for r in pq.read_table(r3.documents_path).to_pylist()}
    assert rows_v3["EPA-1"]["citation_versions"][0] == r3.policy_digest
    assert r1.policy_digest in rows_v3["EPA-1"]["citation_versions"]
    assert prior_cfg in rows_v3["EPA-1"]["citation_versions"]


def test_selective_recomputation_rejects_stale_policy_extra_occurrences_and_congress_fallback(
    tmp_path: Path,
) -> None:
    # 1. strict -> permissive -> strict -> strict must never poison strict2 with permissive citations.
    rigor_doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="RIGOR-1",
        title="Rigor Switch",
        body="See 42 U.S.C. 7411(d), 42 U.S.C. 7411-7415, and FR Doc. 2024-01234.",
    )
    strict1 = mod.build_engine_citations(
        [rigor_doc], tmp_path / "strict1", citation_rigor="strict", use_refspec_act_names=False
    )
    perm = mod.build_engine_citations(
        [rigor_doc],
        tmp_path / "perm",
        citation_rigor="permissive",
        prior_documents_path=strict1.documents_path,
        use_refspec_act_names=False,
    )
    strict2 = mod.build_engine_citations(
        [rigor_doc],
        tmp_path / "strict2",
        citation_rigor="strict",
        prior_documents_path=perm.documents_path,
        use_refspec_act_names=False,
    )
    strict3 = mod.build_engine_citations(
        [rigor_doc],
        tmp_path / "strict3",
        citation_rigor="strict",
        prior_documents_path=strict2.documents_path,
        use_refspec_act_names=False,
    )

    row_strict1 = pq.read_table(strict1.documents_path).to_pylist()[0]
    row_perm = pq.read_table(perm.documents_path).to_pylist()[0]
    row_strict2 = pq.read_table(strict2.documents_path).to_pylist()[0]
    row_strict3 = pq.read_table(strict3.documents_path).to_pylist()[0]

    assert len(row_perm["cited_reference"]) > len(row_strict1["cited_reference"])
    assert strict1.policy_digest in row_perm["citation_versions"]
    assert row_perm["citation_versions"][0] == perm.policy_digest
    assert strict2.reused_document_count == 0
    assert row_strict2["cited_reference"] == row_strict1["cited_reference"]
    assert row_strict2["citation_occurrences"] == row_strict1["citation_occurrences"]
    assert row_strict2["citation_versions"][0] == strict1.policy_digest
    assert strict3.reused_document_count == 1
    assert row_strict3["cited_reference"] == row_strict1["cited_reference"]
    assert row_strict3["citation_occurrences"] == row_strict1["citation_occurrences"]

    # 2. Adding or removing extra_occurrences bypasses reuse for that doc while still reusing clean siblings.
    doc_a_plain = mod.SourceDocument(
        source_id="regulations_documents",
        member_key="EXTRA-A",
        title="Extra A",
        body="Discussion under 5 U.S.C. 553.",
    )
    doc_b_plain = mod.SourceDocument(
        source_id="regulations_documents",
        member_key="EXTRA-B",
        title="Extra B",
        body="Discussion under 40 CFR 60.1.",
    )
    doc_a_with_extra = mod.SourceDocument(
        source_id="regulations_documents",
        member_key="EXTRA-A",
        title="Extra A",
        body="Discussion under 5 U.S.C. 553.",
        extra_occurrences=(
            {
                "cited_reference": "executive_order:14008",
                "source_field": "body",
                "span_start": 0,
                "span_end": 10,
            },
        ),
    )
    ex1 = mod.build_engine_citations(
        [doc_a_plain, doc_b_plain], tmp_path / "extra1", citation_rigor="balanced", use_refspec_act_names=False
    )
    ex2 = mod.build_engine_citations(
        [doc_a_with_extra, doc_b_plain],
        tmp_path / "extra2",
        citation_rigor="balanced",
        prior_documents_path=ex1.documents_path,
        use_refspec_act_names=False,
    )
    assert ex2.reused_document_count == 1
    rows_ex2 = {r["member_key"]: r for r in pq.read_table(ex2.documents_path).to_pylist()}
    assert "executive_order:14008" in rows_ex2["EXTRA-A"]["cited_reference"]

    # Removing extra_occurrences must also invalidate EXTRA-A without invalidating sibling EXTRA-B.
    ex3 = mod.build_engine_citations(
        [doc_a_plain, doc_b_plain],
        tmp_path / "extra3",
        citation_rigor="balanced",
        prior_documents_path=ex2.documents_path,
        use_refspec_act_names=False,
    )
    assert ex3.reused_document_count == 1
    rows_ex3 = {r["member_key"]: r for r in pq.read_table(ex3.documents_path).to_pylist()}
    assert "executive_order:14008" not in rows_ex3["EXTRA-A"]["cited_reference"]
    assert rows_ex3["EXTRA-A"]["cited_reference"] == ["usc_section:5-553"]

    # 3. allow_document_fallback=True must bypass reuse across document_congress changes (118 -> 119 -> None).
    doc_c118 = mod.SourceDocument(
        source_id="hearing_transcripts",
        member_key="CONG-1",
        title="Hearing",
        body="Discussion of H.R. 1234 in committee.",
        document_congress=118,
    )
    doc_c119 = mod.SourceDocument(
        source_id="hearing_transcripts",
        member_key="CONG-1",
        title="Hearing",
        body="Discussion of H.R. 1234 in committee.",
        document_congress=119,
    )
    doc_cnone = mod.SourceDocument(
        source_id="hearing_transcripts",
        member_key="CONG-1",
        title="Hearing",
        body="Discussion of H.R. 1234 in committee.",
        document_congress=None,
    )
    fb1 = mod.build_engine_citations(
        [doc_c118],
        tmp_path / "fb1",
        citation_rigor="balanced",
        allow_document_fallback=True,
        use_refspec_act_names=False,
    )
    fb2 = mod.build_engine_citations(
        [doc_c119],
        tmp_path / "fb2",
        citation_rigor="balanced",
        allow_document_fallback=True,
        prior_documents_path=fb1.documents_path,
        use_refspec_act_names=False,
    )
    fb3 = mod.build_engine_citations(
        [doc_cnone],
        tmp_path / "fb3",
        citation_rigor="balanced",
        allow_document_fallback=True,
        prior_documents_path=fb2.documents_path,
        use_refspec_act_names=False,
    )
    assert fb2.reused_document_count == 0
    assert fb3.reused_document_count == 0
    refs_fb1 = pq.read_table(fb1.documents_path).to_pylist()[0]["cited_reference"]
    refs_fb2 = pq.read_table(fb2.documents_path).to_pylist()[0]["cited_reference"]
    refs_fb3 = pq.read_table(fb3.documents_path).to_pylist()[0]["cited_reference"]
    assert "bill_number:118-hr-1234" in refs_fb1
    assert "bill_number:119-hr-1234" in refs_fb2
    assert "bill_number:118-hr-1234" not in refs_fb2
    assert "bill_number:119-hr-1234" not in refs_fb3


def test_selector_alignment_resolves_through_citation_resolution_and_gao_keys(tmp_path: Path) -> None:
    """Every routed selector emitted by engine_evidence resolves cleanly via citation_resolution.py."""
    doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="align-1",
        title="Alignment Test",
        body=(
            "H.R. 2617 (117th Cong.); Public Law 117-328; 136 Stat. 4459; 5 U.S.C. 553(b); "
            "40 CFR 60.1(a); 88 FR 12345; RIN 2060-AV12; GAO-23-105520; CRS Report R47101; "
            "Docket No. EPA-HQ-OAR-2021-0317; 410 U.S. 113; section 107(a) of CERCLA."
        ),
    )
    res = mod.build_engine_citations([doc], tmp_path / "align", use_refspec_act_names=True)
    row = pq.read_table(res.documents_path).to_pylist()[0]
    selectors = row["cited_reference"]

    # Build DuckDB target tables matching citation_resolution.ROUTES + gao_citation_keys.CITATION_PRODUCT_SQL
    targets: dict[str, list[dict[str, str]]] = {
        "congress_bills": [{"bill_id": "117-hr-2617"}],
        "laws": [
            {
                "law_id": "117-public-328",
                "congress": "117",
                "law_type": "public",
                "number": "328",
                "statutes_at_large_volume": "136",
                "statutes_at_large_page": "4459",
            }
        ],
        "uscode_edition_sections": [
            {
                "observation_id": "o1",
                "edition_id": "rp-119-102",
                "source_kind": "release-point-corpus",
                "source_context": "main-body-candidate",
                "native_identifier": "/us/usc/t5/s553",
            }
        ],
        "cfr_sections": [
            {
                "cfr_ref": "40-60.1",
                "package_id": "CFR-2025-title40-vol7",
                "granule_id": "CFR-2025-title40-vol7-sec60-1",
            }
        ],
        "federal_register": [
            {"volume": "88", "start_page": "12345", "document_number": "2023-01234", "publication_date": "2023-02-28"}
        ],
        "unified_agenda": [{"rin": "2060-AV12", "agenda_edition": "202504"}],
        "gao_reports": [{"report_id": "gao-23-105520", "report_number": "GAO-23-105520"}],
        "crs_reports": [{"report_id": "R47101"}],
        "dockets": [{"docket_id": "EPA-HQ-OAR-2021-0317"}],
        "court_citations": [{"volume": "410", "page": "113", "reporter": "U.S.", "cluster_id": "108713"}],
    }

    occurrences = [selector_to_resolution_occurrence(sel, span_start=str(i)) for i, sel in enumerate(selectors)]
    with duckdb.connect() as con:
        for table, rows_data in targets.items():
            cols = ", ".join(f'"{c}" VARCHAR' for c in rows_data[0])
            con.execute(f'CREATE TABLE "{table}" ({cols})')
            con.executemany(
                f'INSERT INTO "{table}" VALUES ({", ".join("?" * len(rows_data[0]))})',
                [list(r.values()) for r in rows_data],
            )
        install_sql_views(con, targets, USCODE_VIEWS)
        pins = {table: {"status": "managed_generation"} for table in targets}
        resolved = resolve_citations(con, occurrences, pins, routes=STATUTORY_ROUTES)["occurrences"]

    by_sel = {r["selector"]: r for r in resolved}
    for expected_found in (
        "bill_number:117-hr-2617",
        "public_law:117-public-328",
        "statutes_at_large:136-4459",
        "usc_section:5-553",
        "usc_section:5-553(b)",
        "cfr_section:40-60.1",
        "cfr_section:40-60.1(a)",
        "federal_register_cite:88-12345",
        "rin:2060-AV12",
        "gao_product_id:GAO-23-105520",
        "crs_report_id:R47101",
        "docket_number:EPA-HQ-OAR-2021-0317",
        "us_reports_cite:410-113",
        "act_relative:cercla:107",
        "act_relative:cercla:107(a)",
    ):
        assert by_sel[expected_found]["target_status"] == "found", (expected_found, by_sel[expected_found])

    # Base act alias without section stays cleanly unsettled instead of guessing
    assert by_sel["act_relative:cercla"]["target_status"] == "not_checked"
    assert by_sel["act_relative:cercla"]["reason"] == "unsettled_key"

    # Invalid / wildcard selectors fail closed
    for bad in ("usc_section:*", "unknown_kind:123", "usc_section:"):
        with pytest.raises(ValueError):
            selector_to_resolution_occurrence(bad)


def test_passage_projection_multi_chunk_and_utf8_truncation_boundaries(tmp_path: Path) -> None:
    # Two distinct sections separated so they land in different passages
    filler = "Standard background regulatory discussion without citations. " * 25
    text = f"Section A cites 42 U.S.C. 7411.\n\n{filler}\n\nSection B cites Executive Order 14096."
    doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="chunk-1",
        title="Long Rule",
        body=text,
    )
    res = mod.build_engine_citations(
        [doc],
        tmp_path / "chunks",
        passage_max_chars=500,
        passage_overlap=40,
        use_refspec_act_names=False,
    )
    prows = pq.read_table(res.passages_path).to_pylist()
    assert len(prows) >= 3
    assert "usc_section:42-7411" in prows[0]["cited_reference"]
    assert "executive_order:14096" not in prows[0]["cited_reference"]
    assert "executive_order:14096" in prows[-1]["cited_reference"]
    assert "usc_section:42-7411" not in prows[-1]["cited_reference"]

    # Middle filler passage has zero citations
    middle_refs = [p["cited_reference"] for p in prows[1:-1]]
    assert any(refs == [] for refs in middle_refs)

    # Test attach_passage_citations helper directly
    doc_row = pq.read_table(res.documents_path).to_pylist()[0]
    reprojected = mod.attach_passage_citations(doc_row["citation_occurrences"], prows)
    assert [r["cited_reference"] for r in reprojected] == [r["cited_reference"] for r in prows]

    # Exact UTF-8 boundary truncation checks (complete vs split 3-byte em-dash —)
    sample = "—A"  # 3 bytes + 1 byte
    assert mod._truncate_utf8(sample, 4) == ("—A", False)
    assert mod._truncate_utf8(sample, 3) == ("—", True)
    assert mod._truncate_utf8(sample, 2) == ("", True)
    assert mod._truncate_utf8(sample, 1) == ("", True)
    assert mod._truncate_utf8(sample, 0) == ("", True)


def test_cli_flags_rigor_triage_fiscal_year_corpus_filter_and_empty_build(tmp_path: Path) -> None:
    inputs = _write_fixture_corpora(tmp_path / "inputs")
    out = tmp_path / "cli_out"
    triage = tmp_path / "cli_triage.json"

    code = mod.main(
        [
            "--input-dir",
            str(inputs),
            "--output-dir",
            str(out),
            "--corpus",
            "hearing_transcripts",
            "--corpus",
            "regulations_documents",
            "--citation-rigor",
            "strict",
            "--citation-triage-report",
            str(triage),
            "--include-fiscal-year",
            "--no-refspec-act-names",
            "--no-passages",
            "--max-rows-per-corpus",
            "1",
        ]
    )
    assert code == 0
    assert (out / "documents.parquet").is_file()
    assert not (out / "passages.parquet").exists()
    assert triage.is_file()

    docs = pq.read_table(out / "documents.parquet").to_pylist()
    assert {r["source_id"] for r in docs} == {"hearing_transcripts", "regulations_documents"}
    manifest = json.loads((out / "dataset.json").read_text(encoding="utf-8"))
    assert "fiscal_year:*" in manifest["cited_reference_coverage"]
    meta = json.loads((out / "build_metadata.json").read_text(encoding="utf-8"))
    assert meta["rigor"] == "strict"
    assert meta["act_names_mode"] == "prose"
    triage_data = json.loads(triage.read_text(encoding="utf-8"))
    assert triage_data["rigor"] == "strict"
    assert triage_data["total_misses"] > 0

    # Empty build produces schema-valid 0-row Parquet files without failing
    empty_out = tmp_path / "empty_out"
    empty_res = mod.build_engine_citations([], empty_out, use_refspec_act_names=False)
    assert empty_res.document_count == 0
    assert empty_res.passage_count == 0
    assert pq.read_table(empty_res.documents_path).schema.names == mod.DOCUMENT_SCHEMA.names
    assert empty_res.passages_path is not None
    assert pq.read_table(empty_res.passages_path).schema.names == mod.PASSAGE_SCHEMA.names


@pytest.mark.skipif(not SPICYENGINE_SRC.is_dir(), reason="Sibling spicyengine worktree not present")
def test_cross_repo_spicyengine_contract_oracle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Validate emitted documents, passages, and manifest directly against real SpicyEngine code."""
    import importlib
    import sys
    import types

    # spicyengine.indexing.passages imports database/engine which import psycopg/psycopg_pool
    # at module load time; stub them only when absent from spicy-regs' venv so real SpicyEngine
    # SQL validators execute verbatim over DuckDB.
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

    monkeypatch.syspath_prepend(str(SPICYENGINE_SRC))
    se_dataset = importlib.import_module("spicyengine.indexing.dataset")
    se_passages = importlib.import_module("spicyengine.indexing.passages")
    se_prepared_index = importlib.import_module("spicyengine.indexing.prepared_index")
    se_prepared_fields = importlib.import_module("spicyengine.prepared_fields")
    se_citations = importlib.import_module("spicyengine.search.citations")
    Fields = se_prepared_fields.Fields
    validate_cited_reference_coverage = se_prepared_fields.validate_cited_reference_coverage

    inputs = _write_fixture_corpora(tmp_path / "inputs")
    out = tmp_path / "engine_out"
    assert (
        mod.main(
            [
                "--input-dir",
                str(inputs),
                "--output-dir",
                str(out),
                "--release-id",
                "spicy-regs-oracle-v1",
                "--passage-max-chars",
                "300",
                "--passage-overlap",
                "30",
            ]
        )
        == 0
    )

    manifest = json.loads((out / "dataset.json").read_text(encoding="utf-8"))
    checked_manifest = se_dataset.manifest(manifest)
    exact, kinds = validate_cited_reference_coverage(checked_manifest["cited_reference_coverage"])
    assert exact == frozenset()
    assert kinds == frozenset(ENGINE_BULK_CITATION_KINDS)

    docs_file = str((out / "documents.parquet").resolve())
    passages_file = str((out / "passages.parquet").resolve())

    with duckdb.connect() as con:
        desc = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [docs_file]).fetchall()
        columns = {row[0]: row[1] for row in desc}
        fields = Fields(
            se_dataset.fields_from_columns(columns, checked_manifest["fields"]).descriptors,
            cited_reference_coverage=checked_manifest["cited_reference_coverage"],
        )

        # Verify passage_fields declaration & types against real SpicyEngine
        p_manifest = {
            "layout": se_passages.LAYOUT_UNIFIED,
            "passage_fields": mod.PASSAGE_FIELDS_DECLARATION,
        }
        decl = se_passages.field_declaration(p_manifest, se_passages.LAYOUT_UNIFIED)
        expected_types = se_passages.field_types(decl, fields)
        assert expected_types == {
            "cited_reference": "VARCHAR[]",
            "agency_code": "VARCHAR[]",
            "corpus": "VARCHAR[]",
            "document_date": "DATE",
        }
        assert se_passages.cited_reference_column(p_manifest, fields) == "cited_reference"

        # Bind DuckDB views using SpicyEngine's exact index names so validate_rows & validate_coverage run verbatim!
        # SereneDB supports Postgres octet_length(VARCHAR); DuckDB names UTF-8 byte length strlen(VARCHAR).
        con.execute("CREATE MACRO octet_length(x) AS strlen(x)")
        docs_lit = docs_file.replace("'", "''")
        passages_lit = passages_file.replace("'", "''")
        con.execute(f"CREATE VIEW {se_prepared_index.INDEX} AS SELECT * FROM read_parquet('{docs_lit}')")
        con.execute(f"CREATE VIEW {se_passages.INDEX} AS SELECT * FROM read_parquet('{passages_lit}')")

        async def run_sql(sql: str) -> list[dict[str, Any]]:
            cur = con.execute(sql)
            names = [col[0] for col in (cur.description or ())]
            return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]

        asyncio.run(se_dataset.validate_rows(run_sql, se_prepared_index.INDEX, fields))

        doc_count_row = con.execute(f"SELECT count(*) FROM {se_prepared_index.INDEX}").fetchone()
        passage_count_row = con.execute(f"SELECT count(*) FROM {se_passages.INDEX}").fetchone()
        passage_doc_count_row = con.execute(
            f"SELECT count(DISTINCT (source_id, member_key)) FROM {se_passages.INDEX}"
        ).fetchone()
        assert doc_count_row is not None and passage_count_row is not None and passage_doc_count_row is not None
        p_stats = asyncio.run(se_passages.validate_rows(run_sql, se_passages.INDEX, fields))
        assert p_stats["passages"] == passage_count_row[0]

        # Execute real SpicyEngine passages.validate_coverage (including passage-local cited_reference subset audit!)
        asyncio.run(
            se_passages.validate_coverage(
                run_sql,
                {"passages": passage_count_row[0], "documents": passage_doc_count_row[0]},
                expected_types,
                fields=fields,
            )
        )

    # Verify every emitted document passes real SpicyEngine citations._read_occurrences & covers_cited_reference
    revision = "b" * 64
    for row in pq.read_table(docs_file).to_pylist():
        refs = row["cited_reference"]
        if not refs:
            assert row["citation_occurrences"] == "[]"
            continue
        for ref in refs:
            assert fields.covers_cited_reference(ref), f"Uncovered selector: {ref}"
        assert not fields.covers_cited_reference("fiscal_year:FY2026")
        assert not fields.covers_cited_reference("usc_section:*")

        se_row = {
            "id": f"{row['source_id']}:{row['member_key']}",
            "edition": row["member_key"],
            "cited_references": refs,
            "citation_occurrences": row["citation_occurrences"],
        }
        # Query all selectors together AND individually (checking pinpoint/base aliases too)
        all_hits = se_citations._read_occurrences(se_row, set(refs), fields, revision)
        assert len(all_hits) > 0
        for ref in refs:
            single_hits = se_citations._read_occurrences(se_row, {ref}, fields, revision)
            assert len(single_hits) >= 1
            for hit in single_hits:
                assert hit["cited_reference"] == ref
                assert hit["source_field"] in fields.text
                source_text = row[hit["source_field"]]
                assert source_text[hit["span_start"] : hit["span_end"]] == hit["matched_text"]
                if hit["page"] is not None:
                    offsets = row["page_offsets"]
                    page_start_byte = offsets[hit["page"] - 1]
                    body_bytes = source_text.encode("utf-8")
                    assert body_bytes[
                        page_start_byte + hit["page_byte_start"] : page_start_byte + hit["page_byte_end"]
                    ] == hit["matched_text"].encode("utf-8")


def test_resolve_workers_validation_env_and_cap(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import os

    monkeypatch.delenv(mod.WORKERS_ENV_VAR, raising=False)
    expected_default = min(mod.DEFAULT_MAX_WORKERS, max(1, os.cpu_count() or 1))
    assert mod.resolve_workers(None) == expected_default
    assert mod.resolve_workers(1) == 1
    assert mod.resolve_workers(4) == 4
    assert mod.resolve_workers(mod.MAX_WORKERS + 50) == mod.MAX_WORKERS

    monkeypatch.setenv(mod.WORKERS_ENV_VAR, "")
    assert mod.resolve_workers(None) == expected_default
    monkeypatch.setenv(mod.WORKERS_ENV_VAR, "   ")
    assert mod.resolve_workers(None) == expected_default

    monkeypatch.setenv(mod.WORKERS_ENV_VAR, "3")
    assert mod.resolve_workers(None) == 3
    assert mod.resolve_workers(2) == 2

    monkeypatch.setenv(mod.WORKERS_ENV_VAR, str(mod.MAX_WORKERS + 100))
    assert mod.resolve_workers(None) == mod.MAX_WORKERS

    for invalid in (0, -1, True, False, "4", 2.5):
        with pytest.raises(ValueError, match="workers must be a positive integer"):
            mod.resolve_workers(cast(Any, invalid))

    for bad_env in ("0", "-3", "not-a-number"):
        monkeypatch.setenv(mod.WORKERS_ENV_VAR, bad_env)
        with pytest.raises(ValueError, match=mod.WORKERS_ENV_VAR):
            mod.resolve_workers(None)

    # Invalid SPICY_REGS_CITATION_WORKERS via CLI main() exits cleanly with SystemExit
    monkeypatch.setenv(mod.WORKERS_ENV_VAR, "not-a-number")
    with pytest.raises(SystemExit, match=mod.WORKERS_ENV_VAR):
        mod.main(["--output-dir", str(tmp_path / "bad_env_cli")])

    monkeypatch.delenv(mod.WORKERS_ENV_VAR, raising=False)
    with pytest.raises(SystemExit):
        mod.main(["--output-dir", str(tmp_path / "bad_cli"), "--workers", "0"])


def test_load_refspec_act_names_matches_act_index_and_fails_closed_on_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from spicy_regs.ontology import act_resolution

    mod._load_refspec_act_names_cached.cache_clear()
    names, digest = mod.load_refspec_act_names()
    index = act_resolution.load_act_index()
    assert names is not None
    assert digest is not None and digest.startswith("sha256:")
    unique_year_stems = {stem for stem, acts in index.acts_supplying_year.items() if len(acts) == 1}
    assert names == index.act_names | unique_year_stems
    assert {"communications act", "endangered species act", "national environmental policy act"} <= names
    assert "consolidated appropriations act" not in names
    assert "independent offices appropriation act" not in names
    assert "reclamation act of 1902" in names
    assert "reclamation act of 1903" not in names
    assert act_resolution.resolve_act_name("Public Vessels Act, 1925", index) == "public vessels act"
    assert act_resolution.resolve_act_name("Second War Powers Act", index) == "second war powers act, 1942"
    assert act_resolution.resolve_act_name("Clayton Act", index) == "clayton act (antitrust"
    assert act_resolution.resolve_act_name("Federal Clean Water Act", index) == "federal water pollution control act"
    assert act_resolution.resolve_act_name("FD&C Act", index) == "federal food, drug, and cosmetic act"
    assert act_resolution.resolve_act_name("FDI Act", index) == "federal deposit insurance act"
    assert act_resolution.resolve_act_name("OCS Lands Act", index) == "outer continental shelf lands act"
    assert "magnuson act" not in names
    assert act_resolution.resolve_act_name("Africa Growth and Opportunity Act", index) == (
        "african growth and opportunity act"
    )
    assert act_resolution.resolve_act_name("Federal Employees Retirement System Act of 1986", index) == (
        "federal employees' retirement system act of 1986"
    )
    assert mod.extract_document_citation_evidence(
        {"body": "Permanent Discontinuance or Interruption in Manufacturing Under Section 506C of the FD&C Act"},
        act_names=names,
        act_names_digest=digest,
    ).cited_references == ("act_relative:fd&c act", "act_relative:fd&c act:506c")
    assert act_resolution.resolve_act_name("FTC Act", index) == "federal trade commission act"
    assert act_resolution.resolve_act_name("IG Act", index) == "inspector general act of 1978"
    assert act_resolution.resolve_act_name("Immigration and Nationality Act of 1952", index) == (
        "immigration and nationality act"
    )
    assert act_resolution.resolve_act_name("Insp. Gen. Act", index) == "inspector general act of 1978"
    assert "gen. act" not in names
    findings = mod.extract_document_citation_evidence(
        {"body": "5 U.S.C. app. (Insp. Gen. Act) Sec. 5(b); Public Law 95-452, Sec. 5(b)."},
        act_names=names,
        act_names_digest=digest,
    )
    assert "act_relative:insp. gen. act:5(b)" in findings.cited_references
    assert "public_law:95-public-452" in findings.cited_references
    assert act_resolution.resolve_act_name("Tariff Act 1930", index) == "tariff act of 1930"
    assert act_resolution.resolve_act_name("DOD Appropriations Act, 2019", index) == (
        "department of defense appropriations act, 2019"
    )
    assert act_resolution.resolve_act_name("Unfunded Mandate Reform Act", index) == "unfunded mandates reform act of 1995"
    assert act_resolution.resolve_act_name("Water Resources Development Act of 2014", index) == (
        "water resources reform and development act of 2014"
    )
    assert "water resources development act of 2014" in names
    assert act_resolution.resolve_act_name(
        "Financial Services and General Government Appropriation Act, 2012", index
    ) == "financial services and general government appropriations act, 2012"
    assert act_resolution.resolve_act_name("Comprehensive Environmental Response, Compensation and Liability Act", index) == (
        "comprehensive environmental response, compensation, and liability act of 1980"
    )
    assert act_resolution.resolve_act_name("Consolidated Appropriations Act of 2010", index) == (
        "consolidated appropriations act, 2010"
    )
    assert act_resolution.resolve_act_name("Merchant Marine Acts of 1920", index) == "merchant marine act, 1920"
    assert act_resolution.resolve_act_name("PHS Act", index) == "public health service act"
    safetea_lu = "safe, accountable, flexible, efficient transportation equity act: a legacy for users"
    safetea_selector_name = safetea_lu.replace(":", ",")
    assert safetea_selector_name in names
    assert act_resolution.resolve_act_name(
        "Safe, Accountable, Flexible, Efficient Transportation Equity Act: A Legacy for Users", index
    ) == safetea_lu
    assert act_resolution.resolve_act_name(safetea_selector_name, index) == safetea_lu
    assert act_resolution.resolve_act_name(
        "Safe, Accountable, Flexible, Efficient Transportation Act: A Legacy for Users", index
    ) == safetea_lu
    quoted_safetea = safetea_lu.replace(" equity", "").title()
    assert mod.extract_document_citation_evidence(
        {"body": f"Sections 1934 and 1960 of the {quoted_safetea}[1]."},
        act_names=names,
        act_names_digest=digest,
    ).cited_references == tuple(
        f"act_relative:{safetea_selector_name.replace(' equity', '')}{section}"
        for section in ("", ":1934", ":1960")
    )
    assert act_resolution.resolve_act_name("TSCA", index) == "toxic substances control act"
    assert act_resolution.resolve_act_name("National Defense Authorization Act for Fiscal Year 2007", index) == (
        "john warner national defense authorization act for fiscal year 2007"
    )
    competing = act_resolution.ActIndex(
        table3_key_by_name={
            "john warner national defense authorization act for fiscal year 2007": "109-364",
            "another national defense authorization act for fiscal year 2007": "109-999",
        }
    )
    assert act_resolution.resolve_act_name("National Defense Authorization Act for Fiscal Year 2007", competing) is None
    competing_punctuation = act_resolution.ActIndex(
        table3_key_by_name={
            "examples, forms, and letters act of 1991": "102-1",
            "examples, forms and letters act of 1993": "103-1",
        }
    )
    assert act_resolution.resolve_act_name("Examples, Forms and Letters Act", competing_punctuation) is None
    assert act_resolution.resolve_act_name("Internal Revenue Service Reform and Restructuring Act of 1998", index) == (
        "internal revenue service restructuring and reform act of 1998"
    )
    assert mod.extract_document_citation_evidence(
        {"body": "See section 7 of the Clayton Act."},
        act_names=names,
        act_names_digest=digest,
    ).cited_references == ("act_relative:clayton act", "act_relative:clayton act:7")
    assert mod.extract_document_citation_evidence(
        {"body": "See section 5 of the FTC Act."},
        act_names=names,
        act_names_digest=digest,
    ).cited_references == ("act_relative:ftc act", "act_relative:ftc act:5")
    assert mod.extract_document_citation_evidence(
        {"body": "Exporters must give notice under TSCA section 12(b)."},
        act_names=names,
        act_names_digest=digest,
    ).cited_references == ("act_relative:tsca", "act_relative:tsca:12", "act_relative:tsca:12(b)")
    # Cached second call returns the identical frozenset object and digest.
    names2, digest2 = mod.load_refspec_act_names()
    assert names2 is names
    assert digest2 == digest

    # Monkeypatching REVIEWED_ACT_ALIASES invalidates the cache key automatically.
    custom_aliases = {
        **dict(act_resolution.REVIEWED_ACT_ALIASES),
        "test-synthetic-alias": "clean air act",
    }
    monkeypatch.setattr(act_resolution, "REVIEWED_ACT_ALIASES", custom_aliases)
    aliased_names, aliased_digest = mod.load_refspec_act_names()
    assert aliased_names is not None and "test-synthetic-alias" in aliased_names
    assert aliased_digest != digest
    monkeypatch.undo()

    # Missing vendored file returns (None, None) without permanently poisoning the cache.
    empty_dir = tmp_path / "missing_refspec"
    empty_dir.mkdir()
    monkeypatch.setattr(act_resolution, "VENDORED_ACT_INDEX_DIR", empty_dir)
    assert mod.load_refspec_act_names() == (None, None)
    monkeypatch.undo()
    restored_names, restored_digest = mod.load_refspec_act_names()
    assert restored_names == names and restored_digest == digest

    # Missing SHA-256 pin fails closed (never skips verification).
    monkeypatch.setattr(act_resolution, "act_resolution_pins", lambda: {})
    with pytest.raises(ValueError, match="Missing SHA-256 pin"):
        mod.load_refspec_act_names()
    monkeypatch.undo()

    # Drifted SHA-256 fails closed (never silently downgrades to prose or caches failure).
    tampered_dir = tmp_path / "tampered_refspec"
    tampered_dir.mkdir()
    (tampered_dir / "usc-popular-names.parquet").write_bytes(b"corrupted-parquet-bytes")
    monkeypatch.setattr(act_resolution, "VENDORED_ACT_INDEX_DIR", tampered_dir)
    with pytest.raises(ValueError, match="drifted"):
        mod.load_refspec_act_names()
    monkeypatch.undo()
    # Recover cleanly after drift error (failure was not cached).
    recovered_names, recovered_digest = mod.load_refspec_act_names()
    assert recovered_names == names and recovered_digest == digest


def test_small_empty_reused_and_non_picklable_batches_stay_in_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _forbid_pool(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("ProcessPoolExecutor should not be spawned for small/empty/reused batches")

    monkeypatch.setattr(mod, "ProcessPoolExecutor", _forbid_pool)

    # 1. Empty batch
    res_empty = mod.build_engine_citations([], tmp_path / "empty", workers=4, use_refspec_act_names=False)
    assert res_empty.document_count == 0

    # 2. Single small document
    small_docs = [
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key=f"small-{i}",
            title=f"Small Rule {i}",
            body=f"Rule {i} cites 42 U.S.C. 7411 and 40 CFR 60.{i + 1}.",
        )
        for i in range(6)
    ]
    res_single = mod.build_engine_citations(small_docs[:1], tmp_path / "single", workers=4, use_refspec_act_names=False)
    assert res_single.document_count == 1

    # 3. Small multi-doc batch below MIN_PARALLEL_BYTES
    res_small = mod.build_engine_citations(small_docs, tmp_path / "small", workers=4, use_refspec_act_names=False)
    assert res_small.document_count == len(small_docs)

    # 4. Fully-reused batch stays in-process even when MIN_PARALLEL_BYTES is lowered to 0
    monkeypatch.setattr(mod, "MIN_PARALLEL_BYTES", 0)
    res_reused = mod.build_engine_citations(
        small_docs,
        tmp_path / "reused",
        prior_documents_path=res_small.documents_path,
        workers=4,
        use_refspec_act_names=False,
    )
    assert res_reused.reused_document_count == len(small_docs)

    # 5. Non-picklable custom act_names Container safely stays in-process
    class _NonPicklableNames:
        def __contains__(self, item: object) -> bool:
            return item == "clean air act"

    res_custom = mod.build_engine_citations(
        small_docs,
        tmp_path / "custom_names",
        act_names=_NonPicklableNames(),
        act_names_digest="sha256:" + "1" * 64,
        workers=4,
    )
    assert res_custom.document_count == len(small_docs)


def test_multi_worker_deterministic_parity_multi_doc_and_chunked_large_doc(tmp_path: Path) -> None:
    from spicy_regs.transforms import _citation_workers as cw

    def _assert_identical_builds(
        dir_a: Path, dir_b: Path, *, triage_a: Path | None = None, triage_b: Path | None = None
    ) -> None:
        docs_a = pq.read_table(dir_a / "documents.parquet")
        docs_b = pq.read_table(dir_b / "documents.parquet")
        assert docs_a.schema == docs_b.schema
        assert docs_a.equals(docs_b)
        assert (dir_a / "documents.parquet").read_bytes() == (dir_b / "documents.parquet").read_bytes()

        pas_a = pq.read_table(dir_a / "passages.parquet")
        pas_b = pq.read_table(dir_b / "passages.parquet")
        assert pas_a.schema == pas_b.schema
        assert pas_a.equals(pas_b)
        assert (dir_a / "passages.parquet").read_bytes() == (dir_b / "passages.parquet").read_bytes()

        meta_a = json.loads((dir_a / "build_metadata.json").read_text(encoding="utf-8"))
        meta_b = json.loads((dir_b / "build_metadata.json").read_text(encoding="utf-8"))
        assert meta_a == meta_b

        if triage_a is not None and triage_b is not None:
            assert triage_a.read_text(encoding="utf-8") == triage_b.read_text(encoding="utf-8")

    # (A) Multi-document corpus exceeding MIN_PARALLEL_BYTES (diverse sizes, UTF-8, pagination, extra_occurrences, fiscal_year)
    multi_docs: list[mod.SourceDocument] = []
    for i in range(40):
        filler = f"Background preamble paragraph {i} — section review without bare numbers. " * 45
        p1 = (
            f"Rule {i} implements 42 U.S.C. § 7411(d) and section 111(d) of the Clean Air Act, "
            f"amending 40 CFR 60.{i + 1}(a) for FY24-26 under Executive Order {14000 + i}.\n\n{filler}\n\n"
        )
        p2 = (
            f"See also Public Law 117-328, 136 Stat. 4459, {80 + (i % 10)} FR {10000 + i * 17}, "
            f"Docket No. EPA-HQ-OAR-2021-{1000 + i:04d}, GAO-23-{105500 + i}, B-{424400 + i}, "
            f"and 42 U.S.C. 7411-7415 (plus bare H.R. 9999).\n\n{filler}"
        )
        body = p1 + p2
        offsets = (0, len(p1.encode("utf-8")))
        extras: tuple[dict[str, Any], ...] = (
            (
                {
                    "cited_reference": "executive_order:12866",
                    "source_field": "body",
                    "span_start": 0,
                    "span_end": 6,
                },
            )
            if i % 7 == 0
            else ()
        )
        multi_docs.append(
            mod.SourceDocument(
                source_id="federal_register_bodies" if i % 2 == 0 else "regulations_documents",
                member_key=f"doc-{i:03d}",
                title=f"Regulatory Action {i}",
                summary=f"Summary cites section 107(a) of CERCLA and 5 U.S.C. 553 (item {i}).",
                body=body,
                page_offsets=offsets,
                agency_code=("EPA",),
                corpus=("federal_register_bodies" if i % 2 == 0 else "regulations_documents",),
                document_date=date(2024, 5, 1),
                extra_occurrences=extras,
            )
        )

    kinds_with_fy = (*BULK_CITATION_KINDS, "fiscal_year")
    custom_policy = ExtractionPolicy(rigor="strict", kind_rigor={"usc_section": "permissive"})

    w1_dir = tmp_path / "multi_w1"
    w4_dir = tmp_path / "multi_w4"
    t1_path = tmp_path / "multi_t1.json"
    t4_path = tmp_path / "multi_t4.json"

    res_w1 = mod.build_engine_citations(
        multi_docs,
        w1_dir,
        release_id="parity-multi",
        policy=custom_policy,
        kinds=kinds_with_fy,
        use_refspec_act_names=True,
        citation_triage_report=t1_path,
        workers=1,
    )
    res_w4 = mod.build_engine_citations(
        multi_docs,
        w4_dir,
        release_id="parity-multi",
        policy=custom_policy,
        kinds=kinds_with_fy,
        use_refspec_act_names=True,
        citation_triage_report=t4_path,
        workers=4,
    )
    assert res_w1.policy_digest == res_w4.policy_digest
    assert res_w1.total_occurrences == res_w4.total_occurrences > 0
    assert res_w1.total_misses == res_w4.total_misses > 0
    _assert_identical_builds(w1_dir, w4_dir, triage_a=t1_path, triage_b=t4_path)

    # Selective prior reuse mixed with freshly scanned docs under multi-worker mode
    modified_docs = [
        multi_docs[i]
        if i % 2 == 0
        else mod.SourceDocument(
            source_id=multi_docs[i].source_id,
            member_key=multi_docs[i].member_key,
            title=multi_docs[i].title,
            summary=multi_docs[i].summary,
            body=(multi_docs[i].body or "") + "\n\nAddendum cites 410 U.S. 113 and OMB Circular A-4.",
            page_offsets=multi_docs[i].page_offsets,
            agency_code=multi_docs[i].agency_code,
            corpus=multi_docs[i].corpus,
            document_date=multi_docs[i].document_date,
            extra_occurrences=multi_docs[i].extra_occurrences,
        )
        for i in range(len(multi_docs))
    ]
    reuse_w1 = tmp_path / "reuse_w1"
    reuse_w4 = tmp_path / "reuse_w4"
    r_reuse_1 = mod.build_engine_citations(
        modified_docs,
        reuse_w1,
        release_id="parity-reuse",
        policy=custom_policy,
        kinds=kinds_with_fy,
        prior_documents_path=res_w1.documents_path,
        use_refspec_act_names=True,
        workers=1,
    )
    r_reuse_4 = mod.build_engine_citations(
        modified_docs,
        reuse_w4,
        release_id="parity-reuse",
        policy=custom_policy,
        kinds=kinds_with_fy,
        prior_documents_path=res_w1.documents_path,
        use_refspec_act_names=True,
        workers=4,
    )
    assert r_reuse_1.reused_document_count == r_reuse_4.reused_document_count > 0
    _assert_identical_builds(reuse_w1, reuse_w4)

    # (B) Single giant multi-paragraph document (> LARGE_FIELD_CHUNK_THRESHOLD) with UTF-8, pagination & extra_occurrences
    paragraphs: list[str] = []
    page_offsets_list: list[int] = [0]
    byte_cursor = 0
    for idx in range(260):
        para = (
            f"Paragraph {idx} — Under 42 U.S.C. § {7401 + (idx % 30)}(a) and 40 CFR {60 + (idx % 10)}.{idx + 1}(b), "
            f"pursuant to section 111(d) of the Clean Air Act, {80 + (idx % 12)} FR {12000 + idx * 11}, "
            f"Public Law 117-328, 136 Stat. 4459, and FR Doc. 2024-{10000 + idx:05d}, EPA sets standards "
            f"for regulatory unit {idx}. " + ("Technical compliance prose without citations. " * 22)
        )
        if idx > 0:
            byte_cursor += 2  # "\n\n"
            if idx % 20 == 0:
                page_offsets_list.append(byte_cursor)
        paragraphs.append(para)
        byte_cursor += len(para.encode("utf-8"))
    giant_body = "\n\n".join(paragraphs)
    assert len(giant_body) >= cw.LARGE_FIELD_CHUNK_THRESHOLD
    assert cw.plan_field_chunks(giant_body, num_chunks=8, check_congress_subheading=True) is not None

    giant_doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="giant-cfr-stress",
        title="Giant Multi-Page Regulatory Rule",
        summary="Implements section 107(a) of CERCLA and 5 U.S.C. 553.",
        body=giant_body,
        page_offsets=tuple(page_offsets_list),
        agency_code=("EPA",),
        corpus=("federal_register_bodies",),
        extra_occurrences=(
            {
                "cited_reference": "executive_order:14096",
                "source_field": "body",
                "span_start": 0,
                "span_end": 11,
            },
        ),
    )

    for rigor in ("strict", "balanced", "permissive"):
        g_w1 = tmp_path / f"giant_{rigor}_w1"
        g_w4 = tmp_path / f"giant_{rigor}_w4"
        gt1 = tmp_path / f"giant_{rigor}_t1.json" if rigor == "balanced" else None
        gt4 = tmp_path / f"giant_{rigor}_t4.json" if rigor == "balanced" else None
        res_g1 = mod.build_engine_citations(
            [giant_doc],
            g_w1,
            release_id=f"giant-{rigor}",
            citation_rigor=rigor,
            citation_triage_report=gt1,
            use_refspec_act_names=True,
            workers=1,
        )
        res_g4 = mod.build_engine_citations(
            [giant_doc],
            g_w4,
            release_id=f"giant-{rigor}",
            citation_rigor=rigor,
            citation_triage_report=gt4,
            use_refspec_act_names=True,
            workers=4,
        )
        assert res_g1.policy_digest == res_g4.policy_digest
        assert res_g1.total_occurrences == res_g4.total_occurrences > 500
        _assert_identical_builds(g_w1, g_w4, triage_a=gt1, triage_b=gt4)

    # (C) Congress subheading guard prevents unsafe paragraph splitting across document-wide bill scopes
    subheading_body = "117th Congress\n\n" + giant_body + "\n\nFinal section references H.R. 2617."
    assert cw.plan_field_chunks(subheading_body, num_chunks=8, check_congress_subheading=True) is None
    sub_doc = mod.SourceDocument(
        source_id="committee_reports",
        member_key="subhead-giant",
        title="Committee Report With Subheading Scope",
        body=subheading_body,
    )
    sub_w1 = tmp_path / "sub_w1"
    sub_w4 = tmp_path / "sub_w4"
    mod.build_engine_citations([sub_doc], sub_w1, release_id="subhead", use_refspec_act_names=False, workers=1)
    mod.build_engine_citations([sub_doc], sub_w4, release_id="subhead", use_refspec_act_names=False, workers=4)
    _assert_identical_builds(sub_w1, sub_w4)
    sub_refs = pq.read_table(sub_w4 / "documents.parquet").to_pylist()[0]["cited_reference"]
    assert "bill_number:117-hr-2617" in sub_refs


def test_worker_errors_fail_closed_without_partial_outputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from spicy_regs.transforms import _citation_workers as cw

    # 1. Worker initializer refuses mismatched policy_digest fail-closed
    with pytest.raises(ValueError, match="policy_digest mismatch"):
        cw.init_citation_worker(
            BULK_CITATION_KINDS,
            ExtractionPolicy(rigor="balanced").to_policy_dict(),
            None,
            None,
            mod.MAX_ROW_BYTES,
            mod.MAX_REFERENCES,
            False,
            "sha256:" + "0" * 64,
        )

    # 2. Real spawned worker exception on an invalid extra_occurrence fails closed with zero partial artifacts
    filler = "Regulatory narrative text with 42 U.S.C. 7411 and 40 CFR 60.1. " * 400
    bad_batch = [
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key=f"ok-{i}",
            title=f"Valid Doc {i}",
            body=filler,
        )
        for i in range(6)
    ]
    bad_batch.append(
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key="bad-extra",
            title="Invalid Extra Occurrence Doc",
            body=filler,
            extra_occurrences=(
                {
                    "cited_reference": "usc_section:42-7411",
                    "source_field": "body",
                    "span_start": -5,
                    "span_end": 10,
                },
            ),
        )
    )
    fail_out = tmp_path / "fail_worker_out"
    with pytest.raises(ValueError, match="Invalid extra_occurrence span"):
        mod.build_engine_citations(bad_batch, fail_out, workers=2, use_refspec_act_names=False)
    assert not (fail_out / "documents.parquet").exists()
    assert not (fail_out / "passages.parquet").exists()
    assert not (fail_out / ".documents.parquet.tmp").exists()
    assert not (fail_out / ".passages.parquet.tmp").exists()
    assert not (fail_out / "dataset.json").exists()
    assert not (fail_out / "build_metadata.json").exists()

    # 3. Simulated pool crash cancels remaining futures and cleans up temp files fail-closed
    shutdown_calls: list[tuple[bool, bool]] = []

    class _CrashingFuture:
        def result(self) -> Any:
            raise RuntimeError("simulated worker crash")

    class _CrashingPool:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def submit(self, fn: Any, *args: Any, **kwargs: Any) -> _CrashingFuture:
            return _CrashingFuture()

        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            shutdown_calls.append((wait, cancel_futures))

    monkeypatch.setattr(mod, "ProcessPoolExecutor", _CrashingPool)
    crash_out = tmp_path / "crash_out"
    with pytest.raises(RuntimeError, match="simulated worker crash"):
        mod.build_engine_citations(bad_batch[:-1], crash_out, workers=2, use_refspec_act_names=False)
    assert shutdown_calls == [(True, True)]
    assert not (crash_out / "documents.parquet").exists()
    assert not (crash_out / ".documents.parquet.tmp").exists()
    assert not (crash_out / ".passages.parquet.tmp").exists()


def test_cli_workers_flag_matches_single_worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inputs = _write_fixture_corpora(tmp_path / "inputs")
    out_1 = tmp_path / "cli_w1"
    out_2 = tmp_path / "cli_w2"
    monkeypatch.setattr(mod, "MIN_PARALLEL_BYTES", 0)

    assert (
        mod.main(
            [
                "--input-dir",
                str(inputs),
                "--output-dir",
                str(out_1),
                "--release-id",
                "cli-workers-parity",
                "--workers",
                "1",
            ]
        )
        == 0
    )
    assert (
        mod.main(
            [
                "--input-dir",
                str(inputs),
                "--output-dir",
                str(out_2),
                "--release-id",
                "cli-workers-parity",
                "--workers",
                "2",
            ]
        )
        == 0
    )
    assert pq.read_table(out_1 / "documents.parquet").equals(pq.read_table(out_2 / "documents.parquet"))
    assert pq.read_table(out_1 / "passages.parquet").equals(pq.read_table(out_2 / "passages.parquet"))
    assert (out_1 / "build_metadata.json").read_text(encoding="utf-8") == (out_2 / "build_metadata.json").read_text(
        encoding="utf-8"
    )


def test_mapping_act_names_preserves_alias_targets_across_workers(tmp_path: Path) -> None:
    from types import MappingProxyType

    alias_map = MappingProxyType(
        {
            "clean air act": "caa-canonical",
            "cercla": "superfund-canonical",
        }
    )
    assert mod._coerce_picklable_act_names(alias_map) == (
        {"clean air act": "caa-canonical", "cercla": "superfund-canonical"},
        True,
    )
    assert mod._coerce_picklable_act_names(cast(Any, {"clean air act": 42})) == (None, False)

    # 1. Multi-doc batch exceeding MIN_PARALLEL_BYTES with Mapping act_names
    filler = "Standard technical regulatory discussion without citations. " * 200
    docs = [
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key=f"map-doc-{i:02d}",
            title=f"Mapped Act Rule {i}",
            body=f"Under section 111(d) of the Clean Air Act and section 107(a) of CERCLA.\n\n{filler}",
        )
        for i in range(16)
    ]
    d1 = tmp_path / "map_multi_w1"
    d2 = tmp_path / "map_multi_w2"
    mod.build_engine_citations(
        docs,
        d1,
        release_id="map-parity",
        act_names=alias_map,
        act_names_digest="sha256:" + "a" * 64,
        use_refspec_act_names=False,
        workers=1,
    )
    mod.build_engine_citations(
        docs,
        d2,
        release_id="map-parity",
        act_names=alias_map,
        act_names_digest="sha256:" + "a" * 64,
        use_refspec_act_names=False,
        workers=2,
    )
    assert (d1 / "documents.parquet").read_bytes() == (d2 / "documents.parquet").read_bytes()
    assert (d1 / "passages.parquet").read_bytes() == (d2 / "passages.parquet").read_bytes()
    refs = set(pq.read_table(d2 / "documents.parquet").to_pylist()[0]["cited_reference"])
    assert {"act_relative:caa-canonical:111", "act_relative:superfund-canonical:107"} <= refs

    # 2. Chunked >256 KB document with Mapping act_names
    big_body = "\n\n".join(
        f"Section {i}: pursuant to section {100 + i} of the Clean Air Act and section {10 + i} of CERCLA. "
        + ("Prose padding without legal references. " * 26)
        for i in range(260)
    )
    big_doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="map-big",
        title="Large Mapped Act Doc",
        body=big_body,
    )
    b1 = tmp_path / "map_big_w1"
    b2 = tmp_path / "map_big_w2"
    mod.build_engine_citations(
        [big_doc],
        b1,
        release_id="map-big-parity",
        act_names=alias_map,
        act_names_digest="sha256:" + "a" * 64,
        use_refspec_act_names=False,
        workers=1,
    )
    mod.build_engine_citations(
        [big_doc],
        b2,
        release_id="map-big-parity",
        act_names=alias_map,
        act_names_digest="sha256:" + "a" * 64,
        use_refspec_act_names=False,
        workers=2,
    )
    assert (b1 / "documents.parquet").read_bytes() == (b2 / "documents.parquet").read_bytes()
    big_refs = set(pq.read_table(b2 / "documents.parquet").to_pylist()[0]["cited_reference"])
    assert "act_relative:caa-canonical:100" in big_refs
    assert "act_relative:superfund-canonical:10" in big_refs


def test_chunked_large_doc_global_caps_and_truncated_chunk_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from spicy_regs.transforms import _citation_workers as cw

    # Dense >260 KB document with many distinct USC sections + fiscal-year ranges (FY20-26)
    dense_paragraphs = [
        f"Paragraph {i}: Applies to FY20-26, FY21-25, 42 U.S.C. {7400 + i}, and 40 CFR 60.{i + 1}. "
        + ("Regulatory implementation commentary without numbers. " * 20)
        for i in range(260)
    ]
    dense_body = "\n\n".join(dense_paragraphs)
    assert len(dense_body) >= cw.LARGE_FIELD_CHUNK_THRESHOLD

    doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="dense-caps",
        title="Dense Cap Stress Rule",
        body=dense_body,
    )
    kinds = (*BULK_CITATION_KINDS, "fiscal_year")

    # (A) Hit both max_references=50 and tight max_row_bytes (ensuring global cap parity with triage)
    c1 = tmp_path / "caps_w1"
    c4 = tmp_path / "caps_w4"
    t1 = tmp_path / "caps_t1.json"
    t4 = tmp_path / "caps_t4.json"
    r1 = mod.build_engine_citations(
        [doc],
        c1,
        release_id="caps-parity",
        kinds=kinds,
        citation_triage_report=t1,
        max_references=50,
        max_row_bytes=320_000,
        use_refspec_act_names=False,
        workers=1,
    )
    r4 = mod.build_engine_citations(
        [doc],
        c4,
        release_id="caps-parity",
        kinds=kinds,
        citation_triage_report=t4,
        max_references=50,
        max_row_bytes=320_000,
        use_refspec_act_names=False,
        workers=4,
    )
    assert r1.truncated_document_count == 1
    assert r4.truncated_document_count == 1
    assert (c1 / "documents.parquet").read_bytes() == (c4 / "documents.parquet").read_bytes()
    assert (c1 / "passages.parquet").read_bytes() == (c4 / "passages.parquet").read_bytes()
    assert t1.read_text(encoding="utf-8") == t4.read_text(encoding="utf-8")

    # (B) Verify chunk-local truncated=True triggers fail-closed inline fallback preserving exact parity
    class _TruncatingChunkFuture:
        def result(self) -> tuple[list[dict[str, Any]], list[Any], bool]:
            return [], [], True

    class _TruncatingChunkPool:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def submit(self, fn: Any, *args: Any, **kwargs: Any) -> _TruncatingChunkFuture:
            return _TruncatingChunkFuture()

        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            pass

    monkeypatch.setattr(mod, "ProcessPoolExecutor", _TruncatingChunkPool)
    cf = tmp_path / "caps_fallback"
    tf = tmp_path / "caps_tf.json"
    rf = mod.build_engine_citations(
        [doc],
        cf,
        release_id="caps-parity",
        kinds=kinds,
        citation_triage_report=tf,
        max_references=50,
        max_row_bytes=320_000,
        use_refspec_act_names=False,
        workers=4,
    )
    assert rf.truncated_document_count == 1
    assert (c1 / "documents.parquet").read_bytes() == (cf / "documents.parquet").read_bytes()
    assert (c1 / "passages.parquet").read_bytes() == (cf / "passages.parquet").read_bytes()
    assert t1.read_text(encoding="utf-8") == tf.read_text(encoding="utf-8")


def test_boundary_spanning_chains_across_chunk_cuts_exact_parity(tmp_path: Path) -> None:
    from spicy_regs.transforms import _citation_workers as cw

    # Build >270 KB documents where a >10 KB (> 2 * DEFAULT_HALO_CHARS) double-spaced chain spans the midpoint.
    pad_para = "Background preamble section discussing agency rulemaking procedures cleanly. " * 25
    prefix = "\n\n".join(pad_para for _ in range(70))
    suffix = "\n\n".join(pad_para for _ in range(70))

    eo_chain = "Executive Orders " + ",\n\n".join(str(12000 + i) for i in range(1_600)) + "."
    usc_chain = "See 42 U.S.C. " + ",\n\n".join(str(7000 + i) for i in range(1_600)) + "."
    bill_chain = " /\n\n".join(f"H.R. {100 + i}" for i in range(1_200)) + " (117th Cong.)."

    assert len(eo_chain) > 2 * cw.DEFAULT_HALO_CHARS
    assert len(usc_chain) > 2 * cw.DEFAULT_HALO_CHARS
    assert len(bill_chain) > 2 * cw.DEFAULT_HALO_CHARS

    cases = [
        ("eo_chain", f"{prefix}\n\n{eo_chain}\n\n{suffix}", "executive_order:13599"),
        ("usc_chain", f"{prefix}\n\n{usc_chain}\n\n{suffix}", "usc_section:42-8599"),
        ("bill_chain", f"{prefix}\n\n{bill_chain}\n\n{suffix}", "bill_number:117-hr-100"),
    ]
    for label, body, expected_selector in cases:
        assert len(body) >= cw.LARGE_FIELD_CHUNK_THRESHOLD
        doc = mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key=label,
            title=f"Boundary Chain {label}",
            body=body,
        )
        out_1 = tmp_path / f"{label}_w1"
        out_4 = tmp_path / f"{label}_w4"
        mod.build_engine_citations([doc], out_1, release_id=label, use_refspec_act_names=False, workers=1)
        mod.build_engine_citations([doc], out_4, release_id=label, use_refspec_act_names=False, workers=4)
        assert (out_1 / "documents.parquet").read_bytes() == (out_4 / "documents.parquet").read_bytes()
        assert (out_1 / "passages.parquet").read_bytes() == (out_4 / "passages.parquet").read_bytes()
        refs = set(pq.read_table(out_4 / "documents.parquet").to_pylist()[0]["cited_reference"])
        assert expected_selector in refs, f"Missing {expected_selector} in {label}"


def test_chunked_unicode_boundaries_large_summary_and_no_paragraph_break_fallback(tmp_path: Path) -> None:
    from spicy_regs.transforms import _citation_workers as cw

    # (A) Multi-byte UTF-8 (§, —, smart quotes “”, 4-byte emoji 🏛️) flanking paragraph boundaries + page_offsets
    paras: list[str] = []
    offsets: list[int] = [0]
    byte_pos = 0
    for i in range(260):
        para = (
            f"🏛️ “Section § {i}” — Pursuant to 42 U.S.C. § {7401 + (i % 25)}(a) and 40 CFR 60.{i + 1}, "
            f"EPA cites Public Law 117-328 and {80 + (i % 10)} FR {12000 + i}. "
            + ("Regulatory text with em-dash — and symbol § and emoji 🏛️. " * 18)
            + "🏛️"
        )
        if i > 0:
            byte_pos += 2
            if i % 25 == 0:
                offsets.append(byte_pos)
        paras.append(para)
        byte_pos += len(para.encode("utf-8"))
    unicode_body = "\n\n".join(paras)
    assert len(unicode_body) >= cw.LARGE_FIELD_CHUNK_THRESHOLD

    unicode_doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="unicode-chunked",
        title="Unicode Boundary Rule",
        body=unicode_body,
        page_offsets=tuple(offsets),
    )
    u1, u4 = tmp_path / "uni_w1", tmp_path / "uni_w4"
    mod.build_engine_citations([unicode_doc], u1, release_id="uni", use_refspec_act_names=False, workers=1)
    mod.build_engine_citations([unicode_doc], u4, release_id="uni", use_refspec_act_names=False, workers=4)
    assert (u1 / "documents.parquet").read_bytes() == (u4 / "documents.parquet").read_bytes()
    assert (u1 / "passages.parquet").read_bytes() == (u4 / "passages.parquet").read_bytes()

    # (B) Large >260 KB summary (with tiny body) chunks cleanly across workers
    summary_doc = mod.SourceDocument(
        source_id="federal_register",
        member_key="large-summary",
        title="Large Summary Rule",
        summary=unicode_body,
        body="Short body citing 5 U.S.C. 553.",
    )
    s1, s4 = tmp_path / "sum_w1", tmp_path / "sum_w4"
    mod.build_engine_citations([summary_doc], s1, release_id="sum", use_refspec_act_names=False, workers=1)
    mod.build_engine_citations([summary_doc], s4, release_id="sum", use_refspec_act_names=False, workers=4)
    assert (s1 / "documents.parquet").read_bytes() == (s4 / "documents.parquet").read_bytes()
    assert (s1 / "passages.parquet").read_bytes() == (s4 / "passages.parquet").read_bytes()

    # (C) >260 KB body with NO \n\n paragraph breaks falls back cleanly to whole-field scanning
    single_nl_body = "\n".join(
        f"Line {i}: cites 42 U.S.C. {7401 + (i % 15)} and 40 CFR 60.{i + 1} in continuous table prose. " * 4
        for i in range(900)
    )
    assert len(single_nl_body) >= cw.LARGE_FIELD_CHUNK_THRESHOLD
    assert cw.plan_field_chunks(single_nl_body, num_chunks=8, check_congress_subheading=True) is None
    no_pb_doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="no-paragraph-breaks",
        title="Continuous Table Rule",
        body=single_nl_body,
    )
    n1, n4 = tmp_path / "nopb_w1", tmp_path / "nopb_w4"
    mod.build_engine_citations([no_pb_doc], n1, release_id="nopb", use_refspec_act_names=False, workers=1)
    mod.build_engine_citations([no_pb_doc], n4, release_id="nopb", use_refspec_act_names=False, workers=4)
    assert (n1 / "documents.parquet").read_bytes() == (n4 / "documents.parquet").read_bytes()
    assert (n1 / "passages.parquet").read_bytes() == (n4 / "passages.parquet").read_bytes()


def test_real_spawned_worker_initializer_crash_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from concurrent.futures.process import BrokenProcessPool

    real_policy_digest = mod.policy_digest
    call_count = 0

    def _tampered_diagnostic_digest(*args: Any, **kwargs: Any) -> str:
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            # Tamper diagnostic_digest sent to spawned worker initializer to force a real worker crash.
            return "sha256:" + "f" * 64
        return real_policy_digest(*args, **kwargs)

    monkeypatch.setattr(mod, "policy_digest", _tampered_diagnostic_digest)

    filler = "Regulatory narrative text with 42 U.S.C. 7411 and 40 CFR 60.1. " * 450
    docs = [
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key=f"init-crash-{i}",
            title=f"Doc {i}",
            body=filler,
        )
        for i in range(6)
    ]
    out_dir = tmp_path / "real_crash_out"
    with pytest.raises((BrokenProcessPool, ValueError)):
        mod.build_engine_citations(
            docs,
            out_dir,
            citation_triage_report=tmp_path / "real_crash_triage.json",
            workers=2,
            use_refspec_act_names=False,
        )
    assert not (out_dir / "documents.parquet").exists()
    assert not (out_dir / "passages.parquet").exists()
    assert not (out_dir / ".documents.parquet.tmp").exists()
    assert not (out_dir / ".passages.parquet.tmp").exists()
    assert not (out_dir / "dataset.json").exists()
    assert not (out_dir / "build_metadata.json").exists()


def test_ss_w504_and_lazy_122_worker_parity(tmp_path: Path) -> None:
    """1.2.2 ss-w504 bounds, parenthetical acts, lazy regex import guard, and worker parity."""
    import spicy_docs_citations._common as cit_common

    docs = [
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key=f"w504-dockets-{i}",
            title=f"Dockets and Cases {i}",
            body=(
                "See DODIG-2022-081, DODIG\u20132022\u2013078, PHMSA-2011-0023, FAA-2026-4654, "
                "33 U.S. 2283, 463 U.S. 29, and 556 U.S. 502."
            ),
        )
        for i in range(4)
    ] + [
        mod.SourceDocument(
            source_id="federal_register_bodies",
            member_key="w504-act-0",
            title="Parenthetical Act Title",
            body=(
                "Section 1299Q of the William M. (Mac) Thornberry National Defense Authorization Act "
                "for Fiscal Year 2021 requires compliance."
            ),
        )
    ]
    custom = ExtractionPolicy(rigor="balanced", kind_rigor={"us_reports_cite": "strict"})
    t1 = tmp_path / "triage_w1.json"
    t2 = tmp_path / "triage_w2.json"
    seq = mod.build_engine_citations(
        docs, tmp_path / "seq", release_id="r-122", policy=custom, citation_triage_report=t1, workers=1
    )
    par = mod.build_engine_citations(
        docs, tmp_path / "par", release_id="r-122", policy=custom, citation_triage_report=t2, workers=2
    )
    assert seq.policy_digest == par.policy_digest
    assert seq.documents_path.read_bytes() == par.documents_path.read_bytes()
    assert seq.passages_path is not None and par.passages_path is not None
    assert seq.passages_path.read_bytes() == par.passages_path.read_bytes()
    assert t1.read_bytes() == t2.read_bytes()

    rows = {r["member_key"]: r for r in pq.read_table(par.documents_path).to_pylist()}
    docket_refs = set(rows["w504-dockets-0"]["cited_reference"])
    assert {"docket_number:PHMSA-2011-0023", "docket_number:FAA-2026-4654"} <= docket_refs
    assert {"us_reports_cite:463-29", "us_reports_cite:556-502"} <= docket_refs
    assert "us_reports_cite:33-2283" not in docket_refs
    assert not any("dodig" in r.lower() for r in docket_refs)

    act_refs = set(rows["w504-act-0"]["cited_reference"])
    assert any(
        ref.startswith("act_relative:william m. (mac) thornberry") and ref.endswith(":1299q") for ref in act_refs
    )

    miss_reasons = {(m["kind"], m["reason"]) for m in json.loads(t1.read_text(encoding="utf-8"))["miss_summary"]}
    assert ("us_reports_cite", "page_out_of_range") in miss_reasons
    assert ("docket_number", "context_refused") in miss_reasons
    assert all(k != "act_relative" for k, _ in miss_reasons)
    assert cit_common._build_protected_prose_crossref_pattern.cache_info().currsize == 0


def test_gao_publisher_id_is_metadata_and_related_decisions_remain_citable(tmp_path):
    body = "Matter of: Manhattan Strategy Group\nFile: B-419040.3\n\nSee B-419040 and B-419040.2."
    doc = mod.SourceDocument(
        source_id="gao_decisions",
        member_key="B-419040.3",
        title="Manhattan Strategy Group",
        identifiers=("B-419040.3",),
        body=body,
    )

    first = mod.build_engine_citations([doc], tmp_path / "first", kinds=("gao_decision",), workers=1)
    (row,) = pq.read_table(first.documents_path).to_pylist()
    assert row["body"] == body
    assert row["identifiers"] == ["B-419040.3"]
    assert row["cited_reference"] == ["gao_decision:B-419040", "gao_decision:B-419040.2"]
    assert {o["matched_text"] for o in json.loads(row["citation_occurrences"])} == {"B-419040", "B-419040.2"}
    passages = pq.read_table(first.passages_path).to_pylist()
    assert {ref for passage in passages for ref in passage["cited_reference"]} == set(row["cited_reference"])

    revised = mod.SourceDocument(
        source_id=doc.source_id,
        member_key=doc.member_key,
        title=doc.title,
        identifiers=("B-419040.3", "B-419040.2"),
        body=doc.body,
    )
    second = mod.build_engine_citations(
        [revised], tmp_path / "second", kinds=("gao_decision",), workers=1, prior_documents_path=first.documents_path
    )
    (revised_row,) = pq.read_table(second.documents_path).to_pylist()
    assert revised_row["cited_reference"] == ["gao_decision:B-419040"]


@pytest.mark.parametrize("native_fields", [False, True])
def test_gao_report_self_attribution_preserves_other_report_and_source(native_fields, tmp_path):
    path = tmp_path / "gao_reports.parquet"
    text = "Source: GAO. | GAO-26-107946. See also GAO-24-106167."

    def publish(report_number, directory, prior=None):
        pq.write_table(pa.Table.from_pylist([{
            "report_id": "publisher-page", "report_number": report_number, "abstract": text,
        }]), path)
        documents = (mod.iter_native_publication({"gao_reports": path}) if native_fields
                     else mod.iter_gao_reports(path))
        return mod.build_engine_citations(documents, directory, kinds=("gao_product_id",), workers=1,
                                          prior_documents_path=prior)

    def check(result, own, other):
        (row,) = pq.read_table(result.documents_path).to_pylist()
        assert own in row["identifiers"]
        assert row["cited_reference"] == [f"gao_product_id:{other}"]
        (hit,) = json.loads(row["citation_occurrences"])
        assert row[hit["source_field"]] == text
        assert text[hit["span_start"]:hit["span_end"]] == hit["matched_text"] == other
        passages = pq.read_table(result.passages_path).to_pylist()
        assert {ref for passage in passages for ref in passage["cited_reference"]} == set(row["cited_reference"])

    first = publish("GAO-26-107946", tmp_path / "first")
    check(first, "GAO-26-107946", "GAO-24-106167")
    second = publish("GAO-24-106167", tmp_path / "revised", first.documents_path)
    check(second, "GAO-24-106167", "GAO-26-107946")
