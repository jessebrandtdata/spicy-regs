"""End-to-end tests for SpicyRegs bulk-text SpicyEngine citation and passage tables (`ss-dtro`)."""

from __future__ import annotations

import asyncio
from datetime import date
import json
from pathlib import Path
import tomllib
from typing import Any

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
                        "Full CRS report body discusses 42 U.S.C. 7411, Public Law 117-58, "
                        "and S. Treaty Doc. 117-1."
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
    assert len(manifest["cited_reference_coverage"]) == len(BULK_CITATION_KINDS) == 22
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
    assert citation_product_id({"report_number": "GAO-23-105520", "report_id": "gao-23-105520"}) in gao_doc["identifiers"]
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


def test_rigor_tiers_and_zero_overhead_opt_in_triage_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    doc = mod.SourceDocument(
        source_id="federal_register_bodies",
        member_key="2024-rigor-test",
        title="Rigor Test Rule",
        body=(
            "Under 42 U.S.C. 7411-7415 and FR Doc. 2024-01234, see also H.R. 9999 "
            "and 5 U.S.C. 553."
        ),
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

    # Strict excludes labeled FR Doc. (url_only); balanced admits it; permissive expands 42 U.S.C. 7411-7415
    assert "federal_register_document:2024-01234" not in strict_refs
    assert "federal_register_document:2024-01234" in balanced_refs
    assert "usc_section:42-7411" not in balanced_refs
    assert {"usc_section:42-7411", "usc_section:42-7415"} <= permissive_refs

    # Tier comparison helper matches
    diff = mod.compare_document_rigor_tiers(doc, use_refspec_act_names=False)
    assert "federal_register_document:2024-01234" in diff["pairwise"]["strict->balanced"]["added_selectors"]
    assert "usc_section:42-7411" in diff["pairwise"]["balanced->permissive"]["added_selectors"]

    # Explicit ExtractionPolicy with per-kind override changes policy_digest and selectively expands usc_section
    custom_policy = ExtractionPolicy(rigor="strict", kind_rigor={"usc_section": "permissive"})
    res_custom = mod.build_engine_citations(
        [doc], tmp_path / "custom_policy", policy=custom_policy, use_refspec_act_names=False
    )
    assert res_custom.policy_digest not in {res_strict.policy_digest, res_balanced.policy_digest, res_permissive.policy_digest}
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
                    assert (
                        body_bytes[page_start_byte + hit["page_byte_start"] : page_start_byte + hit["page_byte_end"]]
                        == hit["matched_text"].encode("utf-8")
                    )
