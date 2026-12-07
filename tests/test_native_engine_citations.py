from __future__ import annotations

import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_engine_citations import main


def _table(path, rows):
    pq.write_table(pa.Table.from_pylist(rows), path)
    return f"{path.stem}={path}"


def _documents(path):
    return pq.read_table(path / "documents.parquet").to_pylist()


def test_court_case_numbers_stay_searchable_without_regulations_gov_selectors(tmp_path):
    body = (
        "Docket No. CARSC-CV-2020-019. See Docket No. SAG-19-03159 (D. Md.). "
        "CC-2023-0364 is a court case. Cause No. CDC-2017-135. "
        "The agency published EPA-R08-OAR-2022-0632 and Docket No. FDA-2013-P-0667. "
        "See also https://www.regulations.gov/docket/ERULE-2017-0123 and 42 U.S.C. § 1983."
    )
    source = _table(
        tmp_path / "court_opinion_texts.parquet",
        [
            {
                "opinion_id": "1",
                "dump_date": "2026-09-30",
                "source_column": "html_with_citations",
                "source_text_sha256": f"sha256:{hashlib.sha256(body.encode()).hexdigest()}",
                "markdown": body,
            }
        ],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", source, "--output-dir", str(out), "--workers", "1"]) == 0
    (document,) = _documents(out)
    expected = {
        "docket_number:EPA-R08-OAR-2022-0632",
        "docket_number:FDA-2013-P-0667",
        "docket_number:ERULE-2017-0123",
        "usc_section:42-1983",
    }
    assert document["body"] == body
    assert set(document["cited_reference"]) == expected
    occurrences = json.loads(document["citation_occurrences"])
    assert {item["cited_reference"] for item in occurrences} == expected
    assert all(body[item["span_start"] : item["span_end"]] == item["matched_text"] for item in occurrences)
    assert {
        selector
        for refs in pq.read_table(out / "passages.parquet", columns=["cited_reference"])["cited_reference"].to_pylist()
        for selector in refs
    } == expected


def test_selected_meeting_and_transcript_paths_reach_the_normal_writer(tmp_path):
    meeting = _table(
        tmp_path / "committee_meetings.parquet",
        [
            {
                "congress": "119",
                "chamber": "house",
                "event_id": "42",
                "title": "A hearing on 5 U.S.C. § 552.",
                "meeting_documents": [
                    {"name": "Å report on 42 U.S.C. § 1983.", "description": "Public Law 117-58"},
                    {"name": "Å report on 42 U.S.C. § 1983.", "description": None},
                ],
                "videos": [
                    {"name": "Legislative hearing on H.R. 7269.", "url": "https://example.test/15-usc-77a"},
                    {"name": "Previous hearing on H.R. 277 of the 118th Congress.", "url": None},
                ],
                "witnesses": [{"name": "5 U.S.C. § 551"}],
            }
        ],
    )
    transcript = _table(
        tmp_path / "hearing_transcripts.parquet",
        [
            {
                "package_id": "CHRG-119hhrg42",
                "last_modified": "2026-12-01T00:00:00Z",
                "body_version_id": "one",
                "title": "Printed discussion of 18 U.S.C. § 1001",
                "body_text": "The witness quoted \x0018 U.S.C. § 2071.",
            },
            {
                "package_id": "CHRG-119hhrg42",
                "last_modified": "2026-12-01T00:00:00Z",
                "body_version_id": "two",
                "title": "Printed discussion of 18 U.S.C. § 1001",
                "body_text": "The witness quoted \x0018 U.S.C. § 2071.",
            },
        ],
    )
    out = tmp_path / "out"
    assert (
        main(
            [
                "--selected-table",
                meeting,
                "--selected-table",
                transcript,
                "--output-dir",
                str(out),
                "--no-refspec-act-names",
                "--workers",
                "1",
            ]
        )
        == 0
    )
    rows = _documents(out)
    assert len(rows) == len({row["member_key"] for row in rows}) == 10
    assert sum(row["source_field_path"] == "body_text" for row in rows) == 2
    assert {row["source_role"] for row in rows} == {
        "meeting_title",
        "meeting_document_description",
        "meeting_document_name",
        "meeting_video_title",
        "transcript_title",
        "printed_transcript",
    }
    cite_passages = {
        (row["member_key"], row["source_field"]): row["cited_reference"]
        for row in pq.read_table(out / "passages.parquet").to_pylist()
    }
    for row in rows:
        (occurrence,) = json.loads(row["citation_occurrences"])
        start, end = occurrence["span_start"], occurrence["span_end"]
        body = row["body"]
        assert body[start:end] == occurrence["matched_text"]
        assert occurrence["text_sha256"] == hashlib.sha256(body.encode()).hexdigest()
        assert occurrence["source_field"] == "body"
        assert occurrence["cited_reference"] in cite_passages[row["member_key"], "body"]
        assert occurrence["source_record_id"] == row["source_record_id"]
        target = parse_qs(urlsplit(occurrence["source_record_href"]).query)
        assert target["mark"] == [f"{start}-{end}"]
        assert target["mt"] == [occurrence["matched_text"]]
        assert target["markSha256"] == [occurrence["text_sha256"]]
        assert target["markField"] == [row["source_field_path"]]
    videos = {
        row["source_field_path"]: row["cited_reference"] for row in rows if row["source_role"] == "meeting_video_title"
    }
    assert videos == {
        "videos[0].name": ["bill_number:119-hr-7269"],
        "videos[1].name": ["bill_number:118-hr-277"],
    }
    assert {row["title"] for row in rows if row["source_role"] == "printed_transcript"} == {
        "GovInfo transcript CHRG-119hhrg42",
    }
    meetings = [row for row in rows if row["source_role"] == "meeting_document_name"]
    assert {row["source_field_path"] for row in meetings} == {"meeting_documents[0].name", "meeting_documents[1].name"}
    assert len({row["source_record_id"] for row in meetings}) == 1


def test_selected_publication_guard_and_rendition_choices(tmp_path):
    docket = _table(
        tmp_path / "docket_attributes.parquet",
        [
            {
                "docket_id": "ref",
                "field2": "Related purpose is defined at 5 U.S.C. § 552.",
                "display_properties": [{"name": "field2", "label": "Purpose"}],
            },
            {
                "docket_id": "status",
                "field2": "Status value citing 5 U.S.C. § 552.",
                "display_properties": [{"name": "field2", "label": "Status"}],
            },
        ],
    )
    release = _table(
        tmp_path / "press_releases.parquet",
        [
            {
                "release_id": "news",
                "description": "<p>Equivalent 18 U.S.C. § 1001.</p>",
                "description_text": "Equivalent 18 U.S.C. § 1001.",
            },
            {
                "release_id": "news-fallback",
                "description": "<p>30 <em>U.S.C.</em> § 101.</p><template>5 U.S.C. § 551</template>",
            },
        ],
    )
    filing = _table(
        tmp_path / "fcc_filings.parquet",
        [
            {
                "id_submission": "comment",
                "submission_type": "COMMENT",
                "express_comment": True,
                "text_data": "Comment about 5 U.S.C. § 552.",
                "proceedings": [],
            },
            {
                "id_submission": "notice",
                "submission_type": "NOTICE OF EXPARTE",
                "express_comment": False,
                "text_data": "Notice about 5 U.S.C. § 552.",
                "proceedings": [
                    {
                        "description": "Implementing 42 U.S.C. § 1983.",
                        "description_display": "Implementing 42 U.S.C. § 1983.",
                    }
                ],
            },
        ],
    )
    out = tmp_path / "out"
    assert (
        main(
            [
                "--selected-table",
                docket,
                "--selected-table",
                release,
                "--selected-table",
                filing,
                "--output-dir",
                str(out),
                "--no-refspec-act-names",
            ]
        )
        == 0
    )
    rows = _documents(out)
    assert {(row["source_table"], row["source_field_path"]) for row in rows} == {
        ("docket_attributes", "field2"),
        ("press_releases", "description"),
        ("press_releases", "description_text"),
        ("fcc_filings", "text_data"),
        ("fcc_filings", "proceedings[0].description"),
    }
    for row in rows:
        assert len(json.loads(row["citation_occurrences"])) == 1
    rendered = next(row for row in rows if row["source_role"] == "rendered_html")
    assert rendered["body"] == "30 U.S.C. § 101."
    assert "source_record_href" not in json.loads(rendered["citation_occurrences"])[0]


def test_selected_senate_cells_require_a_publisher_prose_header(tmp_path):
    common = {
        "package_id": "GPO-CDOC-119sdoc3",
        "file_name": "GPO-CDOC-119sdoc3-1.pdf",
        "page": 40,
        "table_ordinal": 0,
        "body_version_id": "page-text-digest",
        "column_headers": ["DESCRIPTION", "AMOUNT ($)"],
        "cells": ["Prose about 5 U.S.C. § 552.", "Unverified money-column text 42 U.S.C. § 1983."],
        "amounts": [[], [{"amount": 1, "text": "Unverified money spelling 18 U.S.C. § 1001."}]],
    }
    senate = _table(
        tmp_path / "senate_expenditures.parquet",
        [
            dict(common, row_ordinal=1, row_kind="entry", cells_ruled=True),
            dict(common, row_ordinal=2, row_kind="entry", cells_ruled=False),
            dict(common, row_ordinal=3, row_kind="total", cells_ruled=True),
        ],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", senate, "--output-dir", str(out), "--no-refspec-act-names"]) == 0
    (row,) = _documents(out)
    assert row["source_field_path"] == "cells[0]"
    assert row["cited_reference"] == ["usc_section:5-552"]
    assert json.loads(row["source_record_id"])["row_ordinal"] == 1


def test_legacy_source_ids_survive_selected_input_extension(tmp_path):
    hearing = _table(
        tmp_path / "hearing_transcripts.parquet",
        [
            {
                "package_id": "CHRG-119shrg42",
                "congress": "119",
                "last_modified": "2026-11-30T00:00:00Z",
                "body_version_id": "example",
                "title": "Hearing on 18 U.S.C. § 1001.",
                "body_text": "The witness named 5 U.S.C. § 552 and H.R. 2345.",
            }
        ],
    )
    old = tmp_path / "old"
    combined = tmp_path / "combined"
    legacy = ["--hearing-transcripts", str(tmp_path / "hearing_transcripts.parquet"), "--no-refspec-act-names"]
    assert main([*legacy, "--output-dir", str(old)]) == 0
    assert main([*legacy, "--selected-table", hearing, "--output-dir", str(combined)]) == 0
    (old_row,) = _documents(old)
    new = _documents(combined)
    assert len(new) == 2
    body = next(row for row in new if row["member_key"] == old_row["member_key"])
    assert body["source_id"] == old_row["source_id"]
    assert body["body"] == old_row["body"]
    assert body["cited_reference"] == old_row["cited_reference"] == ["usc_section:5-552"]
    assert json.loads(body["citation_occurrences"])[0]["source_field_path"] == "body_text"
    title = next(row for row in new if row["source_field_path"] == "title")
    assert title["cited_reference"] == ["usc_section:18-1001"]


def test_annual_us_code_adds_outer_editorial_notes_and_credits_once(tmp_path):
    sections = _table(
        tmp_path / "uscode_edition_sections.parquet",
        [
            {
                "observation_id": "known-observation",
                "edition_id": "known-edition",
                "source_kind": "annual",
                "body_text": "Statute mentions 5 U.S.C. § 552.",
                "source_observation_json": json.dumps(
                    {
                        "fields": [
                            {"name": "statute", "depth": 0, "text": "Statute mentions 5 U.S.C. § 552."},
                            {"name": "notes", "depth": 0, "text": "Effective from Public Law 117-58."},
                            {"name": "effectivedate-note", "depth": 1, "text": "Effective from Public Law 117-58."},
                            {"name": "sourcecredit", "depth": 0, "text": "Pub. L. 89–615, 80 Stat. 866."},
                        ],
                    }
                ),
            }
        ],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", sections, "--output-dir", str(out), "--no-refspec-act-names"]) == 0
    fields = {row["source_field_path"]: row for row in _documents(out)}
    assert set(fields) == {
        "body_text",
        "source_observation_json.fields[1].text",
        "source_observation_json.fields[3].text",
    }
    notes = fields["source_observation_json.fields[1].text"]
    assert notes["source_role"] == "uscode_editorial_notes"
    assert notes["cited_reference"] == ["public_law:117-public-58"]
    credits = fields["source_observation_json.fields[3].text"]
    assert credits["source_role"] == "uscode_source_credit"
    assert credits["cited_reference"] == ["public_law:89-public-615", "statutes_at_large:80-866"]
    assert json.loads(credits["source_record_id"])["edition_id"] == "known-edition"
    occurrence = json.loads(credits["citation_occurrences"])[0]
    where = parse_qs(urlsplit(occurrence["source_record_href"]).query)["where"]
    assert json.loads(where[0]) == [{"column": "observation_id", "value": "known-observation"}]


def test_selected_html_links_use_original_offsets_with_rendered_engine_evidence(tmp_path):
    original = "<p>Intro &amp; authority <strong>5 U.S.C. § 552</strong>.</p>"
    source = _table(
        tmp_path / "bill_publisher_summaries.parquet",
        [
            {
                "bill_id": "119-hr-1",
                "summary_version_code": "00",
                "action_date": "2025-01-03",
                "update_date": "2025-01-04T00:00:00Z",
                "summary_html": original,
            }
        ],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", source, "--output-dir", str(out), "--no-refspec-act-names"]) == 0
    (row,) = _documents(out)
    (occurrence,) = json.loads(row["citation_occurrences"])
    quote = "5 U.S.C. § 552"
    engine_start = row["body"].index(quote)
    raw_start = original.index(quote)
    assert engine_start != raw_start
    assert occurrence["span_start"] == engine_start
    assert occurrence["span_end"] == engine_start + len(quote)
    assert occurrence["text_sha256"] == hashlib.sha256(row["body"].encode()).hexdigest()
    link = parse_qs(urlsplit(occurrence["source_record_href"]).query)
    assert link["mark"] == [f"{raw_start}-{raw_start + len(quote)}"]
    assert link["mt"] == [quote]
    assert link["markSha256"] == [hashlib.sha256(original.encode()).hexdigest()]

def test_selected_cbo_snapshots_keep_separate_distributions_with_the_same_series(tmp_path):
    shared = {
        "dataset": "revenue_detail",
        "vintage": "2026-02",
        "file_type": "annual_cy",
        "title": "Revenue Projections by Category",
    }
    sources = ["data/annual_cy_2026-02.csv", "data/annual_cy_iit_2026-02.csv"]
    selection = _table(
        tmp_path / "cbo_data_snapshots.parquet",
        [{**shared, "source_file": source} for source in sources],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", selection, "--output-dir", str(out), "--workers", "1"]) == 0
    records = _documents(out)
    assert len({row["member_key"] for row in records}) == 2
    assert [json.loads(row["source_record_id"])["source_file"] for row in records] == sources
    for row, source in zip(records, sources, strict=True):
        params = parse_qs(urlsplit(row["source_url"]).query)
        where = {v["column"]: v["value"] for v in json.loads(params["where"][0])}
        assert where["source_file"] == source


def test_selected_oira_links_duplicate_titles_to_the_exact_member_and_row(tmp_path):
    shared = {"rin": "Unknown", "received_date": "1982-12-28", "source_sha256": "sha256:xml"}
    title = "Rule citing 5 U.S.C. § 552"
    member = tmp_path / "oira_reviews.parquet"
    selection = _table(
        member,
        [
            {**shared, "title": None},
            {**shared, "title": title},
            {**shared, "title": "Rule citing 18 U.S.C. § 1001"},
            {**shared, "title": title},
        ],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", selection, "--output-dir", str(out), "--workers", "1"]) == 0
    member_sha256 = hashlib.sha256(member.read_bytes()).hexdigest()
    rows = _documents(out)
    assert len({row["member_key"] for row in rows}) == 3
    for ordinal, row in enumerate(rows, 1):
        assert json.loads(row["source_record_id"]) == {
            "member_sha256": member_sha256,
            "row_ordinal": ordinal,
        }
        (occurrence,) = json.loads(row["citation_occurrences"])
        params = parse_qs(urlsplit(occurrence["source_record_href"]).query)
        assert params["memberSha256"] == [member_sha256]
        assert params["row"] == [str(ordinal)]
        assert params["markField"] == ["title"]
        assert params["markSha256"] == [hashlib.sha256(row["body"].encode()).hexdigest()]
        assert "where" not in params


def test_selected_administration_policy_titles_use_the_source_stated_congress(tmp_path):
    selection = _table(
        tmp_path / "administration_policy_statements.parquet",
        [
            {"statement_id": "context", "congress": 99, "document_title": "H.R. 1344 - Restoration"},
            {"statement_id": "explicit", "congress": None, "document_title": "H.R. 91 of the 118th Congress"},
            {"statement_id": "conflict", "congress": 119, "document_title": "H.R. 91 of the 118th Congress"},
            {"statement_id": "no_context", "congress": None, "document_title": "H.R. 1344 - Restoration"},
            {"statement_id": "invalid", "congress": 201, "document_title": "H.R. 1344 - Restoration"},
        ],
    )
    out = tmp_path / "out"
    assert main(["--selected-table", selection, "--output-dir", str(out), "--workers", "1"]) == 0
    outputs = {json.loads(row["source_record_id"])["statement_id"]: row for row in _documents(out)}
    assert {name: row["cited_reference"] for name, row in outputs.items()} == {
        "context": ["bill_number:99-hr-1344"],
        "explicit": ["bill_number:118-hr-91"],
        "conflict": ["bill_number:118-hr-91"],
        "no_context": [],
        "invalid": [],
    }
    (occurrence,) = json.loads(outputs["context"]["citation_occurrences"])
    assert (occurrence["matched_text"], occurrence["span_start"], occurrence["span_end"]) == ("H.R. 1344", 0, 9)
    params = parse_qs(urlsplit(occurrence["source_record_href"]).query)
    assert params["markField"] == ["document_title"]
    assert params["mark"] == ["0-9"]
