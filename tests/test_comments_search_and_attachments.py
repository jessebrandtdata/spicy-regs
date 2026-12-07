"""Tests for Wave 2D Part A (immutable ``comments_search`` shards) and Part B (``comment_attachment_passages``)."""

from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import time
import tracemalloc
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms import build_comment_attachment_passages as att_mod
from spicy_regs.transforms import build_comments_search as cs_mod
from spicy_regs.transforms.search_hygiene import collapse_duplicate_paragraphs


def _write_comments_parquet(path: Path, rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def _sample_comments_rows() -> list[dict[str, Any]]:
    return [
        {
            "comment_id": "EPA-HQ-OAR-2024-0001-0002",
            "docket_id": "EPA-HQ-OAR-2024-0001",
            "comment_on_document_id": "EPA-HQ-OAR-2024-0001-0001",
            "agency_code": "EPA",
            "title": "Comment from Clean Air Coalition",
            "comment": "I&#39;m writing about &quot;emissions&quot;.<br/><br/>See 40 CFR 60.1.",
            "comment_text": None,
            "organization": "Clean Air Coalition",
            "document_type": "Public Submission",
            "subtype": "Public Comment",
            "posted_date": "2024-06-15T04:00:00Z",
            "receive_date": "2024-06-14T04:00:00Z",
            "modify_date": "2024-06-16T01:00:00Z",
            "duplicate_comments": 5,
            "attachments": [
                {
                    "title": "Technical Appendix",
                    "formats": [{"url": "https://downloads.regulations.gov/EPA-2/a1.pdf", "format": "pdf", "size": 1024}],
                    "restrict_reason": None,
                    "restrict_reason_type": None,
                }
            ],
            "text_content": "Technical analysis under 40 CFR 60.1 and 42 U.S.C. § 7411.",
            "text_extraction_status": "derived",
            "pdf_extraction_results_json": '{"tool":"pypdf"}',
        },
        {
            "comment_id": "EPA-HQ-OAR-2024-0001-0001",
            "docket_id": "EPA-HQ-OAR-2024-0001",
            "comment_on_document_id": None,
            "agency_code": "EPA",
            "title": "Earlier EPA Comment",
            "comment": "<p>Raw HTML ignored when comment_text present</p>",
            "comment_text": "Pre-decoded plain text comment.",
            "organization": None,
            "document_type": "Public Submission",
            "subtype": None,
            "posted_date": None,
            "receive_date": "2024-06-10T04:00:00Z",
            "modify_date": "2024-06-11T00:00:00Z",
            "duplicate_comments": 1,
            "attachments": [],
            "text_content": None,
            "text_extraction_status": None,
            "pdf_extraction_results_json": None,
        },
        {
            "comment_id": "FDA-2024-N-0100-0010",
            "docket_id": "FDA-2024-N-0100",
            "comment_on_document_id": "FDA-2024-N-0100-0001",
            "agency_code": "FDA",
            "title": "Tobacco Retailer Comment",
            "comment": "We&#39;re a small retailer.<br/>Thank you.",
            "comment_text": None,
            "organization": "Main Street Retailers",
            "document_type": "Public Submission",
            "subtype": "Comment",
            "posted_date": "2024-05-01T04:00:00Z",
            "receive_date": None,
            "modify_date": "2024-05-02T00:00:00Z",
            "duplicate_comments": 1,
            "attachments": [],
            "text_content": None,
            "text_extraction_status": None,
            "pdf_extraction_results_json": None,
        },
        {
            "comment_id": "CMS-2024-0050-0007",
            "docket_id": "CMS-2024-0050",
            "comment_on_document_id": "CMS-2024-0050-0001",
            "agency_code": "CMS",
            "title": "Hospital Association Letter",
            "comment": "See attached file(s)",
            "comment_text": "See attached file(s)",
            "organization": "State Hospital Assoc",
            "document_type": "Public Submission",
            "subtype": "Public Comment",
            "posted_date": "2024-07-20T04:00:00Z",
            "receive_date": None,
            "modify_date": "2024-07-21T00:00:00Z",
            "duplicate_comments": 12,
            "attachments": [
                {
                    "title": "Medicare Reimbursement Comments",
                    "formats": [
                        {"url": "https://downloads.regulations.gov/CMS-7/a1.docx", "format": "docx", "size": 4096},
                        {"url": "https://downloads.regulations.gov/CMS-7/a1.pdf", "format": "pdf", "size": 8192},
                    ],
                    "restrict_reason": None,
                    "restrict_reason_type": None,
                }
            ],
            "text_content": "Pursuant to 42 U.S.C. § 1395, CMS should revise outpatient payment rates.",
            "text_extraction_status": "ok",
            "pdf_extraction_results_json": "",
        },
    ]


def test_comments_search_sharding_schema_decoding_and_glob_conservation(tmp_path: Path) -> None:
    rows = _sample_comments_rows()
    src = _write_comments_parquet(tmp_path / "comments.parquet", rows)
    out = tmp_path / "search-shards" / "comments_search"

    result = cs_mod.build_comments_search(src, out, release_id="test-comments-v1")

    assert result.total_rows == len(rows) == 4
    assert result.agency_count == 3
    assert set(result.agencies) == {"CMS", "EPA", "FDA"}
    assert sum(entry["rows"] for entry in result.agencies.values()) == len(rows)

    # Verify manifest.json and dataset.json contracts.
    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    dataset = json.loads(result.dataset_manifest_path.read_text(encoding="utf-8"))
    assert manifest["total_rows"] == 4
    assert manifest["agency_count"] == 3
    assert dataset["text_storage"] == "source"
    assert dataset["input"]["parquet"] == "r2://spicy-regs/search-shards/comments_search/agency_code=*/part-*.parquet"
    assert dataset["input_options"] == {"hive_partitioning": False}
    assert "union_by_name" not in dataset["input_options"]

    # Every shard has exact COMMENTS_SEARCH_SCHEMA, omits bloat columns, and keeps physical agency_code.
    for agency, entry in result.agencies.items():
        shard_path = out / entry["relative_path"]
        assert shard_path.is_file()
        assert shard_path.name == f"part-{entry['sha256'][:12]}.parquet"
        assert entry["key"] == f"search-shards/comments_search/agency_code={agency}/part-{entry['sha256'][:12]}.parquet"
        table = pq.ParquetFile(shard_path).read()
        assert table.schema.equals(cs_mod.COMMENTS_SEARCH_SCHEMA)
        for omitted in ("comment", "text_content", "attachments", "pdf_extraction_results_json"):
            assert omitted not in table.schema.names
        for row in table.to_pylist():
            assert row["agency_code"] == [agency]

    # Verify DuckDB plain glob read without union_by_name or hive_partitioning (SereneDB fast path).
    glob_pattern = str(out / "agency_code=*" / "part-*.parquet")
    with duckdb.connect() as con:
        all_rows = con.execute(
            f"SELECT * FROM read_parquet('{glob_pattern}', hive_partitioning=false)"
        ).to_arrow_table().to_pylist()
    assert len(all_rows) == 4
    by_id = {row["comment_id"]: row for row in all_rows}

    # Verify HTML decoding fallback when comment_text is NULL and preservation when non-NULL.
    epa2 = by_id["EPA-HQ-OAR-2024-0001-0002"]
    assert epa2["comment_text"] == 'I\'m writing about "emissions".\n\nSee 40 CFR 60.1.'
    assert epa2["has_attachments"] == ["true"]
    assert epa2["posted_date"] == date(2024, 6, 15)
    assert epa2["identifiers"] == [
        "EPA-HQ-OAR-2024-0001-0002",
        "EPA-HQ-OAR-2024-0001",
        "EPA-HQ-OAR-2024-0001-0001",
    ]
    assert epa2["source_url"] == "https://www.regulations.gov/comment/EPA-HQ-OAR-2024-0001-0002"

    epa1 = by_id["EPA-HQ-OAR-2024-0001-0001"]
    assert epa1["comment_text"] == "Pre-decoded plain text comment."
    assert epa1["has_attachments"] == ["false"]
    assert epa1["posted_date"] == date(2024, 6, 10)  # receive_date fallback

    fda = by_id["FDA-2024-N-0100-0010"]
    assert fda["comment_text"] == "We're a small retailer.\nThank you."
    assert fda["has_attachments"] == ["false"]

    # Verify deterministic per-agency row ordering: (docket_id, posted_date, comment_id).
    epa_table = pq.ParquetFile(out / result.agencies["EPA"]["relative_path"]).read().to_pylist()
    assert [r["comment_id"] for r in epa_table] == [
        "EPA-HQ-OAR-2024-0001-0001",
        "EPA-HQ-OAR-2024-0001-0002",
    ]


def test_comments_search_immutable_shard_swap_and_unchanged_agency_delta_preservation(tmp_path: Path) -> None:
    """Exit Gate #3: 1 modified EPA row -> 1 upload, 1 delete, 2 untouched agencies (FDA/CMS)."""
    rows_v1 = _sample_comments_rows()
    src_v1 = _write_comments_parquet(tmp_path / "comments_v1.parquet", rows_v1)
    out = tmp_path / "comments_search_out"

    res1 = cs_mod.build_comments_search(src_v1, out)
    assert len(res1.swap_plan.uploads) == 3
    assert len(res1.swap_plan.deletes) == 0
    assert len(res1.swap_plan.unchanged_agencies) == 0
    old_epa_key = res1.agencies["EPA"]["key"]
    old_epa_rel = res1.agencies["EPA"]["relative_path"]
    old_fda_rel = res1.agencies["FDA"]["relative_path"]
    old_cms_rel = res1.agencies["CMS"]["relative_path"]

    # Modify ONLY 1 row in EPA; leave FDA and CMS byte-for-byte unchanged.
    rows_v2 = [dict(r) for r in rows_v1]
    rows_v2[0]["comment"] = "Updated EPA comment text referencing 40 CFR 60.1 and 42 U.S.C. 7411."
    rows_v2[0]["modify_date"] = "2024-06-18T12:00:00Z"
    src_v2 = _write_comments_parquet(tmp_path / "comments_v2.parquet", rows_v2)

    res2 = cs_mod.build_comments_search(src_v2, out)

    assert len(res2.swap_plan.uploads) == 1
    assert len(res2.swap_plan.deletes) == 1
    assert res2.swap_plan.uploads[0].agency_code == "EPA"
    assert res2.swap_plan.uploads[0].cache_control == cs_mod.IMMUTABLE_CACHE_CONTROL
    assert res2.swap_plan.deletes == (old_epa_key,)
    assert res2.swap_plan.unchanged_agencies == ("CMS", "FDA")
    assert res2.swap_plan.changed_agencies == ("EPA",)
    assert res2.swap_plan.removed_agencies == ()

    # Untouched agencies keep exact prior filenames; EPA gets a fresh content-addressed filename.
    assert res2.agencies["FDA"]["relative_path"] == old_fda_rel
    assert res2.agencies["CMS"]["relative_path"] == old_cms_rel
    assert res2.agencies["EPA"]["relative_path"] != old_epa_rel
    assert not (out / old_epa_rel).exists()
    assert (out / res2.agencies["EPA"]["relative_path"]).is_file()
    assert len(list((out / "agency_code=EPA").glob("part-*.parquet"))) == 1
    assert sum(entry["rows"] for entry in res2.agencies.values()) == res2.total_rows == len(rows_v2)

    # Verify 3-step R2 swap ordering: upload new shard -> upload manifest/dataset -> delete old shard.
    events: list[tuple[str, str, str | None]] = []

    class _FakeR2Client:
        def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs: dict[str, Any]) -> None:
            del filename, bucket
            events.append(("upload", key, ExtraArgs.get("CacheControl")))

        def delete_object(self, Bucket: str, Key: str) -> None:
            del Bucket
            events.append(("delete", Key, None))

    counts = cs_mod.apply_shard_swap_to_r2(
        res2.swap_plan,
        client=_FakeR2Client(),
        bucket="spicy-regs",
        manifest_path=res2.manifest_path,
        dataset_manifest_path=res2.dataset_manifest_path,
        remote_prefix=cs_mod.DEFAULT_REMOTE_PREFIX,
    )
    assert counts == {"uploaded": 1, "deleted": 1, "unchanged": 2}
    assert events == [
        ("upload", res2.agencies["EPA"]["key"], cs_mod.IMMUTABLE_CACHE_CONTROL),
        ("upload", "search-shards/comments_search/manifest.json", cs_mod.CONTROL_CACHE_CONTROL),
        ("upload", "search-shards/comments_search/dataset.json", cs_mod.CONTROL_CACHE_CONTROL),
        ("delete", old_epa_key, None),
    ]


def test_comments_search_reads_hive_agency_directory_and_handles_cli_override(tmp_path: Path) -> None:
    rows = _sample_comments_rows()
    hive_root = tmp_path / "comments" / "agency"
    for agency in ("CMS", "EPA", "FDA"):
        agency_rows = [{k: v for k, v in r.items() if k != "agency_code"} for r in rows if r["agency_code"] == agency]
        _write_comments_parquet(hive_root / f"agency_code={agency}" / "part-0.parquet", agency_rows)

    out = tmp_path / "out_hive"
    rc = cs_mod.main(["--source", str(hive_root), "--output-dir", str(out), "--text-storage", "auto"])
    assert rc == 0
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    dataset = json.loads((out / "dataset.json").read_text(encoding="utf-8"))
    assert manifest["total_rows"] == 4
    assert set(manifest["agencies"]) == {"CMS", "EPA", "FDA"}
    assert dataset["text_storage"] == "auto"


def test_comment_attachment_passages_sidecar_citations_provenance_and_reuse(tmp_path: Path) -> None:
    rows = _sample_comments_rows()
    # Leave comment title NULL on CMS so attachment sidecar title fallback is exercised.
    rows[3]["title"] = None
    src = _write_comments_parquet(tmp_path / "comments.parquet", rows)

    sidecar = _write_comments_parquet(
        tmp_path / "comment_attachments.parquet",
        [
            {
                "comment_id": "CMS-2024-0050-0007",
                "modify_date": "2024-07-21T00:00:00Z",
                "attachment_index": 0,
                "title": "Hospital Association Sidecar Attachment Title",
                "formats": [
                    {"url": "https://downloads.regulations.gov/CMS-7/a1.docx", "format": "DOCX", "size": 4096},
                    {"url": "https://downloads.regulations.gov/CMS-7/a1.pdf", "format": "PDF", "size": 8192},
                ],
                "restrict_reason": None,
                "restrict_reason_type": None,
            }
        ],
    )

    out = tmp_path / "attachment_passages"
    res1 = att_mod.build_comment_attachment_passages(
        src,
        out,
        comment_attachments_path=sidecar,
        use_refspec_act_names=False,
        workers=1,
    )

    # Only EPA-0002 and CMS-0007 have non-empty text_content (2 comments, 2 agencies).
    assert res1.comment_count == 2
    assert res1.agency_count == 2
    assert set(res1.agencies) == {"CMS", "EPA"}
    assert res1.passage_count == 2
    assert res1.reused_comment_count == 0

    dataset = json.loads(res1.dataset_manifest_path.read_text(encoding="utf-8"))
    assert dataset["text_storage"] == "source"
    assert dataset["excerpt_key"] == "source_text_sha256"
    assert dataset["fields"]["source_digests"] == {"text": "source_text_sha256"}
    assert dataset["fields"]["citation_roles"] == {
        "defining": "cited_defining",
        "value": "cited_value",
        "amending": "cited_amending",
        "guard": "cited_guard",
    }

    all_passages: list[dict[str, Any]] = []
    for agency, entry in res1.agencies.items():
        shard = out / entry["relative_path"]
        table = pq.ParquetFile(shard).read()
        assert table.schema.names == att_mod.COMMENT_ATTACHMENT_PASSAGES_SCHEMA.names
        for row in table.to_pylist():
            assert row["source_id"] == "comment_attachment_passages"
            assert row["agency_code"] == [agency]
            assert row["member_key"] == f"{row['comment_id']}#p{row['passage_index']:05d}"
            assert len(row["text"]) <= 2_400
            assert len(row["excerpt"]) <= 400
            expected_sha = hashlib.sha256(row["text"].encode("utf-8")).hexdigest()
            assert row["source_text_sha256"] == expected_sha
            assert row["source_table"] == "comments"
            assert row["source_record_id"] == row["comment_id"]
            assert row["source_field_path"] == "text_content"
            assert row["source_role"] == "guard"
            assert row["citation_versions"] == [res1.policy_digest]
            assert row["cited_guard"] == row["cited_reference"]
            assert row["cited_defining"] == []
            assert row["cited_value"] == []
            assert row["cited_amending"] == []
            occs = json.loads(row["citation_occurrences"])
            assert len(occs) > 0
            for occ in occs:
                assert occ["source_field"] == "text"
                assert occ["text_sha256"] == expected_sha
                assert row["text"][occ["span_start"] : occ["span_end"]] == occ["matched_text"]
                assert occ["source_table"] == "comments"
                assert occ["source_record_id"] == row["comment_id"]
                assert occ["source_field_path"] == "text_content"
                assert occ["source_role"] == "guard"
                assert occ["citation_role"] == "guard"
            all_passages.append(row)

    by_comment = {r["comment_id"]: r for r in all_passages}
    cms = by_comment["CMS-2024-0050-0007"]
    assert cms["title"] == "Hospital Association Sidecar Attachment Title"
    assert cms["attachment_formats"] == ["docx", "pdf"]
    assert cms["extraction_status"] == ["ok"]
    assert "usc_section:42-1395" in cms["cited_reference"]

    epa = by_comment["EPA-HQ-OAR-2024-0001-0002"]
    assert {"cfr_section:40-60.1", "usc_section:42-7411"} <= set(epa["cited_reference"])
    assert epa["attachment_formats"] == ["pdf"]
    assert epa["extraction_status"] == ["derived"]

    # Re-run unchanged -> selective passage reuse fires and 0 shards are re-uploaded.
    res2 = att_mod.build_comment_attachment_passages(
        src,
        out,
        comment_attachments_path=sidecar,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res2.reused_comment_count == 2
    assert res2.reused_passage_count == 2
    assert res2.swap_plan.uploads == ()
    assert res2.swap_plan.deletes == ()
    assert res2.swap_plan.unchanged_agencies == ("CMS", "EPA")


def test_monster_attachment_20mib_mass_mail_stress_gate(tmp_path: Path) -> None:
    """Exit Gate #2: 20 MiB single-row comment with 5,000 repeated blocks + 3 unique cited paragraphs."""
    # Construct a ~4.2 KiB form-letter block so 5,000 repetitions exceed 20 MiB (> 20,971,520 bytes).
    form_letter_block = (
        "Dear Maritime Administration Officials: I strongly oppose the proposed deepwater port license "
        "application because of severe environmental, marine habitat, and coastal community impacts. "
        + ("Please protect our coastline and reject this harmful terminal project immediately. " * 52)
    ).strip()
    assert len(form_letter_block.encode("utf-8")) > 4_195

    unique_1 = (
        "Unique Technical Exhibit 1: Under 42 U.S.C. § 1395, statutory healthcare financing provisions "
        "illustrate strict federal compliance requirements for public benefit programs."
    )
    unique_2 = (
        "Unique Technical Exhibit 2: Stationary source emission controls under 40 CFR 60.1 require "
        "continuous monitoring and documented baseline verification prior to licensing."
    )
    unique_3 = (
        "Unique Technical Exhibit 3: Coastal resiliency review must evaluate cumulative marine impacts "
        "across all nineteen submitted PDF attachments without silent truncation."
    )

    monster_text = "\n\n".join([unique_1, *([form_letter_block] * 5_000), unique_2, unique_3])
    raw_bytes = monster_text.encode("utf-8")
    assert len(raw_bytes) >= 20 * 1024 * 1024
    expected_raw_sha = hashlib.sha256(raw_bytes).hexdigest()

    src = _write_comments_parquet(
        tmp_path / "monster_comments.parquet",
        [
            {
                "comment_id": "MARAD-2019-0011-0156",
                "docket_id": "MARAD-2019-0011",
                "comment_on_document_id": "MARAD-2019-0011-0001",
                "agency_code": "MARAD",
                "title": "Friends of the Earth 35,046 Mass-Mail Submission",
                "text_content": monster_text,
                "text_extraction_status": "derived",
                "posted_date": "2019-09-10T04:00:00Z",
                "modify_date": "2019-09-12T00:00:00Z",
            }
        ],
    )
    out = tmp_path / "monster_passages"

    tracemalloc.start()
    started = time.perf_counter()
    result = att_mod.build_comment_attachment_passages(
        src,
        out,
        use_refspec_act_names=False,
        workers=1,
    )
    elapsed = time.perf_counter() - started
    _current_mem, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert elapsed < 2.0, f"Monster attachment took {elapsed:.3f}s (limit < 2.0s)"
    assert peak_mem < 256 * 1024 * 1024, f"Peak traced memory {peak_mem / 1024**2:.1f} MiB exceeded 256 MiB"
    assert result.comment_count == 1
    assert result.collapsed_duplicate_blocks == 4_999
    assert result.truncated_comment_count == 0

    shard_path = out / result.agencies["MARAD"]["relative_path"]
    rows = pq.ParquetFile(shard_path).read().to_pylist()
    assert len(rows) >= 2
    assert all(len(r["text"]) <= 2_400 for r in rows)
    assert all(len(r["text"].encode("utf-8")) < 16 * 1024 * 1024 for r in rows)
    assert all(r["collapsed_duplicate_blocks"] == 4_999 for r in rows)
    assert all(r["raw_text_sha256"] == expected_raw_sha for r in rows)
    assert all(r["passages_truncated"] is False for r in rows)

    found_refs: set[str] = set()
    for row in rows:
        expected_sha = hashlib.sha256(row["text"].encode("utf-8")).hexdigest()
        assert row["source_text_sha256"] == expected_sha
        found_refs.update(row["cited_reference"])
        for occ in json.loads(row["citation_occurrences"]):
            assert occ["text_sha256"] == expected_sha
            assert row["text"][occ["span_start"] : occ["span_end"]] == occ["matched_text"]

    assert {"usc_section:42-1395", "cfr_section:40-60.1"} <= found_refs


def test_attachment_passages_truncation_cap_and_whitespace_variant_dedup(tmp_path: Path) -> None:
    # Verify whitespace-variant duplicates collapse while preserving first occurrence verbatim.
    block_a = "First unique paragraph with substantial boilerplate regulatory content exceeding eighty characters in length."
    block_b = "First   unique\nparagraph with   substantial boilerplate regulatory content exceeding eighty characters in length."
    collapsed = collapse_duplicate_paragraphs(f"{block_a}\n\n{block_b}", force=True)
    assert collapsed.collapsed_duplicate_blocks == 1
    assert collapsed.text == block_a

    # Verify hard passage cap flags passages_truncated=True cleanly.
    unique_paras = [
        f"Paragraph {i:04d}: " + (f"Distinct technical narrative segment number {i} " * 8)
        for i in range(40)
    ]
    src = _write_comments_parquet(
        tmp_path / "capped.parquet",
        [
            {
                "comment_id": "EPA-2025-CAP-0001",
                "docket_id": "EPA-2025-CAP",
                "agency_code": "EPA",
                "title": "Large Unique Technical Report",
                "text_content": "\n\n".join(unique_paras),
                "text_extraction_status": "ok",
                "posted_date": "2025-02-01",
                "modify_date": "2025-02-02",
            }
        ],
    )
    res = att_mod.build_comment_attachment_passages(
        src,
        tmp_path / "capped_out",
        passage_max_chars=500,
        passage_overlap=50,
        max_passages_per_comment=5,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res.truncated_comment_count == 1
    assert res.passage_count == 5
    rows = pq.ParquetFile(tmp_path / "capped_out" / res.agencies["EPA"]["relative_path"]).read().to_pylist()
    assert len(rows) == 5
    assert all(r["passages_truncated"] is True for r in rows)


def test_attachment_passages_multi_agency_staging_path(tmp_path: Path) -> None:
    """Exercise the >4 agency bounded staging path and verify unchanged-agency delta preservation."""
    agencies = ("CMS", "DOT", "EPA", "FDA", "SEC")
    rows = [
        {
            "comment_id": f"{ag}-2025-0001-0001",
            "docket_id": f"{ag}-2025-0001",
            "agency_code": ag,
            "title": f"{ag} Attachment Comment",
            "text_content": f"Agency {ag} submission citing 42 U.S.C. § 1395 and 40 CFR 60.1.",
            "text_extraction_status": "derived",
            "posted_date": "2025-03-01",
            "modify_date": "2025-03-02",
        }
        for ag in agencies
    ]
    src = _write_comments_parquet(tmp_path / "multi_agency_comments.parquet", rows)
    out = tmp_path / "multi_agency_passages"

    res1 = att_mod.build_comment_attachment_passages(src, out, use_refspec_act_names=False, workers=1)
    assert res1.agency_count == 5
    assert res1.comment_count == 5
    assert res1.passage_count == 5
    assert len(res1.swap_plan.uploads) == 5

    # Mutate ONLY EPA; verify 4 untouched agencies reuse prior passages with 0 uploads/deletes.
    rows_v2 = [dict(r) for r in rows]
    rows_v2[2]["text_content"] = "Updated EPA attachment text citing 5 U.S.C. § 553."
    src_v2 = _write_comments_parquet(tmp_path / "multi_agency_comments_v2.parquet", rows_v2)

    res2 = att_mod.build_comment_attachment_passages(src_v2, out, use_refspec_act_names=False, workers=1)
    assert res2.reused_comment_count == 4
    assert res2.reused_passage_count == 4
    assert [u.agency_code for u in res2.swap_plan.uploads] == ["EPA"]
    assert res2.swap_plan.deletes == (res1.agencies["EPA"]["key"],)
    assert res2.swap_plan.unchanged_agencies == ("CMS", "DOT", "FDA", "SEC")


def test_comments_search_and_attachments_validate_against_spicyengine_prepared_fields(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Validate emitted schemas and manifests directly against sibling spicyengine prepared_fields when present."""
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
    se_prepared_fields = importlib.import_module("spicyengine.prepared_fields")
    se_citations = importlib.import_module("spicyengine.search.citations")

    src = _write_comments_parquet(tmp_path / "comments.parquet", _sample_comments_rows())
    cs_res = cs_mod.build_comments_search(src, tmp_path / "cs_out", release_id="cs-v1")
    att_res = att_mod.build_comment_attachment_passages(
        src, tmp_path / "att_out", release_id="att-v1", use_refspec_act_names=False, workers=1
    )

    with duckdb.connect() as con:
        for res in (cs_res, att_res):
            manifest = json.loads(res.dataset_manifest_path.read_text(encoding="utf-8"))
            first_shard = res.output_dir / next(iter(res.agencies.values()))["relative_path"]
            desc = con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [str(first_shard)]
            ).fetchall()
            columns = {row[0]: row[1] for row in desc}
            descriptors = se_prepared_fields.from_schema(columns, manifest["fields"])
            fields = se_prepared_fields.Fields(
                descriptors,
                cited_reference_coverage=manifest.get("cited_reference_coverage"),
            )
            if "citation_occurrences" in manifest["fields"]:
                rows = pq.ParquetFile(first_shard).read().to_pylist()
                for row in rows:
                    if not row["cited_reference"]:
                        continue
                    se_row = {
                        "id": f"{row['source_id']}:{row['member_key']}",
                        "edition": row["member_key"],
                        "cited_references": row["cited_reference"],
                        "citation_occurrences": row["citation_occurrences"],
                        "__d0": row["source_text_sha256"],
                    }
                    occs, fresh, had_stale = se_citations._read_occurrences_detailed(
                        se_row,
                        set(row["cited_reference"]),
                        fields,
                        "a" * 64,
                        allowed_tiers=frozenset({"guard"}),
                        digest_aliases={"text": "__d0"},
                        require_role_meta=True,
                    )
                    assert not had_stale
                    assert fresh == set(row["cited_reference"])
                    assert len(occs) > 0
                    assert all(o["citation_tier"] == "guard" for o in occs)
                    assert all(o["source_table"] == "comments" for o in occs)


@pytest.mark.parametrize(
    "bad_agency",
    ["EPA/BAD", "../EPA", "EPA BAD", None, "", "   ", "__HIVE_DEFAULT_PARTITION__"],
)
def test_unsafe_agency_code_rejected_in_flat_parquet_and_plan_commit(tmp_path: Path, bad_agency: str | None) -> None:
    rows = [
        {
            "comment_id": "BAD-2025-0001",
            "docket_id": "BAD-2025",
            "agency_code": bad_agency,
            "title": "Unsafe Agency Row",
            "comment": "Body text",
            "text_content": "Attachment citing 42 U.S.C. § 1395.",
            "posted_date": "2025-01-01",
            "modify_date": "2025-01-02",
        }
    ]
    schema = pa.schema(
        [
            pa.field("comment_id", pa.string()),
            pa.field("docket_id", pa.string()),
            pa.field("agency_code", pa.string()),
            pa.field("title", pa.string()),
            pa.field("comment", pa.string()),
            pa.field("text_content", pa.string()),
            pa.field("posted_date", pa.string()),
            pa.field("modify_date", pa.string()),
        ]
    )
    src = tmp_path / "bad_agency.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), src)

    with pytest.raises(ValueError):
        cs_mod.build_comments_search(src, tmp_path / "cs_bad")
    with pytest.raises(ValueError):
        att_mod.build_comment_attachment_passages(src, tmp_path / "att_bad", use_refspec_act_names=False)

    # Also verify plan_and_commit_immutable_shards rejects unsafe agency keys directly.
    dummy_shard = tmp_path / "dummy.parquet"
    dummy_shard.write_bytes(b"PAR1")
    if bad_agency is not None:
        with pytest.raises(ValueError):
            cs_mod.plan_and_commit_immutable_shards(
                collection="comments_search",
                output_dir=tmp_path / "direct_bad",
                remote_prefix="search-shards/comments_search",
                staged_shards={bad_agency: (dummy_shard, 1, None)},
                prior_agencies={},
            )


@pytest.mark.parametrize(
    "bad_subdir",
    ["agency_code=bad..dir", "agency_code=bad name", "agency_code=__HIVE_DEFAULT_PARTITION__", "agency_code="],
)
def test_unsafe_hive_agency_subdir_fails_closed_instead_of_silent_drop(tmp_path: Path, bad_subdir: str) -> None:
    hive_root = tmp_path / "hive_bad"
    good_row = {k: v for k, v in _sample_comments_rows()[0].items() if k != "agency_code"}
    _write_comments_parquet(hive_root / "agency_code=EPA" / "part-0.parquet", [good_row])
    _write_comments_parquet(hive_root / bad_subdir / "part-0.parquet", [good_row])

    with pytest.raises(ValueError):
        cs_mod.build_comments_search(hive_root, tmp_path / "cs_hive_bad")
    with pytest.raises(ValueError):
        att_mod.build_comment_attachment_passages(hive_root, tmp_path / "att_hive_bad", use_refspec_act_names=False)


def test_removed_agencies_cleanup_and_remote_prefix_change_isolation(tmp_path: Path) -> None:
    rows_v1 = _sample_comments_rows()
    src_v1 = _write_comments_parquet(tmp_path / "v1.parquet", rows_v1)
    out = tmp_path / "shards_out"

    res1 = cs_mod.build_comments_search(src_v1, out, remote_prefix="search-shards/v1")
    old_fda_key = res1.agencies["FDA"]["key"]
    old_fda_shard = out / res1.agencies["FDA"]["relative_path"]
    assert old_fda_shard.is_file()

    # Drop FDA entirely under same prefix -> FDA deleted remotely and unlinked locally, empty dir removed.
    rows_no_fda = [r for r in rows_v1 if r["agency_code"] != "FDA"]
    src_no_fda = _write_comments_parquet(tmp_path / "no_fda.parquet", rows_no_fda)
    res2 = cs_mod.build_comments_search(src_no_fda, out, remote_prefix="search-shards/v1")
    assert res2.swap_plan.removed_agencies == ("FDA",)
    assert res2.swap_plan.deletes == (old_fda_key,)
    assert res2.swap_plan.uploads == ()
    assert res2.swap_plan.unchanged_agencies == ("CMS", "EPA")
    assert not old_fda_shard.exists()
    assert not (out / "agency_code=FDA").exists()

    # Change remote_prefix with identical rows -> NO cross-prefix skip and NO cross-prefix delete!
    res3 = cs_mod.build_comments_search(
        src_no_fda,
        out,
        prior_manifest_path=res2.manifest_path,
        remote_prefix="search-shards/v2",
    )
    assert res3.swap_plan.unchanged_agencies == ()
    assert res3.swap_plan.changed_agencies == ("CMS", "EPA")
    assert len(res3.swap_plan.uploads) == 2
    assert all(u.remote_key.startswith("search-shards/v2/agency_code=") for u in res3.swap_plan.uploads)
    assert res3.swap_plan.deletes == ()

    # Removing an agency while changing remote_prefix must NOT delete keys in the old prefix either.
    rows_only_epa = [r for r in rows_no_fda if r["agency_code"] == "EPA"]
    src_only_epa = _write_comments_parquet(tmp_path / "only_epa.parquet", rows_only_epa)
    res4 = cs_mod.build_comments_search(
        src_only_epa,
        out,
        prior_manifest_path=res3.manifest_path,
        remote_prefix="search-shards/v3",
    )
    assert res4.swap_plan.removed_agencies == ("CMS",)
    assert res4.swap_plan.deletes == ()
    assert [u.agency_code for u in res4.swap_plan.uploads] == ["EPA"]


@pytest.mark.parametrize(
    "bad_rel",
    [
        "../escape.parquet",
        "/tmp/part-0123456789ab.parquet",
        "agency_code=FDA/part-0123456789ab.parquet",
        "agency_code=EPA\\part-0123456789ab.parquet",
        "agency_code=EPA/part-nothex.parquet",
    ],
)
def test_prior_rel_path_traversal_rejected_fail_closed(tmp_path: Path, bad_rel: str) -> None:
    rows = [_sample_comments_rows()[0]]  # EPA only, has attachment text_content
    src = _write_comments_parquet(tmp_path / "epa.parquet", rows)
    poisoned_manifest = tmp_path / "poisoned_manifest.json"
    poisoned_manifest.write_text(
        json.dumps(
            {
                "format": cs_mod.MANIFEST_FORMAT,
                "collection": "comments_search",
                "remote_prefix": cs_mod.DEFAULT_REMOTE_PREFIX,
                "agencies": {
                    "EPA": {
                        "key": f"{cs_mod.DEFAULT_REMOTE_PREFIX}/agency_code=EPA/part-0123456789ab.parquet",
                        "relative_path": bad_rel,
                        "sha256": "0" * 64,
                        "rows": 1,
                        "bytes": 100,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    canary_outside = tmp_path / "escape.parquet"
    canary_outside.write_bytes(b"DO_NOT_DELETE")

    with pytest.raises(ValueError, match="relative shard path"):
        cs_mod.build_comments_search(src, tmp_path / "cs_out", prior_manifest_path=poisoned_manifest)
    with pytest.raises(ValueError, match="relative shard path"):
        att_mod.build_comment_attachment_passages(
            src,
            tmp_path / "att_out",
            prior_manifest_path=poisoned_manifest,
            use_refspec_act_names=False,
        )
    assert canary_outside.read_bytes() == b"DO_NOT_DELETE"


def test_apply_shard_swap_to_r2_mid_upload_failure_aborts_manifest_and_deletes(tmp_path: Path) -> None:
    shard_a = tmp_path / "a.parquet"
    shard_b = tmp_path / "b.parquet"
    manifest_p = tmp_path / "manifest.json"
    dataset_p = tmp_path / "dataset.json"
    for p in (shard_a, shard_b, manifest_p, dataset_p):
        p.write_text("x", encoding="utf-8")

    plan = cs_mod.ShardSwapPlan(
        uploads=(
            cs_mod.ShardUpload("CMS", shard_a, "p/agency_code=CMS/part-aaaaaaaaaaaa.parquet", "agency_code=CMS/part-aaaaaaaaaaaa.parquet", "a" * 64, 1, 1),
            cs_mod.ShardUpload("EPA", shard_b, "p/agency_code=EPA/part-bbbbbbbbbbbb.parquet", "agency_code=EPA/part-bbbbbbbbbbbb.parquet", "b" * 64, 1, 1),
        ),
        deletes=("p/agency_code=CMS/part-000000000000.parquet", "p/agency_code=EPA/part-111111111111.parquet"),
        unchanged_agencies=(),
        changed_agencies=("CMS", "EPA"),
        removed_agencies=(),
    )

    events: list[tuple[str, str]] = []

    class _FailingR2Client:
        def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs: dict[str, Any]) -> None:
            del filename, bucket, ExtraArgs
            events.append(("upload", key))
            if "EPA" in key:
                raise RuntimeError("Simulated mid-upload R2 failure")

        def delete_object(self, Bucket: str, Key: str) -> None:
            del Bucket
            events.append(("delete", Key))

    with pytest.raises(RuntimeError, match="Simulated mid-upload R2 failure"):
        cs_mod.apply_shard_swap_to_r2(
            plan,
            client=_FailingR2Client(),
            bucket="spicy-regs",
            manifest_path=manifest_p,
            dataset_manifest_path=dataset_p,
            remote_prefix="p",
        )
    # Manifest, dataset.json, and all deletes MUST NOT have executed.
    assert events == [
        ("upload", "p/agency_code=CMS/part-aaaaaaaaaaaa.parquet"),
        ("upload", "p/agency_code=EPA/part-bbbbbbbbbbbb.parquet"),
    ]


def test_comments_search_empty_comment_text_fallback_and_upfront_manifest_validation(tmp_path: Path) -> None:
    src = _write_comments_parquet(
        tmp_path / "blank_comment_text.parquet",
        [
            {
                "comment_id": "EPA-2025-BLANK-1",
                "docket_id": "EPA-2025-BLANK",
                "agency_code": "EPA",
                "title": "Blank comment_text row",
                "comment": "Decoded &amp; visible<br/>second line",
                "comment_text": "   \t  ",
                "posted_date": "2025-05-01",
                "modify_date": "2025-05-02",
            }
        ],
    )

    # Invalid dataset_input_uri fails upfront before writing any local shards.
    bad_out = tmp_path / "upfront_fail"
    with pytest.raises(ValueError, match="credentials"):
        cs_mod.build_comments_search(src, bad_out, dataset_input_uri="r2://u:p@spicy-regs/x.parquet")
    assert not bad_out.exists()

    good_out = tmp_path / "good_out"
    res = cs_mod.build_comments_search(src, good_out)
    rows = pq.ParquetFile(good_out / res.agencies["EPA"]["relative_path"]).read().to_pylist()
    assert len(rows) == 1
    assert rows[0]["comment_text"] == "Decoded & visible\nsecond line"


def test_attachment_passages_workers_2_parallel_pool_matches_single_worker(tmp_path: Path) -> None:
    """Exercise workers=2 ProcessPoolExecutor path (exceeding MIN_PARALLEL_BYTES with >=4 passages)."""
    paragraphs = [
        f"Technical Section {i:03d}: "
        + f"Regulatory compliance analysis under 42 U.S.C. § {7400 + i} and 40 CFR 60.{i + 1}. "
        + ("Substantive engineering detail supporting emissions standards and monitoring methods. " * 24)
        for i in range(70)
    ]
    big_text = "\n\n".join(paragraphs)
    assert len(big_text) > att_mod.MIN_PARALLEL_BYTES

    src = _write_comments_parquet(
        tmp_path / "parallel_comments.parquet",
        [
            {
                "comment_id": "EPA-2025-PAR-0001",
                "docket_id": "EPA-2025-PAR",
                "agency_code": "EPA",
                "title": "Parallel Pool Attachment",
                "text_content": big_text,
                "text_extraction_status": "ok",
                "posted_date": "2025-04-01",
                "modify_date": "2025-04-02",
            }
        ],
    )
    out_w1 = tmp_path / "out_w1"
    out_w2 = tmp_path / "out_w2"
    res1 = att_mod.build_comment_attachment_passages(src, out_w1, use_refspec_act_names=False, workers=1)
    res2 = att_mod.build_comment_attachment_passages(src, out_w2, use_refspec_act_names=False, workers=2)

    assert res1.passage_count >= 8
    assert res2.passage_count == res1.passage_count
    assert res2.agencies["EPA"]["sha256"] == res1.agencies["EPA"]["sha256"]


def test_attachment_passages_reuse_invalidation_cross_dir_prior_and_typed_modify_date(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify reuse invalidation on every knob/metadata change, cross-dir --prior-manifest, and DATE/TIMESTAMP modify_date."""
    # Use native datetime/date modify_date values to verify zero ArrowInvalid and exact sidecar join.
    comments_table = pa.table(
        {
            "comment_id": pa.array(["CMS-2025-DT-0001"], type=pa.string()),
            "docket_id": pa.array(["CMS-2025-DT"], type=pa.string()),
            "agency_code": pa.array(["CMS"], type=pa.string()),
            "title": pa.array([None], type=pa.string()),
            "text_content": pa.array(
                ["Pursuant to 42 U.S.C. § 1395, Medicare rate-setting requires transparent methodology."],
                type=pa.string(),
            ),
            "text_extraction_status": pa.array(["ok"], type=pa.string()),
            "posted_date": pa.array([date(2025, 6, 1)], type=pa.date32()),
            "modify_date": pa.array([datetime(2025, 6, 2, 12, 30, 0)], type=pa.timestamp("us")),
        }
    )
    src = tmp_path / "typed_comments.parquet"
    pq.write_table(comments_table, src)

    def _write_sidecar(path: Path, att_title: str) -> Path:
        sc = pa.table(
            {
                "comment_id": pa.array(["CMS-2025-DT-0001"], type=pa.string()),
                "modify_date": pa.array([datetime(2025, 6, 2, 12, 30, 0)], type=pa.timestamp("us")),
                "attachment_index": pa.array([0], type=pa.int32()),
                "title": pa.array([att_title], type=pa.string()),
                "formats": pa.array([[{"format": "PDF", "url": "https://example.org/a.pdf"}]]),
                "restrict_reason": pa.array([None], type=pa.string()),
                "restrict_reason_type": pa.array([None], type=pa.string()),
            }
        )
        pq.write_table(sc, path)
        return path

    sidecar_v1 = _write_sidecar(tmp_path / "sidecar_v1.parquet", "Sidecar Title V1")
    out_v1 = tmp_path / "out_v1"
    res1 = att_mod.build_comment_attachment_passages(
        src,
        out_v1,
        comment_attachments_path=sidecar_v1,
        use_refspec_act_names=False,
        workers=1,
    )
    rows1 = pq.ParquetFile(out_v1 / res1.agencies["CMS"]["relative_path"]).read().to_pylist()
    assert rows1[0]["title"] == "Sidecar Title V1"
    assert rows1[0]["attachment_formats"] == ["pdf"]

    # 1. Cross-directory --prior-manifest defaults prior_shards_dir to prior_manifest.parent and reuses passages!
    out_v2 = tmp_path / "out_v2"
    res_cross = att_mod.build_comment_attachment_passages(
        src,
        out_v2,
        comment_attachments_path=sidecar_v1,
        prior_manifest_path=res1.manifest_path,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res_cross.reused_comment_count == 1
    assert res_cross.reused_passage_count == 1

    # 1b. CLI --prior-manifest + explicit --prior-shards-dir when manifest is copied elsewhere.
    detached_manifest = tmp_path / "detached" / "manifest.json"
    detached_manifest.parent.mkdir()
    detached_manifest.write_text(res1.manifest_path.read_text(encoding="utf-8"), encoding="utf-8")
    out_cli = tmp_path / "out_cli"
    rc = att_mod.main(
        [
            "--source",
            str(src),
            "--comment-attachments",
            str(sidecar_v1),
            "--output-dir",
            str(out_cli),
            "--prior-manifest",
            str(detached_manifest),
            "--prior-shards-dir",
            str(out_v1),
            "--no-refspec-act-names",
        ]
    )
    assert rc == 0
    cli_summary = json.loads(capsys.readouterr().out)
    assert cli_summary["reused_comments"] == 1
    assert cli_summary["reused_passages"] == 1
    assert (out_cli / "manifest.json").is_file()

    # 2. Changed boilerplate_min_bytes invalidates reuse.
    res_bp_bytes = att_mod.build_comment_attachment_passages(
        src,
        tmp_path / "out_bp_bytes",
        comment_attachments_path=sidecar_v1,
        prior_manifest_path=res1.manifest_path,
        boilerplate_min_bytes=1_024,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res_bp_bytes.reused_comment_count == 0

    # 3. Changed boilerplate_min_paragraph_chars invalidates reuse.
    res_bp_para = att_mod.build_comment_attachment_passages(
        src,
        tmp_path / "out_bp_para",
        comment_attachments_path=sidecar_v1,
        prior_manifest_path=res1.manifest_path,
        boilerplate_min_paragraph_chars=120,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res_bp_para.reused_comment_count == 0

    # 4. Changed policy_digest (rigor change) invalidates reuse.
    res_rigor = att_mod.build_comment_attachment_passages(
        src,
        tmp_path / "out_rigor",
        comment_attachments_path=sidecar_v1,
        prior_manifest_path=res1.manifest_path,
        citation_rigor="strict",
        use_refspec_act_names=False,
        workers=1,
    )
    assert res_rigor.reused_comment_count == 0

    # 5. Changed sidecar metadata invalidates reuse and updates emitted title.
    sidecar_v2 = _write_sidecar(tmp_path / "sidecar_v2.parquet", "Sidecar Title V2")
    out_sc2 = tmp_path / "out_sc2"
    res_sc2 = att_mod.build_comment_attachment_passages(
        src,
        out_sc2,
        comment_attachments_path=sidecar_v2,
        prior_manifest_path=res1.manifest_path,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res_sc2.reused_comment_count == 0
    rows_sc2 = pq.ParquetFile(out_sc2 / res_sc2.agencies["CMS"]["relative_path"]).read().to_pylist()
    assert rows_sc2[0]["title"] == "Sidecar Title V2"

    # 6. Changed schema_version in prior shard Parquet metadata invalidates reuse.
    stale_dir = tmp_path / "stale_schema_ver"
    stale_shard = stale_dir / res1.agencies["CMS"]["relative_path"]
    stale_shard.parent.mkdir(parents=True, exist_ok=True)
    orig_table = pq.ParquetFile(out_v1 / res1.agencies["CMS"]["relative_path"]).read()
    old_meta = dict(orig_table.schema.metadata or {})
    hdr = json.loads(old_meta[att_mod.COMMENT_ATTACHMENT_PASSAGES_METADATA_KEY.encode("utf-8")].decode("utf-8"))
    hdr["schema_version"] = "spicy-regs-comment-attachment-passages/0"
    old_meta[att_mod.COMMENT_ATTACHMENT_PASSAGES_METADATA_KEY.encode("utf-8")] = json.dumps(hdr).encode("utf-8")
    pq.write_table(orig_table.replace_schema_metadata(old_meta), stale_shard)
    stale_manifest = stale_dir / "manifest.json"
    stale_manifest.write_text(res1.manifest_path.read_text(encoding="utf-8"), encoding="utf-8")

    res_sv = att_mod.build_comment_attachment_passages(
        src,
        tmp_path / "out_sv",
        comment_attachments_path=sidecar_v1,
        prior_manifest_path=stale_manifest,
        use_refspec_act_names=False,
        workers=1,
    )
    assert res_sv.reused_comment_count == 0


def test_comments_workflows_wire_opt_in_tier1b_search_shards() -> None:
    """Wave 2D Tier 1B search-shard wiring is opt-in (default false) and preserves comments.parquet."""
    import yaml

    workflows = Path(__file__).parents[1] / ".github/workflows"
    dispatch = yaml.safe_load((workflows / "publish-comments-mirror.yml").read_text(encoding="utf-8"))
    refresh = yaml.safe_load((workflows / "_regulations-refresh.yml").read_text(encoding="utf-8"))
    mirror = yaml.safe_load((workflows / "_comments-mirror.yml").read_text(encoding="utf-8"))
    etl = yaml.safe_load((workflows / "etl-new-pipeline.yml").read_text(encoding="utf-8"))

    # Default false across dispatch -> refresh -> mirror; scheduled ETL never enables it.
    assert dispatch[True]["workflow_dispatch"]["inputs"]["publish_search_shards"]["type"] == "boolean"
    assert dispatch[True]["workflow_dispatch"]["inputs"]["publish_search_shards"]["default"] is False
    assert refresh[True]["workflow_call"]["inputs"]["publish_search_shards"]["type"] == "boolean"
    assert refresh[True]["workflow_call"]["inputs"]["publish_search_shards"]["default"] is False
    assert mirror[True]["workflow_call"]["inputs"]["publish_search_shards"]["type"] == "boolean"
    assert mirror[True]["workflow_call"]["inputs"]["publish_search_shards"]["default"] is False
    assert dispatch["jobs"]["refresh"]["with"]["publish_search_shards"] == "${{ inputs.publish_search_shards }}"
    assert refresh["jobs"]["mirror"]["with"]["publish_search_shards"] == "${{ inputs.publish_search_shards }}"
    assert "publish_search_shards" not in (etl["jobs"]["refresh-consumers"].get("with") or {})

    steps = mirror["jobs"]["publish"]["steps"]
    publish_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Publish comments mirror from the catalog")
    shard_idx = next(
        i for i, s in enumerate(steps) if s.get("name") == "Build and publish immutable Tier 1B search shards (opt-in)"
    )
    report_idx = next(
        i for i, s in enumerate(steps) if s.get("name") == "Report Tier 1B search-shard failure (opt-in)"
    )
    receipt_idx = next(
        i for i, s in enumerate(steps) if s.get("name") == "Retain immutable Tier 1B search-shard receipts (opt-in)"
    )
    assert publish_idx < shard_idx < report_idx < receipt_idx

    shard_step = steps[shard_idx]
    cond = shard_step["if"]
    assert "inputs.publish_search_shards" in cond
    assert "inputs.debugger_mode == 'off'" in cond
    assert "inputs.diagnostic_native_snapshot == ''" in cond
    assert shard_step["id"] == "build_search_shards"
    assert shard_step["timeout-minutes"] == 45
    assert shard_step["continue-on-error"] is True

    script = shard_step["run"]
    assert "set -euo pipefail" in script
    assert "uv run --no-sync python -m spicy_regs.transforms.build_comments_search" in script
    assert "uv run --no-sync python -m spicy_regs.transforms.build_comment_attachment_passages" in script
    assert "uv run --frozen" not in script
    assert 'if [ "$SKIP_UPLOAD" = "false" ]; then' in script
    assert "get('source') or {}).get('snapshot_id') or ''" in script
    assert "--upload-r2" in script
    assert "--fetch-prior-from-r2" in script

    report_step = steps[report_idx]
    assert "steps.build_search_shards.outcome == 'failure'" in report_step["if"]
    assert "::warning title=Tier 1B search shards failed::" in report_step["run"]
    assert "::error title=Tier 1B search shards failed::" in report_step["run"]
    assert 'if [ "$COMMENTS_ONLY" = "true" ]; then' in report_step["run"]
    assert "search-shards-failure.json" in steps[receipt_idx]["with"]["path"]


def test_download_prior_manifest_from_r2_handles_404_valid_and_errors(tmp_path: Path) -> None:
    import io
    from botocore.exceptions import ClientError

    class _FakeS3:
        def __init__(self, payload: bytes | Exception) -> None:
            self._payload = payload
            self.keys: list[tuple[str, str]] = []

        def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
            self.keys.append((Bucket, Key))
            if isinstance(self._payload, Exception):
                raise self._payload
            return {"Body": io.BytesIO(self._payload)}

    # 1. Missing manifest (NoSuchKey / 404) returns None cleanly.
    c404 = _FakeS3(ClientError({"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject"))
    assert (
        cs_mod.download_prior_manifest_from_r2(
            c404,
            bucket="spicy-regs",
            remote_prefix="search-shards/comments_search",
            dest_path=tmp_path / "m404.json",
        )
        is None
    )
    assert c404.keys == [("spicy-regs", "search-shards/comments_search/manifest.json")]
    assert not (tmp_path / "m404.json").exists()

    # 2. Valid manifest writes atomically and returns dest_path.
    valid_bytes = json.dumps({"agencies": {"EPA": {"sha256": "a" * 64}}}).encode("utf-8")
    c_ok = _FakeS3(valid_bytes)
    dest = tmp_path / "m_ok.json"
    got = cs_mod.download_prior_manifest_from_r2(
        c_ok,
        bucket="spicy-regs",
        remote_prefix="search-shards/comments_search",
        dest_path=dest,
    )
    assert got == dest
    assert json.loads(dest.read_text(encoding="utf-8"))["agencies"]["EPA"]["sha256"] == "a" * 64

    # 3. Non-404 S3 error (e.g. AccessDenied / 500) propagates fail-closed.
    c500 = _FakeS3(ClientError({"Error": {"Code": "AccessDenied", "Message": "Denied"}}, "GetObject"))
    with pytest.raises(ClientError):
        cs_mod.download_prior_manifest_from_r2(
            c500,
            bucket="spicy-regs",
            remote_prefix="search-shards/comments_search",
            dest_path=tmp_path / "m500.json",
        )

    # 4. Malformed manifest payload refuses fail-closed (non-dict agencies, missing agencies, invalid JSON).
    for bad_payload, exc_type in (
        (b'{"agencies": ["not-a-dict"]}', ValueError),
        (b"{}", ValueError),
        (b"{not-json", json.JSONDecodeError),
    ):
        c_bad = _FakeS3(bad_payload)
        with pytest.raises(exc_type):
            cs_mod.download_prior_manifest_from_r2(
                c_bad,
                bucket="spicy-regs",
                remote_prefix="search-shards/comments_search",
                dest_path=tmp_path / "mbad.json",
            )


def test_cli_fetch_prior_from_r2_and_upload_r2_for_both_builders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import io
    from botocore.exceptions import ClientError
    from spicy_regs.sources import r2 as r2_mod

    src = _write_comments_parquet(tmp_path / "comments.parquet", _sample_comments_rows())

    class _MemoryR2:
        def __init__(self) -> None:
            self.objects: dict[tuple[str, str], bytes] = {}
            self.uploads: list[str] = []
            self.deletes: list[str] = []

        def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
            data = self.objects.get((Bucket, Key))
            if data is None:
                raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
            return {"Body": io.BytesIO(data)}

        def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs: dict[str, Any] | None = None) -> None:
            self.objects[(bucket, key)] = Path(filename).read_bytes()
            self.uploads.append(key)

        def delete_object(self, *, Bucket: str, Key: str) -> None:
            self.objects.pop((Bucket, Key), None)
            self.deletes.append(Key)

    fake_r2 = _MemoryR2()
    monkeypatch.setattr(r2_mod, "require_credentials", lambda _action: None)
    monkeypatch.setattr(r2_mod, "get_r2_client", lambda: fake_r2)

    # Mutual exclusion guard on both CLIs.
    with pytest.raises(SystemExit):
        cs_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(tmp_path / "cs_bad"),
                "--prior-manifest",
                str(tmp_path / "p.json"),
                "--fetch-prior-from-r2",
            ]
        )
    with pytest.raises(SystemExit):
        att_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(tmp_path / "att_bad"),
                "--prior-manifest",
                str(tmp_path / "p.json"),
                "--fetch-prior-from-r2",
            ]
        )

    # First run with --fetch-prior-from-r2 (404) + --upload-r2 uploads all shards + control files.
    cs_out = tmp_path / "cs_out"
    # Plant a stale local manifest.json to verify R2 404 does NOT silently fall back to local state.
    cs_out.mkdir()
    (cs_out / "manifest.json").write_text(
        json.dumps({"agencies": {"EPA": {"sha256": "0" * 64, "key": "search-shards/comments_search/agency_code=EPA/part-000000000000.parquet"}}}),
        encoding="utf-8",
    )
    assert (
        cs_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(cs_out),
                "--r2-bucket",
                "spicy-regs",
                "--fetch-prior-from-r2",
                "--upload-r2",
            ]
        )
        == 0
    )
    cs_summary1 = json.loads(capsys.readouterr().out)
    assert cs_summary1["r2_swap"]["uploaded"] == 3
    assert cs_summary1["r2_swap"]["deleted"] == 0

    # Second run with identical input via --fetch-prior-from-r2 skips all shard uploads.
    assert (
        cs_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(tmp_path / "cs_out_2"),
                "--r2-bucket",
                "spicy-regs",
                "--fetch-prior-from-r2",
                "--upload-r2",
            ]
        )
        == 0
    )
    cs_summary2 = json.loads(capsys.readouterr().out)
    assert cs_summary2["r2_swap"] == {"uploaded": 0, "deleted": 0, "unchanged": 3}

    # Attachment passages CLI dry-run (no --upload-r2) performs zero R2 writes, then --upload-r2 syncs cleanly.
    uploads_before = len(fake_r2.uploads)
    assert (
        att_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(tmp_path / "att_dry"),
                "--r2-bucket",
                "spicy-regs",
                "--no-refspec-act-names",
                "--fetch-prior-from-r2",
            ]
        )
        == 0
    )
    att_dry_summary = json.loads(capsys.readouterr().out)
    assert "r2_swap" not in att_dry_summary
    assert len(fake_r2.uploads) == uploads_before

    # Plant a stale local manifest.json in att_live before Run #1 to verify R2 404 ignores stale local state.
    att_live = tmp_path / "att_live"
    att_live.mkdir()
    (att_live / "manifest.json").write_text(
        json.dumps(
            {
                "agencies": {
                    "EPA": {
                        "sha256": "0" * 64,
                        "key": "search-shards/comment_attachment_passages/agency_code=EPA/part-000000000000.parquet",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    assert (
        att_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(att_live),
                "--r2-bucket",
                "spicy-regs",
                "--no-refspec-act-names",
                "--fetch-prior-from-r2",
                "--upload-r2",
            ]
        )
        == 0
    )
    att_live_summary = json.loads(capsys.readouterr().out)
    assert att_live_summary["r2_swap"]["uploaded"] == 2
    assert att_live_summary["r2_swap"]["deleted"] == 0

    # Second attachment passages run on a cold directory (no local prior shards) skips all shard uploads cleanly.
    assert (
        att_mod.main(
            [
                "--source",
                str(src),
                "--output-dir",
                str(tmp_path / "att_live_2"),
                "--r2-bucket",
                "spicy-regs",
                "--no-refspec-act-names",
                "--fetch-prior-from-r2",
                "--upload-r2",
            ]
        )
        == 0
    )
    att_live_summary2 = json.loads(capsys.readouterr().out)
    assert att_live_summary2["reused_comments"] == 0
    assert att_live_summary2["r2_swap"] == {"uploaded": 0, "deleted": 0, "unchanged": 2}
