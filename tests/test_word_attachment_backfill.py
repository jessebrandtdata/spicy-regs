from functools import partial
from hashlib import sha256
from io import BytesIO
import json
from xml.sax.saxutils import escape
from zipfile import ZipFile

import duckdb
import polars as pl
import pytest

from spicy_regs import enrich_pdf as backfill
from spicy_regs.schemas import COMMENT
from spicy_regs.sources import iceberg
from spicy_regs.sources.regulatory_catalog import processing_table
from tests.pdf_fixtures import make_pdf


def docx(text):
    output = BytesIO()
    with ZipFile(output, "w") as package:
        package.writestr("[Content_Types].xml", '''
            <Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
              <Override PartName="/word/document.xml"
                ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
            </Types>''')
        package.writestr("_rels/.rels", '''
            <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
              <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"
                Target="word/document.xml"/>
            </Relationships>''')
        package.writestr("word/document.xml", f'''
            <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
              <w:body><w:p><w:r><w:t>{escape(text)}</w:t></w:r></w:p></w:body>
            </w:document>''')
    return output.getvalue()


def test_document_parquet_reads_word_from_filename_without_inventing_pages(tmp_path, monkeypatch):
    path = tmp_path / "documents.parquet"
    source = "https://example.gov/annex.DOCX?download=1"
    raw = docx("A phased compliance alternative")
    pl.DataFrame({"document_id": ["D"], "file_url": [source]}).write_parquet(path)
    fetch = {source: raw}.get
    monkeypatch.setattr(backfill, "_enrich_attachment_frame", partial(backfill._enrich_attachment_frame, fetch=fetch))
    assert backfill.enrich_documents_parquet(path)["ok"] == 1
    result = pl.read_parquet(path).row(0, named=True)
    assert result["text_content"] == "A phased compliance alternative"
    assert json.loads(result["pdf_extraction_results_json"]) == [{
        "url": source, "source_sha256": "sha256:" + sha256(raw).hexdigest(),
        "status": "ok", "page_count": None, "error": None, "rendition": "docx",
    }]
    after = path.stat().st_mtime_ns
    assert backfill.enrich_documents_parquet(path)["selected"] == 0
    assert path.stat().st_mtime_ns == after


def test_comment_parquet_falls_back_per_attachment_preserves_order_and_deduplicates(tmp_path, monkeypatch):
    root = tmp_path / "agency_code=EPA"
    root.mkdir()
    path = root / "000.parquet"
    base = "https://example.gov/"
    word = docx("Word annex")
    contents = {"good.pdf": make_pdf(["PDF opening"]), "bad.pdf": b"broken", "annex.docx": word,
                "alternate.docx": docx("Alternate version"), "copy.docx": word, "tail.rtf": rb"{\rtf1\ansi RTF closing}"}
    groups = [["good.pdf", "unused.docx"], ["bad.pdf", "annex.docx", "alternate.docx"], ["copy.docx"], ["tail.rtf"]]
    metadata = [None, *({"formats": [None, *({"url": base + name} for name in group)]} for group in groups)]
    pl.DataFrame({"comment_id": ["C"], "attachments": [metadata]}).write_parquet(path)
    fetched = []

    def fetch(url):
        fetched.append(url)
        return contents[url.removeprefix(base)]

    monkeypatch.setattr(backfill, "_enrich_attachment_frame", partial(backfill._enrich_attachment_frame, fetch=fetch))
    assert backfill.enrich_comment_partitions(tmp_path, max_workers=1)["selected"] == 1
    row = pl.read_parquet(path).row(0, named=True)
    assert row["text_content"] == "PDF opening\n\nWord annex\n\nRTF closing"
    assert fetched == [base + name for name in contents]
    entries = json.loads(row["pdf_extraction_results_json"])
    assert [entry["page_count"] for entry in entries] == [1, 0, None, None, None, None]
    assert [entry["status"] for entry in entries] == ["ok", "error", "ok", "ok", "ok", "ok"]


def test_existing_pdf_text_survives_failed_word_fetch_and_later_completes():
    pdf = "https://example.gov/main.pdf"
    word = "https://example.gov/appendix.docx"
    metadata = [{"formats": [{"url": source}]} for source in (pdf, word)]
    row = pl.DataFrame({"comment_id": ["C"], "attachments_json": [json.dumps(metadata)],
                        "text_content": ["Original PDF body"], "text_extraction_status": ["ok"],
                        "pdf_extraction_results_json": [json.dumps([{"url": pdf, "status": "ok"}])]})
    enrich = partial(backfill._enrich_attachment_frame, id_col="comment_id", groups_fn=backfill._comment_renditions,
                     limit=None, max_workers=1, overwrite=False)
    documents = {pdf: make_pdf(["Original PDF body"])}
    retry, first = enrich(row, fetch=documents.get)
    assert first["selected"] == 1 and retry["text_content"][0] == "Original PDF body"
    failed = json.loads(retry["pdf_extraction_results_json"][0])[-1]
    assert failed["status"] == "error" and failed["source_sha256"] is failed["page_count"] is None
    documents[word] = docx("Recovered annex")
    finished, second = enrich(retry, fetch=documents.get)
    assert second["selected"] == 1 and finished["text_content"][0] == "Original PDF body\n\nRecovered annex"
    assert enrich(finished, fetch=lambda _: pytest.fail("completed input was fetched again"))[1]["selected"] == 0


def test_mixed_retry_does_not_lose_old_pdf_text_when_word_is_ready_first():
    pdf = "https://example.gov/main.pdf"
    word = "https://example.gov/appendix.rtf"
    metadata = [{"formats": [{"url": source}]} for source in (pdf, word)]
    row = pl.DataFrame({"comment_id": ["C"], "attachments_json": [json.dumps(metadata)],
                        "text_content": ["Original PDF body"], "text_extraction_status": ["ok"],
                        "pdf_extraction_results_json": [json.dumps([{"url": pdf, "status": "ok"}])]})
    enrich = partial(backfill._enrich_attachment_frame, id_col="comment_id", groups_fn=backfill._comment_renditions,
                     limit=None, max_workers=1, overwrite=False)
    documents = {word: rb"{\rtf1\ansi Recovered annex}"}
    retry, stats = enrich(row, fetch=documents.get)
    assert stats["selected"] == 1 and retry["text_content"][0] == "Original PDF body"
    documents[pdf] = make_pdf(["Original PDF body"])
    finished, stats = enrich(retry, fetch=documents.get)
    assert stats["selected"] == 1 and finished["text_content"][0] == "Original PDF body\n\nRecovered annex"


def test_old_derived_provenance_still_owns_a_comment_marked_ok():
    row = pl.DataFrame({"comment_id": ["C"], "text_content": ["Retained derived text"],
                        "text_extraction_status": ["ok"],
                        "pdf_extraction_results_json": ['{"comment_id":"C","tool":"pypdf"}'],
                        "attachments_json": ['[{"formats":[{"url":"https://example.gov/annex.docx"}]}]']})
    result, stats = backfill._enrich_attachment_frame(
        row, id_col="comment_id", groups_fn=backfill._comment_renditions, limit=None, max_workers=1,
        overwrite=False, fetch=lambda _: pytest.fail("another extraction source already owns this text"),
    )
    assert stats["selected"] == 0 and result.equals(row)


def test_catalog_limit_counts_eligible_word_rows_and_ignores_stale_updates():
    source = "https://example.gov/appendix.rtf"
    stale = json.dumps([{"formats": [{"url": "https://example.gov/old.rtf"}]}])
    rows = [dict.fromkeys(COMMENT.schema) | {
        "comment_id": identity, "agency_code": "EPA", "attachments_json": json.dumps([{"formats": [{"url": url}]}]),
    } for identity, url in (("A", "https://example.gov/unsupported.html"), ("B", source))]
    with duckdb.connect() as con:
        con.execute(f"ATTACH ':memory:' AS {iceberg._CATALOG_ALIAS}")
        con.register("source", pl.DataFrame(rows, schema=COMMENT.schema).to_arrow())
        iceberg.replace_rows(con, COMMENT, "source")
        stats = backfill._enrich_comment_agency_in_catalog(con, COMMENT, "EPA", limit=1,
                                                          fetch={source: rb"{\rtf1\ansi Catalog Word body}"}.get)
        assert stats["selected"] == stats["ok"] == 1
        obsolete = pl.DataFrame({"comment_id": ["B"], "_source_attachments_json": [stale],
                                 "_new_text": ["Obsolete attachment"], "_new_status": ["ok"]})
        iceberg.upsert_comment_text(con, COMMENT, "EPA", obsolete)
        table = processing_table(con, COMMENT)
        assert con.execute(f"SELECT comment_id, text_content FROM {table} ORDER BY comment_id").fetchall() == [
            ("A", None), ("B", "Catalog Word body"),
        ]
