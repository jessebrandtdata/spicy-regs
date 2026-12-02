"""Exercise request-time MCP readers and citation resolution using only the image's packages (no pyarrow)."""

import asyncio
import base64
import hashlib
import json
import shutil
import sys
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb


def _assert_no_pyarrow() -> None:
    # In local dev venvs with optional pandas installed, DuckDB's C++ parameter binder
    # opportunistically probes ``import pandas``, which in turn loads ``pyarrow`` via
    # ``pandas.compat.pyarrow``. In CI and the serving image (no pandas), pyarrow must never load.
    if "pandas" not in sys.modules:
        assert "pyarrow" not in sys.modules


def _write_parquet(con: duckdb.DuckDBPyConnection, query: str, destination: Path, *, kv: dict[str, str] | None = None) -> None:
    target = str(destination).replace("'", "''")
    options = "FORMAT PARQUET"
    if kv:
        pairs = ", ".join(
            "'" + k.replace("'", "''") + "': '" + v.replace("'", "''") + "'"
            for k, v in kv.items()
        )
        options += f", KV_METADATA {{{pairs}}}"
    con.execute(f"COPY ({query}) TO '{target}' ({options})")


def check_public_download():
    from spicy_regs.local_data import file_state_from_stat
    from spicy_regs.sources import publication

    data = b"checked runtime download"
    member = publication.Member("fixture.parquet", "sha256:" + hashlib.sha256(data).hexdigest(), len(data), 1)
    class Response:
        status_code = 200
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def iter_bytes(self): yield data
    with TemporaryDirectory() as temp, patch.object(publication.httpx, "stream", return_value=Response()):
        target = Path(temp) / "download.parquet"
        checked = publication.fetch_member("https://fixture.invalid", member, target)
        assert isinstance(checked, publication.DownloadedMember)
        assert checked.sha256 == member.sha256 and checked.byte_size == len(data)
        assert target.read_bytes() == data
        assert checked.state == file_state_from_stat(target.lstat())
    assert "rulespec_artifacts" not in sys.modules
    assert "pyarrow" not in sys.modules


def check_public_citation_resolution():
    """Exercise resolve_document_citations over receipts-free published Parquet tables without pyarrow."""
    from mcp.types import CallToolResult
    from spicy_regs import mcp_server
    from spicy_regs.legislative_documents import body_version_id, field_registry
    from spicy_regs.sources import publication

    comment_text = "See 5 U.S.C. 552."
    text_sha = hashlib.sha256(comment_text.encode("utf-8")).hexdigest()
    body_id = body_version_id(text_sha)
    print_fields = [f["name"] for f in field_registry()["document_citations"]["fields"] if f["decision"] == "move-to-receipt"]
    context_values = [[None] for _ in print_fields]
    context_payload = base64.b64encode(
        zlib.compress(json.dumps(context_values, separators=(",", ":"), ensure_ascii=False).encode())
    ).decode()

    with TemporaryDirectory() as temp:
        root = Path(temp)
        bucket = root / "bucket"
        citations = root / "document_citations.parquet"
        outcomes = root / "document_citation_read_outcomes.parquet"
        comments = root / "comments.parquet"
        with duckdb.connect() as con:
            _write_parquet(
                con,
                f"""SELECT
                    'cited'::VARCHAR AS document_key,
                    'comment_inline'::VARCHAR AS document_kind,
                    'usc'::VARCHAR AS cite_kind,
                    '5 USC 552'::VARCHAR AS target_key,
                    4::BIGINT AS span_start,
                    16::BIGINT AS span_end,
                    '5 U.S.C. 552'::VARCHAR AS matched_text,
                    'law_code_sections'::VARCHAR AS target_table,
                    false::BOOLEAN AS target_resolved,
                    NULL::VARCHAR AS target_rule,
                    false::BOOLEAN AS stated_by_index,
                    '{body_id}'::VARCHAR AS body_version_id""",
                citations,
                kv={"spicy_regs.print_source_context.v1.0": context_payload},
            )
            _write_parquet(
                con,
                f"""SELECT
                    'smoke-gen'::VARCHAR AS generation_id,
                    'comment_inline'::VARCHAR AS document_kind,
                    'cited'::VARCHAR AS document_key,
                    '{body_id}'::VARCHAR AS body_version_id,
                    '{text_sha}'::VARCHAR AS text_sha256,
                    'test-rule/1'::VARCHAR AS rule_set_version,
                    '2026-11-01T00:00:00Z'::VARCHAR AS read_at,
                    1::BIGINT AS citation_rows,
                    'comments'::VARCHAR AS source_table,
                    'comments'::VARCHAR AS input_family,
                    'sha256:{'b' * 64}'::VARCHAR AS input_generation,
                    'sha256:{'c' * 64}'::VARCHAR AS input_sha256""",
                outcomes,
            )
            _write_parquet(
                con,
                f"SELECT 'cited'::VARCHAR AS comment_id, '{comment_text}'::VARCHAR AS comment",
                comments,
            )

        index = publication.empty_index()
        files = {}
        with duckdb.connect() as con:
            for family, digest_char, tables in (
                ("print-citations", "a", [citations, outcomes]),
                ("comments", "b", [comments]),
            ):
                digest = digest_char * 64
                prefix = f"generations/{family}/{digest}"
                table_entries = {}
                for path in tables:
                    raw = path.read_bytes()
                    rel = f"{prefix}/{path.name}"
                    dest = bucket / rel
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(path, dest)
                    files[rel] = dest
                    escaped = str(path).replace("'", "''")
                    cols = [[row[0], row[1]] for row in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet('{escaped}', hive_partitioning=false)"
                    ).fetchall()]
                    row_count = con.execute(
                        f"SELECT count(*) FROM read_parquet('{escaped}', hive_partitioning=false)"
                    ).fetchone()
                    assert row_count is not None
                    table_entries[path.name] = {
                        "sha256": "sha256:" + hashlib.sha256(raw).hexdigest(),
                        "byteSize": len(raw),
                        "rows": int(row_count[0]),
                        "columns": cols,
                    }
                index["families"][family] = {
                    "prefix": prefix,
                    "logicalId": f"urn:spicy-regs:family:{family}",
                    "artifactDigest": f"sha256:{digest}",
                    "tables": table_entries,
                }

        def fetch(_base, member, target, *_args, **_kwargs):
            shutil.copyfile(files[member.path], target)
            return True

        async def exercise():
            server = mcp_server.build_server()
            result = await server.call_tool(
                "resolve_document_citations",
                {"document_kind": "comment_inline", "document_key": "cited"},
            )
            assert isinstance(result, CallToolResult) and isinstance(result.structured_content, dict)
            payload = result.structured_content
            assert payload["source_read"]["status"] == "read"
            assert len(payload["occurrences"]) == 1
            assert payload["occurrences"][0]["target_key"] == "5 USC 552"

        with (
            patch.object(mcp_server, "DATA_DIR", None),
            patch.object(mcp_server, "R2_BASE_URL", str(bucket)),
            patch.object(mcp_server, "TABLES", ()),
            patch.object(mcp_server, "load_public_http", lambda *_a, **_k: None),
            patch.object(mcp_server, "INTERACTIVE_HTTP_RETRIES", {}),
            patch.object(mcp_server, "_read_publication", lambda: mcp_server._Publication(index, None, None)),
            patch.object(mcp_server, "_family_parents", lambda *_a, **_k: {}),
            patch.object(publication, "fetch_member", fetch),
        ):
            mcp_server._reset_connection_cache()
            try:
                asyncio.run(exercise())
            finally:
                mcp_server._reset_connection_cache()
    assert "spicy_regs.transforms" not in sys.modules
    assert "spicy_docs" not in sys.modules
    _assert_no_pyarrow()


def check_mcp_tools():
    """Use both ordinary connections with only the image's installed packages."""
    from mcp.server.mcpserver.exceptions import ToolError
    from mcp.types import CallToolResult
    from spicy_regs import mcp_server

    async def exercise():
        server = mcp_server.build_server()
        async def data(name, arguments):
            result = await server.call_tool(name, arguments)
            assert isinstance(result, CallToolResult) and isinstance(result.structured_content, dict)
            return result.structured_content

        discovery = await data('list_sources', {})
        assert any('agency_stats' in item['tables'] for item in discovery['subjects'])
        sql = "SELECT agency_code, court_opinion_search_text('*due* [process](opinion:123)') AS passage FROM agency_stats LIMIT 2"
        arguments = {'sql': sql, 'max_rows': 2}
        first = await data('query_sql', arguments)
        assert first['rows'] == [['EPA', 'due process']] and not first['truncated']
        try:
            await server.call_tool('query_sql', {'sql': 'SELECT * FROM runtime_qualification_missing_table LIMIT 1'})
        except ToolError as error:
            assert 'runtime_qualification_missing_table' in str(error)
        else:
            raise AssertionError('Unknown-table query must remain a tool error')
        recovered = await data('query_sql', arguments)
        assert recovered['rows'] == first['rows']
        assert mcp_server._cached_discovery_connection is not None
        assert mcp_server._cached_connection is not None
        assert mcp_server._cached_discovery_connection is not mcp_server._cached_connection

    with TemporaryDirectory() as temp:
        root = Path(temp)
        with duckdb.connect() as con:
            _write_parquet(con, "SELECT 'EPA'::VARCHAR AS agency_code", root / 'agency_stats.parquet')
        with patch.object(mcp_server, 'DATA_DIR', root):
            mcp_server._reset_connection_cache()
            try:
                asyncio.run(exercise())
            finally:
                mcp_server._reset_connection_cache()
    _assert_no_pyarrow()


def check_rule_tools():
    """Exercise prepare_comment and get_rule_text offline using only image packages."""
    from datetime import datetime, timezone
    from mcp.types import CallToolResult
    from spicy_regs import mcp_rule_tools, mcp_server

    sample_govinfo = (
        "<html><body><pre>\n"
        "SUMMARY: Smoke fixture rule.\n\n"
        "DATES: Comments close November 3, 2026.\n\n"
        "PART 60--RESIDENCE CRITERIA\n\n"
        "Sec.  60.4  Foreign citizens.\n\n"
        "    (a) Smoke rule text.\n\n"
        "[FR Doc. 2026-18481 Filed 9-9-26; 8:45 am]\n"
        "</pre></body></html>"
    )
    pinned_now = datetime(2026, 10, 12, 16, 0, tzinfo=timezone.utc)

    async def exercise():
        server = mcp_server.build_server()

        async def data(name, arguments):
            result = await server.call_tool(name, arguments)
            assert isinstance(result, CallToolResult) and isinstance(result.structured_content, dict)
            return result.structured_content

        prepared = await data('prepare_comment', {'docket_id': 'USBC-2026-0628', 'draft': 'Short comment.'})
        assert prepared['status'] == 'open'
        assert prepared['open_documents'][0]['document_id'] == 'USBC-2026-0628-0001'
        assert prepared['open_documents'][0]['subtype'] == 'Notice of Proposed Rulemaking (NPRM)'
        assert prepared['draft_check']['fits_comment_box'] is True

        outline = await data('get_rule_text', {'document': 'USBC-2026-0628'})
        assert outline['mode'] == 'outline'
        assert outline['fr_document_number'] == '2026-18481'
        assert outline['rins'] == ['0607-AA75']
        assert outline['sections'] == [{'section': '60.4', 'title': 'Foreign citizens.', 'part': '60'}]

        sec = await data('get_rule_text', {'document': 'USBC-2026-0628', 'section': '60.4'})
        assert 'Smoke rule text.' in sec['text']

    with TemporaryDirectory() as temp:
        root = Path(temp)
        with duckdb.connect() as con:
            _write_parquet(
                con,
                "SELECT 'USBC-2026-0628'::VARCHAR AS docket_id, 'USBC'::VARCHAR AS agency_code, 'Residence criteria'::VARCHAR AS title",
                root / 'dockets.parquet',
            )
            _write_parquet(
                con,
                """SELECT
                    'USBC-2026-0628-0001'::VARCHAR AS document_id,
                    'USBC-2026-0628'::VARCHAR AS docket_id,
                    'Proposed Rule'::VARCHAR AS document_type,
                    'Residence criteria'::VARCHAR AS title,
                    '2026-09-10T04:00:00Z'::VARCHAR AS posted_date,
                    '2026-09-10T04:00:00Z'::VARCHAR AS comment_start_date,
                    '2026-11-03T04:59:59Z'::VARCHAR AS comment_end_date,
                    false::BOOLEAN AS withdrawn,
                    'listed'::VARCHAR AS publisher_status,
                    '2026-18481'::VARCHAR AS fr_doc_num""",
                root / 'documents.parquet',
            )
            _write_parquet(
                con,
                "SELECT 'USBC-2026-0628-0001'::VARCHAR AS document_id, 'Notice of Proposed Rulemaking (NPRM)'::VARCHAR AS subtype",
                root / 'document_attributes.parquet',
            )
            _write_parquet(
                con,
                """SELECT
                    '2026-18481'::VARCHAR AS document_number,
                    'Residence criteria'::VARCHAR AS title,
                    'Proposed Rule'::VARCHAR AS document_type,
                    '2026-09-10'::VARCHAR AS publication_date,
                    '2026-11-03'::VARCHAR AS comments_close_on,
                    'Smoke fixture rule.'::VARCHAR AS abstract,
                    [{'title': 15::BIGINT, 'part': '60'::VARCHAR, 'chapter': NULL::VARCHAR}] AS cfr_references,
                    ['0607-AA75'::VARCHAR] AS regulation_id_numbers,
                    'https://www.federalregister.gov/d/2026-18481'::VARCHAR AS html_url,
                    'https://www.federalregister.gov/documents/full_text/html/2026/09/10/2026-18481.html'::VARCHAR AS body_html_url""",
                root / 'federal_register.parquet',
            )

        mcp_rule_tools._fetch_rule_text_with_source.cache_clear()
        with (
            patch.object(mcp_server, 'DATA_DIR', root),
            patch.object(mcp_rule_tools, '_utc_now', return_value=pinned_now),
            patch.object(
                mcp_rule_tools,
                '_fetch_url_text',
                return_value=sample_govinfo,
            ),
        ):
            mcp_server._reset_connection_cache()
            try:
                asyncio.run(exercise())
            finally:
                mcp_server._reset_connection_cache()
                mcp_rule_tools._fetch_rule_text_with_source.cache_clear()
    assert 'spicy_docs' not in sys.modules
    assert 'polars' not in sys.modules
    assert 'boto3' not in sys.modules
    _assert_no_pyarrow()


def check_usc_history():
    """A historical citation must open in the serving image with the standalone reader."""
    from starlette.testclient import TestClient
    from spicy_regs.mcp_server import build_app

    with TestClient(build_app()) as client:
        page = client.get("/mcp/usc-history", params={"citation": "41 U.S.C. § 351", "edition": "2006"})
        assert page.status_code == 200
        assert all(f"<li>41 U.S.C. § {new}</li>" in page.text for new in ("6702", "6703", "6704"))
        assert "USCODE-2011-title41.pdf#page=2" in page.text
    assert "spicy_docs" not in sys.modules


if __name__ == "__main__":
    check_public_download()
    check_mcp_tools()
    print("Ordinary MCP discovery, query, expected error and recovery passed")
    check_public_citation_resolution()
    print("Native citation receipt selection and checked public download passed")
    check_rule_tools()
    print("Offline prepare_comment and get_rule_text smoke check passed")
    check_usc_history()
    print("Historical U.S. Code browser lookup passed")
