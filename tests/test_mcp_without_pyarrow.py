"""Verify the Cloudflare MCP server runtime and citation resolution work without pyarrow (ss-cn90 Part 2)."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import textwrap

ROOT = Path(__file__).parents[1]
DOCKERFILE = ROOT / "deploy/cloudflare/Dockerfile"


def _run_without_pyarrow(script: str) -> subprocess.CompletedProcess[str]:
    wrapper = textwrap.dedent(
        """
        import importlib.abc
        import sys

        class BlockPyArrow(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path, target=None):
                if fullname == "pyarrow" or fullname.startswith("pyarrow."):
                    raise ModuleNotFoundError(f"Blocked {fullname} for pyarrow-free MCP runtime test")
                return None

        sys.meta_path.insert(0, BlockPyArrow())
        """
    ) + textwrap.dedent(script)
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    return subprocess.run(
        [sys.executable, "-c", wrapper],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
        check=False,
    )


def test_dockerfile_omits_pyarrow_and_guards_runtime_imports():
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    commands = " ".join(dockerfile.replace("\\\n", " ").splitlines())
    install_lines = [line for line in dockerfile.splitlines() if "pip install" in line]
    assert install_lines
    assert all("pyarrow" not in line for line in install_lines), "pyarrow must not be installed in MCP image"
    assert "assert 'pyarrow' not in sys.modules" in commands


def test_runtime_readers_and_mcp_imports_pass_with_pyarrow_blocked():
    result = _run_without_pyarrow(
        f"""
        import runpy
        import sys

        runpy.run_path({str(ROOT / "deploy/cloudflare/runtime_readers.py")!r}, run_name="__main__")
        import spicy_regs.mcp_server
        import spicy_regs.mcp_rule_tools
        import spicy_regs.sources.publication
        import spicy_regs.local_data
        import spicy_regs.fec_receipt_adapter
        import spicy_regs.citation_receipts
        import spicy_regs.legislative_tables
        import spicy_regs.legislative_documents
        import spicy_regs.subject_catalog
        import spicy_regs.relationship_views
        import spicy_regs.citation_resolution
        import spicy_regs.acquisition_queue
        from spicy_regs.vocabulary_mapping import lookup_agency

        assert spicy_regs.subject_catalog.descriptors()
        assert lookup_agency("regulations.gov:agency", "OPM")["status"] == "reviewed_mapping"
        assert "pyarrow" not in sys.modules
        """
    )
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_court_opinion_citation_and_search_udf_work_with_pyarrow_blocked():
    """Verify court_opinion_search_text scalar UDF and court_opinion_derived_pdf citation resolution need no pyarrow."""
    result = _run_without_pyarrow(
        """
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
        from mcp.types import CallToolResult

        from spicy_regs import mcp_server
        from spicy_regs.citation_sources import opinion_body_id
        from spicy_regs.court_text_search import register_court_text_search
        from spicy_regs.legislative_documents import body_version_id, court_opinion_document_key, field_registry
        from spicy_regs.sources import publication

        # 1. Verify DuckDB scalar fallback for court_opinion_search_text without pyarrow.
        with duckdb.connect() as con:
            register_court_text_search(con)
            rows = con.execute(
                "SELECT court_opinion_search_text('*Chevron* [deference](opinion:42)'), court_opinion_search_text(NULL)"
            ).fetchall()
            assert rows == [("Chevron deference", None)]

        # 2. Verify court_opinion_derived_pdf citation key derivation and resolve_document_citations without pyarrow.
        source_sha = "sha256:" + "1" * 64
        body_key = opinion_body_id("12345", source_sha)
        assert court_opinion_document_key(json.dumps(["12345", source_sha])) == body_key

        opinion_text = "Pursuant to 5 U.S.C. 552, the agency responded."
        text_sha = hashlib.sha256(opinion_text.encode("utf-8")).hexdigest()
        body_ver = body_version_id(text_sha)
        print_fields = [
            f["name"] for f in field_registry()["document_citations"]["fields"] if f["decision"] == "move-to-receipt"
        ]
        ctx_payload = base64.b64encode(
            zlib.compress(json.dumps([[None] for _ in print_fields], separators=(",", ":")).encode())
        ).decode()

        with TemporaryDirectory() as temp:
            root = Path(temp)
            bucket = root / "bucket"
            citations = root / "document_citations.parquet"
            outcomes = root / "document_citation_read_outcomes.parquet"
            extractions = root / "court_opinion_pdf_extractions.parquet"

            with duckdb.connect() as con:
                con.execute(
                    f\"\"\"COPY (SELECT
                        '{body_key}'::VARCHAR AS document_key,
                        'court_opinion_derived_pdf'::VARCHAR AS document_kind,
                        'usc'::VARCHAR AS cite_kind,
                        '5 USC 552'::VARCHAR AS target_key,
                        12::BIGINT AS span_start,
                        24::BIGINT AS span_end,
                        '5 U.S.C. 552'::VARCHAR AS matched_text,
                        'law_code_sections'::VARCHAR AS target_table,
                        false::BOOLEAN AS target_resolved,
                        NULL::VARCHAR AS target_rule,
                        false::BOOLEAN AS stated_by_index,
                        '{body_ver}'::VARCHAR AS body_version_id
                    ) TO '{citations}' (FORMAT PARQUET, KV_METADATA {{'spicy_regs.print_source_context.v1.0': '{ctx_payload}'}})\"\"\"
                )
                con.execute(
                    f\"\"\"COPY (SELECT
                        'smoke-gen'::VARCHAR AS generation_id,
                        'court_opinion_derived_pdf'::VARCHAR AS document_kind,
                        '{body_key}'::VARCHAR AS document_key,
                        '{body_ver}'::VARCHAR AS body_version_id,
                        '{text_sha}'::VARCHAR AS text_sha256,
                        'test-rule/1'::VARCHAR AS rule_set_version,
                        '2026-11-01T00:00:00Z'::VARCHAR AS read_at,
                        1::BIGINT AS citation_rows,
                        'court_opinion_pdf_extractions'::VARCHAR AS source_table,
                        'court-opinion-pdf-extractions'::VARCHAR AS input_family,
                        'sha256:{'b' * 64}'::VARCHAR AS input_generation,
                        'sha256:{'c' * 64}'::VARCHAR AS input_sha256
                    ) TO '{outcomes}' (FORMAT PARQUET)\"\"\"
                )
                con.execute(
                    f\"\"\"COPY (SELECT
                        '{body_key}'::VARCHAR AS opinion_body_id,
                        '{opinion_text}'::VARCHAR AS text_content
                    ) TO '{extractions}' (FORMAT PARQUET)\"\"\"
                )

            index = publication.empty_index()
            files = {}
            with duckdb.connect() as con:
                for family, char, tables in (
                    ("print-citations", "a", [citations, outcomes]),
                    ("court-opinion-pdf-extractions", "b", [extractions]),
                ):
                    digest = char * 64
                    prefix = f"generations/{family}/{digest}"
                    entries = {}
                    for path in tables:
                        raw = path.read_bytes()
                        rel = f"{prefix}/{path.name}"
                        dest = bucket / rel
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(path, dest)
                        files[rel] = dest
                        cols = [[r[0], r[1]] for r in con.execute(
                            "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [str(path)]
                        ).fetchall()]
                        count = con.execute(
                            "SELECT count(*) FROM read_parquet(?, hive_partitioning=false)", [str(path)]
                        ).fetchone()
                        assert count is not None
                        entries[path.name] = {
                            "sha256": "sha256:" + hashlib.sha256(raw).hexdigest(),
                            "byteSize": len(raw),
                            "rows": int(count[0]),
                            "columns": cols,
                        }
                    index["families"][family] = {
                        "prefix": prefix,
                        "logicalId": f"urn:spicy-regs:family:{family}",
                        "artifactDigest": f"sha256:{digest}",
                        "tables": entries,
                    }

            def fetch(_base, member, target, *_args, **_kwargs):
                shutil.copyfile(files[member.path], target)
                return True

            async def run():
                server = mcp_server.build_server()
                res = await server.call_tool(
                    "resolve_document_citations",
                    {"document_kind": "court_opinion_derived_pdf", "document_key": body_key},
                )
                assert isinstance(res, CallToolResult) and isinstance(res.structured_content, dict)
                payload = res.structured_content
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
                    asyncio.run(run())
                finally:
                    mcp_server._reset_connection_cache()

        assert "pyarrow" not in sys.modules
        """
    )
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_runtime_readers_does_not_import_installed_pyarrow_without_pandas():
    """Simulate CI .venv (pyarrow installed, pandas absent) and prove pyarrow is never imported."""
    script = textwrap.dedent(
        f"""
        import importlib.abc
        import runpy
        import sys

        class BlockPandas(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path, target=None):
                if fullname == "pandas" or fullname.startswith("pandas."):
                    raise ModuleNotFoundError("Simulated CI env without optional pandas")
                return None

        sys.meta_path.insert(0, BlockPandas())
        runpy.run_path({str(ROOT / "deploy/cloudflare/runtime_readers.py")!r}, run_name="__main__")
        assert "pyarrow" not in sys.modules
        """
    )
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_legislative_duckdb_schema_matches_arrow_subject_schema_for_all_datasets():
    from spicy_regs.legislative_documents import duckdb_schema, field_registry, subject_schema
    from spicy_regs.native_types import described_schema

    for dataset, spec in sorted(field_registry().items()):
        if spec.get("processing_only"):
            continue
        arrow = subject_schema(dataset)
        expected = tuple(
            (name, dtype, arrow.field(name).nullable)
            for name, dtype in described_schema(arrow)
        )
        assert duckdb_schema(dataset) == expected, f"duckdb_schema mismatch for {dataset}"
