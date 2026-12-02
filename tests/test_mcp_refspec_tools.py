"""RefSpec's optional readers: real wheel, sealed pack, and hermetic admission tests."""

import asyncio
import hashlib
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from importlib.metadata import version
from pathlib import Path
from time import monotonic
from types import ModuleType
from unittest.mock import Mock

import httpx
import pytest
from deploy.cloudflare.refspec_smoke import (
    AGENCIES_SCHEME, AGENCY_ID, AGENCY_LABEL, TOPICS_SCHEME, TRANSITION, build_fixture_pack,
)
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from spicy_regs import mcp_server, refspec_tools as tools
from spicy_regs.identifiers import normalize_rin
from tests.test_mcp_server import _tool_data

WHEEL = Path(__file__).parents[1] / "vendor/refspec-0.1.0.dev31-py3-none-any.whl"


@pytest.fixture(autouse=True)
def isolated_pack_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(tools, "_CACHE_ROOT", tmp_path / "cache")
    for suffix in ("PATH", "URL", "SHA256"):
        monkeypatch.delenv(f"SPICY_REGS_REFSPEC_PACK_{suffix}", raising=False)
    tools._open_pack.cache_clear()
    yield
    tools._open_pack.cache_clear()


@pytest.fixture
def refspec_wheel(monkeypatch):
    monkeypatch.syspath_prepend(str(WHEEL))
    assert str(tools.import_module("refspec.atlas.vocabulary_pack").__file__).startswith(f"{WHEEL}/")


@pytest.fixture
def fixture_pack(refspec_wheel, tmp_path, monkeypatch):
    source = tmp_path / "fixture.sqlite"
    build_fixture_pack(source)
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_PATH", str(source))
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_SHA256", digest)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: pytest.fail("Local pack triggered a download"))
    return source, digest


def test_real_v3_pack_through_mcp(fixture_pack, monkeypatch):
    source, digest = fixture_pack
    monkeypatch.setattr(mcp_server, "_get_connection", lambda: pytest.fail("Concept lookup opened source tables"))

    args = {"query": AGENCY_LABEL, "limit": 1, "schemes": [AGENCIES_SCHEME]}
    server = mcp_server.build_server()
    reply = _tool_data(server, "lookup_concept", args)
    assert reply["status"] == "ok" and reply["match_tier"] == "exact" and reply["corrected_query"] is None
    assert reply["query"] == args["query"]
    assert reply["provenance"] == {
        "pack_profile": "us-civic-core",
        "pack_sha256": digest,
        "release_manifest_sha256": None,
        "release_url": None,
    }
    concept, = reply["concepts"]
    assert (concept["label"], concept["id"]) == (AGENCY_LABEL, AGENCY_ID)
    assert concept["scheme"] == AGENCIES_SCHEME and concept["definition"] and concept["score"] is None
    assert concept["aliases"] == ["FNS"] and concept["transitions"] == [TRANSITION]
    corrected = _tool_data(server, "lookup_concept", {"query": "nutritoin", "schemes": [AGENCIES_SCHEME], "limit": 1})
    assert corrected["match_tier"] == "spelling_corrected" and corrected["corrected_query"] == "nutrition"
    assert [row["id"] for row in corrected["concepts"]] == [AGENCY_ID]
    assert str(source.parent) not in json.dumps(reply)
    assert tools.lookup_concept("qzxwvplm")["concepts"] == []
    assert tools.lookup_concept(AGENCY_LABEL, schemes=[TOPICS_SCHEME])["concepts"] == []
    assert tools.lookup_concept("School meals", schemes=[TOPICS_SCHEME])["concepts"][0]["scheme"] == TOPICS_SCHEME
    long_uri = "urn:fixture:" + "x" * (256 - len("urn:fixture:"))
    max_schemes = [
        AGENCIES_SCHEME, long_uri, "urn:fixture:topic?+resolver", "urn:fixture:topic?=query",
        "urn:fixture:topic?+resolver?arg?=query?arg#fragment?arg", "https://example.com/topic?query",
        *(f"urn:fixture:{i}" for i in range(19)),
    ]
    assert _tool_data(server, "lookup_concept", args | {"schemes": max_schemes}) == reply

    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_SHA256", "0" * 64)
    failure = _tool_data(server, "lookup_concept", args)
    assert failure["error"]["code"] == "pack_unavailable" and "SHA-256" in failure["error"]["message"]


def test_named_law_scope_preserves_sources_and_flags_weak_candidates(synthetic_pack, monkeypatch):
    source, _, _, reader = synthetic_pack
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_PATH", str(source))
    lookup = reader.open.return_value.lookup_with_meta_sync
    law = {
        "id": "urn:fixture:named-law", "label": "Example Act", "labels": [],
        "scheme": tools.NAMED_LAW_SCHEME, "release": "urn:fixture:release", "definition": "Example law",
        "sourceRecord": "https://example.invalid/captured", "publisherUrl": "https://example.invalid/current#Example",
    }
    server = mcp_server.build_server()
    args = {"query": "Where is the funding law?", "scope": "named_law", "limit": 3}
    lookup.return_value = {"concepts": [law], "correctedQuery": None, "tier": "bm25_or"}
    reply = _tool_data(server, "lookup_concept", args)
    lookup.assert_called_once_with(args["query"], limit=3, schemes=(tools.NAMED_LAW_SCHEME,))
    assert reply["match_tier"] == "bm25_or" and reply["clarification"]
    concept, = reply["concepts"]
    assert concept["source_record"] == law["sourceRecord"]
    assert concept["publisher_url"] == law["publisherUrl"]
    assert concept["release"] == law["release"]

    lookup.return_value = {"concepts": [], "correctedQuery": None, "tier": "empty"}
    absent = _tool_data(server, "lookup_concept", args | {"query": "qzxwvplm"})
    assert absent["concepts"] == [] and "clarification" not in absent


def test_new_pooled_connections_see_verified_snapshot_after_cache_replacement(fixture_pack, tmp_path):
    source, digest = fixture_pack
    before = tools.lookup_concept(AGENCY_LABEL, limit=1)
    assert [row["id"] for row in before["concepts"]] == [AGENCY_ID]
    cached = tmp_path / "cache" / digest / "vocabulary-pack.sqlite"
    opened = tools._open_pack(str(source), tools.REFSPEC_PACK_URL, digest)
    assert opened is not None
    reader = opened.reader
    snapshot = reader.pack_path
    assert snapshot.parent != cached.parent.resolve()
    assert snapshot.parent.stat().st_mode & 0o777 == 0o700
    assert snapshot.stat().st_mode & 0o777 == 0o444 and snapshot.stat().st_nlink == 1
    assert snapshot.read_bytes() == cached.read_bytes()

    replacement = tmp_path / "replacement"
    replacement.write_bytes(b"not a database")
    replacement.chmod(0o444)
    replacement.replace(cached)
    # Force a new SQLite connection; reusing the original one could hide the bug.
    with reader._pool.borrow(), ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: tools.lookup_concept(AGENCY_LABEL, limit=1), range(24)))
    assert replies == [before] * 24


@pytest.fixture
def synthetic_pack(tmp_path, monkeypatch):
    # This fixture tests the transport and cache, not the Atlas SQLite schema.
    source = tmp_path / "source.sqlite"
    with closing(sqlite3.connect(source)) as conn, conn:
        conn.execute("CREATE TABLE pack_meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO pack_meta VALUES ('pack_profile', 'us-civic-core')")
    body = source.read_bytes()
    digest = hashlib.sha256(body).hexdigest()
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_SHA256", digest)

    runtime = ModuleType("refspec.atlas.vocabulary_pack")
    class PackError(RuntimeError):
        pass

    runtime.__dict__["VocabularyPackError"] = PackError
    pack = Mock()
    pack.lookup_with_meta_sync.return_value = {"concepts": [], "correctedQuery": "test", "tier": "spelling_corrected"}
    reader = Mock()
    reader.open.return_value = pack
    runtime.__dict__["AtlasVocabularyPack"] = reader
    monkeypatch.setattr(tools, "_optional_module", lambda name: runtime)
    return source, body, digest, reader


@pytest.fixture
def mock_http(monkeypatch):
    http_client = httpx.AsyncClient

    def install(body: bytes, status: int = 200):
        requests = []

        def handle(request):
            requests.append(request)
            return httpx.Response(status, stream=httpx.ByteStream(body))

        monkeypatch.setattr(httpx, "AsyncClient",
                            lambda **kwargs: http_client(transport=httpx.MockTransport(handle), **kwargs))
        return requests

    return install


def test_download_checks_digest_before_publish_and_reuses_open_pack(synthetic_pack, mock_http, tmp_path, monkeypatch):
    _, body, digest, reader = synthetic_pack
    requests = mock_http(body)
    url = "https://pack.invalid/immutable.sqlite"
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_URL", url)
    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: tools.lookup_concept("test", 1, [AGENCIES_SCHEME]), range(12)))
    request, = requests
    assert request.method == "GET" and str(request.url) == url
    assert request.headers["user-agent"] == f"spicy-regs-mcp/{version('spicy-regs')}"
    assert request.headers["accept-encoding"] == "identity"
    cached = tmp_path / "cache" / digest / "vocabulary-pack.sqlite"
    assert cached.read_bytes() == body and list(cached.parent.iterdir()) == [cached]
    assert cached.stat().st_mode & 0o777 == 0o444
    assert cached.parent.stat().st_mode & 0o777 == 0o700
    reader.open.assert_called_once()
    snapshot, = reader.open.call_args.args
    assert snapshot != cached.resolve() and snapshot.read_bytes() == body
    reader.open.return_value.lookup_with_meta_sync.assert_called_with("test", limit=1, schemes=(AGENCIES_SCHEME,))
    assert all(reply == replies[0] for reply in replies)
    assert replies[0]["match_tier"] == "spelling_corrected" and replies[0]["corrected_query"] == "test"
    assert replies[0]["provenance"]["release_manifest_sha256"] is None
    assert str(tmp_path) not in json.dumps(replies[0])

    tools._open_pack.cache_clear()  # Simulate a process restart using the on-disk cache.
    assert not snapshot.exists()
    assert tools.lookup_concept("test")["status"] == "ok"
    assert len(requests) == 1 and reader.open.call_count == 2
    tools._open_pack.cache_clear()
    cached.chmod(0o600)
    cached.write_bytes(b"tampered")
    cached.chmod(0o400)
    reply = tools.lookup_concept("test")
    assert reply["error"]["code"] == "pack_unavailable"
    assert "SHA-256" in reply["error"]["message"]
    assert len(requests) == 1 and reader.open.call_count == 2


@pytest.mark.parametrize(("failure", "message"), [
    ("digest", "SHA-256"), ("oversize", "size limit"), ("redirect", "could not be downloaded"),
])
def test_download_never_publishes_failed_admission(failure, message, synthetic_pack, mock_http, monkeypatch, tmp_path):
    _, body, digest, reader = synthetic_pack
    if failure == "oversize":
        monkeypatch.setattr(tools, "_PACK_MAX_BYTES", len(body) - 1)
    requests = mock_http(b"tampered" if failure == "digest" else body, 302 if failure == "redirect" else 200)
    reply = tools.lookup_concept("test")
    assert reply["error"]["code"] == "pack_unavailable" and message in reply["error"]["message"]
    assert len(requests) == 1
    assert not list((tmp_path / "cache" / digest).iterdir())
    reader.open.assert_not_called()


@pytest.mark.parametrize("phase", ["headers", "body"])
def test_trickling_download_releases_pack_lock_and_leaves_other_tools_responsive(
    phase, synthetic_pack, monkeypatch, tmp_path,
):
    source, _, digest, _ = synthetic_pack
    # Keep a single slot in each pool so another tool cannot mask shared-pool starvation.
    monkeypatch.setattr(mcp_server, "TOOL_CONCURRENCY", 1)
    monkeypatch.setattr(tools, "_DOWNLOAD_TIMEOUT_SECONDS", 0.75)
    monkeypatch.setattr(tools, "_PACK_LOCK_TIMEOUT_SECONDS", 0.1)
    http_client = httpx.AsyncClient

    class LoopbackTransport(httpx.AsyncHTTPTransport):
        async def handle_async_request(self, request):
            # Keep the production HTTPS validation; use plain HTTP on the test socket.
            request.url = request.url.copy_with(scheme="http")
            return await super().handle_async_request(request)

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: http_client(transport=LoopbackTransport(), **kw))

    async def exercise():
        started, disconnected = asyncio.Event(), asyncio.Event()

        async def trickle(reader, writer):
            try:
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\n")
                if phase == "body":
                    writer.write(b"Content-Length: 1024\r\n\r\n")
                started.set()
                for _ in range(90):
                    writer.write(b"x")
                    await writer.drain()
                    try:
                        if await asyncio.wait_for(reader.read(1), timeout=0.025) == b"":
                            disconnected.set()
                            return
                    except TimeoutError:
                        continue
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(trickle, "127.0.0.1", 0) as peer:
            port = peer.sockets[0].getsockname()[1]
            monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_URL", f"https://127.0.0.1:{port}/pack")
            server = mcp_server.build_server()

            async def call(name, args):
                result = await server.call_tool(name, args)
                assert isinstance(result, CallToolResult) and isinstance(result.structured_content, dict)
                return result.structured_content

            start = monotonic()
            pending = asyncio.create_task(call("lookup_concept", {"query": "test"}))
            await asyncio.wait_for(started.wait(), 1.5)
            other = await asyncio.wait_for(call("explain_identifier", {"value": "42 CFR 483.35"}), 0.4)
            assert other["kind"] == "cfr" and not pending.done()

            lock_wait, worker_wait = await asyncio.wait_for(asyncio.gather(
                asyncio.to_thread(tools.lookup_concept, "test"),
                call("lookup_concept", {"query": "test"}),
            ), tools._PACK_LOCK_TIMEOUT_SECONDS + 0.15)
            assert lock_wait["error"]["code"] == "pack_unavailable" and "busy" in lock_wait["error"]["message"]
            assert worker_wait == lock_wait
            assert not pending.done()
            failed = await asyncio.wait_for(pending, 1.5)
            assert monotonic() - start < 1.5
            assert failed["error"]["code"] == "pack_unavailable" and "time limit" in failed["error"]["message"]
            await asyncio.wait_for(disconnected.wait(), 0.4)
            assert not tools._PACK_LOCK.locked()
            assert not list((tmp_path / "cache" / digest).iterdir())

            monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_PATH", str(source))
            assert (await call("lookup_concept", {"query": "test"}))["status"] == "ok"

    asyncio.run(exercise())


@pytest.mark.parametrize("unsafe", ["symlink", "fifo", "directory", "writable", "hard-link"])
def test_unsafe_cached_file_refuses_without_download(unsafe, synthetic_pack, mock_http, tmp_path):
    source, body, digest, reader = synthetic_pack
    requests = mock_http(body)
    root = tmp_path / "cache"
    root.mkdir(mode=0o700)
    directory = root / digest
    directory.mkdir(mode=0o700)
    cached = directory / "vocabulary-pack.sqlite"
    if unsafe == "symlink":
        cached.symlink_to(source)
    elif unsafe == "fifo":
        os.mkfifo(cached)
    elif unsafe == "directory":
        cached.mkdir()
    elif unsafe == "writable":
        cached.write_bytes(body)
    else:
        source.chmod(0o444)
        os.link(source, cached)
    reply = tools.lookup_concept("test")
    assert reply["error"]["code"] == "pack_unavailable" and str(tmp_path) not in json.dumps(reply)
    assert not requests
    reader.open.assert_not_called()


def test_local_override_cannot_use_a_cached_pack_to_bypass_verification(synthetic_pack, monkeypatch):
    source, _, _, reader = synthetic_pack
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_PATH", str(source))
    assert tools.lookup_concept("test")["status"] == "ok"
    tools._open_pack.cache_clear()
    source.write_bytes(b"tampered")
    assert "SHA-256" in tools.lookup_concept("test")["error"]["message"]
    reader.open.assert_called_once()


@pytest.fixture
def without_refspec(monkeypatch):
    def missing(name):
        raise ModuleNotFoundError("No module named 'refspec'", name="refspec")

    monkeypatch.setattr(tools, "import_module", missing)


def test_absent_refspec_leaves_structural_explanations_available(without_refspec, monkeypatch):
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: pytest.fail("Downloaded with no runtime"))
    server = mcp_server.build_server()
    assert _tool_data(server, "lookup_concept", {"query": "food"})["error"]["code"] == "refspec_unavailable"
    for value in ("CP26-20-000", "Docket No. CP26-20-000", "FERC ER24-123-000"):
        assert tools.explain_identifier(value)["error"]["code"] == "refspec_unavailable"
    assert tools.explain_identifier("OMB Control No. 0581-0006")["error"]["code"] == "refspec_unavailable"
    assert tools.explain_identifier("42 CFR 483.35")["kind"] == "cfr"
    assert tools.explain_identifier("made-up nonsense")["status"] == "unrecognized"


@pytest.mark.parametrize("example", ["Docket No. CP26-20-000", "FERC CP26-20-000", "ER24-123-000"])
def test_published_ferc_prefix_through_mcp(example, refspec_wheel):
    result = _tool_data(mcp_server.build_server(), "explain_identifier", {"value": example})
    assert result["status"] == "explained" and result["kind"] == "ferc_docket"
    assert result["basis"] == "published_prefix" and example.endswith(result["subject"])
    prefix = result["ferc_docket_prefix"]
    assert prefix["prefix"] == result["subject"][:2]
    assert prefix["definition"] and prefix["status"] == "active"
    assert prefix["source_sha256"] == "sha256:c32efae9f51a70b6f955821d2fb3d3025995ef0e17e57bf2d32dfa16c2508dcb"


@pytest.mark.parametrize("runtime", ["refspec_wheel", "without_refspec"])
def test_ferc_hydropower_project_with_or_without_wheel(runtime, request):
    request.getfixturevalue(runtime)
    result = _tool_data(mcp_server.build_server(), "explain_identifier", {"value": "FERC P-1234"})
    if runtime == "refspec_wheel":
        assert result["status"] == "explained" and result["kind"] == "ferc_docket"
        assert result["subject"] == "P-1234" and result["ferc_docket_prefix"]["prefix"] == "P"
    else:
        assert result["status"] == "error" and result["error"]["code"] == "refspec_unavailable"


@pytest.mark.parametrize(("example", "kind", "subject", "details"), [
    ("42 CFR 483.35", "cfr", "42 CFR 483.35", {"title": 42, "part": "483", "section": "483.35"}),
    ("18 C.F.R. § 157.5", "cfr", "18 CFR 157.5", {"section": "157.5"}),
    ("0938-av25", "rin", "0938-AV25", {"agency_code": "0938", "action_evidence_eligible": True}),
    ("0648-XC39", "rin", "0648-XC39", {"action_evidence_eligible": False}),
    ("2024-12345", "federal_register_document", "2024-12345", {"year": 2024, "sequence": "12345"}),
    ("FR Doc. 2026-1848", "federal_register_document", "2026-1848", {"year": 2026, "sequence": "1848"}),
    ("89 FR 40876", "federal_register_citation", "89 FR 40876", {"volume": 89, "page": 40876}),
    ("89 F.R. 40876", "federal_register_citation", "89 FR 40876", {"volume": 89, "page": 40876}),
    ("42 U.S.C. 1395", "usc", "42 U.S.C. 1395", {"title": 42, "section": "1395"}),
    ("15 U.S.C. § 4652", "usc", "15 U.S.C. 4652", {"title": 15, "section": "4652"}),
])
def test_structural_identifier_explanations_need_no_optional_runtime(example, kind, subject, details, monkeypatch):
    monkeypatch.setattr(tools, "_optional_module", lambda name: pytest.fail(f"Unexpected import {name}"))
    result = tools.explain_identifier(example)
    assert result["status"] == "explained" and result["basis"] == "identifier_structure"
    assert result["kind"] == kind and result["subject"] == subject and result["statement"]
    assert {key: result[key] for key in details} == details


@pytest.mark.parametrize("value", ["0581-0006", "1545-1945", "2026-1848", "0581–0006"])
def test_bare_four_digit_pairs_require_a_label(value, without_refspec):
    reply = _tool_data(mcp_server.build_server(), "explain_identifier", {"value": value})
    assert reply["status"] == "ambiguous"
    assert reply["possible_kinds"] == ["federal_register_document", "omb_control_number"]
    assert "printed label" in reply["statement"]


@pytest.mark.parametrize(("number", "references"), [
    ("0581-0006", ["202308-0581-004"]),
    ("0693-0103", ["202406-0693-001", "202509-0925-001CF"]),
    ("1545-1945", ["202504-1545-004"]),
    ("0000-0000", []),
])
def test_labeled_omb_lookup_preserves_the_dated_inventory(number, references, refspec_wheel):
    reply = _tool_data(mcp_server.build_server(), "explain_identifier", {"value": f"OMB Control No. {number}"})
    assert reply["status"] == ("explained" if references else "not_in_inventory")
    assert reply["kind"] == "omb_control_number" and reply["subject"] == number
    inventory = reply["omb_inventory"]
    assert [row["reference"] for row in inventory["requests"]] == references
    assert inventory["report_date"] == "2026-11-29" and inventory["source_url"].endswith("?type=inventory")
    assert inventory["source_sha256"] and inventory["history_url"].endswith(f"ombControlNumber={number}")
    if not references:
        assert reply["reason"] == "omb_control_number_not_in_inventory"
        assert inventory["report_date"] in reply["statement"]


@pytest.mark.parametrize(("value", "reference", "title"), [
    ("OMB No. 1615-0040", "202607-1615-003", "Application for Employment Authorization"),
    ("OMB No.1615-0047", "202401-1615-009", "Employment Eligibility Verification"),
])
def test_verbatim_omb_labels_through_mcp(value, reference, title, refspec_wheel):
    reply = _tool_data(mcp_server.build_server(), "explain_identifier", {"value": value})
    assert reply["status"] == "explained" and reply["kind"] == "omb_control_number"
    request, = reply["omb_inventory"]["requests"]
    assert (request["reference"], request["title"]) == (reference, title)


@pytest.mark.parametrize("example", [
    "plugh", "PT-2026-0001", "See 42 CFR 483.35", "42 CFR §§ 483.35 and 483.40",
    "Docket No. R-1835", "FERC QZ26-20-000", "48 USC", "01-02",
])
def test_identifier_abstention(example, refspec_wheel):
    assert tools.explain_identifier(example)["status"] == "unrecognized"


@pytest.mark.parametrize("runtime", ["refspec_wheel", "without_refspec"])
@pytest.mark.parametrize("value", ["0938-ß25", "FERC made-up nonsense", "Docket No. P-7915", "Project No. CP26-20-000"])
def test_identifier_abstention_with_or_without_wheel(runtime, value, request):
    request.getfixturevalue(runtime)
    assert _tool_data(mcp_server.build_server(), "explain_identifier", {"value": value})["status"] == "unrecognized"


@pytest.mark.parametrize("value", ["0938-ß25", "0938-ıA25", "0938-AK25", "０９３８-AA25", "0938–AA25"])
def test_rin_abstains_on_non_ascii_shape(value):
    assert normalize_rin(value) is None


@pytest.mark.parametrize("kwargs", [
    {"query": " "}, {"query": "a" * 201}, {"query": 10}, {"limit": 0}, {"limit": 51}, {"limit": True},
    {"schemes": "urn:foo"}, {"schemes": [None]},
])
def test_bad_concept_inputs_refused_before_runtime(kwargs, monkeypatch):
    monkeypatch.setattr(tools, "_optional_module", lambda name: pytest.fail(f"Unexpected import {name}"))
    with pytest.raises(ValueError, match=next(iter(kwargs))):
        tools.lookup_concept(**({"query": "test"} | kwargs))


@pytest.mark.parametrize("schemes", [
    [], [""], [" "], ["urn:foo"], ["urn:fixture:"], ["urn:fixture:bad value"],
    ["urn:fixture:topic?oops"], ["urn:fixture:topic?+"], ["urn:fixture:topic?="], ["urn:fixture:topic?+resolver?="],
    ["urn:fixture:bad\u00a0value"], ["https://example.com/\x00"], ["https://example.com/\n"],
    ["https:///scheme"], ["https://[bad]/scheme"], ["https://example.com:99999/scheme"],
    ["https://example.com/bad%2"], ["file:///scheme"],
    ["urn:fixture:" + "x" * (257 - len("urn:fixture:"))], [f"urn:fixture:{i}" for i in range(26)],
])
def test_invalid_schemes_refused_before_pack_in_python_and_mcp(schemes, monkeypatch):
    lock = Mock()
    lock.acquire.side_effect = AssertionError("Invalid scheme filter attempted pack admission")
    monkeypatch.setattr(tools, "_PACK_LOCK", lock)
    with pytest.raises(ValueError, match="schemes"):
        tools.lookup_concept("test", schemes=schemes)
    with pytest.raises(ToolError, match="schemes"):
        _tool_data(mcp_server.build_server(), "lookup_concept", {"query": "test", "schemes": schemes})
    lock.acquire.assert_not_called()


@pytest.mark.parametrize("value", [" ", "x" * 257, 42])
def test_bad_identifier_inputs_refused(value):
    with pytest.raises(ValueError, match="value"):
        tools.explain_identifier(value)
