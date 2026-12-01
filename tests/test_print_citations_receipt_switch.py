"""Compare the scheduled print/held producers and citation MCP across the receipt cutover."""

import gzip
import argparse
import base64
import json
from pathlib import Path
import shutil

import duckdb
from mcp.server.mcpserver.exceptions import ToolError
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import cli, mcp_server, native_conversion, subject_catalog
from spicy_regs.citation_sources import TEXT_SOURCES, document_key
from spicy_regs.etl_receipts import DatasetPolicy, ReceiptContext, receipt_policies, write_dataset
from spicy_regs.generations import verify_generation
from spicy_regs.legislative_documents import field_registry, native_document_key
from spicy_regs.legislative_tables import as_builder_input, to_public, write_read_outcomes
from spicy_regs.local_data import local_selection
from spicy_regs.native_types import described_schema
from spicy_regs.navigation_read_outcomes import POLICIES
from spicy_regs.pipelines.rollups import held_citations, print_citations
from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors
from tests.receipt_era_rollup import ReceiptEraRollup
from spicy_regs.receipt_switch import receipt_files, table_differences
from spicy_regs.selected_generations import SelectedDataset, remember_selection
from spicy_regs.sources import publication
from spicy_regs.transforms import build_print_citations, read_checkpoints
from spicy_regs.transforms.held_citations import NAMESPACE, build_held_citations, parse_selections, write_citation_reads
from tests.test_citation_receipts import occurrence, select
from tests.test_legislative_receipts import retained, row
from tests.test_mcp_server import _tool_data
from tests.test_print_citations import (
    BUDGET_ID, BUDGET_PAGES, CRPT_ID, REPORT_PAGES, _Acquirer, _listing, _NoRosters, _package, _Reader,
)
from tests.test_receipts_retired import pin_archive

DIGEST = "9b04e91b5209f19af9150552b3e9d667e5312497fcc3d6ba2409ed84388b6ff9"
PRINT = print_citations.PrintCitationsRollup
HELD = held_citations.HeldCitationsRollup
OUTCOMES = "document_citation_read_outcomes"
FILE_OUTCOMES = "print_citations_document_file_outcomes"
BASE = "https://print-citations.test"
INPUT_PIN = {"family": "comments", "artifactDigest": "sha256:" + "a" * 64, "sha256": "sha256:" + "b" * 64}
SELECTIONS = [{"kind": "comment_inline", "keys": [key]} for key in ("empty", "cited")]
RECORD_SELECTION = {"kind": "communication_record_entry", "keys": ["119", "EC", "5"]}
RECORD_KEY = '["119","EC","5"]'
RECORD_TEXT = "Public Law No: 118-11 was enacted."
HOUSE_PIN = {"family": "house-communications", "artifactDigest": "sha256:" + "f" * 64}



class ReceiptEraPrint(ReceiptEraRollup):
    name = "print-citations"
    outputs = PRINT.source_outputs

    def build(self, output_dir):
        def builder(work, *, download_prior):
            paths = print_citations.build_print_citations(work, download_prior=download_prior)
            citations = paths[3]
            cursor = duckdb.connect()
            with cursor:
                cursor.execute("CREATE TABLE comments(comment_id VARCHAR, comment VARCHAR)")
                cursor.execute("INSERT INTO comments VALUES ('empty', 'No citations here.'), ('cited', 'See 5 U.S.C. 552.')")
                cursor.execute(
                    "CREATE TABLE house_communications (congress INTEGER, communication_type VARCHAR, "
                    "number VARCHAR, record_entry_text VARCHAR)"
                )
                cursor.execute("INSERT INTO house_communications VALUES (119, 'EC', '5', ?)", [RECORD_TEXT])
                citations = build_held_citations(
                    work, cursor=cursor, selections=parse_selections([*SELECTIONS, RECORD_SELECTION]),
                    input_pins={"comments": INPUT_PIN, "house_communications": HOUSE_PIN}, download_prior=download_prior,
                )
            return (*paths[:3], citations, write_citation_reads(work, citations))

        return self.build_receipts(output_dir, builder)


def _archived_root():
    path = Path(__file__).parent / "fixtures" / "receipt_archive" / f"{DIGEST}.json.gz"
    return json.loads(gzip.decompress(path.read_bytes()))


def test_live_root_matches_the_full_receipt_free_family():
    live = _archived_root()["spec"]
    assert PRINT.receipt_policies == HELD.receipt_policies == ()
    assert PRINT.outputs == HELD.outputs
    assert set(PRINT.outputs) == set(live["tables"])
    declared = {item["dataset"] for item in live["etlReceipts"]["policies"] if not subject_catalog.is_shared_log(item)}
    assert declared - {"legislative_document_file_states"} == set(PRINT.retired_receipt_datasets)
    assert set(PRINT.retired_receipt_datasets) <= subject_catalog.retired_receipt_datasets()
    assert subject_catalog.shared_receipt_logs() <= subject_catalog.retired_receipt_datasets()
    assert native_conversion._rollup_class("print-citations") is None
    for key, columns in PRINT().generation_schemas().items():
        assert [list(column) for column in columns] == live["tables"][key + ".parquet"]["columns"]


@pytest.fixture
def print_prior(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    monkeypatch.setattr(build_print_citations, "_now", lambda: "2026-11-28T00:00:00Z")
    calls = []
    bodies = {CRPT_ID: _package(CRPT_ID, pages=REPORT_PAGES), BUDGET_ID: _package(BUDGET_ID, pages=BUDGET_PAGES)}

    def build(work, **kwargs):
        reader = _Reader({"CRPT": [_listing(CRPT_ID, "Activity Report of the Committee")],
                          "BUDGET": [_listing(BUDGET_ID, "Mid-Session Review")]})
        acquirer = _Acquirer(bodies)
        calls.append(acquirer.asked)
        return build_print_citations.build_print_citations(
            work, reader=reader, acquirer=acquirer, rosters=_NoRosters(), **kwargs,
        )

    monkeypatch.setattr(print_citations, "build_print_citations", build)
    root = tmp_path / "night-0"
    retired = subject_catalog.retired_receipt_datasets()
    with monkeypatch.context() as patch:
        historical = set(PRINT.retired_receipt_datasets) | subject_catalog.shared_receipt_logs()
        patch.setattr(subject_catalog, "retired_receipt_datasets", lambda: retired - historical)
        ReceiptEraPrint(output_dir=root).run()
    old, = (root / "generations").iterdir()
    return root, old, calls


def _assert_switch_parity(legacy, current):
    for key in PRINT.outputs:
        name = key.removesuffix(".parquet")
        if name in POLICIES:
            assert pq.read_schema(legacy / key).equals(pq.read_schema(current / key))
            before = pq.read_table(legacy / key).drop(["generation_id"])
            after = pq.read_table(current / key).drop(["generation_id"])
            if name == FILE_OUTCOMES:
                # Mapped Parquet bytes change at cutover. File outcomes bind to
                # the new bytes while continuing to describe the original files.
                for member in (item for group in after["native_members"].to_pylist() for item in group):
                    actual = publication.file_identity(current / member["relative_path"])
                    assert (actual["sha256"], actual["bytes"]) == (member["sha256"], member["byte_size"])
                def checkpoints(table):
                    return {
                        (row["source_dataset"], key): base64.b64decode(meta["value_base64"])
                        for row in table.to_pylist() for meta in row["source_metadata"]
                        if (key := base64.b64decode(meta["key_base64"])).startswith(b"spicy_regs.read_checkpoints.")
                    }

                assert checkpoints(before) == checkpoints(after)
                before, after = (table.drop(["native_members", "original_byte_sha256", "source_metadata"])
                                 for table in (before, after))
            assert before.equals(after)
        else:
            assert not table_differences(current / key, legacy / key, key=field_registry()[name]["identity_fields"])


def test_two_nights_preserve_print_rows_and_observations(print_prior):
    root, old, calls = print_prior
    old_receipts = receipt_files(root)
    PRINT(output_dir=root).run()
    first, = set((root / "generations").iterdir()) - {old}
    PRINT(output_dir=root).run()
    _assert_switch_parity(old, first)
    assert calls == [[CRPT_ID, BUDGET_ID], [], []]
    assert receipt_files(root) == old_receipts
    assert receipt_files(first) == []
    assert "etlReceipts" not in verify_generation(first).root["spec"]
    for key in PRINT.outputs:
        assert (root / key).read_bytes() == (first / key).read_bytes(), key
    for key in PRINT.outputs[:4]:
        assert read_checkpoints.read_checkpoints(first / key, build_print_citations.CHECKPOINT_NAMESPACE)
    states = read_checkpoints.read_checkpoints(first / "document_citations.parquet", NAMESPACE)
    assert {state["document_key"] for state in states} == {"empty", "cited", RECORD_KEY}
    assert {state["findings"] for state in states} == {0, 1}
    prior = SelectedPriors(root / "probe", root=root, public_url="")
    assert prior.select("document_citation_reads").receipts is None
    assert {row["document_key"] for row in pq.read_table(prior.get("document_citation_reads")).to_pylist()} == {"empty", "cited", RECORD_KEY}


def _selection(tmp_path):
    manifest = tmp_path / "selection.json"
    manifest.write_text(json.dumps({"selections": SELECTIONS,
                                    "input_generations": {"comments": INPUT_PIN["artifactDigest"]}}))
    return manifest


@pytest.mark.parametrize("pipeline", [PRINT, HELD])
def test_stale_checkpoint_archive_refuses_before_build(tmp_path, monkeypatch, pipeline):
    index = publication.empty_index()
    index["families"]["print-citations"] = {
        "artifactDigest": "sha256:" + "e" * 64,
        "etlReceipts": {"datasets": ["document_citation_reads"]},
    }
    pin_archive(monkeypatch, tmp_path, {"document_citation_reads": {
        "family": "print-citations", "artifactDigest": "sha256:" + DIGEST,
        "publishedAt": "2026-11-28T07:17:39Z",
        "receipts": f"generations/print-citations/{DIGEST}/etl_receipts.parquet",
    }})
    monkeypatch.setenv("R2_PUBLIC_URL", BASE)
    monkeypatch.setattr(publication, "current_index", lambda _: index)
    monkeypatch.setattr(print_citations, "build_print_citations", lambda *_a, **_kw: pytest.fail("started build"))
    monkeypatch.setattr(HELD, "_observe_remote_inputs", lambda *_: pytest.fail("opened held-text inputs"))
    rollup = pipeline(**({"selection": _selection(tmp_path)} if pipeline is HELD else {}))
    with pytest.raises(publication.PublicationError, match="document_citation_reads leaves its receipts"):
        rollup.build(tmp_path / "output")
    rollup.output_dir = tmp_path / "output"
    with pytest.raises(publication.PublicationError, match="document_citation_reads leaves its receipts"):
        rollup.run()


def _index_entry(family, generation, tables, receipts=None, datasets=(), generation_id="test"):
    prefix = f"generations/{family}/{generation}"
    paths = {prefix + "/" + path.name: path for path in tables}
    entry = {"prefix": prefix, "logicalId": f"urn:test:{family}", "artifactDigest": "sha256:" + generation, "tables": {}}
    for path in tables:
        pin = publication.file_identity(path)
        entry["tables"][path.name] = {"sha256": pin["sha256"], "byteSize": pin["bytes"],
                                     "rows": pq.read_metadata(path).num_rows,
                                     "columns": [list(column) for column in described_schema(pq.read_schema(path))]}
    if receipts is not None:
        pin = publication.file_identity(receipts)
        paths[prefix + "/etl_receipts.parquet"] = receipts
        entry["etlReceipts"] = {"key": "etl_receipts.parquet", "sha256": pin["sha256"], "byteSize": pin["bytes"],
                                "rows": pq.read_metadata(receipts).num_rows, "datasets": list(datasets),
                                "columns": [list(col) for col in described_schema(pq.read_schema(receipts))],
                                "generationId": generation_id}
    return entry, paths


def _resolve(server, documents):
    return [_tool_data(server, "resolve_document_citations", {"document_kind": kind, "document_key": key})
            for kind, key in documents]


@pytest.mark.parametrize("mode", ["local-selection", "remote-index", "mixed-index"])
def test_mcp_parity_across_both_generations(print_prior, tmp_path, monkeypatch, mode):
    root, old, _ = print_prior
    PRINT(output_dir=root).run()
    current, = set((root / "generations").iterdir()) - {old}
    legacy_root = verify_generation(old).root["spec"]["etlReceipts"]
    docs = [("govinfo_package", CRPT_ID), ("budget_volume", BUDGET_ID),
            ("comment_inline", "empty"), ("comment_inline", "cited"), ("communication_record_entry", RECORD_KEY)]
    comments = [{"comment_id": "empty", "comment": "No citations here."},
                {"comment_id": "cited", "comment": "See 5 U.S.C. 552."}]
    from spicy_regs.transforms.regulations_receipts import write_held_dataset
    from tests.test_citation_receipts import connection
    from spicy_regs.fec_receipt_adapter import ReceiptAdapter
    from tests.test_mcp_admission_bounds import _remote_fixture

    mixed = mode == "mixed-index"
    raw = tmp_path / "comments-source.parquet"
    pq.write_table(pa.Table.from_pylist(comments), raw)
    comment_public, comment_receipts = write_held_dataset("comments", raw, tmp_path / "comment-bundle",
                                                          generation_id="comments-gen")
    target, _ = select(tmp_path / "target", "laws", [row("laws", law_id="118-public-11", congress="118",
                                                           law_type="public", number="11")])
    replies = []
    for receipt_era, generation in ((True, old), (False, current)):
        label = "legacy" if receipt_era else "current"
        store = {}
        index = publication.empty_index()
        print_receipts = old / "etl_receipts.parquet" if receipt_era else None
        house_public, house_receipts = _house_communication(tmp_path / label / "house", legacy=receipt_era or mixed)
        for family, token, tables, receipts, datasets, generation_id in (
            ("print-citations", "a" if receipt_era else "b", [generation / key for key in PRINT.outputs],
             print_receipts, [p["dataset"] for p in legacy_root["policies"]], legacy_root["generationId"]),
            ("comments", "c" if receipt_era else "d", [comment_public], comment_receipts if receipt_era or mixed else None,
             ["comments"], "comments-gen"),
            ("house-communications", "9" if receipt_era else "8", [house_public], house_receipts,
             ["house_communications"], "house-gen"),
            ("laws", "f", [target], None, [], "target"),
        ):
            entry, paths = _index_entry(family, token * 64, tables, receipts, datasets, generation_id)
            index["families"][family] = entry
            store.update(paths)
        if mixed:
            subject, receipts = select(tmp_path / label / "bills", "bill_sections", [
                row("bill_sections", bill_id="119-hr-1", version_code="ih", source="govinfo", seq="0", body="Bill text.")
            ])
            entry, paths = _index_entry("bill-family", "e" * 64, [subject], receipts,
                                        ["bill_sections"], "citation-generation")
            index["families"]["bill-family"] = entry
            store.update(paths)
        fetched = []

        def fetch(_base, member, target, *_args):
            fetched.append(member.path)
            assert receipt_era or mixed or member.key != "etl_receipts.parquet"
            shutil.copyfile(store[member.path], target)
            return True

        with monkeypatch.context() as patch:
            patch.setattr(publication, "fetch_member", fetch)
            if mixed and not receipt_era:
                bucket = tmp_path / "mixed-bucket"
                for path, source in store.items():
                    if not path.endswith("/etl_receipts.parquet"):
                        published = bucket / path
                        published.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(source, published)
                # The private adapter can fetch the real receipt stand-in. Any
                # eager receipt view would fail because the bucket has no sidecar.
                admitted = _remote_fixture(bucket, patch, index)
                patch.setattr(mcp_server, "_cached_connection", None)
                restored = []
                restore = ReceiptAdapter._selected_rows_with_policy

                def track_legacy_reads(adapter, table):
                    restored.append(table)
                    yield from restore(adapter, table)

                patch.setattr(ReceiptAdapter, "_selected_rows_with_policy", track_legacy_reads)
                server = mcp_server.build_server()
                nonlegacy = _resolve(server, docs[:-1])
                authority, = _resolve(server, [("communication_authority", RECORD_KEY)])
                assert authority["source_read"]["status"] == "not_read"
                assert "bill_sections" not in admitted
                assert not restored
                assert not any(path.endswith("/etl_receipts.parquet") for path in fetched)

                bill = TEXT_SOURCES["bill_section"]
                [held] = pq.read_table(subject).to_pylist()
                key = document_key("bill_section", tuple(str(held[column]) for column in bill.keys))
                bill_reply, = _resolve(server, [("bill_section", key)])
                assert bill_reply["source_read"]["status"] == "not_read"
                assert not restored
                assert not any(path.endswith("/etl_receipts.parquet") for path in fetched)

                replies.append(nonlegacy + _resolve(server, docs[-1:]))
                assert restored == ["house_communications"]
                assert [path for path in fetched if path.endswith("/etl_receipts.parquet")] == [
                    index["families"]["house-communications"]["prefix"] + "/etl_receipts.parquet"
                ]
            elif mode != "local-selection":
                # Expose the captured index with real immutable table members.
                # DuckDB reads local stand-ins for the public HTTPS views.
                patch.setattr(mcp_server, "DATA_DIR", None)
                with duckdb.connect(config={"threads": 2}) as con:
                    con.execute("CREATE TABLE _spicy_publication(snapshot VARCHAR)")
                    con.execute("INSERT INTO _spicy_publication VALUES (?)", [json.dumps(index)])
                    for entry in index["families"].values():
                        for key in entry["tables"]:
                            name = key.removesuffix(".parquet")
                            con.read_parquet(str(store[entry["prefix"] + "/" + key])).create_view(name)
                    patch.setattr(mcp_server, "_get_connection", lambda: con)
                    server = mcp_server.build_server()
                    replies.append(_resolve(server, docs))
            else:
                local = tmp_path / label
                datasets = {p["dataset"] for p in legacy_root["policies"]} if receipt_era else {
                    key.removesuffix(".parquet") for key in PRINT.outputs}
                remember_selection(local, [
                    SelectedDataset(name, (generation / (name + ".parquet"),) if name + ".parquet" in PRINT.outputs else (),
                                    print_receipts, legacy_root["generationId"] if receipt_era else "public-print")
                    for name in sorted(datasets)
                ] + [SelectedDataset("comments", (comment_public,), comment_receipts if receipt_era else None, "comments-gen"),
                     SelectedDataset("laws", (target,), None, "target"),
                     SelectedDataset("house_communications", (house_public,), house_receipts, "house-gen")])
                with connection(local, patch)[0]:
                    server = mcp_server.build_server()
                    replies.append(_resolve(server, docs))
                    with pytest.raises(ToolError, match="Internal"):
                        _tool_data(server, "query_sql", {
                            "sql": "SELECT * FROM _spicy_citation_processing_document_citation_reads"})
        if mode != "local-selection" and receipt_era:
            assert any(path.endswith("/etl_receipts.parquet") for path in fetched)
    before, after = replies
    assert after[2]["source_read"]["status"] == "read_none_found"
    assert OUTCOMES in after[2]["publication"]
    assert "document_citation_reads" in before[2]["publication"]
    assert after[0]["occurrences"] and after[1]["occurrences"] and after[3]["occurrences"] and after[4]["occurrences"]
    for legacy, current_reply in zip(before, after, strict=True):
        for field in ("source_read", "coverage", "occurrences", "occurrence_fields"):
            assert legacy[field] == current_reply[field]


def _house_communication(directory, *, legacy):
    current = DatasetPolicy.from_descriptor(subject_catalog.descriptors()["house_communications"])
    subject = {"communication_id": "119-ec-5", "congress": "119", "communication_type": "EC", "number": "5"}
    if legacy:
        policy = next(item for item in receipt_policies(current) if item.policy_version == "congress-subjects/1")
        row = dict.fromkeys(policy.subject_schema.names) | subject | {
            "source_fields": {"record_entry_text": RECORD_TEXT}, "source_metadata": {},
            "entry_kind": "row", "source_schema": {},
        }
        context = ReceiptContext("house-gen", "house-attempt", "house-test",
                                 [{"source_id": "house", "sha256": "9" * 64}])
        return write_dataset([(row, context)], directory, policy)
    directory.mkdir(parents=True)
    path = directory / "house_communications.parquet"
    pq.write_table(pa.Table.from_pylist([subject | {"record_entry_text": RECORD_TEXT}],
                                      schema=current.subject_schema), path)
    return path, None


def test_held_producer_reads_a_receipt_only_record_entry(tmp_path, monkeypatch):
    subject, receipts = _house_communication(tmp_path / "house", legacy=True)
    entry, paths = _index_entry("house-communications", "f" * 64, [subject], receipts,
                                ("house_communications",), "house-gen")
    index = publication.empty_index()
    index["families"]["house-communications"] = entry
    selection = tmp_path / "request.json"
    selection.write_text(json.dumps({"selections": [RECORD_SELECTION],
                                     "input_generations": {"house_communications": HOUSE_PIN["artifactDigest"]}}))
    pipeline = HELD(selection=selection)
    monkeypatch.setattr(publication, "current_index", lambda _: index)

    def fetch(_base, member, target):
        shutil.copyfile(paths[member.path], target)
        return True

    monkeypatch.setattr(publication, "fetch_member", fetch)
    pipeline._observe_remote_inputs(tmp_path, BASE)
    with duckdb.connect(config={"threads": 2}) as con:
        pipeline._bind_source(con, "house_communications", pipeline.source_members["house_communications"])
        assert con.execute("SELECT record_entry_text FROM house_communications").fetchall() == [(RECORD_TEXT,)]


def test_cutover_refuses_historical_court_keys_that_converge(tmp_path):
    kind = "court_opinion_derived_pdf"
    historical = json.dumps(["512", "sha256:" + "c" * 64])
    native = native_document_key(kind, historical)
    source = row(
        "document_citations", document_kind=kind, document_key=historical, cite_kind="public_law",
        target_key="118-public-11", span_start="1", text_sha256="sha256:" + "d" * 64,
    )
    raw = retained(tmp_path / "input", "document_citations", [source, source | {"document_key": native, "span_start": "2"}])
    output = tmp_path / "document_citations.parquet"
    with pytest.raises(ValueError, match="Historical citation keys converge"):
        to_public("document_citations", raw, output)
    assert not output.exists()


def _public_comment_citation_files(tmp_path, texts=None):
    texts = {"empty": "No citations here."} if texts is None else texts
    data = pa.Table.from_pylist([{"comment_id": key, "comment": text} for key, text in texts.items()])
    with duckdb.connect() as con:
        con.register("comments", data)
        raw = build_held_citations(
            tmp_path / "source", cursor=con,
            selections=parse_selections([{"kind": "comment_inline", "keys": [key]} for key in texts]),
            input_pins={"comments": INPUT_PIN}, download_prior=lambda *_: False,
        )
    citations = tmp_path / "document_citations.parquet"
    to_public("document_citations", raw, citations)
    outcomes = write_read_outcomes("document_citation_reads", write_citation_reads(tmp_path, raw),
                                   tmp_path / f"{OUTCOMES}.parquet", generation_id="test")
    comments = tmp_path / "comments.parquet"
    pq.write_table(data, comments)
    return citations, outcomes, comments


@pytest.fixture
def mixed_receipt_selection(tmp_path, monkeypatch):
    citations, outcomes, comments = _public_comment_citation_files(tmp_path)
    bill, bill_receipts = select(tmp_path / "bills", "bill_sections", [
        row("bill_sections", bill_id="119-hr-1", version_code="ih", source="govinfo", seq="0", body="Bill text.")
    ])
    house, house_receipts = _house_communication(tmp_path / "house", legacy=True)
    index = publication.empty_index()
    files = {}
    for family, digest, tables, receipts, datasets, generation in (
        ("print-citations", "a", [citations, outcomes], None, (), "public-print"),
        ("comments", "b", [comments], None, (), "public-comments"),
        ("bill-family", "c", [bill], bill_receipts, ("bill_sections",), "citation-generation"),
        ("house-communications", "d", [house], house_receipts, ("house_communications",), "house-gen"),
    ):
        entry, paths = _index_entry(family, digest * 64, tables, receipts, datasets, generation)
        index["families"][family] = entry
        files.update(paths)
    fetched = []

    def fetch(_base, member, path, *_args, **_kwargs):
        fetched.append(member.path)
        shutil.copyfile(files[member.path], path)
        return True

    monkeypatch.setattr(publication, "load_index", lambda _: index)
    monkeypatch.setattr(publication, "fetch_member", fetch)
    monkeypatch.setattr(mcp_server, "_cached_connection", None)
    monkeypatch.setattr(mcp_server, "_last_pointer_refresh_at", None)
    return index, files, bill, fetched


def test_public_citations_do_not_reopen_receipts_from_warm_remote_sql(mixed_receipt_selection, tmp_path, monkeypatch):
    from tests.test_mcp_admission_bounds import _remote_fixture

    index, files, bill, fetched = mixed_receipt_selection
    bucket = tmp_path / "bucket"
    receipts = []
    for key, source in files.items():
        path = bucket / key
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, path)
        if path.name == "etl_receipts.parquet":
            receipts.append(path)
    admitted = _remote_fixture(bucket, monkeypatch, index)
    server = mcp_server.build_server()
    query = {"sql": "SELECT DISTINCT dataset FROM etl_receipts ORDER BY dataset"}
    assert _tool_data(server, "query_sql", query)["rows"] == [["bill_sections"], ["house_communications"]]
    warm = mcp_server._cached_connection
    assert warm is not None
    assert admitted == []

    # A new DuckDB receipt scan would fail. Private receipt fetches are tracked
    # separately and would still be able to read their original stand-ins.
    for path in receipts:
        path.unlink()
    reply, = _resolve(server, [("comment_inline", "empty")])
    assert reply["source_read"]["status"] == "read_none_found"
    assert mcp_server._cached_connection is not warm
    assert "bill_sections" not in admitted
    [held] = pq.read_table(bill).to_pylist()
    key = document_key("bill_section", tuple(str(held[column]) for column in TEXT_SOURCES["bill_section"].keys))
    reply, = _resolve(server, [("bill_section", key)])
    assert reply["source_read"]["status"] == "not_read"
    assert "bill_sections" in admitted
    assert not any(path.endswith("/etl_receipts.parquet") for path in fetched)
    cached = mcp_server._cached_connection
    assert cached is not None
    assert "etl_receipts" not in mcp_server._registered_tables(cached)


def _select_local_citation_files(root, layout, index, files):
    if layout == "download":
        types = [key.removesuffix(".parquet") for family in index["families"].values() for key in family["tables"]
                 if key != f"{OUTCOMES}.parquet"]
        cli.cmd_download(argparse.Namespace(types=types, output_dir=root, force=False))
    else:
        datasets = []
        for family in index["families"].values():
            prefix = family["prefix"]
            receipt = family.get("etlReceipts")
            for key in family["tables"]:
                datasets.append(SelectedDataset(
                    key.removesuffix(".parquet"), (files[f"{prefix}/{key}"],),
                    files[f"{prefix}/{receipt['key']}"] if receipt else None,
                    receipt["generationId"] if receipt else family["artifactDigest"],
                ))
        remember_selection(root, datasets)


@pytest.mark.parametrize("layout", ["download", "native"])
def test_mixed_local_citations_read_only_required_receipts(mixed_receipt_selection, tmp_path, monkeypatch, layout):
    from spicy_regs import citation_resolution, etl_receipts, local_data

    index, files, _, _ = mixed_receipt_selection
    root = tmp_path / layout
    _select_local_citation_files(root, layout, index, files)
    selection = local_selection(root)
    receipt_paths = set(selection.receipts.values())
    bill_receipt, = (path for path in receipt_paths if {"bill-family", "bill_sections"}.intersection(path.parts))
    house_receipt, = receipt_paths - {bill_receipt}

    observed, opened, validated = set(), set(), []
    real_open = Path.open
    real_signature = local_data.file_signature
    real_validate = etl_receipts.validate_receipt_bundle
    real_scan = publication.parquet_scan

    def open_file(path, *args, **kwargs):
        if path in receipt_paths:
            opened.add(path)
        return real_open(path, *args, **kwargs)

    def signature(path):
        if path in receipt_paths:
            observed.add(path)
        return real_signature(path)

    def validate(subjects, *args, **kwargs):
        validated.extend(subjects)
        return real_validate(subjects, *args, **kwargs)

    def scan(paths, **kwargs):
        observed.update(receipt_paths.intersection(map(Path, paths)))
        return real_scan(paths, **kwargs)

    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(local_data, "file_signature", signature)
    monkeypatch.setattr(etl_receipts, "validate_receipt_bundle", validate)
    monkeypatch.setattr(publication, "parquet_scan", scan)
    monkeypatch.setattr(mcp_server, "DATA_DIR", root)
    monkeypatch.setattr(mcp_server, "TABLES", ())
    server = mcp_server.build_server()
    reply, = _resolve(server, [("comment_inline", "empty")])
    assert reply["source_read"]["status"] == "read_none_found"
    assert observed == opened == set()
    assert validated == []

    bill_path, = selection.paths("bill_sections")
    direct_bill = f"read_parquet('{bill_path}')"
    with pytest.raises(ToolError, match="file system operations are disabled"):
        _tool_data(server, "query_sql", {"sql": f"SELECT bill_id FROM {direct_bill}"})
    assert observed == opened == set()
    assert validated == []

    bills = {"sql": "SELECT bill_id FROM bill_sections"}
    assert _tool_data(server, "query_sql", bills)["rows"] == [["119-hr-1"]]
    assert observed == opened == {bill_receipt}
    assert validated == (["bill_sections"] if layout == "native" else [])
    joined = {"sql": f"SELECT file.bill_id FROM bill_sections CROSS JOIN {direct_bill} AS file"}
    assert _tool_data(server, "query_sql", joined)["rows"] == [["119-hr-1"]]

    observed.clear()
    opened.clear()
    validated.clear()
    for path in (bill_path, bill_receipt):
        with pytest.raises(ToolError, match="file system operations are disabled"):
            _tool_data(server, "query_sql", {"sql": f"SELECT * FROM read_parquet('{path}')"})
    assert observed == opened == set()
    assert validated == []

    query = {"sql": "SELECT DISTINCT dataset FROM etl_receipts ORDER BY dataset"}
    assert _tool_data(server, "query_sql", query)["rows"] == [["bill_sections"], ["house_communications"]]
    assert observed == opened == receipt_paths
    assert set(validated) == ({"bill_sections", "house_communications"} if layout == "native" else set())

    # The warm shared-log connection must not touch the bill receipt on the
    # next citation. The legacy Record fallback uses only the House member.
    bill_receipt.write_bytes(b"changed after admission")
    observed.clear()
    opened.clear()
    validated.clear()
    reply, = _resolve(server, [("comment_inline", "empty")])
    assert reply["source_read"]["status"] == "read_none_found"
    assert observed == opened == set()
    assert validated == []
    reply, = _resolve(server, [("communication_record_entry", RECORD_KEY)])
    assert reply["source_read"]["status"] == "not_read"
    assert observed == opened == {house_receipt}

    resolve = citation_resolution.resolve_citations

    def resolve_then_change_receipt(*args, **kwargs):
        result = resolve(*args, **kwargs)
        house_receipt.write_bytes(b"changed during resolution")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(citation_resolution, "resolve_citations", resolve_then_change_receipt)
        with pytest.raises(ToolError, match="changed after verification.*etl_receipts"):
            _resolve(server, [("communication_record_entry", RECORD_KEY)])
    assert observed == opened == {house_receipt}
    with pytest.raises(ToolError, match="changed after verification"):
        _resolve(server, [("communication_record_entry", RECORD_KEY)])
    with pytest.raises(ToolError, match="generation pin|native member changed"):
        _tool_data(server, "query_sql", bills)
    with pytest.raises(ToolError, match="generation pin|native member changed"):
        _tool_data(server, "query_sql", query)


@pytest.mark.parametrize("layout", ["download", "native"])
def test_local_citations_admit_bill_receipts_only_for_bill_lookups(tmp_path, monkeypatch, layout):
    from spicy_regs import citation_resolution, local_data
    from spicy_regs.congress_receipts import write_congress_dataset
    from tests.test_congress_receipts import shaped

    citations, outcomes, comments = _public_comment_citation_files(tmp_path, {
        "empty": "No citations here.",
        "bill": "See H.R. 1 (119th Congress).",
        "law": "See Public Law No: 118-11.",
    })
    source = shaped(tmp_path / "bills-source.parquet", [{"bill_id": "119-hr-1"}])
    bill, bill_receipts = write_congress_dataset(source, tmp_path / "bill-family", dataset="congress_bills",
                                                generation_id="citation-generation")
    law, law_receipts = select(tmp_path / "laws", "laws", [
        row("laws", congress="118", law_type="public", number="11", law_id="118-public-11"),
    ])
    index, files = publication.empty_index(), {}
    for family, digest, tables, receipts, datasets in (
        ("print-citations", "a", [citations, outcomes], None, ()),
        ("comments", "b", [comments], None, ()),
        ("bill-family", "c", [bill], bill_receipts, ("congress_bills",)),
        ("laws", "d", [law], law_receipts, ("laws",)),
    ):
        entry, paths = _index_entry(family, digest * 64, tables, receipts, datasets, "citation-generation")
        index["families"][family] = entry
        files.update(paths)

    def fetch(_base, member, path, *_args, **_kwargs):
        shutil.copyfile(files[member.path], path)
        return True

    monkeypatch.setattr(publication, "load_index", lambda _: index)
    monkeypatch.setattr(publication, "fetch_member", fetch)
    root = tmp_path / layout
    _select_local_citation_files(root, layout, index, files)
    bill_receipt, = (path for path in local_selection(root).receipts.values() if "bill-family" in path.parts)
    original = bill_receipt.read_bytes()

    bill_checks = []
    real_open, real_signature = Path.open, local_data.file_signature

    def open_file(path, mode="r", *args, **kwargs):
        if path == bill_receipt and "r" in mode:
            bill_checks.append("read")
        return real_open(path, mode, *args, **kwargs)

    def signature(path):
        if path == bill_receipt:
            bill_checks.append("signature")
        return real_signature(path)

    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(local_data, "file_signature", signature)
    monkeypatch.setattr(mcp_server, "DATA_DIR", root)
    monkeypatch.setattr(mcp_server, "TABLES", ())
    monkeypatch.setattr(mcp_server, "_cached_connection", None)
    monkeypatch.setattr(mcp_server, "_last_pointer_refresh_at", None)
    server = mcp_server.build_server()

    bill_receipt.write_bytes(b"changed before resolution")
    empty, unrelated = _resolve(server, [("comment_inline", "empty"), ("comment_inline", "law")])
    assert empty["source_read"]["status"] == "read_none_found"
    assert empty["occurrences"] == []
    assert unrelated["coverage"]["target_status_counts"] == {"found": 1}
    past_bill = _tool_data(server, "resolve_document_citations", {
        "document_kind": "comment_inline", "document_key": "bill", "offset": 1,
    })
    assert past_bill["coverage"]["cite_kind_counts"] == {"bill_number": 1}
    assert past_bill["occurrences"] == []
    assert bill_checks == []

    bill_document = [("comment_inline", "bill")]
    with pytest.raises(ToolError, match="generation pin|native member changed"):
        _resolve(server, bill_document)
    assert "read" in bill_checks
    with pytest.raises(ToolError, match="generation pin|native member changed"):
        _tool_data(server, "query_sql", {"sql": "SELECT bill_id FROM congress_bills"})

    bill_receipt.write_bytes(original)
    found, = _resolve(server, bill_document)
    assert found["coverage"]["target_status_counts"] == {"found": 1}
    resolve = citation_resolution.resolve_citations

    def resolve_then_change_receipt(*args, **kwargs):
        result = resolve(*args, **kwargs)
        bill_receipt.write_bytes(b"changed during resolution")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(citation_resolution, "resolve_citations", resolve_then_change_receipt)
        with pytest.raises(ToolError, match="changed after verification.*etl_receipts"):
            _resolve(server, bill_document)

    bill_receipt.unlink()
    bill_checks.clear()
    empty, = _resolve(server, [("comment_inline", "empty")])
    assert empty["source_read"]["status"] == "read_none_found"
    assert bill_checks == []
    with pytest.raises(ToolError, match="No such file.*etl_receipts"):
        _resolve(server, bill_document)


def test_selective_citation_download_includes_the_public_outcomes(tmp_path, monkeypatch):
    from tests.test_citation_receipts import connection

    citations, outcomes, comments = _public_comment_citation_files(tmp_path)
    entry, store = _index_entry("print-citations", "b" * 64, [citations, outcomes])
    comment_entry, comment_files = _index_entry("comments", "c" * 64, [comments])
    store.update(comment_files)
    index = publication.empty_index()
    index["families"].update({"print-citations": entry, "comments": comment_entry})
    monkeypatch.setattr(publication, "load_index", lambda _: index)

    def fetch(_base, member, path, *_args, **_kwargs):
        shutil.copyfile(store[member.path], path)
        return True

    monkeypatch.setattr(publication, "fetch_member", fetch)
    download = tmp_path / "download"
    cli.cmd_download(argparse.Namespace(types=["document_citations", "comments"], output_dir=download, force=False))
    selected = local_selection(download)
    assert set(selected.files) == {"document_citations", OUTCOMES, "comments"}
    assert selected.paths(OUTCOMES)[0].read_bytes() == outcomes.read_bytes()
    con, server = connection(download, monkeypatch)
    with con:
        reply, = _resolve(server, [("comment_inline", "empty")])
        assert reply["source_read"]["status"] == "read_none_found"

    # Recreate a complete download from an older client that omitted the outcomes.
    metadata_path = selected.directory / "download.json"
    metadata = json.loads(metadata_path.read_text())
    del metadata["selected"][OUTCOMES]
    metadata_path.write_text(json.dumps(metadata))
    selected.paths(OUTCOMES)[0].unlink()
    con, server = connection(download, monkeypatch)
    with con, pytest.raises(ToolError, match=f"Incomplete citation selection.*{OUTCOMES}"):
        _resolve(server, [("comment_inline", "empty")])


def test_nonempty_print_member_requires_context_but_empty_member_reads_cleanly(tmp_path):
    table = "document_citations"
    raw = retained(tmp_path / "source", table, [occurrence("sha256:" + "c" * 64)])
    public = tmp_path / "public" / f"{table}.parquet"
    to_public(table, raw, public)
    public_rows = pq.read_table(public).replace_schema_metadata(None)
    stripped = tmp_path / f"{table}.parquet"
    restored = tmp_path / "restored.parquet"
    pq.write_table(public_rows, stripped)
    with pytest.raises(ValueError, match="incomplete print source context"):
        as_builder_input(table, [stripped], restored)
    assert not restored.exists()
    pq.write_table(public_rows.slice(0, 0), stripped)
    assert pq.read_metadata(as_builder_input(table, [stripped], restored)).num_rows == 0


def test_resolve_document_citations_public_print_works_without_spicy_docs(tmp_path, monkeypatch):
    """Hosted MCP lacks spicy_docs; receipt-free resolve_document_citations must still succeed on non-empty print rows."""
    import builtins
    import sys
    import spicy_regs
    from tests.test_mcp_admission_bounds import _remote_fixture

    citations, outcomes, comments = _public_comment_citation_files(
        tmp_path, texts={"empty": "No citations here.", "cited": "See 5 U.S.C. 552."},
    )
    index = publication.empty_index()
    files = {}
    for family, digest, tables in (
        ("print-citations", "a", [citations, outcomes]),
        ("comments", "b", [comments]),
    ):
        entry, paths = _index_entry(family, digest * 64, tables, None, (), f"public-{family}")
        index["families"][family] = entry
        files.update(paths)
    bucket = tmp_path / "bucket"
    for key, source in files.items():
        dest = bucket / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)

    def fetch(_base, member, target, *_args):
        shutil.copyfile(bucket / member.path, target)
        return True

    monkeypatch.setattr(publication, "fetch_member", fetch)
    monkeypatch.setattr(mcp_server, "_cached_connection", None)
    _remote_fixture(bucket, monkeypatch, index)

    original_legislative_tables = getattr(spicy_regs, "legislative_tables", None)
    for mod in list(sys.modules):
        if mod == "spicy_docs" or mod.startswith("spicy_docs.") or mod == "spicy_regs.legislative_tables":
            monkeypatch.delitem(sys.modules, mod, raising=False)
    real_import = builtins.__import__

    def guarded_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "spicy_docs" or name.startswith("spicy_docs."):
            raise ModuleNotFoundError("No module named 'spicy_docs'")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    server = mcp_server.build_server()
    try:
        empty, cited = _resolve(server, [("comment_inline", "empty"), ("comment_inline", "cited")])
        assert empty["source_read"]["status"] == "read_none_found"
        assert cited["source_read"]["status"] == "read"
        assert cited["occurrences"][0]["target_key"]
    finally:
        if mcp_server._cached_connection is not None:
            mcp_server._cached_connection.close()
        if original_legislative_tables is not None:
            setattr(spicy_regs, "legislative_tables", original_legislative_tables)
