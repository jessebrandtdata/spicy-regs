import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import parquet_layout
from spicy_regs.duckdb_settings import ExportResources
from spicy_regs.parquet_layout import ROW_GROUP_BYTES, write_table
from spicy_regs.transforms.build_fec_observations import RECORD_SCHEMA
from spicy_regs.transforms.fec_observations_splice import _splice_source_records
from spicy_regs.transforms.fec_query_builder import StreamingTableWriter, load_fec_typed_schemas
from spicy_regs.transforms.partition_comments import assemble_comments


def test_statistics_keep_filter_leaves_and_omit_payloads(tmp_path):
    keep = {
        "comment_start_date": ["2026-01-01"],
        "comment_end_date": ["2026-02-01"],
        "text_extraction_status": ["ok"],
        "content_scope": ["source_page"],
        "content_status": ["body_extracted"],
        "comment_id": ["EPA-1"],
        "document_id": ["EPA-2"],
        "source_record_id": ["FEC-1"],
        "file_url": ["https://example.org/file"],
    }
    omit = {name: ["short payload"] for name in ("comment", "comment_text", "raw_json", "body_text")}
    table = pa.table({**keep, **omit, "raw": [{"label": "usable", "body_text": "nested payload"}]})
    path = tmp_path / "statistics.parquet"
    write_table(table, path)
    group = pq.read_metadata(path).row_group(0)
    for i in range(group.num_columns):
        column = group.column(i)
        expected = column.path_in_schema in keep or column.path_in_schema == "raw.label"
        assert column.is_stats_set == expected, column.path_in_schema
        assert column.has_column_index == expected, column.path_in_schema
        assert column.has_offset_index


@pytest.mark.parametrize("fail", [False, True])
def test_atomic_write_uses_hidden_partial_and_cleans_up(tmp_path, monkeypatch, fail):
    target = tmp_path / "target.parquet"
    old_table = pa.table({"ordinal": [1]})
    new_table = pa.table({"ordinal": [2]})
    write_table(old_table, target)
    write = parquet_layout.ParquetWriter.write_table

    def inspect_stage(self, *args, **kwargs):
        write(self, *args, **kwargs)
        assert list(tmp_path.rglob("*.parquet")) == [target]
        staged, = tmp_path.glob(".*.partial")
        assert staged.name.startswith(".target.parquet.")
        assert pq.read_table(target).equals(old_table)
        if fail:
            raise RuntimeError("injected write failure")

    monkeypatch.setattr(parquet_layout.ParquetWriter, "write_table", inspect_stage)
    if fail:
        with pytest.raises(RuntimeError, match="injected write failure"):
            write_table(new_table, target)
    else:
        write_table(new_table, target)

    assert list(tmp_path.iterdir()) == [target]
    assert pq.read_table(target).equals(old_table if fail else new_table)


def test_footer_warning_reports_final_path(tmp_path, monkeypatch):
    monkeypatch.setattr(parquet_layout, "FOOTER_WARNING_BYTES", 1)
    target = tmp_path / "target.parquet"
    table = pa.table({"ordinal": [1]})
    with pytest.warns(UserWarning, match=r"target\.parquet: Parquet footer is"):
        write_table(table, target)
    assert pq.read_table(target).equals(table)


def test_page_indexes_and_high_compression_groups(tmp_path):
    # Distinct values defeat dictionary-only deduplication. Zstd still compresses
    # each long repeated prefix, just like the election workbook rows.
    values = ["x" * 1024 + str(i) for i in range(72_000)]
    table = pa.table({"ordinal": range(len(values)), "workbook_value": values})
    path = tmp_path / "workbook.parquet"
    write_table(table, path, compression="zstd")
    with pq.ParquetFile(path) as file:
        groups = [file.metadata.row_group(i) for i in range(file.num_row_groups)]
        assert len(groups) >= 3
        assert sum(group.total_byte_size for group in groups) > 47 * path.stat().st_size
        assert max(group.total_byte_size for group in groups) < ROW_GROUP_BYTES + 256 * 1024
        for group in groups:
            for i in range(group.num_columns):
                # These properties test presence of the corresponding Thrift offsets.
                assert group.column(i).has_offset_index
                assert group.column(i).has_column_index
        assert file.read().equals(table, check_metadata=True)


def compact_round_trip(path, expected, payload):
    with pq.ParquetFile(path) as file:
        assert file.read().equals(expected, check_metadata=True)
        assert file.metadata.serialized_size < 64 * 1024
        assert set(file.metadata.metadata or ()) <= {b"ARROW:schema"}
        assert file.num_row_groups == 1
        chunks = file.metadata.row_group(0)
        columns = {chunks.column(i).path_in_schema: chunks.column(i) for i in range(chunks.num_columns)}
        assert all(c.has_offset_index for c in columns.values())
        assert not columns[payload].is_stats_set
        assert any(c.has_column_index for c in columns.values())


def test_fec_record_evidence_coalesces_writer_batches(tmp_path):
    name = "fec_record_evidence"
    schema = load_fec_typed_schemas()[name]
    rows = [{"source_record_id": str(i), "witness_locator_json": "a" * 2000 + str(i)} for i in range(512)]
    with StreamingTableWriter(
        table=name,
        schema=schema,
        tables_dir=tmp_path,
        checkpoints_dir=tmp_path / "cp",
        source_generation_pin="sha256:" + "a" * 64,
        batch_rows=2,
    ) as writer:
        for row in rows:
            writer.append(row)
        writer.finish()
    compact_round_trip(tmp_path / f"{name}.parquet", pa.Table.from_pylist(rows, schema=schema), "witness_locator_json")


def test_fec_source_records_splice_coalesces_read_batches(tmp_path):
    rows = [
        {"collection_id": "unchanged", "source_record_id": str(i), "source_locator_json": "a" * 2000 + str(i)}
        for i in range(512)
    ]
    table = pa.Table.from_pylist(rows, schema=RECORD_SCHEMA)
    prior, target = tmp_path / "prior.parquet", tmp_path / "fec_source_records.parquet"
    pq.write_table(table, prior)
    with duckdb.connect() as con:
        assert _splice_source_records(prior, target, {}, con=con, batch_size=2, check_resources=lambda: None) == (
            512,
            512,
        )
    compact_round_trip(target, table, "source_locator_json")


def test_comments_assembly_omits_large_text_bounds(tmp_path):
    # The flat export can keep this >32 MiB input in one group.
    rows = 8_000
    table = pa.table(
        {
            "comment_id": [str(i) for i in range(rows)],
            "comment_text": [None if i % 3 == 0 else "a" * 8192 + str(i) for i in range(rows)],
            "agency_code": ["EPA"] * rows,
        }
    )
    member = tmp_path / "agencies/agency_code=EPA/part-0.parquet"
    member.parent.mkdir(parents=True)
    pq.write_table(table.drop(["agency_code"]), member, row_group_size=128)
    with duckdb.connect() as con:
        target = assemble_comments(con, member.parent.parent, tmp_path, table.column_names, resources=ExportResources())
    compact_round_trip(target, table, "comment_text")


def test_dictionary_input_remains_bounded_under_plain_encoding(tmp_path):
    values = pa.DictionaryArray.from_arrays(pa.array([0, 1] * 6000), pa.array(["x" * 8191, "y" * 8191]))
    table = pa.table({"payload": values})
    path = tmp_path / "dictionary.parquet"
    write_table(table, path, compression="zstd", use_dictionary=False)
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups >= 3
        assert max(file.metadata.row_group(i).total_byte_size for i in range(file.num_row_groups)) < 33 * 1024**2
        assert file.read().equals(table, check_metadata=True)


def test_nested_int8_values_budget_their_parquet_int32_width(tmp_path):
    import numpy as np

    # The 16 MiB Arrow child array becomes 64 MiB of plain INT32 before compression.
    values = pa.array(np.zeros(16 * 1024**2, dtype=np.int8))
    lists = pa.ListArray.from_arrays(pa.array(range(0, len(values) + 1, 1024**2)), values)
    table = pa.table({"values": lists})
    path = tmp_path / "nested.parquet"
    write_table(table, path, compression="zstd", use_dictionary=False)
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups > 1
        assert max(file.metadata.row_group(i).total_byte_size for i in range(file.num_row_groups)) < 33 * 1024**2
        assert file.read().equals(table)


def test_indivisible_payload_occupies_its_own_group(tmp_path):
    from spicy_regs.parquet_layout import BufferedParquetWriter

    table = pa.table({"ordinal": [1, 2, 3], "text_content": ["before", "x" * 8192, None]})
    path = tmp_path / "wide-row.parquet"
    with BufferedParquetWriter(path, table.schema, max_bytes=1024) as writer:
        writer.write_table(table)
    with pq.ParquetFile(path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [1, 1, 1]
        assert file.read().equals(table)


def test_write_rows_honors_max_bytes_and_federal_register_bodies_budget(tmp_path):
    from spicy_regs.parquet_rows import write_rows
    from spicy_regs.transforms.build_federal_register_bodies import BODY_ROW_GROUP_BYTES

    assert BODY_ROW_GROUP_BYTES == 8 * 1024 * 1024
    schema = pa.schema([("document_number", pa.string()), ("body_text", pa.string())])
    rows = [{"document_number": f"2026-{i:04d}", "body_text": f"doc-{i}-" + ("z" * 40_000)} for i in range(40)]
    path = tmp_path / "bodies.parquet"
    write_rows(rows, path, schema, batch_size=64, max_bytes=256 * 1024)
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups >= 6
        for rg_idx in range(file.num_row_groups):
            rg = file.metadata.row_group(rg_idx)
            cols = {rg.column(c).path_in_schema: rg.column(c) for c in range(rg.num_columns)}
            assert cols["document_number"].has_offset_index
            assert cols["document_number"].has_column_index
            assert cols["body_text"].has_offset_index
            assert not cols["body_text"].is_stats_set
        assert file.read().num_rows == 40
    with pytest.raises(ValueError, match="max_bytes"):
        write_rows(rows, tmp_path / "bad.parquet", schema, max_bytes=0)


def test_uscode_edition_publication_aligns_row_group_bytes_with_parquet_layout():
    from spicy_regs import uscode_edition_publication

    assert uscode_edition_publication.ROW_GROUP_BYTES == ROW_GROUP_BYTES


def test_coverage_diff_writes_indexed_parquet_layout(tmp_path):
    import json
    from spicy_regs.source_catalog.coverage_diff import compare

    schema = pa.schema([("key", pa.string()), ("etag", pa.string()), ("size", pa.int64())])
    expected_pq = tmp_path / "expected.parquet"
    actual_pq = tmp_path / "actual.parquet"
    pq.write_table(pa.Table.from_pylist([{"key": "k1", "etag": "v1", "size": 10}], schema=schema), expected_pq)
    pq.write_table(pa.Table.from_pylist([{"key": "k1", "etag": "v2", "size": 12}], schema=schema), actual_pq)
    expected_desc = tmp_path / "expected.json"
    actual_desc = tmp_path / "actual.json"
    for desc, pq_path, role in ((expected_desc, expected_pq, "expected"), (actual_desc, actual_pq, "used")):
        desc.write_text(
            json.dumps(
                {
                    "path": str(pq_path),
                    "format": "parquet",
                    "role": role,
                    "columns": {"source_id": "key", "source_version": "etag", "bytes": "size"},
                    "asset_kind": "json-body",
                    "version_kind": "etag",
                    "complete": True,
                    "scope": {"id": "fixture", "finite": True},
                }
            )
        )
    out = tmp_path / "out"
    compare(expected_desc, actual_desc, out, memory_limit="64MB", threads=1)
    diff_pq = out / "diff.parquet"
    with pq.ParquetFile(diff_pq) as file:
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert all(c.has_offset_index for c in cols.values())
        assert cols["source_id"].has_column_index
        assert cols["status"].has_column_index


def test_backfill_derived_text_streams_through_parquet_layout(tmp_path):
    import json
    from spicy_regs import backfill_derived_text
    from tests.test_derived_text import _FakeS3Resource, derived_key

    comments_path = tmp_path / "comments.parquet"
    initial = pa.table(
        {
            "comment_id": ["EPA-2026-0001-0001", "EPA-2026-0001-0002"],
            "docket_id": ["EPA-2026-0001", "EPA-2026-0001"],
            "agency_code": ["EPA", "EPA"],
            "attachments_json": [
                json.dumps([{"formats": [{"url": "https://example.test/a.pdf", "format": "pdf"}]}]),
                None,
            ],
            "comment_text": ["inline comment one", "inline comment two"],
            "text_content": pa.array([None, None], type=pa.string()),
            "text_extraction_status": pa.array([None, None], type=pa.string()),
            "pdf_extraction_results_json": pa.array([None, None], type=pa.string()),
        }
    )
    pq.write_table(initial, comments_path)

    key = derived_key("EPA", "EPA-2026-0001", "pypdf", "0001", 1)
    store = {key: b"Extracted attachment body for layout check"}
    stats = backfill_derived_text.backfill_comments_parquet(
        comments_path, resource_factory=lambda: _FakeS3Resource(store)
    )
    assert stats["derived"] == 1
    with pq.ParquetFile(comments_path) as file:
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert all(c.has_offset_index for c in cols.values())
        assert cols["comment_id"].has_column_index
        assert cols["text_extraction_status"].has_column_index
        assert not cols["text_content"].is_stats_set
        assert not cols["comment_text"].is_stats_set
        rows = {r["comment_id"]: r for r in file.read().to_pylist()}
        assert rows["EPA-2026-0001-0001"]["text_content"] == "Extracted attachment body for layout check"
        assert rows["EPA-2026-0001-0001"]["text_extraction_status"] == "derived"


def test_backfill_derived_text_handles_multi_batch_and_empty_stream_fallback(tmp_path, monkeypatch):
    import json
    import polars as pl
    from spicy_regs import backfill_derived_text
    from tests.test_derived_text import _FakeS3Resource, derived_key

    key = derived_key("EPA", "EPA-2026-0001", "pypdf", "0001", 1)
    store = {key: b"Extracted multi-batch attachment body"}

    def _make_comments(path):
        pq.write_table(
            pa.table(
                {
                    "comment_id": ["EPA-2026-0001-0001", "EPA-2026-0001-0002"],
                    "docket_id": ["EPA-2026-0001", "EPA-2026-0001"],
                    "agency_code": ["EPA", "EPA"],
                    "attachments_json": [
                        json.dumps([{"formats": [{"url": "https://example.test/a.pdf", "format": "pdf"}]}]),
                        None,
                    ],
                    "comment_text": ["first", "second"],
                    "text_content": pa.array([None, None], type=pa.string()),
                    "text_extraction_status": pa.array([None, None], type=pa.string()),
                    "pdf_extraction_results_json": pa.array([None, None], type=pa.string()),
                }
            ),
            path,
        )

    # 1. Multi-batch stream (with an interleaved empty chunk) writes all rows via BufferedParquetWriter.
    multi_path = tmp_path / "comments_multi.parquet"
    _make_comments(multi_path)
    original_collect_batches = pl.LazyFrame.collect_batches

    def _split_batches(self, **kwargs):
        full = self.collect()
        assert isinstance(full, pl.DataFrame)
        yield full.slice(0, 1)
        yield full.slice(0, 0)
        yield full.slice(1, 1)

    monkeypatch.setattr(pl.LazyFrame, "collect_batches", _split_batches)
    stats_multi = backfill_derived_text.backfill_comments_parquet(
        multi_path, resource_factory=lambda: _FakeS3Resource(store)
    )
    assert stats_multi["derived"] == 1
    with pq.ParquetFile(multi_path) as file:
        assert file.metadata.num_rows == 2
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert cols["comment_id"].has_offset_index and cols["comment_id"].has_column_index
        assert not cols["text_content"].is_stats_set
        rows = {r["comment_id"]: r for r in file.read().to_pylist()}
        assert rows["EPA-2026-0001-0001"]["text_content"] == "Extracted multi-batch attachment body"
        assert rows["EPA-2026-0001-0002"]["text_content"] is None

    # 2. Empty-batch stream exercises the `writer is None` fallback cleanly via parquet_layout.write_table.
    fallback_path = tmp_path / "comments_fallback.parquet"
    _make_comments(fallback_path)

    def _empty_batches(self, **kwargs):
        full = self.collect()
        assert isinstance(full, pl.DataFrame)
        yield full.slice(0, 0)

    monkeypatch.setattr(pl.LazyFrame, "collect_batches", _empty_batches)
    stats_fallback = backfill_derived_text.backfill_comments_parquet(
        fallback_path, resource_factory=lambda: _FakeS3Resource(store)
    )
    assert stats_fallback["derived"] == 1
    monkeypatch.setattr(pl.LazyFrame, "collect_batches", original_collect_batches)
    with pq.ParquetFile(fallback_path) as file:
        assert file.metadata.num_rows == 2
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert cols["comment_id"].has_offset_index and cols["comment_id"].has_column_index
        assert not cols["text_content"].is_stats_set


def test_spicyentities_public_pack_uses_parquet_layout(tmp_path):
    from spicy_regs.spicyentities_client import CATALOG_URN, SpicyEntitiesCatalog, VerifiedCatalog

    src_dir = tmp_path / "catalog"
    src_dir.mkdir()
    res_pq = src_dir / "entity_resolution.parquet"
    people_pq = src_dir / "people.parquet"
    orgs_pq = src_dir / "organizations.parquet"
    ids_pq = src_dir / "entity_identifiers.parquet"
    wit_pq = src_dir / "witness_decisions.parquet"

    pq.write_table(
        pa.table(
            {
                "entity_id": ["org:1", "person:2", "org:internal"],
                "entity_kind": ["organization", "person", "organization"],
                "status": ["active", "active", "active"],
                "resolution_status": ["canonical", "canonical", "canonical"],
                "current_entity_id": ["org:1", "person:2", "org:internal"],
                "current_successor_entity_ids": [None, None, None],
                "audience": ["publishable", "publishable", "internal_evidence_only"],
            }
        ),
        res_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:2"],
                "canonical_name": ["Jane Doe"],
                "primary_role": ["Senator"],
                "birth_year": [1970],
                "audience": ["publishable"],
            }
        ),
        people_pq,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:1", "org:internal"],
                "canonical_name": ["Clean Air Coalition", "Internal Org"],
                "org_kind": ["nonprofit", "internal"],
                "state": ["DC", "VA"],
                "country": ["US", "US"],
                "audience": ["publishable", "internal_evidence_only"],
            }
        ),
        orgs_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": [None, "person:2", "person:2", "person:2", None],
                "org_id": ["org:1", None, None, None, "org:internal"],
                "entity_kind": ["organization", "person", "person", "person", "organization"],
                "source_system": ["ein", "bioguide", "ct_witness_appearance", "lda_lobbyist", "ein"],
                "source_identifier": ["12-3456789", "D000001", "wit:1", "lob:1", "99-9999999"],
                "is_primary": [True, True, False, False, True],
                "valid_from": ["2020-01-01", "2021-01-03", "2021-01-03", "2021-01-03", "2020-01-01"],
                "valid_through": [None, None, None, None, None],
            }
        ),
        ids_pq,
    )
    pq.write_table(
        pa.table(
            {
                "witness_key": ["wit:1"],
                "lda_lobbyist_id": ["lob:1"],
                "decision": ["accepted"],
                "rule": ["exact_name"],
                "meeting_event_id": ["evt:1"],
                "chamber": ["senate"],
                "ct_person_key_display": ["Jane Doe"],
                "disposition": ["accepted"],
                "ruling": ["publish"],
                "as_of": ["2026-12-07"],
                "audience": ["publishable"],
            }
        ),
        wit_pq,
    )

    cat = SpicyEntitiesCatalog(
        VerifiedCatalog(
            directory=src_dir,
            lock_sha256="a" * 64,
            catalog_id=CATALOG_URN,
            as_of="2026-12-07",
            table_paths={
                "answers/entity-resolution": res_pq,
                "linked/people": people_pq,
                "linked/organizations": orgs_pq,
                "linked/entity-identifiers": ids_pq,
                "answers/witness-appearance-decisions": wit_pq,
            },
        )
    )
    pack_dir = tmp_path / "pack"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["files"]["entities"]["rows"] == 2
    assert manifest["files"]["identifiers"]["rows"] == 4
    assert manifest["files"]["witness_decisions"]["rows"] == 1
    assert not list(pack_dir.glob("*.partial"))
    assert not list(pack_dir.glob("*.tmp"))
    for name in ("entities.parquet", "identifiers.parquet", "witness_decisions.parquet"):
        with pq.ParquetFile(pack_dir / name) as file:
            rg = file.metadata.row_group(0)
            for idx in range(rg.num_columns):
                col = rg.column(idx)
                assert col.has_offset_index, (name, col.path_in_schema)
                assert col.has_column_index, (name, col.path_in_schema)
