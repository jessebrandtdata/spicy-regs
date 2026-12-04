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
