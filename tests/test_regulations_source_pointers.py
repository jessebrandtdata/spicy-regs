import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.regulatory_publication import finish_attribute_dataset, finish_dataset, restore_dataset
from spicy_regs.schemas.regulations_subjects import SOURCE_COLUMNS
from spicy_regs.selected_generations import SelectedDataset, SelectedInputs, remember_selection
from spicy_regs.transforms.regulations_shape import TYPES, subject_schema

A = "sha256:" + "a" * 64
B = "sha256:" + "b" * 64


@pytest.mark.parametrize(("dataset", "key", "value"), [
    ("documents", "document_id", "title"),
    ("dockets", "docket_id", "title"),
    ("document_attributes", "document_id", "city"),
    ("docket_attributes", "docket_id", "category"),
])
def test_existing_link_requires_an_unchanged_row_and_new_link_requires_valid_digest(tmp_path, dataset, key, value):
    schema = pa.schema([(name, TYPES[kind]) for name, kind in SOURCE_COLUMNS[dataset]])
    raw = tmp_path / "processing.parquet"
    root = tmp_path / "out"
    root.mkdir()
    prepared = tmp_path / "native-before-pointer.parquet"
    previous = subject_schema(dataset)
    pq.write_table(pa.Table.from_pylist([{key: "old-shape"}], schema=previous.remove(
        previous.get_field_index("source_sha256")
    )), prepared)
    remember_selection(root, [SelectedDataset(dataset, (prepared,), None, None)])
    inputs = SelectedInputs(root, tmp_path / "selected", public_url="")

    def write(rows):
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), raw)
        if dataset.endswith("_attributes"):
            return finish_attribute_dataset(root, dataset, raw, publish=False, inputs=inputs)
        return finish_dataset(root, dataset, raw, publish=False, inputs=inputs)

    first = write([
        {key: "old-shape"},
        {key: "same", value: "old", "source_sha256": A},
        {key: "changed", value: "old", "source_sha256": A},
        {key: "new", value: "old", "source_sha256": A},
    ])
    assert pq.read_schema(first).equals(previous)
    restored = tmp_path / "restored.parquet"
    assert restore_dataset(root, dataset, restored, inputs=inputs)
    held = pq.read_table(restored)["source_sha256"]
    assert held.null_count == len(held)
    second = write([
        {key: "old-shape"},
        {key: "same", value: "old"},
        {key: "changed", value: "different"},
        {key: "new", value: "different", "source_sha256": B},
    ])
    rows = {row[key]: row for row in pq.read_table(second).to_pylist()}
    assert {name: row["source_sha256"] for name, row in rows.items()} == {
        "old-shape": None, "same": A, "changed": None, "new": B,
    }
    with pytest.raises(ValueError, match="refused"):
        write([{key: "bad", "source_sha256": "unverified"}])
    assert inputs.select(dataset).subjects == (second,)


def test_carry_detail_links_uses_hash_join_and_preserves_nested_list_equality(tmp_path):
    """Carrying links on documents (with nested list/struct columns) must plan a HASH_JOIN and preserve row order."""
    from spicy_regs import etl_bulk
    from spicy_regs.regulations_source_pointers import _carry_detail_links_sql, carry_detail_links
    from spicy_regs.schemas.regulations_original import SOURCE_SHA256

    schema = subject_schema("documents")
    prior = tmp_path / "prior.parquet"
    fresh = tmp_path / "fresh.parquet"
    target = tmp_path / "carried.parquet"

    att_same = [{"url": "https://example.gov/a.pdf", "format": "pdf", "size": 123}]
    att_diff = [{"url": "https://example.gov/b.pdf", "format": "pdf", "size": 456}]

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"document_id": "doc-same", "title": "T", "attachments": att_same, SOURCE_SHA256: A},
                {"document_id": "doc-att-changed", "title": "T", "attachments": att_same, SOURCE_SHA256: A},
                {"document_id": "doc-empty-vs-null", "title": "T", "attachments": [], SOURCE_SHA256: A},
                {"document_id": "doc-null-prior", "title": "T", "attachments": att_same, SOURCE_SHA256: None},
                {"document_id": "doc-fresh-link", "title": "T", "attachments": att_same, SOURCE_SHA256: A},
            ],
            schema=schema,
        ),
        prior,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"document_id": "doc-unmatched", "title": None, "attachments": None, SOURCE_SHA256: None},
                {"document_id": "doc-fresh-link", "title": "T", "attachments": att_same, SOURCE_SHA256: B},
                {"document_id": "doc-null-prior", "title": "T", "attachments": att_same, SOURCE_SHA256: None},
                {"document_id": "doc-empty-vs-null", "title": "T", "attachments": None, SOURCE_SHA256: None},
                {"document_id": "doc-att-changed", "title": "T", "attachments": att_diff, SOURCE_SHA256: None},
                {"document_id": "doc-same", "title": "T", "attachments": att_same, SOURCE_SHA256: None},
            ],
            schema=schema,
        ),
        fresh,
    )

    out = carry_detail_links(fresh, prior, schema, identity="document_id", target=target)
    ordered = [(row["document_id"], row[SOURCE_SHA256]) for row in pq.read_table(out).to_pylist()]
    assert ordered == [
        ("doc-unmatched", None),
        ("doc-fresh-link", B),
        ("doc-null-prior", None),
        ("doc-empty-vs-null", None),
        ("doc-att-changed", None),
        ("doc-same", A),
    ]

    # Verify the actual production SQL helper plans a HASH_JOIN under bulk_connection, never NL_JOIN.
    sql = _carry_detail_links_sql(schema, identity="document_id")
    with etl_bulk.bulk_connection(directory=tmp_path, threads=2) as (con, _):
        plan = "\n".join(row[1] for row in con.execute(f"EXPLAIN {sql}", [str(fresh), str(prior)]).fetchall())
    assert "HASH_JOIN" in plan
    assert "NL_JOIN" not in plan

    # Also verify minimal 2-column schema (no other_columns -> TRUE predicate branch).
    minimal_schema = pa.schema([("id", pa.string()), (SOURCE_SHA256, pa.string())])
    min_prior = tmp_path / "min-prior.parquet"
    min_fresh = tmp_path / "min-fresh.parquet"
    min_target = tmp_path / "min-out.parquet"
    pq.write_table(pa.Table.from_pylist([{"id": "k1", SOURCE_SHA256: A}], schema=minimal_schema), min_prior)
    pq.write_table(
        pa.Table.from_pylist([{"id": "k2", SOURCE_SHA256: None}, {"id": "k1", SOURCE_SHA256: None}], schema=minimal_schema),
        min_fresh,
    )
    min_out = carry_detail_links(min_fresh, min_prior, minimal_schema, identity="id", target=min_target)
    assert [(row["id"], row[SOURCE_SHA256]) for row in pq.read_table(min_out).to_pylist()] == [
        ("k2", None),
        ("k1", A),
    ]
