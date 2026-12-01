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
