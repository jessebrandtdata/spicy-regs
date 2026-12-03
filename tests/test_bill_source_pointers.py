import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.bill_source_pointers import POINTER, write_pointers
from spicy_regs.processing_checkpoints import (
    SOURCE_COLUMNS_KEY,
    column_schema,
    column_writer,
    custom_metadata,
    sidecar_path,
)

_A = "sha256:" + "a" * 64
_B = "sha256:" + "b" * 64


def _member(path, rows, sources, *, pointers=None, legacy_embedded=False):
    table = pa.table(
        {"id": [row[0] for row in rows], "value": pa.array([row[1] for row in rows], type=pa.string())},
    )
    if pointers is not None:
        table = table.append_column(POINTER, pa.array(pointers, type=pa.string()))
    schema = column_schema(tuple(sources), [table.schema.field("id")])
    with pq.ParquetWriter(path, table.schema) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata({b"builder-state": b"retained"})
        if legacy_embedded and sources:
            with pa.BufferOutputStream() as buffer:
                with pq.ParquetWriter(buffer, schema, compression="zstd") as checkpoint:
                    checkpoint.write_table(pa.table({"id": table["id"], **sources}, schema=schema))
                writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: buffer.getvalue().to_pybytes()})
    if not legacy_embedded and sources:
        with column_writer(sidecar_path(path), schema) as checkpoint:
            checkpoint.write_table(pa.table({"id": table["id"], **sources}, schema=schema))


@pytest.mark.parametrize(
    ("dataset", "old_sources", "new_sources"),
    [
        ("bill_versions",
         {"source": ["text", "listing", "text"], "sha256": ["body1", None, "body3"],
          "requested_url": ["body1", "listing", "body3"], "resolved_url": ["body1", None, "body3"]},
         {"source": ["text", "listing", "text"], "sha256": ["body2", None, "body3"],
          "requested_url": ["body2", "listing", "body3"], "resolved_url": ["body2", None, "body3"]}),
        ("cbo_cost_estimates",
         {"source": ["feed", "feed", "feed"], "url": ["feed", "feed", "feed"]},
         {"source": ["bill-status", "feed", "feed"], "url": ["bill XML", "feed", "feed"]}),
    ],
)
@pytest.mark.parametrize("legacy_prior", [False, True])
def test_carry_requires_same_native_values_and_source_role(tmp_path, dataset, old_sources, new_sources, legacy_prior):
    current = tmp_path / "current.parquet"
    prior = tmp_path / "selected.parquet"
    _member(
        prior,
        [(1, "same value"), (2, None), (3, "old value")],
        old_sources,
        pointers=[_A, _B, _A],
        legacy_embedded=legacy_prior,
    )
    _member(current, [(1, "same value"), (2, None), (3, "new value")], new_sources)
    old_footer = custom_metadata(current)
    assert SOURCE_COLUMNS_KEY not in old_footer

    write_pointers(dataset, current, current, prior=prior)

    assert pq.read_table(current)[POINTER.name].to_pylist() == [None, _B, None]
    assert pq.read_schema(current).field(POINTER.name) == POINTER
    assert custom_metadata(current) == old_footer
    assert SOURCE_COLUMNS_KEY not in custom_metadata(current)


@pytest.mark.parametrize(("links", "error"), [
    (["bad", None], "invalid selected source_sha256"),
    ([_A, _B], "multiple selected source rows"),
])
def test_bad_selected_links_refuse_before_replacing_member(tmp_path, links, error):
    dataset = "bill_actions"
    current = tmp_path / "current.parquet"
    prior = tmp_path / "selected.parquet"
    _member(current, [(1, None)], {})
    _member(prior, [(1, None), (1, None)], {}, pointers=links)
    original = current.read_bytes()

    with pytest.raises(ValueError, match=error):
        write_pointers(dataset, current, current, prior=prior)

    assert current.read_bytes() == original
    assert set(tmp_path.iterdir()) == {current, prior}
