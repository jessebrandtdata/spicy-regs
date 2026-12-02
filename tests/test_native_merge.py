"""``upsert_subjects``: merge fresh native subject tables over prior tables without per-row receipts."""

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.native_merge import upsert_subjects

SCHEMA = pa.schema([("id", pa.string()), ("n", pa.int32()), ("tags", pa.list_(pa.string())), ("note", pa.string())])


def _row(id, note="same", n=1):
    return {"id": id, "n": n, "tags": [id, None], "note": note}


def _write(path, rows):
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path)
    return path


def test_upsert_subjects_replaces_keeps_adds_and_preserves_order(tmp_path):
    prior = _write(tmp_path / "prior.parquet", [_row(i) for i in "abcdefz"])
    fresh = _write(
        tmp_path / "fresh.parquet",
        [
            _row("c"),
            _row("e", note="changed"),
            _row("b0"),
            _row("zz"),
        ],
    )
    merged = upsert_subjects(SCHEMA, identity=("id",), fresh=fresh, prior=prior, order_by=("id",), subjects=tmp_path / "s.parquet")
    replaced = {"c", "e"}
    expected = sorted(
        [r for r in pq.read_table(prior).to_pylist() if r["id"] not in replaced] + pq.read_table(fresh).to_pylist(),
        key=lambda r: r["id"],
    )
    assert pq.read_table(merged.subjects).to_pylist() == expected
    assert pq.read_table(merged.subjects).schema.equals(SCHEMA)
    assert (merged.kept, merged.replaced, merged.added) == (5, 2, 2)


def test_upsert_subjects_descending_order_equals_merge_local_prior(tmp_path):
    from spicy_regs.transforms.table_merge import merge_local_prior

    prior = _write(tmp_path / "prior.parquet", [_row(i, n=k % 3) for k, i in enumerate("abcdefgh")])
    fresh = _write(tmp_path / "fresh.parquet", [_row("c", n=2), _row("zz", n=1)])
    merged = upsert_subjects(
        SCHEMA, identity=("id",), fresh=fresh, prior=prior, order_by=("n DESC", "id"), subjects=tmp_path / "s.parquet"
    )
    with duckdb.connect() as con:
        merge_local_prior(
            con,
            columns=tuple(SCHEMA.names),
            identity="id",
            order_by='"n" DESC, "id"',
            prior_file=prior,
            new_file=fresh,
            out_file=tmp_path / "expected.parquet",
        )
    assert pq.read_table(merged.subjects)["id"].to_pylist() == pq.read_table(tmp_path / "expected.parquet")["id"].to_pylist()


def test_upsert_subjects_refuses_repeated_or_null_identities(tmp_path):
    prior = _write(tmp_path / "prior.parquet", [_row("a")])
    doubled = _write(tmp_path / "doubled.parquet", [_row("b"), _row("b")])
    with pytest.raises(ValueError, match="repeat an identity"):
        upsert_subjects(SCHEMA, identity=("id",), fresh=doubled, prior=prior, order_by=("id",), subjects=tmp_path / "s.parquet")
    nulled = _write(tmp_path / "nulled.parquet", [_row(None)])
    with pytest.raises(ValueError, match="NULL identity"):
        upsert_subjects(SCHEMA, identity=("id",), fresh=nulled, prior=prior, order_by=("id",), subjects=tmp_path / "s.parquet")


def test_complete_parent_scope_retires_children_even_when_new_set_is_empty(tmp_path):
    schema = pa.schema([("parent", pa.string()), ("index", pa.int32()), ("value", pa.string())])
    prior, fresh, parents, out = [tmp_path / name for name in ("prior.parquet", "fresh.parquet", "parents.parquet", "out.parquet")]
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"parent": "a", "index": 0, "value": "old"},
                {"parent": "a", "index": 1, "value": "stale"},
                {"parent": "b", "index": 0, "value": "empty now"},
                {"parent": "c", "index": 0, "value": "keep"},
            ],
            schema=schema,
        ),
        prior,
    )
    pq.write_table(pa.Table.from_pylist([{"parent": "a", "index": 0, "value": "new"}], schema=schema), fresh)
    pq.write_table(pa.table({"parent": ["a", "b"]}), parents)
    merged = upsert_subjects(
        schema,
        identity=("parent", "index"),
        order_by=("parent", "index"),
        prior=prior,
        fresh=fresh,
        subjects=out,
        replace_scope=("parent", parents),
    )
    assert pq.read_table(out).to_pylist() == [
        {"parent": "a", "index": 0, "value": "new"},
        {"parent": "c", "index": 0, "value": "keep"},
    ]
    assert (merged.kept, merged.replaced, merged.added) == (1, 3, -2)
    pq.write_table(pa.table({"parent": [None]}, schema=pa.schema([("parent", pa.string())])), parents)
    with pytest.raises(ValueError, match="NULL parent"):
        upsert_subjects(
            schema,
            identity=("parent", "index"),
            order_by=("parent", "index"),
            prior=prior,
            fresh=fresh,
            subjects=out,
            replace_scope=("parent", parents),
        )
