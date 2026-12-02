"""Columnar legacy restoration from historical government source receipts equals the row reader."""

from __future__ import annotations

import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import government_bulk
from spicy_regs.etl_receipts import read_with_receipts, select_receipts
from spicy_regs.transforms import government_receipts as gr
from spicy_regs.transforms.build_lobbying_filings import _activity_rows, _lobbyist_rows, _shape
from tests.government_receipt_fixtures import migrate_outputs


def _filing(i: int, rng: random.Random) -> dict:
    activities = [
        {
            "general_issue_code": rng.choice(["TEC", "BUD", "SCI"]),
            "general_issue_code_display": "Display",
            "description": f'Activity {i}.{a} "quoted" back\\slash \U0001f600 café',
            "foreign_entity_issues": rng.choice([None, "none"]),
            "government_entities": [{"id": rng.randint(1, 9), "name": "SENATE"}, None][: rng.randint(0, 2)],
            "lobbyists": [
                {
                    "lobbyist": {"id": 100 * i + p, "first_name": "A", "last_name": f"L{p}"},
                    "covered_position": rng.choice([None, "Aide"]),
                    "new": rng.choice([True, False, None]),
                }
                for p in range(rng.randint(0, 4))
            ],
        }
        for a in range(rng.randint(0, 3))
    ]
    return {
        "filing_uuid": f"uuid-{i}",
        "filing_type": "Q1",
        "filing_year": 2000 + i % 25,
        "filing_period": "first_quarter",
        "dt_posted": f"20{i % 25 + 10:02d}-0{i % 9 + 1}-1{i % 9}T10:13:41.{i % 1000000:06d}-05:00",
        "income": f"{i}.50" if i % 3 else None,
        "expenses": None if i % 2 else f"{i}00.25",
        "filing_document_url": f"https://example.test/{i}",
        "registrant": {"id": i, "name": f"R{i}"},
        "client": {"id": i + 1, "name": f"C{i}"},
        "lobbying_activities": activities,
    }


def _tables(count: int = 60) -> dict[str, list[dict]]:
    rng = random.Random(7)
    filings = [_filing(i, rng) for i in range(count)]
    return {
        "lobbying_filings": [_shape(f) for f in filings],
        "lobbying_activities": [row for f in filings for row in _activity_rows(f)],
        "lobbying_activity_lobbyists": [row for f in filings for row in _lobbyist_rows(f)],
    }


def _source(tmp_path: Path, dataset: str, rows: list[dict]) -> Path:
    path = tmp_path / f"{dataset}.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=gr._legacy_schema(dataset)), path)
    return path


@pytest.mark.parametrize("dataset", ["lobbying_filings", "lobbying_activities", "lobbying_activity_lobbyists"])
def test_the_bulk_restore_equals_the_source_and_the_row_restore(tmp_path, dataset):
    clean = [row for row in _tables()[dataset]]
    odd = [{**clean[0], "filing_uuid": "odd\x1b"}] if dataset == "lobbying_filings" else []
    source = _source(tmp_path, dataset, clean + odd)
    expected = pq.read_table(source)
    metadata = migrate_outputs((source,), generation_id="first")
    restored = gr.internal_prior(dataset, source)
    assert pq.read_table(restored).equals(expected)
    policy = gr._prior_policy(dataset, source)
    selected = source.parent / "selected.parquet"
    select_receipts(Path(metadata["receipt_path"]), selected, dataset=dataset)
    by_row = [r["raw_record"] for r in read_with_receipts([source], [selected], policy, generation_id="first")]
    assert [
        dict(zip(expected.column_names, values))
        for values in zip(*(expected[c].to_pylist() for c in expected.column_names))
    ] == by_row


def test_the_restore_decodes_a_receipt_that_is_not_the_plain_shape_in_python(tmp_path):
    dataset = "lobbying_activities"
    rows = _tables(5)[dataset]
    source = _source(tmp_path, dataset, rows)
    migrate_outputs((source,), generation_id="g")
    selected = tmp_path / "sel.parquet"
    select_receipts(tmp_path / "etl_receipts.parquet", selected, dataset=dataset)
    destination = tmp_path / "out.parquet"
    left = government_bulk.restore_legacy(
        source,
        selected,
        destination,
        dataset=dataset,
        policy=gr.POLICIES[dataset],
        generation_id="g",
        schema=gr._legacy_schema(dataset),
    )
    assert left == 0 and pq.read_table(destination).num_rows == len(rows)
