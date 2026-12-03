"""The maintained legislative mappers plus SQL receipts equal the independent row writers."""

import json

import pyarrow.parquet as pq
import pytest

from spicy_regs import congress_bulk
from spicy_regs.legislative_receipts import restore_prior
from tests.legislative_receipt_fixtures import write_legislative_outputs
from tests.test_legislative_receipts import retained, row


def _spy(monkeypatch):
    calls = []
    original = congress_bulk.write_mapped_bundle
    def write(*args, **kwargs):
        calls.append(kwargs["policy"].dataset)
        return original(*args, **kwargs)
    monkeypatch.setattr(congress_bulk, "write_mapped_bundle", write)
    return calls


LEGISLATIVE = [
    ("table3_records", dict(act_key="119-1", seq="0", status="repealed")),
    ("budget_volumes", dict(package_id="BUDGET-2027", associated_laws_json='["a",null,"a"]',
                            associated_bills_json="[]")),
    ("hearing_transcripts", dict(package_id="CHRG-119hhrg1", witnesses_json='["A",null,"A"]')),
    ("committee_report_reads", dict(package_id="CRPT-119hrpt1", outcome="complete", rule_version="r")),
    ("section_diff_items", dict(bill_id="119-hr-1", from_version_code="ih", from_source="govinfo",
                                to_version_code="enr", to_source="govinfo", seq="0", moved="false",
                                financial_from_amounts_json='["9007199254740993.01",null,"-0.01"]')),
    ("senate_expenditures", dict(package_id="GPO-CDOC-119sdoc3", file_name="p.pdf", page="1",
                                 table_ordinal="0", row_ordinal="2", text_sha256="a" * 64,
                                 amounts_json='[null,[],[{"amount":"-88657.02","text":"-88,657.02"},null]]')),
]


@pytest.mark.parametrize("dataset,values", LEGISLATIVE)
def test_legislative_hybrid_matches_exact_bundle(tmp_path, monkeypatch, dataset, values):
    calls = _spy(monkeypatch)
    source = retained(tmp_path / "source", dataset, [row(dataset, **values),
                      row(dataset, package_id="other") if dataset == "committee_report_reads" else row(dataset)])
    manifests = [write_legislative_outputs([source], tmp_path / str(bulk), generation_id="same", bulk=bulk)
                 for bulk in (False, True)]
    assert calls == [dataset]
    assert manifests[0] == manifests[1]
    for path in (tmp_path / "False").rglob("*.parquet"):
        other = tmp_path / "True" / path.relative_to(tmp_path / "False")
        assert pq.ParquetFile(path).read().equals(pq.ParquetFile(other).read(), check_metadata=True)


@pytest.mark.parametrize("dataset", ["bill_sections", "section_diff_items"])
@pytest.mark.parametrize("exceptional", [False, True])
def test_bill_unit_separators_keep_exact_receipts_without_row_decisions(tmp_path, monkeypatch, dataset, exceptional):
    base = (dict(version_code="enr", source="govinfo") if dataset == "bill_sections" else
            dict(from_version_code="ih", from_source="govinfo", to_version_code="enr", to_source="govinfo"))
    paths = ["\x1f", "\\u001F", "\\\x1f\\\\u001F", "\x1f\x1f", 'section"one']
    rows = [row(dataset, bill_id="119-hr-1", seq=str(i), **base,
                match_path="section\x1f" + path, match_path_json=json.dumps(["section", path]))
            for i, path in enumerate(paths)]
    if exceptional:
        rows[1]["match_path_json"] = "not-json"  # The reference mapper must still refuse this row.
        rows[3]["match_path"] += "\x1b"  # Other unproven controls still take the reference route.
    source = retained(tmp_path / "source", dataset, rows, {b"source": b"unit-separator-fixture"})
    decisions, original = [], congress_bulk.write_mapped_bundle

    def write(*args, **kwargs):
        count = original(*args, **kwargs)
        decisions.append(count)
        return count

    monkeypatch.setattr(congress_bulk, "write_mapped_bundle", write)
    manifests = [write_legislative_outputs([source], tmp_path / str(bulk), generation_id="same", bulk=bulk)
                 for bulk in (False, True)]
    assert decisions == [2 if exceptional else 0]
    assert manifests[0] == manifests[1]
    for path in (tmp_path / "False").rglob("*.parquet"):
        other = tmp_path / "True" / path.relative_to(tmp_path / "False")
        assert pq.ParquetFile(path).read().equals(pq.ParquetFile(other).read(), check_metadata=True)
    if exceptional:
        for bulk in (False, True):
            with pytest.raises(ValueError, match="conversion refusals"):
                restore_prior(tmp_path / str(bulk), tmp_path / f"restored-{bulk}")
    else:
        restored = restore_prior(tmp_path / "True", tmp_path / "restored")
        assert pq.read_table(restored[dataset]).equals(pq.read_table(source), check_metadata=True)


def test_hybrid_escape_rows_keep_order_across_batches(tmp_path, monkeypatch):
    dataset = "committee_report_reads"
    calls = _spy(monkeypatch)
    rows = [row(dataset, package_id=str(i), rule_version="a\x1b" if i % 201 == 0 else "A") for i in range(2011)]
    source = retained(tmp_path / "source", dataset, rows)
    def write(bulk):
        write_legislative_outputs([source], tmp_path / str(bulk), generation_id="same", bulk=bulk, validate=False)
        return tmp_path / str(bulk) / "etl_receipts.parquet"
    first, second = write(False), write(True)
    assert calls == [dataset]
    assert pq.read_table(first).equals(pq.read_table(second), check_metadata=True)


def test_decoded_json_control_routes_before_subject_digest(tmp_path):
    dataset = "budget_volumes"
    source = retained(tmp_path / "source", dataset, [row(dataset, package_id="X", associated_laws_json='["\\u001b"]')])
    for bulk in (False, True):
        write_legislative_outputs([source], tmp_path / str(bulk), generation_id="same", bulk=bulk)
    assert pq.read_table(tmp_path / "False/etl_receipts.parquet").equals(pq.read_table(tmp_path / "True/etl_receipts.parquet"))


def test_required_bulk_allows_bounded_exceptional_row_decisions(tmp_path):
    from spicy_regs import etl_bulk

    dataset = "budget_volumes"
    with etl_bulk.bulk_limits(threads=2, memory_limit="512MiB", require_bulk=True):
        source = retained(tmp_path / "source", dataset, [row(dataset, package_id="X", associated_laws_json='["\\u001b"]')])
        write_legislative_outputs([source], tmp_path / "bundle", generation_id="same", bulk=True, validate=False)
        receipt = tmp_path / "bundle/etl_receipts.parquet"
    assert "accepted" in pq.read_table(receipt)["outcome"].to_pylist()
