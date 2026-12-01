"""Verify the last receipt generation and two consecutive plain-table builds."""

import json
import shutil
from dataclasses import replace
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import subject_catalog
from spicy_regs.bill_source_pointers import DESCRIPTIONS as SOURCE_POINTER_DESCRIPTIONS
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.rollups import bill_family, bill_subjects, press_releases
from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors
from tests.receipt_era_rollup import ReceiptEraRollup
from spicy_regs.selected_generations import SelectedDataset, remember_generation, remember_selection
from spicy_regs.sources import publication
from spicy_regs.transforms.build_bill_family import STATUS_REFUSALS_KEY, build_bill_family
from spicy_regs.transforms.build_press_releases import build_press_releases
from spicy_regs.transforms.enrich_bill_subjects import enrich_bill_subjects
from tests.test_bill_family import StubBodyAcquirer, StubBulkAcquirer, _stub_source, _two_bills
from tests.test_press_releases import StubAcquirer


SLICE = frozenset((*bill_family.BillFamilyRollup.retired_receipt_datasets, "bill_subjects", "press_releases"))


def use_receipt_era(monkeypatch):
    retired = subject_catalog.retired_receipt_datasets()
    historical = SLICE | subject_catalog.shared_receipt_logs()
    monkeypatch.setattr(subject_catalog, "retired_receipt_datasets", lambda: retired - historical)


class BillFamilyReceiptRoute(ReceiptEraRollup):
    """The historical complete-family writer, used to create a Night-1 input."""

    name = "bill-family"
    outputs = bill_family.BillFamilyRollup.source_outputs
    added_tables = bill_family.BillFamilyRollup.added_tables
    partitioned = bill_family.BillFamilyRollup.partitioned
    soft_inputs = bill_family.BillFamilyRollup.soft_inputs
    retain_source_evidence = True

    def build(self, output_dir):
        return self.build_receipts(output_dir, build_bill_family, evidence=self.source_evidence)


def _assert_same_tables(old, new, names):
    for key in names:
        path = old / key
        members = (path,) if path.is_file() else tuple(sorted((old / path.stem).rglob("*.parquet")))
        new_members = tuple(sorted((new / path.stem).rglob("*.parquet")))
        if not path.is_file():
            assert [member.relative_to(old) for member in members] == [
                member.relative_to(new) for member in new_members
            ]
        for member in members:
            with pq.ParquetFile(member) as before, pq.ParquetFile(new / member.relative_to(old)) as after:
                expected, actual = before.read(), after.read()
                if path.stem in SOURCE_POINTER_DESCRIPTIONS:
                    assert actual["source_sha256"].null_count == actual.num_rows
                    actual = actual.drop(["source_sha256"])
                assert expected.equals(actual), member


def _run(rollup, root):
    generations = root / "generations"
    previous = set(generations.iterdir()) if generations.exists() else set()
    rollup(output_dir=root, skip_upload=True).run()
    [written] = set(generations.iterdir()) - previous
    return written


def _assert_no_receipts(generation):
    assert "etlReceipts" not in verify_generation(generation).root["spec"]
    assert not list(generation.rglob("etl_receipts.parquet"))


def test_bill_family_receipt_cutover(tmp_path, monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92,119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    from spicy_docs.sources.cbo import card_row, parse_cbo_estimate_card
    from spicy_docs.sources.congress.bill_status import BillIdentity
    from spicy_regs.congress_subjects import subject_schema
    from spicy_regs.legislative_tables import has_checkpoint_metadata
    from tests.test_bill_family_cbo import CARD

    card = card_row(parse_cbo_estimate_card(CARD, publication_id="62720",
                                           archived_url="https://www.cbo.gov/publication/62720"))
    builds = []

    class RefusedMemberBulk(StubBulkAcquirer):
        def acquire(self, congress, bill_type, *, unchanged_since=None):
            result = super().acquire(congress, bill_type, unchanged_since=unchanged_since)
            if result.archive is not None and congress == 119:
                result.archive.members += (SimpleNamespace(
                    identity=BillIdentity(119, "hr", 4), status=None, refusal="fixture publisher refusal",
                ),)
                result.archive.refused_count += 1
            return result

    def builder(work: Path, *, download_prior, download_members, **kwargs):
        bulk, bodies, older = RefusedMemberBulk(), StubBodyAcquirer(), _stub_source(_two_bills())
        builds.append((bulk, bodies, older))
        paths = build_bill_family(
            work, download_prior=download_prior, download_members=download_members,
            bulk_acquirer=bulk, body_acquirer=bodies, list_source=older, **kwargs,
        )
        if len(builds) == 1:
            pq.write_table(pa.Table.from_pylist([card], schema=subject_schema("cbo_estimate_cards")),
                           work / "cbo_estimate_cards.parquet")
        return paths

    class Historical(BillFamilyReceiptRoute):
        # Reset the historical builder declaration after the superclass classified it.
        outputs = bill_family.BillFamilyRollup.source_outputs

        def build(self, output_dir):
            return self.build_receipts(output_dir, builder)

    with monkeypatch.context() as patch:
        use_receipt_era(patch)
        old = _run(Historical, tmp_path)
        legacy_priors = SelectedPriors(tmp_path / "read-old", root=tmp_path)
        saved = {}
        for dataset in ("bill_family_archives", "bill_family_backfills", "bill_family_backfill_walks",
                        "bill_publisher_summaries", "bill_versions"):
            restored = legacy_priors.get(dataset)
            assert restored is not None
            saved[dataset] = pq.ParquetFile(restored).read()
        inactive_processing = legacy_priors.download_members(
            "bill_sections.parquet", tmp_path / "old-processing", partitions={"119"}
        )

    original_receipts = set(tmp_path.rglob("etl_receipts.parquet"))
    monkeypatch.setattr(bill_family, "build_bill_family", builder)
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92")
    inactive = sorted((old / "bill_sections/congress=119").glob("*.parquet"))
    assert inactive and all(not has_checkpoint_metadata(member) for member in inactive)
    first = _run(bill_family.BillFamilyRollup, tmp_path)
    night2 = tmp_path / "night2"
    prior = night2 / "night1"
    shutil.copytree(first, prior)
    remember_generation(night2, prior, verify_generation(prior))
    second = _run(bill_family.BillFamilyRollup, night2)
    assert not list(night2.rglob("etl_receipts.parquet"))
    assert len(SLICE) == 25 and SLICE <= subject_catalog.retired_receipt_datasets()
    assert old.joinpath("etl_receipts.parquet").is_file()
    assert set(tmp_path.rglob("etl_receipts.parquet")) == original_receipts
    assert (tmp_path / "etl_receipts.parquet").read_bytes() == old.joinpath("etl_receipts.parquet").read_bytes()
    assert "legislative_document_file_states" not in SelectedPriors(tmp_path / "probe", root=tmp_path).selected.local
    without_file_outcomes = set(bill_family.BillFamilyRollup.outputs) - {"bill_family_document_file_outcomes.parquet"}
    for generation, (bulk, bodies, older) in zip((first, second), builds[1:], strict=True):
        _assert_no_receipts(generation)
        _assert_same_tables(old, generation, without_file_outcomes)
        assert bulk.zip_downloads == []
        assert bodies.requested == []
        assert older.requested == []
        for member in inactive:
            relative = member.relative_to(old)
            # The first run adds null links to the unchanged legacy partition.
            # Once admitted, the decorated partition is copied byte for byte.
            assert (generation / relative).read_bytes() == (first / relative).read_bytes()
        file_rows = pq.read_table(generation / "bill_family_document_file_outcomes.parquet").to_pylist()
        assert sum(row["row_count"] for row in file_rows if row["source_dataset"] == "bill_sections") > 0
    expected_refusals = json.loads(saved["bill_family_archives"].schema.metadata[STATUS_REFUSALS_KEY.encode()])
    assert expected_refusals["119-hr-4"]["refusal"] == "fixture publisher refusal"
    assert pq.read_table(second / "cbo_estimate_cards.parquet").to_pylist() == [card]
    for dataset, expected in saved.items():
        reader = SelectedPriors(tmp_path / f"read-{dataset}", root=night2)
        restored = reader.get(dataset)
        assert restored is not None
        actual = pq.ParquetFile(restored).read()
        assert actual.equals(expected), dataset
        assert (actual.schema.metadata or {}) == (expected.schema.metadata or {}), dataset
        assert reader.select(dataset).receipts is None

    reactivated = SelectedPriors(tmp_path / "reactivated", root=night2).download_members(
        "bill_sections.parquet", tmp_path / "reactivated-processing", partitions={"119"}
    )
    assert reactivated and inactive_processing
    for before, after in zip(inactive_processing, reactivated, strict=True):
        assert pq.ParquetFile(before).read().equals(pq.ParquetFile(after).read())


@pytest.mark.parametrize(("rollup", "dataset"), [
    (bill_family.BillFamilyRollup, "bill_family_backfills"),
    (bill_subjects.BillSubjectsRollup, "bill_subjects"),
    (press_releases.PressReleasesRollup, "press_releases"),
])
def test_stale_archive_refuses_before_native_reads(tmp_path, monkeypatch, rollup, dataset):
    index = publication.empty_index()
    index["families"][rollup.name] = {
        "artifactDigest": "sha256:" + "a" * 64, "etlReceipts": {"datasets": [dataset]},
    }
    pipeline = rollup()
    monkeypatch.setattr(pipeline, "_new_receipt_work", lambda *_: pytest.fail("stale archive reached prior reads"))
    with pytest.raises(publication.PublicationError, match=dataset):
        pipeline._prime(tmp_path, index)


def _embedded_checkpoint(tmp_path, dataset, *, malformed=False):
    from spicy_regs.congress_subjects import INPUT_COLUMNS
    from spicy_regs.navigation_read_outcomes import FILE_CHECKPOINTS, FILE_SCHEMA
    from spicy_regs.processing_checkpoints import PREFIX

    outcome_table = FILE_CHECKPOINTS[dataset]
    checkpoint = tmp_path / "checkpoint.parquet"
    columns = INPUT_COLUMNS[dataset]
    schema = pa.schema([(name, pa.string()) for name in columns])
    row = dict.fromkeys(columns, "selected")
    if malformed:
        schema = schema.set(0, pa.field(columns[0], pa.int64()))
        row = row | {columns[0]: 1}
    pq.write_table(pa.Table.from_pylist([row], schema=schema), checkpoint)
    member = tmp_path / "pinned" / f"{outcome_table}.parquet"
    member.parent.mkdir()
    metadata = {PREFIX + dataset.encode(): checkpoint.read_bytes()}
    pq.write_table(FILE_SCHEMA.with_metadata(metadata).empty_table(), member)
    remember_selection(tmp_path, [SelectedDataset(outcome_table, (member,), None, None)])
    return pq.read_table(checkpoint)


@pytest.mark.parametrize("dataset", ["bill_family_archives", "bill_family_backfills", "bill_family_backfill_walks"])
def test_embedded_checkpoint_refuses_wrong_schema(tmp_path, dataset):
    _embedded_checkpoint(tmp_path, dataset, malformed=True)
    priors = SelectedPriors(tmp_path / "read", root=tmp_path)
    with pytest.raises(ValueError, match=f"{dataset}: embedded processing checkpoint schema differs"):
        priors.get(dataset)
    assert not list((tmp_path / "read").rglob("*.parquet"))


def test_selected_generation_checkpoint_wins_over_stale_loose_file(tmp_path):
    dataset = "bill_family_backfills"
    expected = _embedded_checkpoint(tmp_path, dataset)
    stale = pa.Table.from_pylist([dict.fromkeys(expected.column_names, "stale")], schema=expected.schema)
    pq.write_table(stale, tmp_path / f"{dataset}.parquet")
    priors = SelectedPriors(tmp_path / "read", root=tmp_path)
    restored = priors.get(dataset)
    assert restored is not None
    assert pq.read_table(restored).equals(expected)


def test_single_table_cutovers_read_bill_family_in_both_formats(tmp_path, monkeypatch):
    from spicy_regs.congress_tables import to_public
    from tests.test_bill_subjects import _Folders, _StubFetcher, _bill, _write_bills
    from tests.test_press_releases import PUBLISHED_BILLS
    from spicy_regs.congress_receipts import write_congress_dataset

    bill_raw = tmp_path / "bills.parquet"
    subjects_transform = import_module("spicy_regs.transforms.enrich_bill_subjects")
    build_clocks = iter(datetime(2026, 11, day, tzinfo=UTC) for day in (26, 27, 28))

    class BuildClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return next(build_clocks).astimezone(tz)

    monkeypatch.setattr(subjects_transform, "datetime", BuildClock)
    _write_bills(bill_raw, [
        _bill(f"{congress}-{kind}-{number}", family=("Health", ["Medicare", "Medicare"]))
        for congress, kind, number in PUBLISHED_BILLS
    ])

    def subjects_builder(directory, *, download_prior, **kwargs):
        return enrich_bill_subjects(
            directory, download_prior=download_prior, read_folder=_Folders(), fetcher=_StubFetcher(), **kwargs
        )

    release_builds = []

    class RotatedFeed(StubAcquirer):
        def acquire_press_releases(self, feed):
            acquisition = super().acquire_press_releases(feed)
            acquisition.channel = replace(acquisition.channel, releases=acquisition.channel.releases[1:])
            return acquisition

    def releases_builder(directory, *, download_prior, **kwargs):
        acquirer = RotatedFeed() if release_builds else StubAcquirer()
        release_builds.append(acquirer)
        return build_press_releases(directory, download_prior=download_prior, acquirer=acquirer, **kwargs)

    class SubjectsReceiptRoute(ReceiptEraRollup):
        name = "bill-subjects"
        output = "bill_subjects.parquet"
        inputs = ("congress_bills.parquet",)

        def build(self, output_dir):
            return self.build_receipts(output_dir, subjects_builder)

    class ReleasesReceiptRoute(ReceiptEraRollup):
        name = "press-releases"
        output = "press_releases.parquet"
        soft_inputs = ("congress_bills.parquet",)

        def build(self, output_dir):
            return self.build_receipts(output_dir, releases_builder)

    with monkeypatch.context() as patch:
        use_receipt_era(patch)
        bill_subject, bill_receipt = write_congress_dataset(
            bill_raw, tmp_path / "legacy-bills", dataset="congress_bills", generation_id="old"
        )
        assert bill_subject is not None
        remember_selection(tmp_path, [SelectedDataset("congress_bills", (bill_subject,), bill_receipt, "old")])
        old_subjects = _run(SubjectsReceiptRoute, tmp_path)
        old_releases = _run(ReleasesReceiptRoute, tmp_path)

    monkeypatch.setattr(bill_subjects, "enrich_bill_subjects", subjects_builder)
    monkeypatch.setattr(press_releases, "build_press_releases", releases_builder)
    first_subjects = _run(bill_subjects.BillSubjectsRollup, tmp_path)
    first_releases = _run(press_releases.PressReleasesRollup, tmp_path)
    native_bills = tmp_path / "congress_bills.parquet"
    to_public("congress_bills", bill_raw, native_bills)
    remember_selection(tmp_path, [SelectedDataset("congress_bills", (native_bills,), None, None)])
    second_subjects = _run(bill_subjects.BillSubjectsRollup, tmp_path)
    second_releases = _run(press_releases.PressReleasesRollup, tmp_path)
    for old, night1, night2, key in (
        (old_subjects, first_subjects, second_subjects, "bill_subjects.parquet"),
        (old_releases, first_releases, second_releases, "press_releases.parquet"),
    ):
        for generation in (night1, night2):
            _assert_no_receipts(generation)
            _assert_same_tables(old, generation, [key])
    selected = SelectedPriors(tmp_path / "read-enrichment", root=tmp_path)
    released = selected.get("press_releases")
    subjects = selected.get("bill_subjects")
    assert released is not None and subjects is not None
    assert "match_rule" in pq.read_schema(released).names
    assert "carrier" in pq.read_schema(subjects).names
    for generation in (old_subjects, first_subjects, second_subjects):
        if generation == old_subjects:
            # Restore the original timestamp from the historical generation's receipt.
            selected_input = SelectedDataset("bill_subjects", (generation / "bill_subjects.parquet",),
                                             generation / "etl_receipts.parquet",
                                             verify_generation(generation).root["spec"]["etlReceipts"]["generationId"])
        else:
            selected_input = SelectedDataset("bill_subjects", (generation / "bill_subjects.parquet",), None, None)
        selected_root = tmp_path / f"subjects-{generation.name}"
        remember_selection(selected_root, [selected_input])
        restored = SelectedPriors(selected_root / "read", root=selected_root).get("bill_subjects")
        assert restored is not None
        assert pq.read_table(restored)["enriched_at"].to_pylist() == ["2026-11-26T00:00:00+00:00"] * len(PUBLISHED_BILLS)
    assert set(pq.read_table(second_subjects / "bill_subjects.parquet")["policy_area"].to_pylist()) == {"Health"}
    assert sum(value is not None for value in
               pq.read_table(second_releases / "press_releases.parquet")["bill_id"].to_pylist()) == 4
