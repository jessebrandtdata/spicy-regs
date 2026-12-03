"""Wave 4A Slice 5C (ss-vse3): the 7 remaining small Congress families publish without per-row receipts.

Covers amendments, committee-rosters, committee-meetings, house-communications, nominations,
record-issues and treaties (13 policies), including companion navigation-read outcome tables,
cross-family reads, amendments' Parquet footer metadata, Night-1 last_receipts backfill, and
stale receipt-archive pin refusal.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.congress_receipts import write_congress_dataset
from spicy_regs.congress_subjects import IDENTITIES, INPUT_COLUMNS, PROMOTED, subject_schema
from spicy_regs.congress_tables import READABLE, as_builder_input, to_public
from spicy_regs.navigation_read_outcomes import POLICIES as OUTCOME_POLICIES
from spicy_regs.pipelines.rollups.amendments import AmendmentsRollup
from spicy_regs.pipelines.rollups.committee_rosters import CommitteeRostersRollup
from spicy_regs.pipelines.rollups.congress_index import (
    CommitteeMeetingsRollup,
    HouseCommunicationsRollup,
    NominationsRollup,
    RecordIssuesRollup,
    TreatiesRollup,
)
from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors, SubjectTableRollup
from tests.table_parity import receipt_files, receipt_free_prior, table_differences
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication
from spicy_regs.subject_catalog import retired_receipt_datasets

RETIRED_SMALL_CONGRESS = frozenset({
    "amendments",
    "committees",
    "committee_assignments",
    "committee_directory_entries",
    "committee_meetings",
    "committee_meetings_detail_reads",
    "house_communications",
    "house_communications_detail_reads",
    "house_record_enrichment_results",
    "nominations",
    "nominations_detail_reads",
    "record_issues",
    "treaties",
})

SUBJECT_DATASETS = (
    "amendments",
    "committees",
    "committee_assignments",
    "committee_directory_entries",
    "committee_meetings",
    "house_communications",
    "nominations",
    "record_issues",
    "treaties",
)

ROLLUPS = (
    AmendmentsRollup,
    CommitteeRostersRollup,
    CommitteeMeetingsRollup,
    HouseCommunicationsRollup,
    NominationsRollup,
    RecordIssuesRollup,
    TreatiesRollup,
)


def _row(dataset: str, **values: str | None) -> dict[str, str | None]:
    return dict.fromkeys(INPUT_COLUMNS[dataset]) | values


def _write_builder_table(
    path: Path,
    dataset: str,
    rows: list[dict[str, str | None]],
    *,
    metadata: dict[bytes, bytes] | None = None,
) -> Path:
    schema = pa.schema([(name, pa.string()) for name in INPUT_COLUMNS[dataset]], metadata=metadata)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, compression="zstd")
    return path


def _sample_rows() -> dict[str, list[dict[str, str | None]]]:
    return {
        "amendments": [
            _row(
                "amendments",
                amendment_id="119-samdt-1",
                congress="119",
                amendment_type="samdt",
                amendment_number="1",
                purpose="Sample purpose",
                chamber="Senate",
                update_date="2026-11-27T00:00:00Z",
                amended_bill_id="119-hr-1",
                url="https://api.congress.gov/v3/amendment/119/samdt/1",
                source_revision_sha256="sha256:" + "1" * 64,
                list_update_date="2026-11-27T00:00:00Z",
                detail_update_date=None,
                detail_read="true",
            ),
        ],
        "committees": [
            _row(
                "committees",
                system_code="hsag00",
                chamber="House",
                name="Agriculture Committee",
                committee_type="Standing",
                is_subcommittee="false",
                subcommittee_count="1",
                subcommittees_json='["hsag01"]',
                update_date="2026-11-27T00:00:00Z",
                url="https://api.congress.gov/v3/committee/house/hsag00",
                detail_captured="true",
                is_current="true",
                history_count="1",
                history_json='[{"officialName":"Agriculture Committee","startDate":"2025-01-03"}]',
            ),
            _row(
                "committees",
                system_code="ssju00",
                chamber="Senate",
                name="Judiciary Committee",
                is_subcommittee="false",
                subcommittee_count="0",
                subcommittees_json="[]",
                update_date="2026-11-27T00:00:00Z",
                url="https://api.congress.gov/v3/committee/senate/ssju00",
                detail_captured="false",
            ),
        ],
        "committee_assignments": [
            _row(
                "committee_assignments",
                congress="119",
                congress_basis="file",
                session="1",
                chamber="house",
                system_code="hsag00",
                committee_code="AG00",
                is_subcommittee="false",
                bioguide_id="A000001",
                name_last="Adams",
                name_first="Alice",
                file_date="2026-11-27",
                observed_at="2026-11-27T03:55:19Z",
            ),
        ],
        "committee_directory_entries": [
            _row(
                "committee_directory_entries",
                congress="113",
                congress_basis="file",
                source_granule="CDIR-2014-02-18-JOINT",
                source_line="12",
                side="left",
                edition_date="2014-02-18",
                kind="member",
                committee_name="Joint Economic Committee",
                printed_text="Alice Adams",
                observed_at="2026-11-27T03:55:19Z",
            ),
        ],
        "committee_meetings": [
            _row(
                "committee_meetings",
                congress="119",
                chamber="senate",
                event_id="338678",
                title="Markup Session",
                committee_count="1",
                committees_json='[{"name":"Judiciary","systemCode":"ssju00"}]',
                witness_count="1",
                witnesses_json='[{"name":"Jane Doe","organization":"Org"}]',
                meeting_document_count="1",
                meeting_documents_json='[{"documentType":"Agenda","url":"https://congress.gov/doc.pdf"}]',
                update_date="2026-11-27T00:00:00Z",
                url="https://api.congress.gov/v3/committee-meeting/119/senate/338678",
                detail_read="true",
            ),
            # Read detail with committees omitted: proves detail_read must be promoted, not inferred.
            _row(
                "committee_meetings",
                congress="118",
                chamber="senate",
                event_id="335834",
                title="Read Meeting Without Committees",
                update_date="2026-11-27T00:00:00Z",
                detail_read="true",
            ),
        ],
        "house_communications": [
            _row(
                "house_communications",
                communication_id="119-ec-2816",
                congress="119",
                communication_type="ec",
                number="2816",
                chamber="House",
                is_rulemaking="true",
                rin="2060-AV12",
                rin_occurrences_json='[{"rin":"2060-AV12"}]',
                update_date="2026-11-27T00:00:00Z",
                url="https://api.congress.gov/v3/house-communication/119/ec/2816",
                detail_read="true",
            ),
            _row(
                "house_communications",
                communication_id="119-ec-4752",
                congress="119",
                communication_type="ec",
                number="4752",
                chamber="House",
                referral_count="1",
                committees_json='[{"name":"Energy and Commerce","systemCode":"hsif00"}]',
                matching_requirement_count="1",
                matching_requirements_json="[42]",
                update_date="2026-11-27T00:00:00Z",
                detail_read="true",
            ),
        ],
        "nominations": [
            _row(
                "nominations",
                nomination_id="119-pn1",
                citation="PN1-119",
                congress="119",
                number="1",
                is_civilian="true",
                nomination_type_json='{"isCivilian":true}',
                committees_json='[{"systemCode":"ssju00"}]',
                hearings_json="[]",
                update_date="2026-11-27T00:00:00Z",
                list_update_date="2026-11-27T00:00:00Z",
                detail_read="true",
                source_revision_sha256="sha256:" + "2" * 64,
            ),
            _row(
                "nominations",
                nomination_id="119-pn2",
                citation="PN2-119",
                congress="119",
                number="2",
                is_civilian="false",
                nomination_type_json='{"isMilitary":true}',
                update_date="2026-11-27T00:00:00Z",
                list_update_date="2026-11-27T00:00:00Z",
                detail_read="false",
                source_revision_sha256="sha256:" + "3" * 64,
            ),
            _row(
                "nominations",
                nomination_id="119-pn3",
                citation="PN3-119",
                congress="119",
                number="3",
                nomination_type_json="{}",
                update_date="2026-11-27T00:00:00Z",
                list_update_date="2026-11-27T00:00:00Z",
                detail_read="false",
                source_revision_sha256="sha256:" + "4" * 64,
            ),
        ],
        "record_issues": [
            _row(
                "record_issues",
                volume="172",
                issue="147",
                congress="119",
                session="2",
                issue_date="2026-09-17T04:00:00Z",
                chambers="House\x1fSenate",
                section_count="2",
                section_names="House\x1fSenate",
                sections_json='[{"name":"House","startPage":"H1","text":[{"type":"PDF","url":"https://congress.gov/h1.pdf"}]}]',
                entire_issue_json='[{"part":"1","type":"PDF","url":"https://www.congress.gov/172/crec/2026/09/17/CREC-2026-09-17.pdf"}]',
                package_id="CREC-2026-09-17",
                update_date="2026-09-17T00:00:00Z",
                detail_read="true",
            ),
        ],
        "treaties": [
            _row(
                "treaties",
                treaty_id="119-1",
                congress_received="119",
                number="1",
                suffix="",
                titles_json='[{"title":"Sample Treaty","titleType":"Formal"}]',
                countries_json='["Canada"]',
                index_terms_json='["Trade"]',
                related_docs_json='[{"congress":"119","number":"1","title":"Report"}]',
                parts_json='{"count":2}',
                action_count="3",
                update_date="2026-11-27T00:00:00Z",
                list_update_date="2026-11-27T00:00:00Z",
                source_revision_sha256="sha256:" + "5" * 64,
                detail_read="true",
            ),
        ],
    }


def test_all_seven_small_congress_families_are_retired_and_use_subject_table_rollup(monkeypatch):
    assert RETIRED_SMALL_CONGRESS <= retired_receipt_datasets()
    assert set(SUBJECT_DATASETS) <= READABLE
    for rollup in ROLLUPS:
        assert issubclass(rollup, SubjectTableRollup)
        assert rollup.receipt_policies == ()
    assert CommitteeMeetingsRollup.outputs == ("committee_meetings.parquet", "committee_meetings_detail_reads.parquet")
    assert HouseCommunicationsRollup.outputs == (
        "house_communications.parquet",
        "house_communications_detail_reads.parquet",
        "house_record_enrichment_results.parquet",
    )
    assert NominationsRollup.outputs == ("nominations.parquet", "nominations_detail_reads.parquet")
    retired_without_press = retired_receipt_datasets() - {"press_releases"}
    monkeypatch.setattr("spicy_regs.subject_catalog.retired_receipt_datasets", lambda: retired_without_press)
    with pytest.raises(ValueError, match="still publish receipts"):
        class PressReleases(SubjectTableRollup):  # noqa: F841
            name = "press-releases-test"
            output = "press_releases.parquet"


@pytest.mark.parametrize("dataset", SUBJECT_DATASETS)
def test_round_trip_to_public_and_as_builder_input_is_exact(tmp_path: Path, dataset: str):
    rows = _sample_rows()[dataset]
    meta = {b"spicy_regs.amendments.checked_through.v1": b'{"119":"2026-11-27T00:00:00Z"}'} if dataset == "amendments" else None
    source = _write_builder_table(tmp_path / f"{dataset}.source.parquet", dataset, rows, metadata=meta)
    public = tmp_path / f"{dataset}.public.parquet"
    assert to_public(dataset, source, public) == (0, [])
    assert pq.read_schema(public).equals(subject_schema(dataset), check_metadata=False)
    if meta is not None:
        assert pq.read_schema(public).metadata[b"spicy_regs.amendments.checked_through.v1"] == meta[
            b"spicy_regs.amendments.checked_through.v1"
        ]

    back = as_builder_input(dataset, [public], tmp_path / f"{dataset}.back.parquet")
    if meta is not None:
        assert pq.read_schema(back).metadata[b"spicy_regs.amendments.checked_through.v1"] == meta[
            b"spicy_regs.amendments.checked_through.v1"
        ]
    again = tmp_path / f"{dataset}.again.parquet"
    assert to_public(dataset, back, again) == (0, [])
    assert table_differences(again, public, key=IDENTITIES[dataset]) == []

    read_back = pq.read_table(back).to_pylist()
    if dataset == "committees":
        assert [r["detail_captured"] for r in read_back] == ["true", "false"]
    elif dataset == "nominations":
        assert [r["detail_read"] for r in read_back] == ["true", "false", "false"]
        assert [r["nomination_type_json"] for r in read_back] == [
            '{"isCivilian":true}', '{"isCivilian":false,"isMilitary":"true"}', None,
        ]
    elif dataset == "committee_meetings":
        assert [r["detail_read"] for r in read_back] == ["true", "true"]
        # Absent struct fields stay omitted (matching shape_committee_meeting for retained replay).
        assert read_back[0]["committees_json"] == '[{"name":"Judiciary","systemCode":"ssju00"}]'
        assert read_back[0]["witnesses_json"] == '[{"name":"Jane Doe","organization":"Org"}]'
        assert read_back[0]["meeting_documents_json"] == '[{"documentType":"Agenda","url":"https://congress.gov/doc.pdf"}]'
    elif dataset == "house_communications":
        assert [r["detail_read"] for r in read_back] == ["true", "true"]
        assert read_back[0]["rin_occurrences_json"] == '[{"rin":"2060-AV12"}]'
    elif dataset == "record_issues":
        assert read_back[0]["chambers"] == "House\x1fSenate"
        assert read_back[0]["section_names"] == "House\x1fSenate"
        assert read_back[0]["detail_read"] == "true"
    elif dataset == "treaties":
        assert read_back[0]["parts_json"] == '{"count":2}'
        assert read_back[0]["detail_read"] == "true"
    elif dataset in ("committee_assignments", "committee_directory_entries"):
        for col in PROMOTED[dataset]:
            assert read_back[0][col] == rows[0][col]


@pytest.mark.parametrize("dataset", [d for d in SUBJECT_DATASETS if d in PROMOTED])
def test_pre_promotion_table_is_refused_by_as_builder_input(tmp_path: Path, dataset: str):
    source = _write_builder_table(tmp_path / f"{dataset}.source.parquet", dataset, _sample_rows()[dataset])
    public = tmp_path / f"{dataset}.public.parquet"
    to_public(dataset, source, public)
    trimmed = pq.read_table(public).drop_columns(list(PROMOTED[dataset]))
    old_path = tmp_path / f"{dataset}.pre_promoted.parquet"
    pq.write_table(trimmed, old_path)
    with pytest.raises(ValueError, match="predates its promoted columns"):
        as_builder_input(dataset, [old_path], tmp_path / "back.parquet")


def test_amendments_night1_restores_checked_through_from_receipts_and_night2_runs_receiptless(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Night 1 backfills amendments' checked_through Parquet footer via last_receipts; Night 2 reads the footer directly."""
    from spicy_regs.pipelines.rollups import amendments
    from spicy_regs.selected_generations import SelectedDataset, remember_selection

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    checkpoint = b"spicy_regs.amendments.checked_through.v1"
    meta = {checkpoint: b'{"119":"2026-11-27T00:00:00Z"}'}
    advanced = {checkpoint: b'{"119":"2026-11-28T00:00:00Z"}'}
    legacy = _write_builder_table(tmp_path / "legacy.parquet", "amendments", _sample_rows()["amendments"], metadata=meta)
    subject, receipts = write_congress_dataset(legacy, tmp_path / "night0", dataset="amendments", generation_id="g0")
    assert subject is not None
    # Receipt-era published amendments.parquet had no footer metadata; only etl_receipts held checked_through.
    assert not (pq.read_schema(subject).metadata or {}).get(checkpoint)

    root = tmp_path / "local"
    root.mkdir()
    published = root / "amendments.parquet"
    published.write_bytes(subject.read_bytes())
    remember_selection(root, [SelectedDataset("amendments", (subject,), receipts, "g0")])
    seen_meta: list[bytes | None] = []

    def fake_builder(work: Path, *, download_prior, evidence=None) -> Path:
        prior = work / "prior.parquet"
        assert download_prior("amendments.parquet", prior)
        seen_meta.append((pq.read_schema(prior).metadata or {}).get(checkpoint))
        return _write_builder_table(work / "amendments.parquet", "amendments",
                                    pq.read_table(prior).to_pylist(), metadata=advanced)

    monkeypatch.setattr(amendments, "build_amendments", fake_builder)
    AmendmentsRollup(output_dir=root, skip_upload=True).run()
    assert seen_meta == [meta[checkpoint]]
    assert pq.read_schema(published).metadata[checkpoint] == advanced[checkpoint]
    saved = json.loads((root / ".native-state" / "selection.json").read_text())
    assert saved["amendments"]["receipts"] is None
    assert saved["amendments"]["generation_id"] is None
    built1, = (root / "generations").glob("*/amendments.parquet")

    AmendmentsRollup(output_dir=root, skip_upload=True).run()
    assert seen_meta == [meta[checkpoint], advanced[checkpoint]]
    assert receipt_files(root) == []
    assert table_differences(published, built1, key=IDENTITIES["amendments"]) == []


@pytest.mark.parametrize("dataset", [d for d in SUBJECT_DATASETS if d in PROMOTED])
def test_local_night1_prefers_saved_receipts_when_prepromotion_table_exists(tmp_path: Path, dataset: str):
    from spicy_regs.selected_generations import SelectedDataset, remember_selection

    rows = _sample_rows()[dataset]
    source = _write_builder_table(tmp_path / "source.parquet", dataset, rows)
    subject, receipts = write_congress_dataset(source, tmp_path / "archived", dataset=dataset, generation_id="night0")
    assert subject is not None
    published = tmp_path / f"{dataset}.parquet"
    pq.write_table(pq.read_table(subject).drop_columns([name for name in PROMOTED[dataset]
                                                       if name in pq.read_schema(subject).names]), published)
    assert not set(PROMOTED[dataset]).intersection(pq.read_schema(published).names)
    remember_selection(tmp_path, [SelectedDataset(dataset, (subject,), receipts, "night0")])
    priors = SelectedPriors(tmp_path / "work", root=tmp_path, public_url="")

    assert priors.selected.select(dataset).subjects == (published,)
    restored = priors.get(dataset)
    assert restored is not None
    assert pq.read_table(restored).select(PROMOTED[dataset]).to_pylist() == [
        {name: row[name] for name in PROMOTED[dataset]} for row in rows
    ]
    assert priors.selected.select(dataset).receipts is None


@pytest.mark.parametrize(
    ("nomination_type", "civilian", "military"),
    [
        ({"isMilitary": "true"}, None, True),
        ({"isMilitary": "false"}, None, False),
        ({"isCivilian": True}, True, None),
        ({"isCivilian": False}, False, None),
        ({"isCivilian": False, "isMilitary": True}, False, True),
        ({"isCivilian": True, "isMilitary": True}, True, True),
        ({"isCivilian": None, "isMilitary": None}, None, None),
    ],
)
def test_nominations_round_trip_through_nightly_builder(tmp_path, nomination_type, civilian, military):
    from spicy_regs.transforms.build_congress_index import build_nominations
    from spicy_regs.transforms.table_merge import prior_scratch_path
    from tests.test_congress_index import Listing
    from tests.test_incremental_rollups import no_download

    dataset = "nominations"
    source = _write_builder_table(tmp_path / "source.parquet", dataset, [
        _row(dataset, nomination_id="119-pn-1", citation="PN1", congress="119", number="1",
             is_civilian=None if civilian is None else str(civilian).lower(),
             nomination_type_json=json.dumps(nomination_type), detail_read="true",
             committees_json="[]", hearings_json="[]", update_date="2026-11-28T00:00:00Z",
             list_update_date="2026-11-28T00:00:00Z", source_revision_sha256="sha256:" + "6" * 64),
    ])
    public = tmp_path / "public.parquet"
    to_public(dataset, source, public)
    row, = pq.read_table(public).to_pylist()
    assert row["is_military"] is military and row["is_civilian"] is civilian

    as_builder_input(dataset, [public], prior_scratch_path(tmp_path, dataset))
    reader = Listing(lambda record: False)
    built = build_nominations(tmp_path, reader=reader, congresses=[119], max_details=0, download_prior=no_download)
    again = tmp_path / "again.parquet"
    to_public(dataset, built, again)
    rebuilt, = pq.read_table(again).to_pylist()
    assert rebuilt["is_military"] is military and rebuilt["is_civilian"] is civilian
    assert again.read_bytes() == public.read_bytes()
    assert reader.details == []


@pytest.mark.parametrize(
    ("rollup_cls", "dataset", "outcome_table", "journal_event"),
    [
        (
            CommitteeMeetingsRollup,
            "committee_meetings",
            "committee_meetings_detail_reads",
            {
                "event": "congress-detail-result",
                "table": "committee_meetings",
                "congress": "119",
                "chamber": "senate",
                "event_id": "338678",
                "read_outcome": "read",
                "recorded_at": "2026-11-28T00:00:00Z",
            },
        ),
        (
            NominationsRollup,
            "nominations",
            "nominations_detail_reads",
            {
                "event": "congress-detail-result",
                "table": "nominations",
                "congress": "119",
                "citation": "PN1-119",
                "number": "1",
                "read_outcome": "read",
                "recorded_at": "2026-11-28T00:00:00Z",
            },
        ),
    ],
)
def test_detail_outcome_families_carry_prior_rows_and_append_fresh_without_receipts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    rollup_cls: type[SubjectTableRollup],
    dataset: str,
    outcome_table: str,
    journal_event: dict[str, Any],
):
    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    rows = _sample_rows()[dataset]

    def run_night(run_dir: Path, ev_dir: Path) -> tuple[Path, ...]:
        evidence = CaptureEvidence(ev_dir, rollup_cls.name)
        evidence.event(**journal_event)
        rollup = rollup_cls(output_dir=run_dir)
        rollup.source_evidence = evidence

        def builder(work: Path, *, download_prior, evidence=None) -> Path:
            prior = work / "prior.parquet"
            if download_prior(f"{dataset}.parquet", prior):
                return _write_builder_table(work / f"{dataset}.parquet", dataset, pq.read_table(prior).to_pylist())
            return _write_builder_table(work / f"{dataset}.parquet", dataset, rows)

        return rollup.build_tables(run_dir, builder, evidence=evidence)

    night1 = tmp_path / "night1"
    night1.mkdir()
    out1 = run_night(night1, tmp_path / "ev1")
    assert {p.name for p in out1} == {f"{dataset}.parquet", f"{outcome_table}.parquet"}
    assert receipt_files(night1) == []
    assert pq.read_table(night1 / f"{outcome_table}.parquet").num_rows == 1

    night2 = receipt_free_prior(night1, tmp_path / "night2")
    out2 = run_night(night2, tmp_path / "ev2")
    assert {p.name for p in out2} == {f"{dataset}.parquet", f"{outcome_table}.parquet"}
    assert receipt_files(night2) == []
    assert table_differences(night2 / f"{dataset}.parquet", night1 / f"{dataset}.parquet", key=IDENTITIES[dataset]) == []
    carried = pq.read_table(night2 / f"{outcome_table}.parquet")
    assert carried.schema.equals(OUTCOME_POLICIES[outcome_table].subject_schema, check_metadata=False)
    assert carried.num_rows == 2


def test_committee_rosters_reads_retired_members_and_publishes_receiptless(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    members_src = _write_builder_table(
        tmp_path / "members.src.parquet",
        "members",
        [_row("members", bioguide_id="A000001", name_first="Alice", name_last="Adams", roster="current", observed_at="2026-11-27T00:00:00Z")],
    )
    terms_src = _write_builder_table(
        tmp_path / "terms.src.parquet",
        "member_terms",
        [_row("member_terms", bioguide_id="A000001", term_index="0", term_type="rep", term_start="2025-01-03", observed_at="2026-11-27T00:00:00Z")],
    )
    night1 = tmp_path / "night1"
    night1.mkdir()
    to_public("members", members_src, night1 / "members.parquet")
    to_public("member_terms", terms_src, night1 / "member_terms.parquet")

    samples = _sample_rows()
    saw_members: list[str] = []

    def builder(work: Path, *, download_prior, evidence=None) -> tuple[Path, Path, Path]:
        m_path = work / "members.parquet"
        t_path = work / "member_terms.parquet"
        assert download_prior("members.parquet", m_path)
        assert download_prior("member_terms.parquet", t_path)
        saw_members.extend(pq.read_table(m_path)["bioguide_id"].to_pylist())
        return (
            _write_builder_table(work / "committees.parquet", "committees", samples["committees"]),
            _write_builder_table(work / "committee_assignments.parquet", "committee_assignments", samples["committee_assignments"]),
            _write_builder_table(
                work / "committee_directory_entries.parquet",
                "committee_directory_entries",
                samples["committee_directory_entries"],
            ),
        )

    out1 = CommitteeRostersRollup(output_dir=night1).build_tables(night1, builder)
    assert saw_members == ["A000001"]
    assert {p.name for p in out1} == {
        "committees.parquet",
        "committee_assignments.parquet",
        "committee_directory_entries.parquet",
    }
    assert receipt_files(night1) == []

    night2 = receipt_free_prior(night1, tmp_path / "night2")
    CommitteeRostersRollup(output_dir=night2).build_tables(night2, builder)
    assert receipt_files(night2) == []
    for ds in ("committees", "committee_assignments", "committee_directory_entries"):
        assert table_differences(night2 / f"{ds}.parquet", night1 / f"{ds}.parquet", key=IDENTITIES[ds]) == []


def test_house_communications_reads_retired_record_issues_locally_and_remotely_without_receipts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from tests.test_congress_index import FixtureReader
    from tests.test_house_record_enrichment import SENTENCE, fixture
    from spicy_regs.transforms.build_congress_index import build_house_communications

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    package = "CREC-2026-09-17"
    enr_dir = tmp_path / "enr"
    enr_dir.mkdir()
    _, _, args, _ = fixture(enr_dir, entries={"a": "EC-4752. " + SENTENCE}, package=package)
    issue_src = _write_builder_table(tmp_path / "ri.src.parquet", "record_issues", _sample_rows()["record_issues"])

    run1 = tmp_path / "run1"
    run1.mkdir()
    to_public("record_issues", issue_src, run1 / "record_issues.parquet")
    rollup = HouseCommunicationsRollup(output_dir=run1)
    rollup.source_evidence = args["evidence"]
    out1 = rollup.build_tables(
        run1,
        build_house_communications,
        reader=FixtureReader(),
        congresses=[119],
        max_details=3,
        evidence=rollup.source_evidence,
        record_reader=args["reader"],
        record_acquirer=args["acquirer"],
    )
    assert {p.name for p in out1} == {
        "house_communications.parquet",
        "house_communications_detail_reads.parquet",
        "house_record_enrichment_results.parquet",
    }
    assert receipt_files(run1) == []
    hc = pq.read_table(run1 / "house_communications.parquet").to_pylist()
    matched = next(r for r in hc if r["number"] == "4752")
    assert matched["record_package_id"] == package
    assert matched["detail_read"] == "true"
    results = pq.read_table(run1 / "house_record_enrichment_results.parquet").to_pylist()
    assert any(r["outcome"] == "matched" for r in results)

    # Also verify remote retired record_issues populates input_generation from publication artifactDigest.
    remote_ri = run1 / "record_issues.parquet"
    ri_bytes = remote_ri.read_bytes()
    ri_digest = "sha256:" + hashlib.sha256(ri_bytes).hexdigest()
    art_digest = "sha256:" + "ab" * 32
    index = {
        "format": "spicy-regs-publication",
        "version": 2,
        "families": {
            "record-issues": {
                "prefix": f"generations/record-issues/{'ab' * 32}",
                "artifactDigest": art_digest,
                "logicalId": "urn:record-issues:retired",
                "publishedAt": "2026-11-28T06:06:09Z",
                "tables": {
                    "record_issues.parquet": {
                        "sha256": ri_digest,
                        "byteSize": len(ri_bytes),
                        "rows": pq.read_metadata(remote_ri).num_rows,
                    }
                },
            }
        },
    }
    monkeypatch.setattr(publication, "fetch_member", lambda base, member, target, label: target.write_bytes(ri_bytes) or True)
    priors = SelectedPriors(tmp_path / "remote-priors", index=index, public_url="https://data.example.test")
    binding = priors.input_provenance("record_issues")
    assert binding is not None
    assert binding["generationId"] is None and binding["receipts"] is None
    assert binding["publication"]["artifactDigest"] == art_digest


@pytest.mark.parametrize(("rollup_cls", "dataset"), [(RecordIssuesRollup, "record_issues"), (TreatiesRollup, "treaties")])
def test_record_issues_and_treaties_round_trip_receiptless_over_receipt_free_prior(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rollup_cls: type[SubjectTableRollup], dataset: str
):
    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    rows = _sample_rows()[dataset]

    def builder(work: Path, *, download_prior, evidence=None) -> Path:
        prior = work / "prior.parquet"
        if download_prior(f"{dataset}.parquet", prior):
            return _write_builder_table(work / f"{dataset}.parquet", dataset, pq.read_table(prior).to_pylist())
        return _write_builder_table(work / f"{dataset}.parquet", dataset, rows)

    night1 = tmp_path / "night1"
    night1.mkdir()
    out1 = rollup_cls(output_dir=night1).build_tables(night1, builder)
    assert receipt_files(night1) == []
    night2 = receipt_free_prior(night1, tmp_path / "night2")
    out2 = rollup_cls(output_dir=night2).build_tables(night2, builder)
    assert receipt_files(night2) == []
    assert table_differences(out2, out1, key=IDENTITIES[dataset]) == []


def test_cross_family_readers_read_retired_amendments_and_nominations_without_receipts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from spicy_regs.scorecards.analysis_inputs import read_published_native_resolver_rows

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    root = tmp_path / "published"
    root.mkdir()
    samples = _sample_rows()
    for ds in ("amendments", "nominations"):
        src = _write_builder_table(tmp_path / f"{ds}.src.parquet", ds, samples[ds])
        to_public(ds, src, root / f"{ds}.parquet")

    priors = SelectedPriors(tmp_path / "priors", root=root, public_url="")
    for ds in ("amendments", "nominations"):
        restored = priors.get(ds)
        assert restored is not None
        assert priors.selections[ds][1:] == (None, None)
        assert pq.read_table(restored).num_rows == len(samples[ds])

    # Scorecard analysis resolver reads retired published amendments.parquet directly.
    amdt_path = root / "amendments.parquet"
    amdt_bytes = amdt_path.read_bytes()
    amdt_snapshot = {
        "families": {
            "amendments": {
                "prefix": f"generations/amendments/{'cd' * 32}",
                "tables": {
                    "amendments.parquet": {
                        "sha256": "sha256:" + hashlib.sha256(amdt_bytes).hexdigest(),
                        "byteSize": len(amdt_bytes),
                        "rows": pq.read_metadata(amdt_path).num_rows,
                    }
                },
            }
        }
    }
    resolved = read_published_native_resolver_rows(amdt_snapshot, "amendments", [amdt_path])
    assert len(resolved) == 1 and resolved[0]["amendment_id"] == "119-samdt-1"


@pytest.mark.parametrize("rollup_cls", ROLLUPS)
def test_prime_refuses_stale_receipt_archive_pin_and_accepts_live_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rollup_cls: type[SubjectTableRollup]
):
    from spicy_regs import generation_retention

    live_digest = "sha256:" + "11" * 32
    stale_digest = "sha256:" + "22" * 32
    family = rollup_cls.name
    keys = tuple(str(key) for key in (rollup_cls.outputs or (rollup_cls.output,)))
    datasets = [key.removesuffix(".parquet") for key in keys]
    snapshot = {
        "format": "spicy-regs-publication",
        "version": 2,
        "families": {
            family: {
                "prefix": f"generations/{family}/{'11' * 32}",
                "artifactDigest": live_digest,
                "publishedAt": "2026-11-28T00:00:00Z",
                "tables": {key: {"sha256": "sha256:" + "aa" * 32, "byteSize": 1, "rows": 0} for key in keys},
                "etlReceipts": {
                    "key": "etl_receipts.parquet",
                    "generationId": "g-live",
                    "datasets": datasets,
                    "sha256": "sha256:" + "bb" * 32,
                    "byteSize": 1,
                    "rows": 0,
                },
            }
        },
    }
    pin_file = tmp_path / "receipt-archive.json"
    monkeypatch.setattr(generation_retention, "RECEIPT_ARCHIVE", pin_file)

    def write_pins(digest: str) -> None:
        hexd = digest.removeprefix("sha256:")
        pin_file.write_text(
            json.dumps({
                "format": generation_retention.RECEIPT_ARCHIVE_FORMAT,
                "version": 1,
                "archives": {
                    ds: {
                        "family": family,
                        "artifactDigest": digest,
                        "publishedAt": "2026-11-28T00:00:00Z",
                        "receipts": f"generations/{family}/{hexd}/etl_receipts.parquet",
                    }
                    for ds in datasets
                },
            })
        )

    write_pins(stale_digest)
    with pytest.raises(publication.PublicationError, match=live_digest):
        rollup_cls(output_dir=tmp_path / "stale")._prime(tmp_path / "stale", snapshot)

    write_pins(live_digest)
    assert rollup_cls(output_dir=tmp_path / "ok")._prime(tmp_path / "ok", snapshot) == {}
