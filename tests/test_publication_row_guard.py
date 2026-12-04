"""Publication checks for a shrinking docket table and its reviewed exceptions."""

import hashlib
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import local_publication
from spicy_regs.generations import build_generation
from spicy_regs.processing_checkpoints import (
    KIND_SOURCE_COLUMNS,
    SOURCE_COLUMNS_KEY,
    CheckpointMember,
    sidecar_key,
    uses_source_columns_checkpoint,
)
from spicy_regs.sources import publication as pub
from spicy_regs.transforms.regulations_receipts import policy
from tests.generation_fakes import Store
from tests.regulatory_publication_fakes import install
from tests.test_generation_publication import build, publish
from tests.test_regulatory_base_families import _publish_source, _published_ids


DOCKETS = "dockets.parquet"


@pytest.fixture
def remote(monkeypatch):
    return install(monkeypatch)


def _publish_dockets(tmp_path, count):
    return _publish_source(tmp_path, [f"EPA-{i}" for i in range(count)])


def test_docket_collapse_refuses_before_writes_and_selected_dockets_remain_readable(tmp_path, remote, monkeypatch):
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0")
    monkeypatch.setenv("R2_ALLOW_SHRINK", "1")
    _publish_dockets(tmp_path, 279_719)
    pointer = remote.objects[pub.INDEX_V2_KEY]
    writes = remote.writes.copy()

    with pytest.raises(pub.PublicationError, match=r"dockets\.parquet would fall from 279,719 rows to 42"):
        _publish_dockets(tmp_path, 42)
    assert remote.objects[pub.INDEX_V2_KEY] == pointer
    assert remote.writes == writes
    held_ids = {"EPA-0", "EPA-123456", "EPA-279718"}
    held = set(_published_ids(remote))
    assert len(held) == 279_719
    assert held_ids <= held

    _publish_dockets(tmp_path, 279_720)
    refreshed = set(_published_ids(remote))
    assert len(refreshed) == 279_720
    assert held_ids | {"EPA-279719"} <= refreshed


@pytest.mark.parametrize("rows", [999, 1000, 1001])
def test_docket_row_guard_refuses_even_one_fewer_row(tmp_path, remote, rows):
    _publish_dockets(tmp_path, 1000)
    if rows < 1000:
        with pytest.raises(pub.PublicationError, match="would fall from 1,000 rows to 999"):
            _publish_dockets(tmp_path, rows)
    else:
        _publish_dockets(tmp_path, rows)
        assert len(_published_ids(remote)) == rows


def test_split_docket_row_totals_allow_redistribution_and_refuse_net_loss(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0")
    monkeypatch.setenv("R2_ALLOW_SHRINK", "1")
    store = Store()

    def split(name, epa, doe):
        source = tmp_path / name / "dockets"
        for agency, count in (("EPA", epa), ("DOE", doe)):
            part = source / f"agency_code={agency}" / "part-000000.parquet"
            part.parent.mkdir(parents=True)
            pq.write_table(pa.table({"docket_id": [f"{agency}-{i}" for i in range(count)],
                                     "agency_code": [agency] * count}), part)
        directory = tmp_path / f"{name}-generation"
        build_generation(directory, family="dockets", files=[source], expected_keys=[DOCKETS],
                         partitioned={DOCKETS: ["agency_code"]})
        return directory

    first = publish(store, split("first", 20, 10))
    next_index = publish(store, split("next", 18, 12), first)
    descriptor = pub.table_descriptor(next_index, DOCKETS)
    assert descriptor is not None and descriptor["rows"] == 30
    with pytest.raises(pub.PublicationError, match="would fall from 30 rows to 29"):
        publish(store, split("short", 18, 11), next_index)


def test_reviewed_allowances_require_a_reason_valid_digest_and_nonnegative_floor():
    digest = "sha256:" + "a" * 64
    assert pub.RowShrink(reason="reviewed", prior_digest=digest, min_rows=0).min_rows == 0
    for reason, prior_digest, min_rows in ((" ", digest, 0), ("reviewed", "wrong", 0), ("reviewed", digest, -1)):
        with pytest.raises(ValueError, match="RowShrink requires"):
            pub.RowShrink(reason=reason, prior_digest=prior_digest, min_rows=min_rows)
    with pytest.raises(TypeError, match="min_rows"):
        pub.RowShrink(reason="reviewed", prior_digest=digest)  # ty: ignore[missing-argument]


def test_reviewed_docket_shrink_expires_after_a_same_count_successor(tmp_path, remote, monkeypatch):
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0")
    _publish_dockets(tmp_path, 1000)
    initial = pub.parse_index(remote.objects[pub.INDEX_V2_KEY])["families"]["dockets"]["artifactDigest"]
    monkeypatch.setitem(pub.ROW_SHRINK_ALLOWED, DOCKETS, pub.RowShrink("unbound review", min_rows=900))
    with pytest.raises(pub.PublicationError, match="would fall from 1,000 rows to 900"):
        _publish_dockets(tmp_path, 900)

    monkeypatch.setitem(pub.ROW_SHRINK_ALLOWED, DOCKETS, pub.RowShrink("reviewed", prior_digest=initial, min_rows=900))
    with pytest.raises(pub.PublicationError, match="would fall from 1,000 rows to 899"):
        _publish_dockets(tmp_path, 899)

    writes = remote.writes.copy()
    # Use a second bucket with the same selected prior to exercise the approval without consuming it in the first.
    alternate = Store()
    alternate.objects.update(remote.objects)
    small, _ = build(tmp_path, "small", family="dockets", keys=(DOCKETS,),
                     table=pa.table({"docket_id": [f"EPA-{i}" for i in range(900)]}))
    selected = pub.parse_index(alternate.objects[pub.INDEX_V2_KEY])
    assert len(_published_ids(alternate)) == 1000
    publish(alternate, small, selected)
    assert len(_published_ids(alternate)) == 900
    assert remote.writes == writes

    _publish_source(tmp_path, [f"EPA-{i}" for i in range(1, 1001)])
    successor = pub.parse_index(remote.objects[pub.INDEX_V2_KEY])["families"]["dockets"]
    assert successor["artifactDigest"] != initial
    assert successor["tables"][DOCKETS]["rows"] == 1000
    with pytest.raises(pub.PublicationError, match="would fall from 1,000 rows to 900"):
        _publish_dockets(tmp_path, 900)


def test_explicit_override_applies_to_the_named_docket_table(tmp_path):
    store = Store()
    first, _ = build(tmp_path, "first", keys=(DOCKETS,), table=pa.table({"docket_id": ["1", "2", "3"]}))
    short, _ = build(tmp_path, "short", keys=(DOCKETS,), table=pa.table({"docket_id": ["1", "2"]}))
    prior = publish(store, first)
    with pytest.raises(pub.PublicationError, match="would fall from 3 rows to 2"):
        publish(store, short, prior, allow_shrink_tables=frozenset({"other.parquet"}))
    updated = publish(store, short, prior, allow_shrink_tables=frozenset({DOCKETS}))
    descriptor = pub.table_descriptor(updated, DOCKETS)
    assert descriptor is not None and descriptor["rows"] == 2


def _candidate(tmp_path, name, family, key, table, *, prior=None, checkpoints=(), footer_metadata=None):
    source = tmp_path / f"{name}-source" / key
    source.parent.mkdir()
    with pq.ParquetWriter(source, table.schema, store_schema=False) as writer:
        if footer_metadata:
            writer.add_key_value_metadata(footer_metadata)
        writer.write_table(table)
    target = tmp_path / name
    artifact = build_generation(
        target, family=family, files=[source], expected_keys=[key], read_snapshot=prior,
        checkpoint_members=checkpoints,
    )
    return target, artifact


@pytest.mark.parametrize("ids,error", [
    (["1", "2"], "would fall from 3 rows to 2"),
    (["1", "2", "3", "4"], None),
])
def test_metadata_dry_run_checks_docket_counts(tmp_path, ids, error):
    """Call the internal dry run. The publish-local-generation CLI limits --family to LOCAL_FAMILIES, excluding dockets."""
    store = Store()
    schema = policy("dockets").subject_schema

    def dockets(values):
        return pa.Table.from_pylist([{"docket_id": i, "agency_code": "EPA"} for i in values], schema=schema)

    first, _ = _candidate(tmp_path, "prior", "dockets", DOCKETS, dockets(["1", "2", "3"]))
    prior = publish(store, first)
    directory, artifact = _candidate(tmp_path, "candidate", "dockets", DOCKETS, dockets(ids), prior=prior)
    live_index = tmp_path / "live.json"
    live_index.write_bytes(store.objects[pub.INDEX_V2_KEY])
    args = SimpleNamespace(
        generation=directory, family="dockets", evidence=[],
        added_table=[], expect_prior=None, output=tmp_path / "out", live_index=live_index, scratch_raw=True,
    )

    def disk_usage(_):
        return SimpleNamespace(free=local_publication.DRY_RUN_FREE_FLOOR_BYTES + 1024**3)

    if error:
        with pytest.raises(pub.PublicationError, match=error):
            local_publication.dry_run(args, artifact.root, disk_usage=disk_usage)
    else:
        receipt = local_publication.dry_run(args, artifact.root, disk_usage=disk_usage)
        assert receipt["status"] == "dry_run_accepted"
        assert receipt["tables"][DOCKETS]["rows"] == 4


@pytest.mark.parametrize("family,dataset,held,dropped", [
    ("laws", "table3_records",
     {"act_key": ["119-30"], "seq": ["0"]},
     {"act_key": ["119-37"] * 110, "seq": [str(i) for i in range(110)]}),
    ("committee-rosters", "committee_assignments",
     {"chamber": ["house", "senate"], "bioguide_id": ["H1", "S1"]},
     {"chamber": ["house"], "bioguide_id": ["H2"]}),
    ("senate-expenditures", "senate_expenditures",
     {"file_name": ["part-one.pdf", "part-two.pdf"], "summary": ["A-1", "B-1"]},
     {"file_name": ["part-two.pdf"], "summary": ["A-1"]}),
], ids=["act-retirement", "chamber-replacement", "spending-deduplication"])
def test_non_conserved_tables_can_publish_producer_reductions(
    tmp_path, monkeypatch, family, dataset, held, dropped,
):
    assert pub.ROW_CONSERVED_TABLES == frozenset({DOCKETS})
    assert pub.ROW_SHRINK_ALLOWED == {}
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0")
    key = dataset + ".parquet"
    store = Store()
    held_table = pa.table(held)
    first, _ = _candidate(tmp_path, "prior", family, key, pa.concat_tables([held_table, pa.table(dropped)]))
    prior = publish(store, first)
    directory, _ = _candidate(tmp_path, "candidate", family, key, held_table, prior=prior)
    index = publish(store, directory, prior)
    descriptor = pub.table_descriptor(index, key)
    assert descriptor is not None and descriptor["rows"] == held_table.num_rows


def test_first_ineligible_sidecar_still_enforces_the_public_row_floor(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_MIN_SIZE_RATIO", raising=False)
    dataset = "documents"
    key = f"{dataset}.parquet"
    assert key not in pub.ROW_CONSERVED_TABLES
    assert not uses_source_columns_checkpoint(dataset)
    store = Store()

    ids = [f"EPA-{i}" for i in range(100)]
    titles = [hashlib.sha256(i.encode()).hexdigest() for i in ids]
    held = pa.table({"document_id": ids, "title": [title[:32] for title in titles]})
    first, _ = _candidate(tmp_path, "prior", dataset, key, held)
    prior = publish(store, first)

    short = pa.table({"document_id": ids[:40], "title": titles[:40]})
    sidecar = tmp_path / "checkpoint.parquet"
    pq.write_table(short.append_column("source_value", pa.array(["checkpoint"] * 40)), sidecar)
    checkpoint = CheckpointMember(
        object_key=sidecar_key(key), path=sidecar, dataset=dataset, kind=KIND_SOURCE_COLUMNS, target=key,
    )
    directory, _ = _candidate(
        tmp_path, "candidate", dataset, key, short, prior=prior, checkpoints=(checkpoint,),
    )
    assert (directory / key).stat().st_size >= 0.5 * (first / key).stat().st_size

    pointer, writes = store.objects[pub.INDEX_V2_KEY], store.writes.copy()
    with pytest.raises(RuntimeError, match="row count would drop from 100 to 40"):
        publish(store, directory, prior)
    assert store.objects[pub.INDEX_V2_KEY] == pointer
    assert store.writes == writes


@pytest.mark.parametrize("rows,default_refusal", [
    (99, "new file would shrink remote"),
    (40, "row count would drop from 100 to 40"),
])
def test_docket_shrink_with_attached_checkpoint_sidecar_is_refused(tmp_path, monkeypatch, rows, default_refusal):
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0")
    assert not uses_source_columns_checkpoint("dockets")
    store = Store()
    ids = [f"EPA-{i}" for i in range(100)]
    table = pa.table({"docket_id": ids})
    padding = {b"fixture.padding": b"x" * 4096}
    first, _ = _candidate(tmp_path, "prior", "dockets", DOCKETS, table, footer_metadata=padding)
    prior = publish(store, first)

    sidecar = tmp_path / "checkpoint.parquet"
    sidecar_table = pa.table({"docket_id": ids[:rows], "source_value": ["checkpoint"] * rows})
    pq.write_table(sidecar_table.replace_schema_metadata(padding), sidecar)
    checkpoint = CheckpointMember(
        object_key=sidecar_key(DOCKETS), path=sidecar, dataset="dockets", kind=KIND_SOURCE_COLUMNS, target=DOCKETS,
    )
    directory, _ = _candidate(
        tmp_path, "candidate", "dockets", DOCKETS, table.slice(0, rows), prior=prior, checkpoints=(checkpoint,),
    )

    pointer, writes = store.objects[pub.INDEX_V2_KEY], store.writes.copy()
    with pytest.raises(pub.PublicationError, match=rf"dockets\.parquet would fall from 100 rows to {rows}"):
        publish(store, directory, prior)

    # At the default threshold, 40 rows fail the relative row floor first.
    # The 99-row candidate clears that floor and must meet the byte floor with public bytes alone.
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0.5")
    floor = 0.5 * (first / DOCKETS).stat().st_size
    public_bytes = (directory / DOCKETS).stat().st_size
    assert public_bytes < floor < public_bytes + sidecar.stat().st_size
    with pytest.raises(RuntimeError, match=default_refusal):
        publish(store, directory, prior)
    assert store.objects[pub.INDEX_V2_KEY] == pointer
    assert store.writes == writes
    assert set(_published_ids(store)) == set(ids)


def test_checkpoint_cutover_preserves_combined_byte_check_and_enforces_opt_in_row_guard(tmp_path, monkeypatch):
    dataset = "bill_cosponsors"
    key = f"{dataset}.parquet"
    family = "bill-family"
    assert uses_source_columns_checkpoint(dataset)
    assert key not in pub.ROW_CONSERVED_TABLES
    monkeypatch.setenv("R2_MIN_SIZE_RATIO", "0.5")
    store = Store()

    def build_bill(name, rows, *, legacy=False, payload_repeat=4):
        ids = [str(i) for i in range(rows)]
        subjects = pa.table({"id": ids})
        sidecar = tmp_path / f"{name}-checkpoint.parquet"
        payload = ["".join(hashlib.sha256(f"{i}-{j}".encode()).hexdigest() for j in range(payload_repeat))
                   for i in ids]
        pq.write_table(pa.table({"id": ids, "source_xml": payload}), sidecar)
        checkpoints = ()
        if not legacy:
            checkpoints = (CheckpointMember(
                object_key=sidecar_key(key), path=sidecar, dataset=dataset, kind=KIND_SOURCE_COLUMNS, target=key,
            ),)
        directory, _ = _candidate(
            tmp_path, name, family, key, subjects, checkpoints=checkpoints,
            footer_metadata={SOURCE_COLUMNS_KEY: sidecar.read_bytes()} if legacy else None,
        )
        return directory, sidecar.stat().st_size

    legacy, _ = build_bill("legacy", 100, legacy=True)
    prior = publish(store, legacy)
    short, sidecar_bytes = build_bill("short", 99)
    old_bytes = (legacy / key).stat().st_size
    candidate_bytes = (short / key).stat().st_size
    assert candidate_bytes < 0.5 * old_bytes < candidate_bytes + sidecar_bytes

    too_few_rows, _ = build_bill("collapse", 40, payload_repeat=12)
    with pytest.raises(RuntimeError, match="row count would drop from 100 to 40"):
        publish(store, too_few_rows, prior)
    too_few_bytes, _ = build_bill("tiny", 99, payload_repeat=1)
    with pytest.raises(RuntimeError, match="new file would shrink remote"):
        publish(store, too_few_bytes, prior)
    pointer, writes = store.objects[pub.INDEX_V2_KEY], store.writes.copy()
    with monkeypatch.context() as conserved:
        conserved.setattr(pub, "ROW_CONSERVED_TABLES", pub.ROW_CONSERVED_TABLES | {key})
        with pytest.raises(pub.PublicationError, match="would fall from 100 rows to 99"):
            publish(store, short, prior)
    assert store.objects[pub.INDEX_V2_KEY] == pointer
    assert store.writes == writes

    cutover = publish(store, short, prior)
    descriptor = pub.table_descriptor(cutover, key)
    assert descriptor is not None and descriptor["rows"] == 99

    grown, _ = build_bill("grown", 100)
    night_two_prior = publish(store, grown, cutover)
    monkeypatch.setattr(pub, "ROW_CONSERVED_TABLES", pub.ROW_CONSERVED_TABLES | {key})
    pointer, writes = store.objects[pub.INDEX_V2_KEY], store.writes.copy()
    with pytest.raises(pub.PublicationError, match="would fall from 100 rows to 99"):
        publish(store, short, night_two_prior)
    assert store.objects[pub.INDEX_V2_KEY] == pointer
    assert store.writes == writes
