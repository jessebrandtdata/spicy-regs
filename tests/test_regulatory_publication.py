"""Live scheduler publication uses native rows and selected shared receipts."""

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.regulatory_publication import (
    finish_checkpoints,
    finish_dataset,
    restore_checkpoint,
    restore_dataset,
)
from spicy_regs.schemas import DOCKET


def test_checkpoint_family_preserves_other_retry_set_and_retires_empty(tmp_path):
    failed = {
        "agency": "EPA",
        "record_type": "dockets",
        "key": "raw/EPA/D/docket/D.json",
        "status": "unreadable",
        "reason": "truncated",
        "attempted_at": "2026-10-03",
        "attempts": 2,
    }
    pending = {
        "agency_code": "EPA",
        "docket_id": "D",
        "comment_id": "C",
        "posted_date": None,
        "phase": "fetch",
        "reason": "timeout",
        "source_json": "{}",
        "rule_version": "v1",
        "attempted_at": "2026-10-03",
        "attempts": 1,
    }
    finish_checkpoints(tmp_path, {"failed_keys": [failed], "pending_comment_text": [pending]}, publish=False)
    assert restore_checkpoint(tmp_path, "failed_keys") == [failed]
    assert restore_checkpoint(tmp_path, "pending_comment_text") == [pending]
    finish_checkpoints(tmp_path, {"failed_keys": [], "pending_comment_text": [pending]}, publish=False)
    assert restore_checkpoint(tmp_path, "failed_keys") == []
    assert restore_checkpoint(tmp_path, "pending_comment_text") == [pending]
    assert not (tmp_path / "failed_keys.parquet").exists()
    assert not (tmp_path / "pending_comment_text.parquet").exists()


def test_native_dataset_roundtrip_and_missing_receipt_refusal(tmp_path, monkeypatch):
    from spicy_regs import subject_catalog

    work = tmp_path / ".processing"
    work.mkdir()
    source = work / "dockets.parquet"
    row = {name: None for name in DOCKET.schema}
    row.update(docket_id="D", agency_code="EPA", title="Decision", rin="Not Assigned")
    pq.write_table(
        pa.Table.from_pylist([row], schema=pa.schema([(name, pa.string()) for name in DOCKET.schema])), source
    )
    finish_dataset(tmp_path, "dockets", source, publish=False)
    native = pq.read_table(tmp_path / "dockets.parquet")
    from spicy_regs.transforms.regulations_receipts import policy

    assert native.schema.equals(policy("dockets").subject_schema)
    assert restore_dataset(tmp_path, "dockets", work / "restored.parquet")
    assert pq.read_table(work / "restored.parquet").to_pylist() == [row]
    from spicy_regs.selected_generations import SelectedInputs

    retired_selected = SelectedInputs(tmp_path, work / "sel", public_url="").select("dockets")
    assert retired_selected is not None and retired_selected.receipts is None
    # Non-retired datasets still refuse missing receipts on restore.
    retired = subject_catalog.retired_receipt_datasets() - {"dockets"}
    monkeypatch.setattr(subject_catalog, "retired_receipt_datasets", lambda: retired)
    receipted_root = tmp_path / "receipted"
    finish_dataset(receipted_root, "dockets", source, publish=False)
    receipted_selected = json.loads((receipted_root / ".native-state/selection.json").read_text())["dockets"]
    Path(receipted_selected["receipts"]["path"]).unlink()
    with pytest.raises((ValueError, OSError)):
        restore_dataset(receipted_root, "dockets", work / "restored-receipted.parquet")


def _source(path, identities):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(
        [{name: identity if name == 'docket_id' else None for name in DOCKET.schema} for identity in identities],
        schema=pa.schema([(name, pa.string()) for name in DOCKET.schema])), path)
    return path


def test_captured_remote_generation_overrides_stale_local_and_drives_commit(tmp_path, monkeypatch):
    from tests.regulatory_publication_fakes import install
    from spicy_regs.selected_generations import SelectedInputs
    from spicy_regs.sources import publication

    remote = install(monkeypatch)
    root = tmp_path / 'worker'
    finish_dataset(root, 'dockets', _source(root / 'input.parquet', ['old-local']), publish=False)
    publisher = tmp_path / 'publisher'
    publish_inputs = SelectedInputs(publisher, publisher / 'selected')
    finish_dataset(publisher, 'dockets', _source(publisher / 'input.parquet', ['new-remote']),
                   publish=True, inputs=publish_inputs)
    inputs = SelectedInputs(root, root / 'selected')
    restored = root / 'restored.parquet'
    assert restore_dataset(root, 'dockets', restored, inputs=inputs)
    assert pq.read_table(restored)['docket_id'].to_pylist() == ['new-remote']
    # An intervening valid publication changes the exact generation we read.
    finish_dataset(publisher, 'dockets', _source(publisher / 'input.parquet', ['intervening']),
                   publish=True, inputs=publish_inputs)
    before = remote.objects[publication.INDEX_V2_KEY]
    with pytest.raises((ValueError, RuntimeError), match='changed|concurrent|stale|Conflict'):
        finish_dataset(root, 'dockets', restored, publish=True, inputs=inputs)
    assert remote.objects[publication.INDEX_V2_KEY] == before
    local = SelectedInputs(root, root / 'local-read', public_url='').select('dockets')
    assert local is not None
    assert pq.read_table(local.subjects[0])['docket_id'].to_pylist() == ['old-local']


def test_checkpoint_read_uses_captured_remote_selection_over_local(tmp_path, monkeypatch):
    from tests.regulatory_publication_fakes import install
    from spicy_regs.selected_generations import SelectedInputs

    install(monkeypatch)
    root = tmp_path / 'worker'
    failed = {'agency': 'EPA', 'record_type': 'dockets', 'key': 'remote-key', 'status': 'unreadable',
              'reason': 'retry', 'attempted_at': '2026-10-03', 'attempts': 1}
    finish_checkpoints(root, {'failed_keys': [], 'pending_comment_text': []}, publish=False)
    publisher = tmp_path / 'publisher'
    inputs = SelectedInputs(publisher, publisher / 'selected')
    finish_checkpoints(publisher, {'failed_keys': [failed], 'pending_comment_text': []},
                       publish=True, inputs=inputs)
    selected = SelectedInputs(root, root / 'selected')
    assert restore_checkpoint(root, 'failed_keys', inputs=selected) == [failed]


def test_file_generation_retains_resolvable_inputs_after_source_removal(tmp_path, monkeypatch):
    from hashlib import sha256
    from spicy_regs import subject_catalog
    from spicy_regs.etl_receipts import resolve_receipt_witness
    from spicy_regs.selected_generations import SelectedInputs

    retired = subject_catalog.retired_receipt_datasets() - {'dockets'}
    monkeypatch.setattr(subject_catalog, 'retired_receipt_datasets', lambda: retired)

    source = _source(tmp_path / 'processing' / 'dockets.parquet', ['D'])
    finish_dataset(tmp_path, 'dockets', source, publish=False)
    source.unlink()
    selected = SelectedInputs(tmp_path, tmp_path / 'selected', public_url='').select('dockets')
    assert selected is not None
    for receipt in pq.read_table(selected.receipts).to_pylist():
        for witness in receipt['witnesses']:
            assert sha256(resolve_receipt_witness(receipt, witness)).hexdigest() == witness['sha256']
    restored = tmp_path / 'restored.parquet'
    assert restore_dataset(tmp_path, 'dockets', restored)
    assert pq.read_table(restored)['docket_id'].to_pylist() == ['D']


def test_file_rewrites_reference_immutable_original_api_evidence(tmp_path, monkeypatch):
    from hashlib import sha256
    from spicy_regs import subject_catalog
    from spicy_regs.etl_receipts import ReceiptContext, decode_exact_json, exact_json, resolve_receipt_witness
    from spicy_regs.selected_generations import SelectedDataset, SelectedInputs, remember_selection
    from spicy_regs.transforms.regulations_receipts import write_records

    retired = subject_catalog.retired_receipt_datasets() - {'dockets'}
    monkeypatch.setattr(subject_catalog, 'retired_receipt_datasets', lambda: retired)

    original = {'source_api': {'id': 'D', 'unmapped': 'evidence'}}
    witness = {'source_id': 'api', 'source_uri': None,
               'sha256': sha256(exact_json(original).encode()).hexdigest(),
               'locator': 'receipt.values.raw_source_record (canonical exact_json)', 'body_version': 'body-v1'}
    subject, receipts = write_records('dockets', [(original, ReceiptContext('initial', 'api', 'api-reader', [witness]))],
                                      tmp_path / 'initial', project=lambda row: {'docket_id': row['source_api']['id']})
    remember_selection(tmp_path, [SelectedDataset('dockets', (subject,), receipts, 'initial')])
    original_bytes = receipts.read_bytes()
    initial = next(row for row in pq.read_table(receipts).to_pylist() if row['outcome'] == 'accepted')
    for ordinal in range(2):
        source = tmp_path / f'processing-{ordinal}.parquet'
        assert restore_dataset(tmp_path, 'dockets', source)
        finish_dataset(tmp_path, 'dockets', source, publish=False)
        source.unlink()
    selected = SelectedInputs(tmp_path, tmp_path / 'checked', public_url='').select('dockets')
    assert selected is not None
    [current] = [r for r in pq.read_table(selected.receipts).to_pylist() if r['outcome'] == 'accepted']
    assert decode_exact_json(current['diagnostic_json'])['prior_receipt']['receipt_id'] == initial['receipt_id']
    assert receipts.read_bytes() == original_bytes
    assert resolve_receipt_witness(initial, witness) == exact_json(original).encode()
    assert witness not in current['witnesses']


def test_checkpoint_cutover_from_receipt_era_generation_preserves_retries(tmp_path, monkeypatch):
    from hashlib import sha256
    from spicy_regs import etl_policy_registry, subject_catalog
    from spicy_regs.etl_receipts import ReceiptContext, combine_receipts
    from spicy_regs.generations import build_generation
    from spicy_regs.selected_generations import SelectedInputs
    from spicy_regs.sources import publication
    from spicy_regs.transforms.regulations_checkpoints import checkpoint_policy, write_checkpoint
    from tests.regulatory_publication_fakes import install
    from tests.test_receipts_retired import _pin, pin_archive

    remote = install(monkeypatch)
    fws_failed = {
        "agency": "FWS",
        "record_type": "comments",
        "key": "raw-data/FWS/FWS-R8-ES-2014-0041/text-FWS-R8-ES-2014-0041/comments/FWS-R8-ES-2014-0041-0443.json",
        "status": "requested-empty",
        "reason": "empty object body",
        "attempted_at": "2026-12-01T11:58:04Z",
        "attempts": 32,
    }
    witness = {
        "source_id": "regulatory-checkpoints",
        "source_uri": None,
        "sha256": sha256(b"v1-checkpoint").hexdigest(),
        "locator": "test-cutover",
        "body_version": "v1",
    }
    context = ReceiptContext("v1-run", "attempt-1", "test-cutover", [witness])
    stage = tmp_path / "v1-stage"
    stage.mkdir()
    failed_receipt = write_checkpoint("failed_keys", [fws_failed], stage / "failed_keys", context)
    pending_receipt = write_checkpoint("pending_comment_text", [], stage / "pending_comment_text", context)
    combined = combine_receipts([failed_receipt, pending_receipt], stage / "etl_receipts.parquet")
    unretired = subject_catalog.retired_receipt_datasets() - {"failed_keys", "pending_comment_text"}
    historical_installed = {
        **etl_policy_registry.installed_policies(),
        "failed_keys": checkpoint_policy("failed_keys"),
        "pending_comment_text": checkpoint_policy("pending_comment_text"),
    }
    with monkeypatch.context() as pre_retirement:
        pre_retirement.setattr(subject_catalog, "retired_receipt_datasets", lambda: unretired)
        pre_retirement.setattr(etl_policy_registry, "installed_policies", lambda: historical_installed)
        build_generation(
            tmp_path / "v1-gen",
            family="regulatory-checkpoints",
            files=[],
            expected_keys=[],
            publication_status="complete-family",
            receipt_path=combined,
            receipt_policies=[checkpoint_policy("failed_keys"), checkpoint_policy("pending_comment_text")],
            receipt_generation_id="v1-run",
        )
        v1_index = publication.publish_generation(
            tmp_path / "v1-gen",
            client=remote,
            bucket="b",
            prior_index=publication.empty_index(),
            receipt_only_tables=frozenset({"failed_keys.parquet", "pending_comment_text.parquet"}),
        )
    v1_digest = v1_index["families"]["regulatory-checkpoints"]["artifactDigest"]
    assert "etlReceipts" in v1_index["families"]["regulatory-checkpoints"]
    assert v1_index["families"]["regulatory-checkpoints"]["tables"] == {}
    pin_archive(
        monkeypatch,
        tmp_path,
        {
            "failed_keys": _pin("regulatory-checkpoints", v1_digest),
            "pending_comment_text": _pin("regulatory-checkpoints", v1_digest),
        },
    )

    worker = tmp_path / "worker"
    worker_inputs = SelectedInputs(worker, worker / "selected")
    restored_failed = restore_checkpoint(worker, "failed_keys", inputs=worker_inputs)
    restored_pending = restore_checkpoint(worker, "pending_comment_text", inputs=worker_inputs)
    assert restored_failed == [fws_failed]
    assert restored_pending == []

    finish_checkpoints(
        worker,
        {"failed_keys": restored_failed, "pending_comment_text": restored_pending},
        publish=True,
        inputs=worker_inputs,
    )
    v2_index = publication.parse_index(remote.objects[publication.INDEX_V2_KEY])
    v2_family = v2_index["families"]["regulatory-checkpoints"]
    assert set(v2_family["tables"]) == {"failed_keys.parquet", "pending_comment_text.parquet"}
    assert "etlReceipts" not in v2_family
    v2_hex = v2_family["artifactDigest"].removeprefix("sha256:")
    assert f"generations/regulatory-checkpoints/{v2_hex}/etl_receipts.parquet" not in remote.objects

    reader = tmp_path / "reader"
    reader_inputs = SelectedInputs(reader, reader / "selected")
    assert restore_checkpoint(reader, "failed_keys", inputs=reader_inputs) == [fws_failed]
    assert restore_checkpoint(reader, "pending_comment_text", inputs=reader_inputs) == []

    finish_checkpoints(
        reader,
        {"failed_keys": [], "pending_comment_text": []},
        publish=True,
        inputs=reader_inputs,
    )
    cleared = tmp_path / "cleared"
    cleared_inputs = SelectedInputs(cleared, cleared / "selected")
    assert restore_checkpoint(cleared, "failed_keys", inputs=cleared_inputs) == []
    assert restore_checkpoint(cleared, "pending_comment_text", inputs=cleared_inputs) == []


def test_checkpoint_table_validation_rejects_invalid_inputs(tmp_path):
    valid_failed = {
        "agency": "EPA",
        "record_type": "dockets",
        "key": "raw/EPA/D/docket/D.json",
        "status": "unreadable",
        "reason": "truncated",
        "attempted_at": "2026-10-03",
        "attempts": 2,
    }
    with pytest.raises((KeyError, ValueError)):
        finish_checkpoints(tmp_path / "missing-dataset", {"failed_keys": []}, publish=False)
    with pytest.raises(ValueError):
        finish_checkpoints(
            tmp_path / "unknown-field",
            {"failed_keys": [{**valid_failed, "unexpected": 1}], "pending_comment_text": []},
            publish=False,
        )
    with pytest.raises(ValueError):
        finish_checkpoints(
            tmp_path / "missing-key",
            {"failed_keys": [{**valid_failed, "key": ""}], "pending_comment_text": []},
            publish=False,
        )
    with pytest.raises(ValueError):
        finish_checkpoints(
            tmp_path / "duplicate-key",
            {"failed_keys": [valid_failed, valid_failed], "pending_comment_text": []},
            publish=False,
        )


def test_standalone_checkpoint_writers_preserve_sibling_checkpoint(tmp_path, monkeypatch):
    from spicy_regs.pipelines.comment_text import PendingCommentText
    from spicy_regs.pipelines.regulations_state import UnresolvedKeys
    from spicy_regs.selected_generations import SelectedInputs
    from tests.regulatory_publication_fakes import install

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    install(monkeypatch)
    fws_failed = {
        "agency": "FWS",
        "record_type": "comments",
        "key": "raw-data/FWS/FWS-R8-ES-2014-0041/text-FWS-R8-ES-2014-0041/comments/FWS-R8-ES-2014-0041-0443.json",
        "status": "requested-empty",
        "reason": "empty object body",
        "attempted_at": "2026-12-01T11:58:04Z",
        "attempts": 32,
    }
    pending_row = {
        "agency_code": "EPA",
        "docket_id": "D-1",
        "comment_id": "C-1",
        "posted_date": "2026-10-03",
        "phase": "fetch",
        "reason": "timeout",
        "source_json": "{}",
        "rule_version": "mirrulations-derived-v1",
        "attempted_at": "2026-10-03T00:00:00Z",
        "attempts": 1,
    }

    publisher = tmp_path / "publisher"
    pub_inputs = SelectedInputs(publisher, publisher / "selected")
    finish_checkpoints(
        publisher,
        {"failed_keys": [fws_failed], "pending_comment_text": [pending_row]},
        publish=True,
        inputs=pub_inputs,
    )

    # Standalone PendingCommentText(fresh, index=..., inputs=...).save() preserves failed_keys even without R2_PUBLIC_URL.
    fresh_pending = tmp_path / "fresh-pending"
    pending_inputs = SelectedInputs(fresh_pending, fresh_pending / "selected")
    pending = PendingCommentText(fresh_pending, index=pending_inputs.index, inputs=pending_inputs)
    assert list(pending.rows.values()) == [pending_row]
    pending.rows.clear()
    pending.save()
    assert restore_checkpoint(fresh_pending, "pending_comment_text") == []
    assert restore_checkpoint(fresh_pending, "failed_keys") == [fws_failed]

    # Standalone UnresolvedKeys(fresh, index=..., inputs=...).update(...) preserves pending_comment_text.
    fresh_failed = tmp_path / "fresh-failed"
    failed_inputs = SelectedInputs(fresh_failed, fresh_failed / "selected")
    unresolved = UnresolvedKeys(fresh_failed, index=failed_inputs.index, inputs=failed_inputs)
    assert list(unresolved.rows.values()) == [fws_failed]
    unresolved.update([fws_failed["key"]], {})
    assert restore_checkpoint(fresh_failed, "failed_keys") == []
    assert restore_checkpoint(fresh_failed, "pending_comment_text") == [pending_row]

    # Index-only initialization (no explicit inputs=) also preserves sibling checkpoints when R2_PUBLIC_URL is set.
    monkeypatch.setenv("R2_PUBLIC_URL", "https://test.invalid")
    fresh_pending_idx = tmp_path / "fresh-pending-index-only"
    live_index = SelectedInputs(fresh_pending_idx, fresh_pending_idx / "selected").index
    pending_index_only = PendingCommentText(fresh_pending_idx, index=live_index)
    pending_index_only.rows.clear()
    pending_index_only.save()
    assert restore_checkpoint(fresh_pending_idx, "failed_keys") == [fws_failed]

    fresh_failed_idx = tmp_path / "fresh-failed-index-only"
    unresolved_index_only = UnresolvedKeys(fresh_failed_idx, index=live_index)
    unresolved_index_only.update([fws_failed["key"]], {})
    assert restore_checkpoint(fresh_failed_idx, "pending_comment_text") == [pending_row]
