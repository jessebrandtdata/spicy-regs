"""Tests for >50 MiB immutable bulk archive hash_only standardization and R2 evidence-blob guards."""

from __future__ import annotations

import bz2
from datetime import date
import hashlib
from io import BytesIO
import json
from zipfile import ZIP_STORED, ZipFile

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.courtlistener.listing import BulkObject
from spicy_docs.storage.raw_archive import CentralRawArchiveStore, iter_acquisition_receipts
from spicy_docs.transport.captured import CapturedBodyResponse
from spicy_regs import local_publication, source_evidence
from spicy_regs.generations import build_generation
from spicy_regs.pipelines.raw_releases import raw_original
from spicy_regs.source_evidence import (
    BULK_ARCHIVE_HASH_ONLY_BYTES,
    CaptureEvidence,
    EvidenceMemberSource,
    SourceEvidenceError,
    default_evidence_policy,
    format_byte_limit,
    verify_evidence,
)
from spicy_regs.sources import publication
from spicy_regs.sources.disk_store import DiskStore

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def test_default_evidence_policy_boundary_at_50_mib():
    assert BULK_ARCHIVE_HASH_ONLY_BYTES == 50 * 1024 * 1024
    assert default_evidence_policy(0) == "full"
    assert default_evidence_policy(BULK_ARCHIVE_HASH_ONLY_BYTES) == "full"
    assert default_evidence_policy(BULK_ARCHIVE_HASH_ONLY_BYTES + 1) == "hash_only"
    assert default_evidence_policy(None) == "hash_only"
    assert format_byte_limit(50 * 1024 * 1024) == "52,428,800-byte (50 MiB)"
    assert format_byte_limit(1024) == "1,024-byte (1 KiB)"
    assert format_byte_limit(512) == "512-byte"


def test_retain_file_defaults_to_hash_only_above_threshold_while_keeping_local_raw_archive(tmp_path, monkeypatch):
    """Small receipts stay policy='full'; >50 MiB bulk raw inputs stay in local raw archive but journal hash_only."""
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", 1024)
    small_file = tmp_path / "small-index.csv"
    small_body = b"id,name\n1,alpha\n"
    small_file.write_bytes(small_body)

    bulk_file = tmp_path / "bulk-archive.zip"
    bulk_body = b"PK\x03\x04" + b"Z" * 2048
    bulk_file.write_bytes(bulk_body)

    raw_root = tmp_path / "raw"
    ev = CaptureEvidence(tmp_path / "build", "nppes-providers", archive_root=raw_root)
    small_receipt = ev.retain_file(
        small_file,
        stage="small-index",
        raw_source=True,
        source_url="https://example.gov/index.csv",
        original_location="https://example.gov/index.csv",
    )
    bulk_receipt = ev.retain_file(
        bulk_file,
        stage="bulk-zip",
        raw_source=True,
        source_url="https://example.gov/bulk-archive.zip",
        original_location="https://example.gov/bulk-archive.zip",
    )

    assert small_receipt["evidence_policy"] == "full"
    assert small_receipt["body_retained"] is True
    assert small_receipt["blob_store"] == "central-raw"
    assert small_receipt["blob_member"] == "blobs/sha256/" + hashlib.sha256(small_body).hexdigest()

    assert bulk_receipt["evidence_policy"] == "hash_only"
    assert bulk_receipt["body_retained"] is False
    assert bulk_receipt["sha256"] == "sha256:" + hashlib.sha256(bulk_body).hexdigest()
    assert bulk_receipt["byte_size"] == len(bulk_body)
    assert bulk_receipt["raw_source"] is True
    assert bulk_receipt["resolved_url"] == "https://example.gov/bulk-archive.zip"
    assert "blob_member" not in bulk_receipt
    assert "blob_store" not in bulk_receipt

    # Local CentralRawArchiveStore MUST still hold the bulk file so raw_original / describe_blob succeed (B2)!
    local_cas = raw_original(ev.store, bulk_receipt["sha256"], bulk_receipt["byte_size"])
    assert local_cas.read_bytes() == bulk_body
    assert ev.store.describe_blob(bulk_receipt["sha256"], bulk_receipt["byte_size"])["encoding"] == "raw"

    # declare_used_inputs resolves cleanly against the hash_only raw_source receipt too.
    ev.declare_used_inputs(
        [
            {
                "location": "https://example.gov/bulk-archive.zip",
                "sha256": bulk_receipt["sha256"],
                "bytes": bulk_receipt["byte_size"],
                "asset_kind": "zip",
            }
        ],
        scope_id="nppes-providers:test",
        complete=True,
    )
    artifact = ev.seal(outcome="build-complete")
    ev.finish()

    assert verify_evidence(ev.artifact_dir, expected_pin=artifact.pin, archive_root=raw_root).pin == artifact.pin
    source = EvidenceMemberSource(ev.artifact_dir, archive_root=raw_root)
    blob_keys = [k for k in source.keys() if k.startswith("blobs/sha256/")]
    # Only the small receipt enters members.json / R2 source-evidence/blobs/; the >threshold archive does NOT!
    assert blob_keys == [small_receipt["blob_member"]]


def test_all_root_capture_paths_keep_local_raw_archive_and_emit_hash_only_above_threshold(tmp_path, monkeypatch):
    """retain_bytes, existing CAS fast-path, capture, _retain_file, and transport all keep local CAS and emit 0 R2 blobs."""
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", 512)
    raw_root = tmp_path / "raw"

    # 1. retain_bytes(..., raw_source=True) above threshold
    ev_bytes = CaptureEvidence(tmp_path / "bytes-run", "test-family", archive_root=raw_root)
    payload_bytes = b"R" * 1024
    r_bytes = ev_bytes.retain_bytes(
        payload_bytes,
        stage="bulk-bytes",
        raw_source=True,
        source_url="https://example.gov/bulk.bin",
    )
    assert r_bytes["evidence_policy"] == "hash_only" and r_bytes["body_retained"] is False
    assert "blob_member" not in r_bytes and "blob_store" not in r_bytes
    assert r_bytes["resolved_url"] == "https://example.gov/bulk.bin"
    assert raw_original(ev_bytes.store, r_bytes["sha256"], len(payload_bytes)).read_bytes() == payload_bytes
    ev_bytes.finish()
    assert verify_evidence(ev_bytes.artifact_dir, archive_root=raw_root).pin.artifact_digest
    assert not any(k.startswith("blobs/sha256/") for k in EvidenceMemberSource(ev_bytes.artifact_dir, archive_root=raw_root).keys())

    # 2. _existing_cas_file fast-path above threshold (both root CaptureEvidence and bound hash_only context)
    cas_path = raw_original(ev_bytes.store, r_bytes["sha256"], len(payload_bytes))
    ev_cas = CaptureEvidence(tmp_path / "cas-run", "test-family", archive_root=raw_root)
    r_cas = ev_cas.retain_file(
        cas_path,
        stage="cas-fast-path",
        raw_source=True,
        source_url="https://example.gov/bulk.bin",
    )
    assert r_cas["evidence_policy"] == "hash_only" and r_cas["body_retained"] is False
    assert "blob_member" not in r_cas and "blob_store" not in r_cas
    ev_cas.finish()
    assert verify_evidence(ev_cas.artifact_dir, archive_root=raw_root).pin.artifact_digest
    assert not any(k.startswith("blobs/sha256/") for k in EvidenceMemberSource(ev_cas.artifact_dir, archive_root=raw_root).keys())

    ev_cas_bound = CaptureEvidence(tmp_path / "cas-bound-run", "test-family", archive_root=raw_root)
    hash_owner = ev_cas_bound.for_bulk_archive(
        "test-bulk",
        byte_size=len(payload_bytes),
        parser_version="test/1",
        policy_decision_id="test-hash-only",
    )
    assert hash_owner.policy == "hash_only"
    r_cas_bound = hash_owner.retain_file(
        cas_path,
        stage="cas-fast-path-bound",
        raw_source=True,
        original_location="https://example.gov/bulk.bin",
    )
    assert r_cas_bound["evidence_policy"] == "hash_only" and r_cas_bound["body_retained"] is False
    assert "blob_member" not in r_cas_bound
    ev_cas_bound.finish()
    assert verify_evidence(ev_cas_bound.artifact_dir, archive_root=raw_root).pin.artifact_digest
    assert not any(k.startswith("blobs/sha256/") for k in EvidenceMemberSource(ev_cas_bound.artifact_dir, archive_root=raw_root).keys())

    # 3. CaptureEvidence.capture() above threshold (including request_body!)
    ev_cap = CaptureEvidence(tmp_path / "cap-run", "test-family", archive_root=raw_root)
    cap_body = b"C" * 1024
    captured = CapturedBodyResponse(
        requested_url="https://example.gov/edition.zip",
        resolved_url="https://example.gov/edition.zip",
        observed_at="2026-12-03T12:00:00Z",
        status_code=200,
        content_type="application/zip",
        content_encoding="identity",
        method="POST",
        body=cap_body,
        request_body=b'{"q":"bulk"}',
        response_headers=(("etag", '"cap-etag"'),),
    )
    r_cap = ev_cap.capture(captured, stage="bulk-capture", source_validation="admitted")
    assert r_cap["evidence_policy"] == "hash_only" and r_cap["body_retained"] is False
    assert "blob_member" not in r_cap and "response_headers" not in r_cap
    assert r_cap["request_body"]["body_retained"] is False and "blob_member" not in r_cap["request_body"]
    assert raw_original(ev_cap.store, r_cap["sha256"], len(cap_body)).read_bytes() == cap_body
    ev_cap.finish()
    assert verify_evidence(ev_cap.artifact_dir, archive_root=raw_root).pin.artifact_digest
    assert not any(k.startswith("blobs/sha256/") for k in EvidenceMemberSource(ev_cap.artifact_dir, archive_root=raw_root).keys())

    # 4. CaptureEvidence._retain_file() above threshold (build_court_bulk_tables.py:439 path)
    ev_rf = CaptureEvidence(tmp_path / "rf-run", "court-dockets", archive_root=raw_root)
    rf_body = b"D" * 1024
    rf_sha = "sha256:" + hashlib.sha256(rf_body).hexdigest()
    r_rf = ev_rf._retain_file(
        BytesIO(rf_body),
        sha256=rf_sha,
        byte_size=len(rf_body),
        stage="courtlistener-bulk-export",
        requested_url="https://example.gov/dockets.csv.bz2",
        resolved_url="https://example.gov/dockets.csv.bz2",
        observed_at="2026-12-03T12:00:00Z",
        status_code=200,
        content_type="application/x-bzip2",
        content_encoding="identity",
        method="GET",
        request_body=None,
        response_headers=[("etag", '"dockets-etag"')],
    )
    assert r_rf["evidence_policy"] == "hash_only" and r_rf["body_retained"] is False
    assert "blob_member" not in r_rf and "response_headers" not in r_rf
    assert raw_original(ev_rf.store, rf_sha, len(rf_body)).read_bytes() == rf_body
    # Local CentralRawArchiveStore acquisition receipt keeps ETag so _find_retained_export still finds it!
    matching_receipts = [
        doc["receipt"]
        for _, doc in iter_acquisition_receipts(raw_root, verify_objects=False)
        if doc.get("receipt", {}).get("sha256") == rf_sha
    ]
    assert any(
        ["etag", '"dockets-etag"'] in (r.get("response_headers") or []) for r in matching_receipts
    )
    ev_rf.finish()
    assert verify_evidence(ev_rf.artifact_dir, archive_root=raw_root).pin.artifact_digest
    assert not any(k.startswith("blobs/sha256/") for k in EvidenceMemberSource(ev_rf.artifact_dir, archive_root=raw_root).keys())

    # 5. Root CaptureEvidence.transport() above threshold: streams into local CAS + replays + journals hash_only!
    ev_http = CaptureEvidence(tmp_path / "http-root", "house-disbursements", archive_root=raw_root)
    http_body = b"H" * 1024
    http_sha = "sha256:" + hashlib.sha256(http_body).hexdigest()
    mock = httpx.MockTransport(
        lambda _: httpx.Response(200, content=http_body, headers={"etag": '"http-etag"'})
    )
    with httpx.Client(
        transport=ev_http.transport(mock, stage="disbursement-pdf", max_bytes=4096, response_header_names=("etag",))
    ) as client:
        resp = client.get("https://example.gov/2026q1.pdf")
        assert resp.content == http_body
        completed = resp.extensions["spicy_docs.completed_capture"]
        assert completed.evidence_policy == "hash_only"
        assert completed.sha256 == http_sha
    assert ev_http.store.describe_blob(http_sha, len(http_body))["encoding"] == "raw"
    ev_http.finish()
    assert verify_evidence(ev_http.artifact_dir, archive_root=raw_root).pin.artifact_digest
    assert not any(k.startswith("blobs/sha256/") for k in EvidenceMemberSource(ev_http.artifact_dir, archive_root=raw_root).keys())


def test_for_bulk_archive_refusal_override_and_publication_r2_barrier(tmp_path, monkeypatch):
    """for_bulk_archive refuses policy='full' above threshold unless overridden; publish_evidence/publish_generation always enforce R2 barrier."""
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", 512)
    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    bulk_file = tmp_path / "huge.bin"
    bulk_body = b"X" * 1024
    bulk_file.write_bytes(bulk_body)

    # 1. for_bulk_archive refuses explicit policy='full' above threshold with dynamic byte-limit formatting.
    ev_refuse = CaptureEvidence(tmp_path / "refuse-bind", "sec-edgar", archive_root=raw_root)
    with pytest.raises(SourceEvidenceError, match=r"exceeds 512-byte limit under policy='full'"):
        ev_refuse.for_bulk_archive(
            "sec-edgar-bulk",
            byte_size=len(bulk_body),
            policy="full",
            parser_version="test/1",
            policy_decision_id="test-full",
        )

    # 2. for_bulk_archive with allow_large_blob=True retains locally in full policy,
    #    AND bound for_source(..., "full") local acquisition still succeeds above threshold (B1!).
    ev_full = CaptureEvidence(tmp_path / "full-override", "irs-form990", archive_root=raw_root)
    override_owner = ev_full.for_bulk_archive(
        "bulk-override",
        byte_size=len(bulk_body),
        policy="full",
        parser_version="test/1",
        policy_decision_id="test-override",
        allow_large_blob=True,
    )
    assert override_owner.policy == "full"
    receipt = override_owner.retain_file(bulk_file, stage="bulk", raw_source=True)
    assert receipt["body_retained"] is True and receipt["blob_store"] == "central-raw"

    # Build a valid generation pinning this oversized full-policy evidence artifact.
    from spicy_regs.transforms.build_irs_form990 import SCHEMAS as IRS_SCHEMAS

    src_pq = tmp_path / "irs990_filings.parquet"
    pq.write_table(pa.Table.from_pylist([], schema=IRS_SCHEMAS["irs990_filings"]), src_pq)
    gen_dir = tmp_path / "gen"
    build_generation(
        gen_dir,
        family="irs-form990",
        files=[src_pq],
        expected_keys=[src_pq.name],
        inputs=ev_full.inputs(),
    )
    ev_full.finish()
    ev_artifact = verify_evidence(ev_full.artifact_dir, archive_root=raw_root)

    # 3. Direct publication.publish_evidence() refuses uploading >threshold blob into R2 source-evidence/blobs/ (W1 + W5)!
    store = DiskStore(tmp_path / "r2", bucket="test")
    with pytest.raises(publication.PublicationError, match=r"exceeding the 512-byte bulk archive limit"):
        publication.publish_evidence(
            store, "test", ev_full.artifact_dir, ev_artifact, archive_root=raw_root
        )
    assert store.objects == {}  # Zero bytes uploaded before refusal!

    # 4. Direct publication.publish_generation() ALSO refuses uploading >threshold blob into R2 (W1)!
    with pytest.raises(publication.PublicationError, match=r"exceeding the 512-byte bulk archive limit"):
        publication.publish_generation(
            gen_dir,
            client=store,
            bucket="test",
            prior_index=publication.empty_index(),
            evidence_directories=(ev_full.artifact_dir,),
        )
    assert not any("source-evidence/blobs/" in k for k in store.objects)

    # 5. Explicit allow_large_evidence_blobs=True passes BOTH publish_evidence and publish_generation!
    publication.publish_evidence(
        store,
        "test",
        ev_full.artifact_dir,
        ev_artifact,
        archive_root=raw_root,
        allow_large_evidence_blobs=True,
    )
    assert any(k.startswith("source-evidence/blobs/sha256/") for k in store.objects)
    store2 = DiskStore(tmp_path / "r2-allowed", bucket="test")
    publication.publish_generation(
        gen_dir,
        client=store2,
        bucket="test",
        prior_index=publication.empty_index(),
        evidence_directories=(ev_full.artifact_dir,),
        allow_large_evidence_blobs=True,
    )
    assert any(k.startswith("source-evidence/blobs/sha256/") for k in store2.objects)


def test_local_publication_cli_enforces_bulk_blob_limit_override_and_corrupt_evidence_guards(tmp_path, monkeypatch):
    """CLI --dry-run formats limits dynamically, records override in receipt, and fails closed on corrupt/bool evidence (W3)."""
    from spicy_regs.transforms.build_irs_form990 import SCHEMAS as IRS_SCHEMAS

    family = "irs-form990"
    schema = IRS_SCHEMAS["irs990_filings"]
    src_pq = tmp_path / "irs990_filings.parquet"
    pq.write_table(pa.Table.from_pylist([], schema=schema), src_pq)

    ev = CaptureEvidence(tmp_path / "ev-build", family)
    ev.retain_bytes(b"B" * 2048, stage="oversized-blob", raw_source=True)
    gen_dir = tmp_path / "gen"
    build_generation(gen_dir, family=family, files=[src_pq], expected_keys=[src_pq.name], inputs=ev.inputs())
    ev.finish()

    live = tmp_path / "live.json"
    live.write_text(json.dumps(publication.empty_index()))

    # Under default 50 MiB limit, small 2 KiB evidence receipt passes cleanly.
    local_publication._require_bulk_evidence_hash_only((ev.artifact_dir,))

    # Above threshold, helper formats dynamic limit (1 KiB, NOT hardcoded "50 MiB") and refuses.
    monkeypatch.setattr(local_publication, "BULK_EVIDENCE_BLOB_LIMIT_BYTES", 1024)
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", 1024)
    with pytest.raises(publication.PublicationError, match=r"1,024-byte \(1 KiB\)") as exc_info:
        local_publication._require_bulk_evidence_hash_only((ev.artifact_dir,))
    assert "50 MiB" not in str(exc_info.value)

    base_argv = [
        "--family",
        family,
        "--generation",
        str(gen_dir),
        "--evidence",
        str(ev.artifact_dir),
        "--dry-run",
        "--scratch-raw",
        "--live-index",
        str(live),
    ]
    with pytest.raises(publication.PublicationError, match="policy='hash_only'"):
        local_publication.main([*base_argv, "--output", str(tmp_path / "refused")])
    assert not (tmp_path / "refused").exists()

    # Explicit override succeeds in BOTH metadata mode and --deep-audit DiskStore mode, and is recorded in receipt (W3)!
    local_publication.main(
        [*base_argv, "--allow-large-evidence-blobs", "--output", str(tmp_path / "allowed-meta")]
    )
    meta_receipt = json.loads((tmp_path / "allowed-meta" / "dry-run.json").read_text())
    assert meta_receipt["status"] == "dry_run_accepted"
    assert meta_receipt["allow_large_evidence_blobs"] is True

    local_publication.main(
        [*base_argv, "--deep-audit", "--allow-large-evidence-blobs", "--output", str(tmp_path / "allowed-deep")]
    )
    deep_receipt = json.loads((tmp_path / "allowed-deep" / "dry-run.json").read_text())
    assert deep_receipt["status"] == "dry_run_accepted"
    assert deep_receipt["allow_large_evidence_blobs"] is True

    # Negative W3 checks: corrupt artifact.json, corrupt manifest, and boolean byteSize all fail closed (never swallowed).
    corrupt_dir = tmp_path / "corrupt-ev"
    corrupt_dir.mkdir()
    with pytest.raises(publication.PublicationError, match="missing artifact.json"):
        local_publication._require_bulk_evidence_hash_only((corrupt_dir,))

    (corrupt_dir / "artifact.json").write_text("{not-json", encoding="utf-8")
    with pytest.raises(publication.PublicationError, match="Cannot read evidence root"):
        local_publication._require_bulk_evidence_hash_only((corrupt_dir,))

    bool_dir = tmp_path / "bool-ev"
    bool_dir.mkdir()
    (bool_dir / "artifact.json").write_text(
        json.dumps({"memberManifests": [{"objectKey": "members.json"}]}),
        encoding="utf-8",
    )
    (bool_dir / "members.json").write_text(
        json.dumps({"members": [{"objectKey": "blobs/sha256/" + "a" * 64, "byteSize": True}]}),
        encoding="utf-8",
    )
    with pytest.raises(publication.PublicationError, match="invalid member pin"):
        local_publication._require_bulk_evidence_hash_only((bool_dir,))


def test_sec_edgar_build_bulk_defaults_to_hash_only_and_passes_verification_and_dry_run(tmp_path, monkeypatch):
    """SEC bulk ZIP pipeline defaults to policy='hash_only', verifies cleanly, passes dry-run, and scopes decision ID (W5 + Nit 3)."""
    from spicy_regs.pipelines.sec_edgar import build_bulk, bulk_source_context

    # Nit 3: policy_decision_id only stamps ss-crgo-sec-edgar-bulk-hash-only under policy='hash_only'.
    ev_nit = CaptureEvidence(tmp_path / "nit-ev", "sec-edgar", archive_root=tmp_path / "raw-nit")
    ctx_full = bulk_source_context(ev_nit, policy="full", byte_size=100)
    assert ctx_full.policy == "full"
    assert ctx_full.policy_decision_id != "ss-crgo-sec-edgar-bulk-hash-only"
    ev_nit2 = CaptureEvidence(tmp_path / "nit-ev2", "sec-edgar", archive_root=tmp_path / "raw-nit")
    ctx_hash = bulk_source_context(ev_nit2, policy="hash_only", byte_size=100)
    assert ctx_hash.policy == "hash_only"
    assert ctx_hash.policy_decision_id == "ss-crgo-sec-edgar-bulk-hash-only"

    sub_zip = tmp_path / "submissions.zip"
    with ZipFile(sub_zip, "w", compression=ZIP_STORED) as zf:
        zf.writestr(
            "CIK0000320193.json",
            json.dumps(
                {
                    "cik": "0000320193",
                    "entityType": "operating",
                    "sic": "3571",
                    "sicDescription": "Electronic Computers",
                    "name": "Apple Inc.",
                    "tickers": ["AAPL"],
                    "exchanges": ["Nasdaq"],
                    "filings": {
                        "recent": {
                            "accessionNumber": ["0000320193-24-000123"],
                            "filingDate": ["2024-11-01"],
                            "reportDate": ["2024-09-28"],
                            "acceptanceDateTime": ["2024-11-01T10:00:00.000Z"],
                            "act": ["34"],
                            "form": ["10-K"],
                            "fileNumber": ["001-36743"],
                            "filmNumber": ["241416957"],
                            "items": [""],
                            "size": [1000],
                            "isXBRL": [1],
                            "isInlineXBRL": [1],
                            "primaryDocument": ["aapl-20240928.htm"],
                            "primaryDocDescription": ["10-K"],
                        },
                        "files": [],
                    },
                },
                indent=2,
            ),
        )
    facts_zip = tmp_path / "companyfacts.zip"
    with ZipFile(facts_zip, "w", compression=ZIP_STORED) as zf:
        zf.writestr(
            "CIK0000320193.json",
            json.dumps(
                {
                    "cik": 320193,
                    "entityName": "Apple Inc.",
                    "facts": {
                        "us-gaap": {
                            "Assets": {
                                "label": "Assets",
                                "description": "Total assets",
                                "units": {
                                    "USD": [
                                        {
                                            "end": "2024-09-28",
                                            "val": 364980000000,
                                            "accn": "0000320193-24-000123",
                                            "fy": 2024,
                                            "fp": "FY",
                                            "form": "10-K",
                                            "filed": "2024-11-01",
                                        }
                                    ]
                                },
                            }
                        }
                    },
                },
                indent=2,
            ),
        )

    # Lower threshold below ZIP sizes to prove >50 MiB behavior end-to-end (small selection JSON stays under threshold).
    zip_threshold = min(sub_zip.stat().st_size, facts_zip.stat().st_size) - 1
    assert zip_threshold > 512
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", zip_threshold)
    monkeypatch.setattr(local_publication, "BULK_EVIDENCE_BLOB_LIMIT_BYTES", zip_threshold)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    out = tmp_path / "sec-out"
    artifact, ev_dir = build_bulk(
        sub_zip,
        facts_zip,
        [("us-gaap", "Assets")],
        out,
        filing_start="2024-01-01",
        filing_end="2024-12-31",
        fact_start="2024-01-01",
        fact_end="2024-12-31",
        ciks=["320193"],
        observed_at="2026-12-03T12:00:00Z",
        archive_root=raw_root,
    )
    events = [json.loads(line) for line in (ev_dir / "journal.jsonl").read_text().splitlines()]
    bulk_events = [
        e for e in events if e.get("stage") in {"sec-edgar-bulk-submissions", "sec-edgar-bulk-companyfacts"}
    ]
    assert len(bulk_events) == 2
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in bulk_events)
    assert all("blob_member" not in e for e in bulk_events)
    src = EvidenceMemberSource(ev_dir, archive_root=raw_root)
    assert src.blobs == {}

    # W5: verify_evidence AND local_publication --dry-run succeed on the resulting generation!
    assert verify_evidence(ev_dir, archive_root=raw_root).pin.artifact_digest
    live_path = tmp_path / "live.json"
    live_path.write_text(json.dumps(publication.empty_index()))
    local_publication.main(
        [
            "--family",
            "sec-edgar",
            "--generation",
            str(out / "generation"),
            "--evidence",
            str(ev_dir),
            "--dry-run",
            "--scratch-raw",
            "--live-index",
            str(live_path),
            "--output",
            str(tmp_path / "sec-dry"),
        ]
    )
    receipt = json.loads((tmp_path / "sec-dry" / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["artifactDigest"] == artifact.pin.artifact_digest


def test_production_bulk_pipelines_work_above_threshold_with_zero_oversized_r2_blobs(tmp_path, monkeypatch):
    """B1 + B2 proof: irs_527, irs_form990, congressional_disbursements, court_bulk_tables, and court_opinion_clusters work cleanly >50 MiB with 0 oversized R2 blobs."""
    # 1. IRS 527: acquire() into CentralRawArchiveStore + build() emitting hash_only generation evidence >threshold.
    from spicy_regs.pipelines import irs_527
    from tests.test_irs_527 import _sample_zip_bytes

    zip_bytes = _sample_zip_bytes()
    irs527_limit = len(zip_bytes) - 1
    assert irs527_limit > 512
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", irs527_limit)
    monkeypatch.setattr(local_publication, "BULK_EVIDENCE_BLOB_LIMIT_BYTES", irs527_limit)

    raw_527 = tmp_path / "raw-527"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_527))
    transport_527 = httpx.MockTransport(
        lambda _: httpx.Response(
            200,
            stream=httpx.ByteStream(zip_bytes),
            headers={"content-type": "application/zip", "content-length": str(len(zip_bytes))},
        )
    )
    sel_527 = irs_527.acquire(tmp_path / "irs527-acq", archive_root=raw_527, transport=transport_527)
    # Local raw archive holds the >threshold ZIP cleanly for build().
    assert raw_original(CentralRawArchiveStore(raw_527, create=False), sel_527["archive"]["sha256"], len(zip_bytes)).is_file()
    out_527 = tmp_path / "irs527-build"
    _, ev_527 = irs_527.build(sel_527, out_527, archive_root=raw_527)
    assert verify_evidence(ev_527, archive_root=raw_527).pin.artifact_digest
    store_527 = DiskStore(tmp_path / "r2-527", bucket="test")
    publication.publish_generation(
        out_527 / "generation",
        client=store_527,
        bucket="test",
        prior_index=publication.empty_index(),
        evidence_directories=(ev_527,),
    )
    oversized_527 = [
        k for k, p in store_527.objects.items() if k.startswith("source-evidence/blobs/") and p.stat().st_size > irs527_limit
    ]
    assert oversized_527 == []

    # 2. IRS Form 990: annual TEOS index CSV >threshold retains locally in CentralRawArchiveStore and publishes with 0 oversized R2 blobs!
    from spicy_docs.sources import irs_form990 as irs990_source
    from spicy_regs.pipelines import irs_form990
    from tests.test_irs_form990 import INDEX as IRS990_INDEX, _csv_bytes, _make_xml, _zip_bytes

    oid = "202400019349300001"
    # Pad annual index CSV above the small threshold while keeping discovery manifest JSON below threshold.
    csv_rows = [
        {**IRS990_INDEX, "OBJECT_ID": oid, "TAX_PERIOD": "202312", "SUB_DATE": "2024", "RETURN_TYPE": "990"},
        *[
            {
                **IRS990_INDEX,
                "OBJECT_ID": f"2024000193493{i:05d}",
                "TAX_PERIOD": "202312",
                "SUB_DATE": "2024",
                "RETURN_TYPE": "990T",
            }
            for i in range(2, 40)
        ],
    ]
    csv_990 = _csv_bytes(csv_rows)
    xml_990 = _make_xml(return_version="2023v6.0", tax_yr="2023", period_begin="2023-01-01", period_end="2023-12-31")
    zip_990 = _zip_bytes({f"2024_TEOS_XML_01A/{oid}_public.xml": xml_990})
    irs990_limit = len(csv_990) - 1
    assert irs990_limit > 1024
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", irs990_limit)
    monkeypatch.setattr(local_publication, "BULK_EVIDENCE_BLOB_LIMIT_BYTES", irs990_limit)

    url_idx = irs990_source.BASE_URL + "2024/index_2024.csv"
    url_zip = irs990_source.BASE_URL + "2024/2024_TEOS_XML_01A.zip"
    payloads_990 = {url_idx: (csv_990, '"idx24"'), url_zip: (zip_990, '"zip24"')}
    transport_990 = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            content=payloads_990[str(req.url)][0],
            headers={
                "etag": payloads_990[str(req.url)][1],
                "content-length": str(len(payloads_990[str(req.url)][0])),
            },
        )
    )
    manifest_990 = {
        "format": "spicy-irs-form990-discovery",
        "version": 1,
        "years": {
            "2024": {
                "submission_year": 2024,
                "index": {"url": url_idx, "content_length": len(csv_990), "etag": '"idx24"'},
                "archives": [{"url": url_zip, "content_length": len(zip_990), "etag": '"zip24"'}],
            }
        },
    }
    raw_990 = tmp_path / "raw-990"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_990))
    out_990 = tmp_path / "irs990-run"
    _, ev_990, _ = irs_form990.sync_build(
        manifest_990,
        out_990,
        archive_root=raw_990,
        min_interval=0,
        transport=transport_990,
    )
    csv_sha = "sha256:" + hashlib.sha256(csv_990).hexdigest()
    assert raw_original(CentralRawArchiveStore(raw_990, create=False), csv_sha, len(csv_990)).is_file()
    assert verify_evidence(ev_990, archive_root=raw_990).pin.artifact_digest
    store_990 = DiskStore(tmp_path / "r2-990", bucket="test")
    publication.publish_generation(
        out_990 / "generation",
        client=store_990,
        bucket="test",
        prior_index=publication.empty_index(),
        evidence_directories=(ev_990,),
    )
    oversized_990 = [
        k for k, p in store_990.objects.items() if k.startswith("source-evidence/blobs/") and p.stat().st_size > irs990_limit
    ]
    assert oversized_990 == []

    # 3. Congressional disbursements: BOTH HTTP transport AND local reuse retain_file work cleanly >threshold with 0 oversized R2 blobs!
    from spicy_regs.pipelines.congressional_disbursements import acquire_selection, normalize_selection
    from tests.test_congressional_disbursements import BODY as DISB_BODY, URL as DISB_URL, selection as disb_selection

    disb_body = DISB_BODY + b"Office,Program,Expense,10.00,5.00\r\n" * 40
    disb_limit = len(disb_body) - 1
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", disb_limit)
    monkeypatch.setattr(local_publication, "BULK_EVIDENCE_BLOB_LIMIT_BYTES", disb_limit)

    disb_sel_dir = tmp_path / "disb-sel"
    disb_sel_dir.mkdir(parents=True, exist_ok=True)
    sel_path = disb_selection(disb_sel_dir)
    raw_disb = tmp_path / "raw-disb"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_disb))
    disb_acq = acquire_selection(
        sel_path,
        tmp_path / "disb-http",
        archive_root=raw_disb,
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=disb_body, headers={"Content-Type": "text/csv"})),
    )
    assert disb_acq["files"][0]["status"] == "captured"
    norm = normalize_selection(tmp_path / "disb-http/acquisition.json", tmp_path / "disb-norm")
    assert norm["complete"] is True
    disb_ev_dir = next((tmp_path / "disb-http/source-evidence").glob("*/artifact"))
    assert not any(
        k.startswith("blobs/sha256/")
        for k in EvidenceMemberSource(disb_ev_dir, archive_root=raw_disb).keys()
    )

    # Local reuse path in congressional_disbursements.acquire_selection (>threshold) also retains locally + emits 0 blobs!
    local_csv = tmp_path / "reused.csv"
    local_csv.write_bytes(disb_body)
    disb_sha = "sha256:" + hashlib.sha256(disb_body).hexdigest()
    raw_disb2 = tmp_path / "raw-disb2"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_disb2))
    disb_reuse = acquire_selection(
        sel_path,
        tmp_path / "disb-reuse",
        archive_root=raw_disb2,
        reuse={DISB_URL: {"path": str(local_csv), "sha256": disb_sha, "byte_size": len(disb_body)}},
    )
    assert disb_reuse["files"][0]["status"] == "retained"
    assert CentralRawArchiveStore(raw_disb2, create=False).describe_blob(disb_sha, len(disb_body))["encoding"] == "raw"
    disb_ev2 = next((tmp_path / "disb-reuse/source-evidence").glob("*/artifact"))
    assert not any(
        k.startswith("blobs/sha256/")
        for k in EvidenceMemberSource(disb_ev2, archive_root=raw_disb2).keys()
    )

    # 4. CourtListener bulk (_retain_export -> _retain_file + raw_original) AND opinion clusters (retain_file + raw_original) >threshold!
    from spicy_regs.transforms import build_court_bulk_tables as court_bulk
    from spicy_regs.transforms import build_court_opinion_clusters as court_clusters

    bz2_payload = bz2.compress(b"id,docket_id,case_name,date_filed,slug,citation_count\n" + b"1,10,Doe v Roe,2024-01-01,doe-v-roe,3\n" * 60)
    court_limit = len(bz2_payload) - 1
    assert court_limit > 64
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", court_limit)
    monkeypatch.setattr(local_publication, "BULK_EVIDENCE_BLOB_LIMIT_BYTES", court_limit)

    raw_court = tmp_path / "raw-court"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_court))
    ev_court = CaptureEvidence(tmp_path / "court-bulk-run", "court-dockets", archive_root=raw_court)
    published_obj = BulkObject(
        key="bulk-data/dockets-2026-01-01.csv.bz2",
        size=len(bz2_payload),
        etag='"court-bulk-etag"',
        last_modified="2026-01-01T00:00:00Z",
    )
    court_transport = httpx.MockTransport(
        lambda _: httpx.Response(200, content=bz2_payload, headers={"etag": '"court-bulk-etag"'})
    )
    retained_path, retained_sha = court_bulk._retain_export(published_obj, ev_court, transport=court_transport)
    assert retained_path.read_bytes() == bz2_payload
    ev_court.finish()
    assert verify_evidence(ev_court.artifact_dir, archive_root=raw_court).pin.artifact_digest
    assert not any(
        k.startswith("blobs/sha256/")
        for k in EvidenceMemberSource(ev_court.artifact_dir, archive_root=raw_court).keys()
    )
    # Rerun finds the retained export in local CentralRawArchiveStore by ETag without any HTTP request!
    ev_court2 = CaptureEvidence(tmp_path / "court-bulk-reuse", "court-dockets", archive_root=raw_court)
    reused_path, reused_sha = court_bulk._retain_export(
        published_obj,
        ev_court2,
        transport=httpx.MockTransport(lambda _: (_ for _ in ()).throw(AssertionError("unexpected HTTP"))),
    )
    assert reused_sha == retained_sha and reused_path == retained_path
    ev_court2.finish()
    assert not any(
        k.startswith("blobs/sha256/")
        for k in EvidenceMemberSource(ev_court2.artifact_dir, archive_root=raw_court).keys()
    )

    # Opinion clusters local-file path: retain_file + raw_original(evidence.store, ...) works >threshold with 0 blobs!
    clusters_csv = tmp_path / "opinion-clusters-2026-01-01.csv.bz2"
    cluster_rows = [
        "id,docket_id,date_filed,case_name,case_name_short,case_name_full,slug,scdb_id,scdb_decision_direction,scdb_votes_majority,scdb_votes_minority,precedential_status,date_blocked,blocked,citation_count,judges,nature_of_suit,posture,syllabus,headnotes,summary,disposition,history,other_dates,cross_reference,correction,attorneys,source,procedural_history,date_created,date_modified,date_filed_is_approximate,filepath_json_harvard,filepath_pdf_harvard,arguments,headmatter,panel_ids,non_participating_judge_ids",
        *[
            f"{i},100,2024-01-02,Case {i},Case {i},,case-{i},,,,,Published,,f,1,,,,,,,,,,,,,,,,,,,,,,,"
            for i in range(1, 50)
        ],
    ]
    clusters_payload = bz2.compress(("\n".join(cluster_rows) + "\n").encode())
    clusters_csv.write_bytes(clusters_payload)
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", len(clusters_payload) - 1)
    raw_clusters = tmp_path / "raw-clusters"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_clusters))
    ev_clusters = CaptureEvidence(tmp_path / "clusters-run", "court-opinion-clusters", archive_root=raw_clusters)
    out_clusters = court_clusters.build_court_opinion_clusters(
        tmp_path / "clusters-out",
        dump_date=date(2026, 1, 1),
        local_file=clusters_csv,
        skip_court_scope=True,
        evidence=ev_clusters,
    )
    assert out_clusters.is_file()
    ev_clusters.finish()
    assert verify_evidence(ev_clusters.artifact_dir, archive_root=raw_clusters).pin.artifact_digest
    assert not any(
        k.startswith("blobs/sha256/")
        for k in EvidenceMemberSource(ev_clusters.artifact_dir, archive_root=raw_clusters).keys()
    )
