"""Offline unit tests for scripts/rebuild_congress_revisions.py (retained-source cutover bootstrap)."""

from __future__ import annotations

from datetime import date, timedelta
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import (
    ArtifactInput,
    MemberDescriptor,
    Producer,
    build_artifact_root,
    canonical_json_bytes,
    write_member_manifest,
)
from spicy_docs.schemas.congress_activity_tables import shape_amendment
from spicy_docs.schemas.congress_index_tables import shape_nomination, shape_treaty
from spicy_docs.transport.http import RetryableHTTPStatusError

from scripts import rebuild_congress_revisions as cutover
from spicy_regs.congress_revisions import revision_sha256, select_current_rows
from spicy_regs.source_evidence import SourceEvidenceError
from spicy_regs.sources import publication
from spicy_regs.transforms.build_amendments import (
    CHECKED_THROUGH_KEY,
    DETAIL_REFUSED_KEY,
    build_amendments,
)
from spicy_regs.transforms.table_merge import prior_scratch_path
from tests.test_incremental_rollups import PageStubReader, no_download


# --------------------------------------------------------------------------- #
# Synthetic immutable R2 fixture builder (exercises exact cryptographic checks)
# --------------------------------------------------------------------------- #
class _FakeR2Objects:
    """In-memory R2 object store built with real rulespec_artifacts roots and manifests."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.fetch_counts: dict[str, int] = {}

    def put(self, key: str, raw: bytes) -> tuple[str, int]:
        clean = key.lstrip("/")
        self.objects[clean] = raw
        return "sha256:" + hashlib.sha256(raw).hexdigest(), len(raw)

    def fetch(self, key: str) -> bytes:
        clean = key.lstrip("/")
        self.fetch_counts[clean] = self.fetch_counts.get(clean, 0) + 1
        if clean not in self.objects:
            raise KeyError(f"FakeR2 missing object: {clean}")
        return self.objects[clean]

    def add_source_evidence(
        self,
        family: str,
        captures: list[tuple[str, dict[str, Any]]],
        *,
        evidence_version: int | None = 2,
        extra_events: list[dict[str, Any]] | None = None,
    ) -> dict[str, str]:
        """Store blob objects, manifest, journal.jsonl, and signed source-evidence artifact.json."""
        journal_lines: list[dict[str, Any]] = [{"event": "run", "family": family}]
        members: list[MemberDescriptor] = []
        seen_members: set[str] = set()

        for idx, (url, payload) in enumerate(captures):
            blob_raw = json.dumps(payload, sort_keys=True).encode("utf-8")
            sha, size = self.put("source-evidence/blobs/sha256/" + hashlib.sha256(blob_raw).hexdigest(), blob_raw)
            member_key = "blobs/sha256/" + sha.removeprefix("sha256:")
            if member_key not in seen_members:
                seen_members.add(member_key)
                members.append(
                    MemberDescriptor(
                        object_key=member_key,
                        role="raw-response",
                        media_type="application/json",
                        byte_size=size,
                        sha256=sha,
                    )
                )
            ev: dict[str, Any] = {
                "event": "capture",
                "method": "GET",
                "requested_url": url,
                "status_code": 200,
                "sha256": sha,
                "byte_size": size,
                "content_encoding": "identity",
                "observed_at": f"2026-11-01T00:00:{idx:02d}Z",
            }
            if evidence_version is not None:
                ev["body_retained"] = True
                ev["response_complete"] = True
                ev["blob_member"] = member_key
            journal_lines.append(ev)

        if extra_events:
            journal_lines.extend(extra_events)

        journal_raw = ("\n".join(json.dumps(line) for line in journal_lines) + "\n").encode("utf-8")
        j_sha = "sha256:" + hashlib.sha256(journal_raw).hexdigest()
        members.append(
            MemberDescriptor(
                object_key="journal.jsonl",
                role="journal",
                media_type="application/x-ndjson",
                byte_size=len(journal_raw),
                sha256=j_sha,
            )
        )

        manifest_buf = io.BytesIO()
        manifest_ref = write_member_manifest(
            manifest_buf,
            scope_kind="global",
            scope_id=family,
            object_key="manifests/members-000001.json",
            members=sorted(members, key=lambda m: m.object_key),
        )
        manifest_raw = manifest_buf.getvalue()

        spec: dict[str, Any] = {"family": family, "outcome": "build-complete"}
        if evidence_version is not None:
            spec["evidence_version"] = evidence_version
        root = build_artifact_root(
            kind="spicy-regs-source-evidence",
            producer=Producer(
                product="spicy-regs-test",
                implementation_id="urn:spicy:test:producer:sha256:" + "a" * 64,
                verifier_id="urn:spicy:test:verifier",
                verifier_version="1.0.0",
                verifier_implementation_id="urn:spicy:test:verifier:sha256:" + "b" * 64,
            ),
            spec=spec,
            manifests=(manifest_ref,),
            inputs=(),
        )
        root_raw = canonical_json_bytes(root)
        dig = str(root["artifactDigest"])
        prefix = "source-evidence/" + dig.removeprefix("sha256:")
        self.put(f"{prefix}/artifact.json", root_raw)
        self.put(f"{prefix}/manifests/members-000001.json", manifest_raw)
        self.put(f"{prefix}/journal.jsonl", journal_raw)
        return {"role": "source-evidence", "logicalId": str(root["logicalId"]), "artifactDigest": dig}

    def add_generation(
        self,
        family: str,
        *,
        prior: dict[str, str] | None = None,
        source_evidence: dict[str, str] | None = None,
        parquet_bytes: bytes | None = None,
        extra_tables: dict[str, bytes] | None = None,
        hop_tag: str = "h0",
    ) -> dict[str, Any]:
        """Store a generation artifact.json (and optional parquet member) and return its index family entry."""
        inputs: list[ArtifactInput] = []
        if prior is not None:
            inputs.append(
                ArtifactInput(
                    role="prior-generation",
                    logical_id=prior["logicalId"],
                    artifact_digest=prior["artifactDigest"],
                )
            )
        if source_evidence is not None:
            inputs.append(
                ArtifactInput(
                    role="source-evidence",
                    logical_id=source_evidence["logicalId"],
                    artifact_digest=source_evidence["artifactDigest"],
                )
            )
        members: list[MemberDescriptor] = []
        table_name = f"{family}.parquet"
        p_sha = ""
        p_size = 0
        if parquet_bytes is not None:
            p_sha = "sha256:" + hashlib.sha256(parquet_bytes).hexdigest()
            p_size = len(parquet_bytes)
            members.append(
                MemberDescriptor(
                    object_key=table_name,
                    role="table",
                    media_type="application/vnd.apache.parquet",
                    byte_size=p_size,
                    sha256=p_sha,
                )
            )
        extra_meta: dict[str, tuple[str, int, bytes]] = {}
        for extra_name, extra_bytes in (extra_tables or {}).items():
            e_sha = "sha256:" + hashlib.sha256(extra_bytes).hexdigest()
            e_size = len(extra_bytes)
            extra_meta[extra_name] = (e_sha, e_size, extra_bytes)
            members.append(
                MemberDescriptor(
                    object_key=extra_name,
                    role="table",
                    media_type="application/vnd.apache.parquet",
                    byte_size=e_size,
                    sha256=e_sha,
                )
            )
        manifest_buf = io.BytesIO()
        manifest_ref = write_member_manifest(
            manifest_buf,
            scope_kind="global",
            scope_id=family,
            object_key="manifests/members-000001.json",
            members=members,
        )
        manifest_raw = manifest_buf.getvalue()
        hop_hex = hashlib.sha256(hop_tag.encode()).hexdigest()
        root = build_artifact_root(
            kind="spicy-regs-rollup-generation",
            producer=Producer(
                product="spicy-regs-test",
                implementation_id=f"urn:spicy:test:producer:sha256:{hop_hex}",
                verifier_id="urn:spicy:test:verifier",
                verifier_version="1.0.0",
                verifier_implementation_id="urn:spicy:test:verifier:sha256:" + "b" * 64,
            ),
            spec={"family": family, "publicationStatus": "complete-family", "tables": {table_name: {"hop": hop_tag}}},
            manifests=(manifest_ref,),
            inputs=tuple(inputs),
        )
        root_raw = canonical_json_bytes(root)
        dig = str(root["artifactDigest"])
        prefix = f"generations/{family}/{dig.removeprefix('sha256:')}"
        self.put(f"{prefix}/artifact.json", root_raw)
        self.put(f"{prefix}/manifests/members-000001.json", manifest_raw)
        tables_entry: dict[str, Any] = {}
        if parquet_bytes is not None:
            self.put(f"{prefix}/{table_name}", parquet_bytes)
            tables_entry[table_name] = {
                "sha256": p_sha,
                "byteSize": p_size,
                "rows": pq.ParquetFile(pa.BufferReader(parquet_bytes)).metadata.num_rows,
                "columns": [[f.name, "VARCHAR"] for f in pq.read_schema(pa.BufferReader(parquet_bytes))],
            }
        for extra_name, (e_sha, e_size, extra_bytes) in extra_meta.items():
            self.put(f"{prefix}/{extra_name}", extra_bytes)
            tables_entry[extra_name] = {
                "sha256": e_sha,
                "byteSize": e_size,
                "rows": pq.ParquetFile(pa.BufferReader(extra_bytes)).metadata.num_rows,
                "columns": [[f.name, "VARCHAR"] for f in pq.read_schema(pa.BufferReader(extra_bytes))],
            }
        return {
            "logicalId": str(root["logicalId"]),
            "artifactDigest": dig,
            "prefix": prefix,
            "tables": tables_entry,
        }

    def set_index(self, families: dict[str, dict[str, Any]]) -> dict[str, Any]:
        index = {
            "format": "spicy-regs-publication",
            "version": 2,
            "families": families,
        }
        self.put(publication.INDEX_V2_KEY, json.dumps(index).encode("utf-8"))
        return index


def _write_pre_revision_parquet(
    rows: list[dict[str, Any]],
    columns: list[tuple[str, pa.DataType]],
    *,
    metadata: dict[str, str] | None = None,
) -> bytes:
    schema = pa.schema(columns)
    if metadata:
        schema = schema.with_metadata({k.encode(): v.encode() for k, v in metadata.items()})
    filled = [{col: row.get(col) for col, _ in columns} for row in rows]
    tbl = pa.Table.from_pylist(filled, schema=schema)
    sink = pa.BufferOutputStream()
    pq.write_table(tbl, sink, compression="zstd")
    return sink.getvalue().to_pybytes()


def _amendment_list_item(
    congress: int,
    number: int,
    stamp: str,
    *,
    purpose: str = "Purpose text",
    amdt_type: str = "SAMDT",
    action_date: str | None = None,
    action_text: str | None = None,
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "congress": congress,
        "type": amdt_type,
        "number": str(number),
        "purpose": purpose,
        "updateDate": stamp,
        "url": f"https://api.congress.gov/v3/amendment/{congress}/{amdt_type.lower()}/{number}?format=json",
    }
    if action_date is not None or action_text is not None:
        item["latestAction"] = {"actionDate": action_date, "text": action_text}
    return item


def _amendment_detail_item(
    congress: int,
    number: int,
    *,
    sponsor: str = "S000001",
    bill: tuple[int, str, str] = (112, "S", "1"),
    update_date: str | None = None,
    amdt_type: str = "SAMDT",
) -> dict[str, Any]:
    detail: dict[str, Any] = {
        "congress": congress,
        "type": amdt_type,
        "number": str(number),
        "sponsors": [{"bioguideId": sponsor, "fullName": f"Sen. {sponsor}", "party": "D"}],
        "amendedBill": {"congress": bill[0], "type": bill[1], "number": bill[2]},
        "chamber": "Senate" if amdt_type.upper() == "SAMDT" else "House",
    }
    if update_date is not None:
        detail["updateDate"] = update_date
    return detail


def _pre_revision_amendments_bytes(
    rows: list[dict[str, Any]],
    *,
    checked_through: dict[str, str],
    detail_refused: dict[str, dict[str, Any]] | None = None,
) -> bytes:
    cols = [
        ("amendment_id", pa.string()),
        ("congress", pa.string()),
        ("amendment_type", pa.string()),
        ("amendment_number", pa.string()),
        ("purpose", pa.string()),
        ("description", pa.string()),
        ("proposed_date", pa.string()),
        ("submitted_date", pa.string()),
        ("chamber", pa.string()),
        ("update_date", pa.string()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("sponsor_bioguide_id", pa.string()),
        ("sponsor_full_name", pa.string()),
        ("sponsor_party", pa.string()),
        ("amended_bill_id", pa.string()),
        ("amended_amendment_id", pa.string()),
    ]
    meta = {CHECKED_THROUGH_KEY: json.dumps(checked_through, sort_keys=True, separators=(",", ":"))}
    if detail_refused:
        meta[DETAIL_REFUSED_KEY] = json.dumps(detail_refused, sort_keys=True, separators=(",", ":"))
    return _write_pre_revision_parquet(rows, cols, metadata=meta)


def _http_status_err(status_code: int, url: str) -> RetryableHTTPStatusError:
    req = httpx.Request("GET", f"{url}?api_key=SECRET_KEY_123")
    resp = httpx.Response(status_code, request=req, text='{"error":"MemberTerm DoesNotExist"}')
    return RetryableHTTPStatusError(
        f"HTTP {status_code} for {url}?api_key=SECRET_KEY_123", request=req, response=resp
    )


class _StubLiveReader(PageStubReader):
    """Offline Congress.gov API reader for gap-fill, checkpoint resume, and 5xx/429 fault tests."""

    def __init__(
        self,
        *,
        list_by_path: dict[str, list[dict[str, Any]]] | None = None,
        details_by_path: dict[str, dict[str, Any]] | None = None,
        committees_by_path: dict[str, list[dict[str, Any]]] | None = None,
        hearings_by_path: dict[str, list[dict[str, Any]]] | None = None,
        fail_status_by_suffix: dict[str, int] | None = None,
    ) -> None:
        super().__init__()
        self.api_key = "SECRET_KEY_123"
        self.list_by_path = list_by_path or {}
        self.details_by_path = details_by_path or {}
        self.committees_by_path = committees_by_path or {}
        self.hearings_by_path = hearings_by_path or {}
        self.fail_status_by_suffix = fail_status_by_suffix or {}
        self.list_calls: list[str] = []
        self.detail_calls: list[str] = []

    def records(self, route: Any, url: str, *, max_pages: int = 100):
        path = url.split("/v3/", 1)[1].split("?", 1)[0]
        if route.name in ("amendment", "nomination", "treaty"):
            self.list_calls.append(path)
            recs = self.list_by_path.get(path, [])
            return iter((SimpleNamespace(records=tuple(recs), declared_count=len(recs)),))
        self.detail_calls.append(path)
        for suffix, status in self.fail_status_by_suffix.items():
            if path.endswith(suffix):
                raise _http_status_err(status, f"https://api.congress.gov/v3/{path}")
        if route.name == "nomination-committees":
            items = self.committees_by_path.get(path.removesuffix("/committees"), [])
            return iter((SimpleNamespace(records=tuple(items), declared_count=len(items)),))
        if route.name == "nomination-hearings":
            items = self.hearings_by_path.get(path.removesuffix("/hearings"), [])
            return iter((SimpleNamespace(records=tuple(items), declared_count=len(items)),))
        rec = self.details_by_path.get(path)
        return iter((SimpleNamespace(records=(rec,) if rec is not None else (), declared_count=1 if rec else 0),))


# --------------------------------------------------------------------------- #
# 1. Amendments: lineage replay, multi-revision retention, gap-only live fetch,
#    checkpoint resume, #405 5xx refusal preservation, and #390 builder handoff
# --------------------------------------------------------------------------- #
def test_amendments_retained_replay_multi_revision_gap_fill_checkpoint_and_5xx_preservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_r2 = _FakeR2Objects()
    run_today = date(2026, 12, 2)

    # Hop 0 (un-evidenced original 119th seed): no source-evidence input!
    hop0 = fake_r2.add_generation("amendments", hop_tag="h0")

    # Hop 1 (legacy v1 source-evidence without evidence_version): 112th list + 112-samdt-100 T1 detail.
    a112_100_t1 = _amendment_list_item(112, 100, "2020-12-01T10:00:00Z", purpose="Original purpose")
    a112_3338 = _amendment_list_item(112, 3338, "2020-12-05T19:37:27Z", purpose="Broken upstream 3338")
    a112_3339 = _amendment_list_item(112, 3339, "2020-12-05T21:06:52Z", purpose="Broken upstream 3339")
    d112_100_t1 = _amendment_detail_item(112, 100, sponsor="S100OLD", bill=(112, "S", "10"), update_date="2020-12-01T10:00:00Z")
    se1 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a112_100_t1, a112_3338, a112_3339]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/100?format=json", {"amendment": d112_100_t1}),
        ],
        evidence_version=None,
    )
    hop1 = fake_r2.add_generation("amendments", prior=hop0, source_evidence=se1, hop_tag="h1")

    # Hop 2 (v2 source-evidence): 112-samdt-100 updated to T2 with new detail -> proves multi-revision preservation!
    a112_100_t2 = _amendment_list_item(112, 100, "2020-12-10T12:00:00Z", purpose="Updated purpose T2")
    d112_100_t2 = _amendment_detail_item(112, 100, sponsor="S100NEW", bill=(112, "S", "10"), update_date="2020-12-10T12:00:00Z")
    se2 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a112_100_t2]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/100?format=json", {"amendment": d112_100_t2}),
        ],
        evidence_version=2,
    )

    # Live pre-revision Parquet holds all 4 logical keys (119th seed + 3 from 112th) + #405 refusal metadata.
    a119_1_list = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z", purpose="119th seed", amdt_type="HAMDT")
    a119_1_detail = _amendment_detail_item(119, 1, sponsor="H119001", bill=(119, "HR", "1"), amdt_type="HAMDT")
    live_rows = [
        shape_amendment({**a119_1_list, **a119_1_detail}),
        shape_amendment({**a112_100_t2, **d112_100_t2}),
        shape_amendment(a112_3338),
        shape_amendment(a112_3339),
    ]
    live_refused = {
        "112:samdt:3338": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T19:37:27Z"},
        "112:samdt:3339": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T21:06:52Z"},
    }
    live_parquet_bytes = _pre_revision_amendments_bytes(
        live_rows,
        checked_through={"112": "2026-12-02", "119": "2026-12-02"},
        detail_refused=live_refused,
    )
    hop2 = fake_r2.add_generation(
        "amendments", prior=hop1, source_evidence=se2, parquet_bytes=live_parquet_bytes, hop_tag="h2"
    )
    fake_r2.set_index({"amendments": hop2})

    out_dir = tmp_path / "cutover"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)

    # A. --dry-run audits all 3 hops with ZERO Congress API calls and exact gap counts.
    dry = cutover.rebuild_family("amendments", output_dir=out_dir, store=store, dry_run=True, today=run_today)
    assert dry["lineage_hops"] == 3
    assert dry["evidenced_hops"] == 2
    assert dry["gap_plan"]["live_row_count"] == 4
    assert dry["gap_plan"]["replayed_current_count"] == 3
    assert dry["gap_plan"]["replayed_revision_count"] == 4  # 2 revisions for 112-samdt-100 + 3338 + 3339
    assert dry["gap_plan"]["multi_revision_key_count"] == 1
    assert dry["gap_plan"]["list_gap_congresses"] == [119]
    assert dry["gap_plan"]["detail_gap_key_count"] == 1
    assert dry["gap_plan"]["known_refused_in_cooldown"] == ["112:samdt:3338", "112:samdt:3339"]
    assert not (out_dir / "amendments.parquet").exists()

    # B. Bounded run (max_live_details=0) checkpoints Congress 119 list and fails closed without writing final output.
    reader_part1 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1_list]},
        details_by_path={"amendment/119/hamdt/1": a119_1_detail},
    )
    with pytest.raises(cutover.CutoverIncompleteError, match="remaining"):
        cutover.rebuild_family(
            "amendments",
            output_dir=out_dir,
            store=store,
            reader=reader_part1,
            max_live_details=0,
            today=run_today,
        )
    assert reader_part1.list_calls == ["amendment/119"]
    assert reader_part1.detail_calls == []
    assert not (out_dir / "amendments.parquet").exists()

    # C. Resumed run reuses Congress 119 list checkpoint (0 list calls!), live-fetches ONLY 119-hamdt-1 detail!
    reader_part2 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1_list]},
        details_by_path={"amendment/119/hamdt/1": a119_1_detail},
    )
    res = cutover.rebuild_family(
        "amendments", output_dir=out_dir, store=store, reader=reader_part2, today=run_today
    )
    assert reader_part2.list_calls == [], "Congress 119 list must resume from disk checkpoint"
    assert reader_part2.detail_calls == ["amendment/119/hamdt/1"], (
        "Must live-fetch ONLY the un-evidenced gap key (never re-fetching retained or cooldown-refused keys)"
    )
    assert res["parity"]["live_logical_keys"] == 4
    assert res["parity"]["rebuilt_logical_keys"] == 4
    assert res["parity"]["total_rows"] == 5  # 2 revisions for 112-samdt-100 + 112-samdt-3338 + 3339 + 119-hamdt-1
    assert res["parity"]["multi_revision_keys"] == 1
    assert res["parity"]["detail_refused_keys"] == ["112:samdt:3338", "112:samdt:3339"]

    rebuilt_path = Path(res["output_parquet"])
    rebuilt_rows = pq.read_table(rebuilt_path).to_pylist()
    revs_100 = sorted(
        (r["update_date"], r["purpose"], r["sponsor_bioguide_id"], r["detail_read"])
        for r in rebuilt_rows
        if r["amendment_id"] == "112-samdt-100"
    )
    assert revs_100 == [
        ("2020-12-01T10:00:00Z", "Original purpose", "S100OLD", "true"),
        ("2020-12-10T12:00:00Z", "Updated purpose T2", "S100NEW", "true"),
    ]
    current = select_current_rows(rebuilt_rows, "amendments")
    assert current[("119-hamdt-1",)]["sponsor_bioguide_id"] == "H119001"
    assert current[("119-hamdt-1",)]["source_revision_sha256"] == revision_sha256(
        "amendments", list_record=a119_1_list, detail_record=a119_1_detail
    )
    assert current[("112-samdt-3338",)]["detail_read"] == "false"
    assert current[("112-samdt-3339",)]["detail_read"] == "false"

    # D. Verify #390's incremental build_amendments cleanly accepts the cutover Parquet via as_builder_input!
    from spicy_regs.congress_tables import as_builder_input

    followup_dir = tmp_path / "followup"
    followup_dir.mkdir()
    prior_file = prior_scratch_path(followup_dir, "amendments")
    as_builder_input("amendments", [rebuilt_path], prior_file)
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "112,119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)
    empty_reader = _StubLiveReader()
    followup_out = build_amendments(followup_dir, reader=empty_reader, max_details=10, download_prior=no_download)
    assert empty_reader.detail_calls == [], "112:samdt:3338 & 3339 stay in cooldown on follow-up run"
    assert pq.read_table(followup_out).num_rows == 5


# --------------------------------------------------------------------------- #
# 2. Amendments 5xx refusal resilience & fail-closed 429 / outage guards
# --------------------------------------------------------------------------- #
def test_amendments_gap_fill_5xx_cooldown_expiry_and_fail_closed_429_and_outage(tmp_path: Path) -> None:
    fake_r2 = _FakeR2Objects()
    a112_3339 = _amendment_list_item(112, 3339, "2020-12-05T21:06:52Z")
    a119_1 = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z", amdt_type="HAMDT")
    a119_1_d = _amendment_detail_item(119, 1, sponsor="H1", bill=(119, "HR", "1"), amdt_type="HAMDT")
    se = fake_r2.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a112_3339]})],
    )
    live_bytes = _pre_revision_amendments_bytes(
        [shape_amendment(a112_3339), shape_amendment({**a119_1, **a119_1_d})],
        checked_through={"112": "2026-12-02", "119": "2026-12-02"},
        detail_refused={
            "112:samdt:3339": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T21:06:52Z"}
        },
    )
    gen = fake_r2.add_generation("amendments", source_evidence=se, parquet_bytes=live_bytes)
    fake_r2.set_index({"amendments": gen})

    # A. Expired cooldown (+7 days): re-probes 3339 (still 500) + succeeds on 119-hamdt-1 -> refreshes observed_at!
    out_exp = tmp_path / "exp"
    store_exp = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_exp / "_cache", fetch=fake_r2.fetch)
    later = date(2026, 12, 2) + timedelta(days=7)
    reader_exp = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1]},
        details_by_path={"amendment/119/hamdt/1": a119_1_d},
        fail_status_by_suffix={"112/samdt/3339": 500},
    )
    res_exp = cutover.rebuild_family("amendments", output_dir=out_exp, store=store_exp, reader=reader_exp, today=later)
    assert "112:samdt:3339" in res_exp["gap_fill"]["live_details_refused_5xx"]
    refused_meta = json.loads(
        (pq.read_metadata(Path(res_exp["output_parquet"])).metadata or {})[DETAIL_REFUSED_KEY.encode()]
    )
    assert refused_meta["112:samdt:3339"]["observed_at"] == later.isoformat()

    # B. HTTP 429 fails closed immediately without writing output.
    out_429 = tmp_path / "case429"
    store_429 = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_429 / "_cache", fetch=fake_r2.fetch)
    reader_429 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1]},
        fail_status_by_suffix={"119/hamdt/1": 429},
    )
    with pytest.raises(RetryableHTTPStatusError):
        cutover.rebuild_family(
            "amendments", output_dir=out_429, store=store_429, reader=reader_429, today=date(2026, 12, 2)
        )
    assert not (out_429 / "amendments.parquet").exists()

    # C. New 500 with 0 healthy siblings fails closed as outage.
    out_500 = tmp_path / "case500"
    store_500 = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_500 / "_cache", fetch=fake_r2.fetch)
    reader_500 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1]},
        fail_status_by_suffix={"119/hamdt/1": 500},
    )
    with pytest.raises(RetryableHTTPStatusError):
        cutover.rebuild_family(
            "amendments", output_dir=out_500, store=store_500, reader=reader_500, today=date(2026, 12, 2)
        )
    assert not (out_500 / "amendments.parquet").exists()


# --------------------------------------------------------------------------- #
# 3. Nominations: committees/hearings pagination & dedupe, same-date enrichment
#    upgrade, multi-revision retention, orphan detail resolution, gap-only fetch
# --------------------------------------------------------------------------- #
def test_nominations_replay_relationships_orphan_detail_and_gap_only_fetch(tmp_path: Path) -> None:
    fake_r2 = _FakeR2Objects()

    def _nom(congress: int, num: str, stamp: str, *, desc: str = "Nominee") -> dict[str, Any]:
        return {
            "citation": f"PN{num}",
            "congress": congress,
            "number": int(num.split("-")[0]),
            "partNumber": num.split("-")[1] if "-" in num else "00",
            "description": desc,
            "organization": "Department of State",
            "receivedDate": "2025-01-20",
            "nominationType": {"isCivilian": True, "isMilitary": False},
            "latestAction": {"actionDate": "2025-02-01", "text": "Referred"},
            "updateDate": stamp,
            "url": f"https://api.congress.gov/v3/nomination/{congress}/{num}?format=json",
        }

    pn100_t1 = _nom(118, "100", "2025-02-01T10:00:00Z", desc="PN100 v1")
    pn100_t2 = _nom(118, "100", "2025-03-01T10:00:00Z", desc="PN100 v2")
    pn200_list = _nom(118, "200", "2025-02-02T10:00:00Z", desc="PN200 list-only")
    pn300_119 = _nom(119, "300", "2026-01-10T10:00:00Z", desc="PN300 orphan detail")
    pn400_119 = _nom(119, "400", "2026-01-11T10:00:00Z", desc="PN400 seed gap")

    comm_p1 = [{"systemCode": "ssfr00", "name": "Foreign Relations"}]
    comm_p2 = [{"systemCode": "ssas00", "name": "Armed Services"}]
    hear_100 = [{"citation": "S.Hrg. 118-10", "chamber": "Senate", "jacketNumber": 55001}]

    hop0 = fake_r2.add_generation("nominations", hop_tag="h0")

    # Hop 1: PN100 T1 detail WITHOUT committees/hearings (older schema) + PN200 list-only.
    se1 = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/118?format=json&limit=250", {"nominations": [pn100_t1, pn200_list]}),
            ("https://api.congress.gov/v3/nomination/118/100?format=json&limit=1", {"nomination": pn100_t1}),
        ],
        evidence_version=None,
    )
    hop1 = fake_r2.add_generation("nominations", prior=hop0, source_evidence=se1, hop_tag="h1")

    # Hop 2: PN100 re-read at SAME T1 WITH paginated committees (incl. duplicate retry URL!) + empty hearings.
    se2 = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/118/100?format=json&limit=1", {"nomination": pn100_t1}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?offset=250&limit=250&format=json", {"committees": comm_p2}),
            ("https://api.congress.gov/v3/nomination/118/100/hearings?format=json&limit=250", {"hearings": []}),
        ],
        evidence_version=2,
    )
    hop2 = fake_r2.add_generation("nominations", prior=hop1, source_evidence=se2, hop_tag="h2")

    # Hop 3: PN100 updated to T2 with hearing + orphan detail for PN300 (list was in un-evidenced hop0).
    se3 = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/118?format=json&limit=250", {"nominations": [pn100_t2]}),
            ("https://api.congress.gov/v3/nomination/118/100?format=json&limit=1", {"nomination": pn100_t2}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/118/100/hearings?format=json&limit=250", {"hearings": hear_100}),
            ("https://api.congress.gov/v3/nomination/119/300?format=json&limit=1", {"nomination": pn300_119}),
            ("https://api.congress.gov/v3/nomination/119/300/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/119/300/hearings?format=json&limit=250", {"hearings": []}),
        ],
        evidence_version=2,
    )

    # Pre-revision live R2 nominations Parquet (matching live schema: no detail_read column!).
    def _pre_nom_row(listed: dict[str, Any], detail: dict[str, Any] | None) -> dict[str, Any]:
        shaped = shape_nomination(listed, detail)
        return {
            "nomination_id": shaped["nomination_id"],
            "citation": shaped["citation"],
            "congress": shaped["congress"],
            "number": shaped["number"],
            "part_number": shaped["part_number"],
            "description": shaped["description"],
            "organization": shaped["organization"],
            "received_date": shaped["received_date"],
            "is_civilian": True,
            "is_military": False,
            "latest_action_date": shaped["latest_action_date"],
            "latest_action_text": shaped["latest_action_text"],
            "update_date": shaped["update_date"],
            "committees_json": shaped["committees_json"],
            "hearings_json": shaped["hearings_json"],
        }

    live_nom_cols = [
        ("nomination_id", pa.string()),
        ("citation", pa.string()),
        ("congress", pa.string()),
        ("number", pa.string()),
        ("part_number", pa.string()),
        ("description", pa.string()),
        ("organization", pa.string()),
        ("received_date", pa.string()),
        ("is_civilian", pa.bool_()),
        ("is_military", pa.bool_()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("update_date", pa.string()),
        ("committees_json", pa.string()),
        ("hearings_json", pa.string()),
    ]
    live_nom_bytes = _write_pre_revision_parquet(
        [
            _pre_nom_row(pn100_t2, {**pn100_t2, "committee_records": comm_p1, "hearing_records": hear_100}),
            _pre_nom_row(pn200_list, None),
            _pre_nom_row(pn300_119, {**pn300_119, "committee_records": comm_p1, "hearing_records": []}),
            _pre_nom_row(pn400_119, {**pn400_119, "committee_records": [], "hearing_records": []}),
        ],
        live_nom_cols,
    )
    hop3 = fake_r2.add_generation(
        "nominations", prior=hop2, source_evidence=se3, parquet_bytes=live_nom_bytes, hop_tag="h3"
    )
    fake_r2.set_index({"nominations": hop3})

    out_dir = tmp_path / "nom_cutover"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)
    reader = _StubLiveReader(
        list_by_path={"nomination/119": [pn300_119, pn400_119]},
        details_by_path={"nomination/119/400": pn400_119},
        committees_by_path={"nomination/119/400": []},
        hearings_by_path={"nomination/119/400": []},
    )
    res = cutover.rebuild_family("nominations", output_dir=out_dir, store=store, reader=reader)
    assert res["gap_fill"]["orphan_details_resolved"] == 1
    assert res["gap_fill"]["live_details_fetched"] == 1
    # PN300 resolved from retained orphan detail; PN200 stayed list-only; ONLY PN400 hit live /detail!
    assert reader.detail_calls == ["nomination/119/400", "nomination/119/400/committees", "nomination/119/400/hearings"]
    assert res["parity"]["total_rows"] == 5  # PN100 T1 + PN100 T2 + PN200 + PN300 + PN400
    assert res["parity"]["multi_revision_keys"] == 1

    rebuilt_rows = pq.read_table(Path(res["output_parquet"])).to_pylist()
    pn100_revs = sorted((r for r in rebuilt_rows if r["citation"] == "PN100"), key=lambda r: r["update_date"])
    assert len(pn100_revs) == 2
    # Deduplicated 2 committees (NOT 3!) on T1 after Hop 2 relationship upgrade!
    assert len(json.loads(pn100_revs[0]["committees_json"])) == 2
    assert json.loads(pn100_revs[0]["hearings_json"]) == []
    assert len(json.loads(pn100_revs[1]["hearings_json"])) == 1
    current = select_current_rows(rebuilt_rows, "nominations")
    assert current[("118", "PN200")]["detail_read"] == "false"
    assert current[("119", "PN300")]["detail_read"] == "true"
    assert current[("119", "PN400")]["detail_read"] == "true"


# --------------------------------------------------------------------------- #
# 4. Treaties: array detail envelope + partitioned suffix + gap-only fetch
# --------------------------------------------------------------------------- #
def test_treaties_replay_with_partitioned_suffix_and_gap_fill(tmp_path: Path) -> None:
    fake_r2 = _FakeR2Objects()
    fixtures = Path(__file__).parent / "fixtures" / "congress_index"
    t_list_doc = json.loads((fixtures / "treaty-119.json").read_text())
    t1_list = next(t for t in t_list_doc["treaties"] if str(t["number"]) == "1")
    t2_list = next(t for t in t_list_doc["treaties"] if str(t["number"]) == "2")
    t10a_list = {
        "congressConsidered": 119,
        "congressReceived": 119,
        "number": 10,
        "parts": {},
        "suffix": "A",
        "topic": "Partitioned",
        "transmittedDate": "2026-09-10T00:00:00Z",
        "updateDate": "2026-09-16T00:00:00Z",
        "url": "https://api.congress.gov/v3/treaty/119/10/A?format=json",
    }
    t1_detail_doc = json.loads((fixtures / "treaty-119-1.json").read_text())
    t2_detail_doc = json.loads((fixtures / "treaty-119-2.json").read_text())

    # Retained evidence covers t1 (list + array detail) and t10a (list-only); t2 is missing (gap-fill!).
    se = fake_r2.add_source_evidence(
        "treaties",
        [
            ("https://api.congress.gov/v3/treaty/119?format=json&limit=250", {"treaties": [t1_list, t10a_list]}),
            ("https://api.congress.gov/v3/treaty/119/1?format=json&limit=1", t1_detail_doc),
        ],
    )
    # Build live pre-revision treaties Parquet (without revision columns).
    from spicy_regs.congress_subjects import map_record

    def _pre_treaty(listed: dict[str, Any], detail: dict[str, Any] | None) -> dict[str, Any]:
        shaped = shape_treaty(listed, detail)
        # map_record uses revision columns on new policy; fill dummy then strip them for pre-revision live schema.
        mapped = map_record(
            "treaties",
            {
                **shaped,
                "source_revision_sha256": "sha256:" + "0" * 64,
                "list_update_date": listed["updateDate"],
                "detail_update_date": None,
            },
        ).subject
        assert mapped is not None
        return {
            k: v
            for k, v in mapped.items()
            if k not in ("source_revision_sha256", "list_update_date", "detail_update_date")
        }

    from spicy_regs.congress_subjects import subject_schema

    pre_fields = [
        (f.name, f.type)
        for f in subject_schema("treaties")
        if f.name not in ("source_revision_sha256", "list_update_date", "detail_update_date")
    ]
    live_bytes = _write_pre_revision_parquet(
        [
            _pre_treaty(t1_list, t1_detail_doc["treaty"][0]),
            _pre_treaty(t2_list, t2_detail_doc["treaty"][0]),
            _pre_treaty(t10a_list, None),
        ],
        pre_fields,
    )
    gen = fake_r2.add_generation("treaties", source_evidence=se, parquet_bytes=live_bytes)
    fake_r2.set_index({"treaties": gen})

    out_dir = tmp_path / "treaty_cutover"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)
    reader = _StubLiveReader(
        list_by_path={"treaty/119": [t1_list, t2_list, t10a_list]},
        details_by_path={"treaty/119/2": t2_detail_doc["treaty"][0]},
    )
    res = cutover.rebuild_family("treaties", output_dir=out_dir, store=store, reader=reader)
    assert reader.detail_calls == ["treaty/119/2"]
    assert res["parity"]["live_logical_keys"] == 3
    assert res["parity"]["rebuilt_logical_keys"] == 3
    rebuilt_rows = pq.read_table(Path(res["output_parquet"])).to_pylist()
    cur = select_current_rows(rebuilt_rows, "treaties")
    assert cur[("119", "1", "")]["detail_read"] == "true"
    assert cur[("119", "2", "")]["detail_read"] == "true"
    assert cur[("119", "10", "A")]["detail_read"] == "false"


# --------------------------------------------------------------------------- #
# 5. Fail-closed checks: tampered blob, same-date conflict, parity regressions
# --------------------------------------------------------------------------- #
def test_fail_closed_on_tampered_blob_and_same_date_conflict(tmp_path: Path) -> None:
    # A. Tampered blob sha256 fails closed immediately.
    fake_r2 = _FakeR2Objects()
    item = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z")
    se = fake_r2.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [item]})],
    )
    live_bytes = _pre_revision_amendments_bytes([shape_amendment(item)], checked_through={"119": "2026-12-02"})
    gen = fake_r2.add_generation("amendments", source_evidence=se, parquet_bytes=live_bytes)
    fake_r2.set_index({"amendments": gen})

    # Corrupt blob bytes after signing manifest.
    blob_key = next(k for k in fake_r2.objects if k.startswith("source-evidence/blobs/sha256/"))
    fake_r2.objects[blob_key] = b'{"amendments":[]}'
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c1", fetch=fake_r2.fetch)
    lineage = cutover.walk_retained_lineage(store, store.get_index(), "amendments")
    with pytest.raises(SourceEvidenceError, match="sha256 mismatch"):
        cutover.replay_retained_captures(store, lineage)

    # B. Conflicting same-date observations across hops fail closed with CutoverConflictError.
    fake_conflict = _FakeR2Objects()
    item_a = _amendment_list_item(119, 5, "2026-09-01T00:00:00Z", purpose="Purpose A")
    item_b = _amendment_list_item(119, 5, "2026-09-01T00:00:00Z", purpose="Contradictory Purpose B")
    se_a = fake_conflict.add_source_evidence(
        "amendments", [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [item_a]})]
    )
    h1 = fake_conflict.add_generation("amendments", source_evidence=se_a, hop_tag="h1")
    se_b = fake_conflict.add_source_evidence(
        "amendments", [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [item_b]})]
    )
    h2 = fake_conflict.add_generation(
        "amendments", prior=h1, source_evidence=se_b, parquet_bytes=live_bytes, hop_tag="h2"
    )
    fake_conflict.set_index({"amendments": h2})
    store_c = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c2", fetch=fake_conflict.fetch)
    lin_c = cutover.walk_retained_lineage(store_c, store_c.get_index(), "amendments")
    with pytest.raises(cutover.CutoverConflictError, match="conflicting same-date"):
        cutover.replay_retained_captures(store_c, lin_c)


def test_verify_cutover_parity_fails_closed_on_missing_key_regression_or_metadata_loss(tmp_path: Path) -> None:
    a1 = _amendment_list_item(112, 1, "2020-12-01T00:00:00Z")
    d1 = _amendment_detail_item(112, 1, sponsor="S001", bill=(112, "S", "1"))
    a2 = _amendment_list_item(112, 2, "2020-12-02T00:00:00Z")
    d2 = _amendment_detail_item(112, 2, sponsor="S002", bill=(112, "S", "2"))
    a3 = _amendment_list_item(112, 3338, "2020-12-05T19:37:27Z")

    live_path = tmp_path / "live.parquet"
    live_refused = {
        "112:samdt:3338": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T19:37:27Z"}
    }
    live_path.write_bytes(
        _pre_revision_amendments_bytes(
            [shape_amendment({**a1, **d1}), shape_amendment({**a2, **d2}), shape_amendment(a3)],
            checked_through={"112": "2026-12-02"},
            detail_refused=live_refused,
        )
    )

    from spicy_regs.congress_revisions import list_record_sha256

    row1 = cutover._shape_family_row("amendments", a1, list_digest=list_record_sha256("amendments", a1), detail_record=d1)
    row2 = cutover._shape_family_row("amendments", a2, list_digest=list_record_sha256("amendments", a2), detail_record=d2)
    row2_unenriched = cutover._shape_family_row("amendments", a2, list_digest=list_record_sha256("amendments", a2))
    row3 = cutover._shape_family_row("amendments", a3, list_digest=list_record_sha256("amendments", a3))

    # 1. Missing logical key (dropped a2) -> CutoverParityError!
    out_missing = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row3],
        tmp_path / "missing",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused=live_refused,
    )
    with pytest.raises(cutover.CutoverParityError, match="lost 1 logical key"):
        cutover.verify_cutover_parity("amendments", out_missing, live_path)

    # 2. Detail regression (a2 degraded to detail_read='false') -> CutoverParityError!
    out_regressed = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2_unenriched, row3],
        tmp_path / "regressed",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused=live_refused,
    )
    with pytest.raises(cutover.CutoverParityError, match="regressed to detail_read='false'"):
        cutover.verify_cutover_parity("amendments", out_regressed, live_path)

    # 3. Regressed checked_through date -> CutoverParityError!
    out_bad_ct = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2, row3],
        tmp_path / "bad_ct",
        checked_through={"112": date(2026, 11, 1)},
        detail_refused=live_refused,
    )
    with pytest.raises(cutover.CutoverParityError, match="checked_through for Congress 112 regressed"):
        cutover.verify_cutover_parity("amendments", out_bad_ct, live_path)

    # 4. Dropped unhealed 5xx refusal key -> CutoverParityError!
    out_bad_ref = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2, row3],
        tmp_path / "bad_ref",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused={},
    )
    with pytest.raises(cutover.CutoverParityError, match="unhealed 5xx refused key '112:samdt:3338' dropped"):
        cutover.verify_cutover_parity("amendments", out_bad_ref, live_path)

    # 5. Complete, clean rebuild passes parity!
    out_ok = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2, row3],
        tmp_path / "ok",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused=live_refused,
    )
    report = cutover.verify_cutover_parity("amendments", out_ok, live_path)
    assert report.live_logical_keys == 3
    assert report.rebuilt_logical_keys == 3
    assert report.metrics["sponsor_bioguide_id"] == {"live": 2, "rebuilt": 2}
    assert report.metrics["detail_read"] == {"live": 2, "rebuilt": 2}

    # 6. CLI rejects mutually exclusive --dry-run / --publish / --publish-staged combinations.
    with pytest.raises(SystemExit, match="mutually exclusive"):
        cutover.main(["--dry-run", "--publish", "--families", "treaties"])
    with pytest.raises(SystemExit, match="mutually exclusive"):
        cutover.main(["--dry-run", "--publish-staged", "--families", "treaties"])
    with pytest.raises(SystemExit, match="mutually exclusive"):
        cutover.main(["--publish", "--publish-staged", "--families", "treaties"])


def test_real_stage_verified_generation_publish_staged_and_drift_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercises REAL publication.publish_generation / _stage_verified_generation / verify_evidence against Fake S3 Store."""
    from spicy_regs.congress_revisions import list_record_sha256
    from spicy_regs.congress_subjects import subject_schema
    from spicy_regs.source_evidence import verify_evidence
    from tests.generation_fakes import Store

    a1_x = _amendment_list_item(112, 1, "2020-12-01T00:00:00Z", purpose="Version X")
    a1_y = _amendment_list_item(112, 1, "2020-12-01T00:00:00Z", purpose="Conflicting Version Y")
    d1 = _amendment_detail_item(112, 1, sponsor="S001", bill=(112, "S", "1"))
    row_x = cutover._shape_family_row(
        "amendments", a1_x, list_digest=list_record_sha256("amendments", a1_x), detail_record=d1
    )
    row_y = cutover._shape_family_row(
        "amendments", a1_y, list_digest=list_record_sha256("amendments", a1_y), detail_record=d1
    )

    # 1. validate_table refuses conflicting same-date rows directly.
    schema = subject_schema("amendments").with_metadata(
        {CHECKED_THROUGH_KEY.encode(): json.dumps({"112": "2026-12-02"}).encode()}
    )
    conflict_path = tmp_path / "conflict.parquet"
    pq.write_table(
        pa.Table.from_pylist([{col: r.get(col) for col in schema.names} for r in (row_x, row_y)], schema=schema),
        conflict_path,
    )
    with pytest.raises(ValueError, match="conflicting same-date"):
        cutover.validate_table("amendments", conflict_path)

    # 2. Seed Fake S3 Store with live pre-revision amendments generation + publication.v2.json.
    fake_r2 = _FakeR2Objects()
    se = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a1_x]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/1?format=json", {"amendment": d1}),
        ],
    )
    live_bytes = _pre_revision_amendments_bytes(
        [shape_amendment({**a1_x, **d1})],
        checked_through={"112": "2026-12-02"},
    )
    gen = fake_r2.add_generation("amendments", source_evidence=se, parquet_bytes=live_bytes)
    live_index = fake_r2.set_index({"amendments": gen})

    s3_store = Store()
    for key, raw in fake_r2.objects.items():
        s3_store.put_object(Bucket="spicy-regs", Key=key, Body=raw)

    monkeypatch.setattr(cutover.r2, "require_credentials", lambda _ctx: None)
    monkeypatch.setattr(cutover.r2, "get_r2_client", lambda: s3_store)
    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    purged: list[list[str]] = []
    monkeypatch.setattr("spicy_regs.sources.cloudflare.purge_urls", lambda urls: purged.append(list(urls)))

    # 3. Build locally first (publish=False) -> stages admitted generation + sealed CaptureEvidence inheriting prior root.
    out_dir = tmp_path / "staged_cutover"
    r2_reader = cutover.R2ArtifactStore(
        base_url="https://r2.test",
        cache_dir=out_dir / "_cache",
        fetch=fake_r2.fetch,
    )
    built = cutover.rebuild_family("amendments", output_dir=out_dir, store=r2_reader, publish=False)
    assert Path(built["staged_manifest"]).exists()
    staged_meta = json.loads(Path(built["staged_manifest"]).read_text())
    ev_dir = Path(staged_meta["evidence_dir"])
    ev_artifact = verify_evidence(ev_dir)
    assert ev_artifact.root["inputs"] == [
        {
            "role": "prior-generation",
            "logicalId": gen["logicalId"],
            "artifactDigest": gen["artifactDigest"],
        }
    ], "Sealed CaptureEvidence MUST inherit the prior-generation input pin so _stage_verified_generation accepts it"

    # 4. Publish THAT staged bundle via REAL publication.publish_generation / _stage_verified_generation!
    pub_res = cutover.publish_staged_family("amendments", output_dir=out_dir)
    assert pub_res["published_generation_digest"] == built["staged_generation_digest"]
    assert purged == [[f"https://r2.test/{publication.INDEX_V2_KEY}"]]

    # Verify live S3 publication.v2.json moved to the new revision-schema generation AND evidence was uploaded!
    updated_index = publication.parse_index(s3_store.objects[publication.INDEX_V2_KEY])
    new_entry = updated_index["families"]["amendments"]
    assert new_entry["artifactDigest"] == built["staged_generation_digest"]
    ev_hex = built["evidence_digest"].removeprefix("sha256:")
    assert f"source-evidence/{ev_hex}/artifact.json" in s3_store.objects
    assert f"{new_entry['prefix']}/amendments.parquet" in s3_store.objects

    # 5. Attempting to publish the same staged bundle again fails closed because live R2 already moved!
    with pytest.raises(cutover.CutoverError, match="live R2 generation moved"):
        cutover.publish_staged_family("amendments", output_dir=out_dir)
    assert live_index["families"]["amendments"]["artifactDigest"] != new_entry["artifactDigest"]


def test_blocker2_bounded_prefetch_and_blocker3_refused_filter_pairing_and_vanished_key(tmp_path: Path) -> None:
    """Covers BLOCKER 2 (ensure_cached_blob), BLOCKER 3(a) refused 200 filter, 3(b) cross-hop pairing + T2 list absorption, 3(c) vanished key fail-closed, and NIT cache path guard."""
    # A. NIT: _cache_path rejects invalid / path-traversal digests.
    bad_store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c_bad", fetch=lambda _k: b"")
    with pytest.raises(SourceEvidenceError, match="invalid cache digest"):
        bad_store._cache_path("blobs", "../etc/passwd")

    # B. BLOCKER 3(a): HTTP 200 captures marked source_validation='refused' or stage='...:refused' are ignored.
    fake_r2 = _FakeR2Objects()
    good_item = _amendment_list_item(112, 10, "2020-12-01T00:00:00Z", purpose="Good")
    good_detail = _amendment_detail_item(
        112, 10, sponsor="S010", bill=(112, "S", "10"), update_date="2020-12-02T00:00:00Z"
    )
    bad_item = _amendment_list_item(112, 10, "2020-12-01T00:00:00Z", purpose="Corrupt Refused 200")
    bad_blob = json.dumps({"amendments": [bad_item]}).encode("utf-8")
    bad_sha, bad_size = fake_r2.put(
        "source-evidence/blobs/sha256/" + hashlib.sha256(bad_blob).hexdigest(), bad_blob
    )
    se1 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [good_item]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/10?format=json", {"amendment": good_detail}),
        ],
        extra_events=[
            {
                "event": "capture",
                "method": "GET",
                "requested_url": "https://api.congress.gov/v3/amendment/112?format=json&limit=250",
                "status_code": 200,
                "sha256": bad_sha,
                "byte_size": bad_size,
                "body_retained": True,
                "response_complete": True,
                "source_validation": "refused",
                "stage": "amendment-response",
            },
            {
                "event": "capture",
                "method": "GET",
                "requested_url": "https://api.congress.gov/v3/amendment/112?format=json&limit=250",
                "status_code": 200,
                "sha256": bad_sha,
                "byte_size": bad_size,
                "body_retained": True,
                "response_complete": True,
                "stage": "amendment-response:refused",
            },
        ],
    )
    h1 = fake_r2.add_generation("amendments", source_evidence=se1, hop_tag="h1")

    # C. BLOCKER 3(b): Hop 2 observes compatible list-only row at T2 (matching detail_update_date=T2 from Hop 1!)
    #    AND also observes a stale detail (updateDate=T0 < T2) which MUST NOT overwrite T2.
    t2_list_compat = _amendment_list_item(112, 10, "2020-12-02T00:00:00Z", purpose="Good")
    stale_detail_t0 = _amendment_detail_item(
        112, 10, sponsor="STALE", bill=(112, "S", "99"), update_date="2020-11-01T00:00:00Z"
    )
    se2 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [t2_list_compat]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/10?format=json", {"amendment": stale_detail_t0}),
        ],
    )
    live_bytes = _pre_revision_amendments_bytes(
        [shape_amendment({**good_item, **good_detail})],
        checked_through={"112": "2026-12-02"},
    )
    h2 = fake_r2.add_generation("amendments", prior=h1, source_evidence=se2, parquet_bytes=live_bytes, hop_tag="h2")
    fake_r2.set_index({"amendments": h2})

    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c_ok", fetch=fake_r2.fetch)
    lin = cutover.walk_retained_lineage(store, store.get_index(), "amendments")
    # BLOCKER 2: prefetch caches blobs via ensure_cached_blob (returns None), and second call hits disk cache (0 new fetches).
    replay = cutover.replay_retained_captures(store, lin, workers=2)
    fetches_after_first = dict(fake_r2.fetch_counts)
    cutover._prefetch_blobs_bounded(store, lin.unique_blobs, workers=2)
    assert fake_r2.fetch_counts == fetches_after_first, "Cached blobs must verify via streaming disk read with 0 R2 fetches"

    cur = select_current_rows(replay.all_rows(), "amendments")
    assert cur[("112-samdt-10",)]["update_date"] == "2020-12-02T00:00:00Z"
    assert cur[("112-samdt-10",)]["sponsor_bioguide_id"] == "S010", "Stale detail T0 must not overwrite T2"
    assert cur[("112-samdt-10",)]["detail_read"] == "true", "Compatible T2 list observation must be absorbed cleanly"

    # D. BLOCKER 3(c): Vanished key absent from both retained source-evidence AND live Congress list fails closed!
    vanished_live = _pre_revision_amendments_bytes(
        [
            shape_amendment({**good_item, **good_detail}),
            shape_amendment(_amendment_list_item(119, 9999, "2026-09-01T00:00:00Z")),
        ],
        checked_through={"112": "2026-12-02", "119": "2026-12-02"},
    )
    h3 = fake_r2.add_generation("amendments", prior=h1, source_evidence=se2, parquet_bytes=vanished_live, hop_tag="h3")
    fake_r2.set_index({"amendments": h3})
    empty_live_reader = _StubLiveReader(list_by_path={"amendment/119": []})
    with pytest.raises(cutover.CutoverParityError, match="refusing to fabricate"):
        cutover.rebuild_family(
            "amendments",
            output_dir=tmp_path / "vanished",
            store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c_v", fetch=fake_r2.fetch),
            reader=empty_live_reader,
        )


def test_checkpoint_resume_durability_5xx_cap_and_no_refusal_checkpoint_bypass(tmp_path: Path) -> None:
    """Covers BLOCKER 4(b), WARNING 3 (fsync + truncated final line), and WARNING 4(b)(c) (resume, cap=25, credential scrub)."""
    # A. WARNING 3: _load_detail_checkpoint drops a crash-truncated final line, fails closed on corrupt middle line,
    #    and ignores legacy/non-ok entries.
    cp = tmp_path / "details.jsonl"
    cutover._append_detail_checkpoint(cp, {"key": ["119-hamdt-1"], "status": "ok", "detail": {"number": "1"}})
    cutover._append_detail_checkpoint(cp, {"key": ["119-hamdt-2"], "status": "refused_5xx", "refusal_key": "119:hamdt:2"})
    with cp.open("a", encoding="utf-8") as fh:
        fh.write('{"key": ["119-hamdt-3"], "status": "ok", "det')  # simulated power-loss truncated final line
    loaded = cutover._load_detail_checkpoint(cp)
    assert set(loaded) == {("119-hamdt-1",)}, "Truncated final line dropped & refused_5xx entry ignored"

    corrupt_mid = tmp_path / "corrupt_mid.jsonl"
    corrupt_mid.write_text('{"bad json\n{"key": ["119-hamdt-1"], "status": "ok", "detail": {}}\n', encoding="utf-8")
    with pytest.raises(ValueError, match="Malformed non-final line"):
        cutover._load_detail_checkpoint(corrupt_mid)

    # B. Multi-batch details.jsonl resume (live_details_resumed_from_checkpoint == 1) + 500 outage does NOT poison checkpoint.
    fake_r2 = _FakeR2Objects()
    a1 = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z", amdt_type="HAMDT")
    d1 = _amendment_detail_item(119, 1, sponsor="H1", bill=(119, "HR", "1"), amdt_type="HAMDT")
    a2 = _amendment_list_item(119, 2, "2026-09-02T00:00:00Z", amdt_type="HAMDT")
    d2 = _amendment_detail_item(119, 2, sponsor="H2", bill=(119, "HR", "2"), amdt_type="HAMDT")
    live_bytes = _pre_revision_amendments_bytes(
        [shape_amendment({**a1, **d1}), shape_amendment({**a2, **d2})],
        checked_through={"119": "2026-12-02"},
    )
    gen = fake_r2.add_generation("amendments", parquet_bytes=live_bytes, hop_tag="seed")
    fake_r2.set_index({"amendments": gen})

    out_dir = tmp_path / "resume_batch"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)
    reader_b1 = _StubLiveReader(
        list_by_path={"amendment/119": [a1, a2]},
        details_by_path={"amendment/119/hamdt/2": d2, "amendment/119/hamdt/1": d1},
    )
    with pytest.raises(cutover.CutoverIncompleteError):
        cutover.rebuild_family("amendments", output_dir=out_dir, store=store, reader=reader_b1, max_live_details=1)
    assert reader_b1.detail_calls == ["amendment/119/hamdt/2"]

    # Second attempt fails on remaining item with 500 -> must fail closed AND NOT write refused_5xx into details.jsonl!
    reader_outage = _StubLiveReader(
        list_by_path={"amendment/119": [a1, a2]},
        fail_status_by_suffix={"119/hamdt/1": 500},
    )
    with pytest.raises(RetryableHTTPStatusError):
        cutover.rebuild_family("amendments", output_dir=out_dir, store=store, reader=reader_outage)
    assert reader_outage.detail_calls == ["amendment/119/hamdt/1"]
    # Retrying with same outage STILL fails closed (no bypass via cached refused_5xx!).
    with pytest.raises(RetryableHTTPStatusError):
        cutover.rebuild_family("amendments", output_dir=out_dir, store=store, reader=reader_outage)

    # Now Congress.gov heals -> resumes item 2 from details.jsonl and fetches ONLY item 1!
    reader_b2 = _StubLiveReader(
        list_by_path={"amendment/119": [a1, a2]},
        details_by_path={"amendment/119/hamdt/1": d1},
    )
    res = cutover.rebuild_family("amendments", output_dir=out_dir, store=store, reader=reader_b2)
    assert reader_b2.detail_calls == ["amendment/119/hamdt/1"]
    assert res["gap_fill"]["live_details_resumed_from_checkpoint"] == 1
    assert res["gap_fill"]["live_details_fetched"] == 1

    # C. WARNING 4(c): MAX_DETAIL_REFUSALS_PER_RUN (25) circuit breaker + credential scrubbing in fill_live_gaps.
    cap = cutover.MAX_DETAIL_REFUSALS_PER_RUN
    items_cap = [_amendment_list_item(112, 999, "2020-12-02T00:00:00Z")] + [
        _amendment_list_item(112, 100 + i, "2020-12-01T00:00:00Z") for i in range(cap)
    ]
    d999 = _amendment_detail_item(112, 999, sponsor="S999", bill=(112, "S", "9"))
    live_cap_path = tmp_path / "live_cap.parquet"
    live_cap_path.write_bytes(
        _pre_revision_amendments_bytes(
            [shape_amendment({**items_cap[0], **d999}), *[shape_amendment(it) for it in items_cap[1:]]],
            checked_through={"112": "2026-12-02"},
        )
    )
    replay_ok = cutover.ReplayState(family="amendments")
    from spicy_regs.congress_revisions import list_record_sha256, validate_revision_instant

    for it in items_cap:
        k = (cutover._amendment_id(it),)
        dt = validate_revision_instant(it["updateDate"], field="list_update_date", table="amendments")
        dig = list_record_sha256("amendments", it)
        cutover._register_list_observation(replay_ok, k, dt, dig, it)
        cutover._record_revision(replay_ok, k, cutover._shape_family_row("amendments", it, list_digest=dig))
    plan_ok = cutover.plan_live_gaps("amendments", replay_ok, live_cap_path, today=date(2026, 12, 2))
    reader_cap_ok = _StubLiveReader(
        details_by_path={"amendment/112/samdt/999": d999},
        fail_status_by_suffix={f"112/samdt/{100 + i}": 500 for i in range(cap)},
    )
    from spicy_regs.source_evidence import CaptureEvidence

    ev_cap = CaptureEvidence(tmp_path / "ev_cap", "amendments", archive_root=tmp_path / "raw_cap")
    ev_cap.credential = "SECRET_KEY_123"
    fill_ok = cutover.fill_live_gaps(
        "amendments",
        replay_ok,
        plan_ok,
        store,
        live_cap_path,
        checkpoint_dir=tmp_path / "cp_cap_ok",
        reader=reader_cap_ok,
        evidence=ev_cap,
        today=date(2026, 12, 2),
    )
    assert len(fill_ok.live_details_refused_5xx) == cap
    ev_cap.finish()
    journal_text = (ev_cap.artifact_dir / "journal.jsonl").read_text(encoding="utf-8")
    assert "SECRET_KEY_123" not in journal_text, "API credential must be scrubbed from refusal journal events"

    # Cap + 1 (26) fails closed immediately!
    items_over = items_cap + [_amendment_list_item(112, 100 + cap, "2020-12-01T00:00:00Z")]
    live_over_path = tmp_path / "live_over.parquet"
    live_over_path.write_bytes(
        _pre_revision_amendments_bytes(
            [shape_amendment({**items_over[0], **d999}), *[shape_amendment(it) for it in items_over[1:]]],
            checked_through={"112": "2026-12-02"},
        )
    )
    replay_over = cutover.ReplayState(family="amendments")
    for it in items_over:
        k = (cutover._amendment_id(it),)
        dt = validate_revision_instant(it["updateDate"], field="list_update_date", table="amendments")
        dig = list_record_sha256("amendments", it)
        cutover._register_list_observation(replay_over, k, dt, dig, it)
        cutover._record_revision(replay_over, k, cutover._shape_family_row("amendments", it, list_digest=dig))
    plan_over = cutover.plan_live_gaps("amendments", replay_over, live_over_path, today=date(2026, 12, 2))
    reader_cap_fail = _StubLiveReader(
        details_by_path={"amendment/112/samdt/999": d999},
        fail_status_by_suffix={f"112/samdt/{100 + i}": 500 for i in range(cap + 1)},
    )
    with pytest.raises(RetryableHTTPStatusError):
        cutover.fill_live_gaps(
            "amendments",
            replay_over,
            plan_over,
            store,
            live_over_path,
            checkpoint_dir=tmp_path / "cp_cap_fail",
            reader=reader_cap_fail,
            today=date(2026, 12, 2),
        )


def test_nominations_treaties_cutover_evidence_inheritance_and_field_parity_regressions(tmp_path: Path) -> None:
    """Covers WARNING 2 (congress-index-selection -> 0 follow-up re-reads) and WARNING 4(d) + NIT 6 (field regressions)."""
    from spicy_regs.congress_revisions import list_record_sha256
    from spicy_regs.congress_subjects import map_record, subject_schema
    from spicy_regs.congress_tables import as_builder_input
    from spicy_regs.transforms.build_congress_index import (
        INDEX_SPECS,
        _held_revision_rows,
        _unevidenced,
        build_nominations,
        build_treaties,
    )

    # 1. Cutover CaptureEvidence for treaties emits congress-index-selection with unevidenced=[] & current shape_version;
    #    follow-up build_treaties inheriting that journal makes ZERO detail API calls!
    fixtures = Path(__file__).parent / "fixtures" / "congress_index"
    t_list_doc = json.loads((fixtures / "treaty-119.json").read_text())
    t1_list = next(t for t in t_list_doc["treaties"] if str(t["number"]) == "1")
    t1_detail_doc = json.loads((fixtures / "treaty-119-1.json").read_text())

    fake_r2 = _FakeR2Objects()
    se = fake_r2.add_source_evidence(
        "treaties",
        [
            ("https://api.congress.gov/v3/treaty/119?format=json&limit=250", {"treaties": [t1_list]}),
            ("https://api.congress.gov/v3/treaty/119/1?format=json&limit=1", t1_detail_doc),
        ],
    )
    pre_fields = [
        (f.name, f.type)
        for f in subject_schema("treaties")
        if f.name not in ("source_revision_sha256", "list_update_date", "detail_update_date")
    ]
    shaped_t1 = shape_treaty(t1_list, t1_detail_doc["treaty"][0])
    mapped_t1 = map_record(
        "treaties",
        {
            **shaped_t1,
            "source_revision_sha256": "sha256:" + "0" * 64,
            "list_update_date": t1_list["updateDate"],
            "detail_update_date": None,
        },
    ).subject
    assert mapped_t1 is not None
    live_t1_row = {k: v for k, v in mapped_t1.items() if k not in ("source_revision_sha256", "list_update_date", "detail_update_date")}
    live_t_bytes = _write_pre_revision_parquet([live_t1_row], pre_fields)
    gen_t = fake_r2.add_generation("treaties", source_evidence=se, parquet_bytes=live_t_bytes)
    fake_r2.set_index({"treaties": gen_t})

    t_out_dir = tmp_path / "treaty_followup"
    t_res = cutover.rebuild_family(
        "treaties",
        output_dir=t_out_dir,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=t_out_dir / "_cache", fetch=fake_r2.fetch),
    )
    t_staged = json.loads(Path(t_res["staged_manifest"]).read_text())
    t_journal = [
        json.loads(ln)
        for ln in (Path(t_staged["evidence_dir"]) / "journal.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    sel_events = [e for e in t_journal if e.get("event") == "congress-index-selection" and e.get("table") == "treaties"]
    assert len(sel_events) == 1
    assert sel_events[0]["unevidenced"] == []
    assert sel_events[0]["shape_version"] == INDEX_SPECS["treaties"].shape_version

    # Follow-up build_treaties inheriting the cutover selection makes ZERO detail API calls!
    class _InheritingEvidence:
        def __init__(self, selection: dict[str, Any]) -> None:
            self._selection = selection
            self.events: list[tuple[str, dict[str, Any]]] = []

        def inherited_event(self, event: str, **match: Any) -> dict[str, Any] | None:
            if event == "congress-index-selection" and all(self._selection.get(k) == v for k, v in match.items()):
                return self._selection
            return None

        def event(self, name: str, **fields: Any) -> None:
            self.events.append((name, fields))

        def refusal(self, *_args: Any, **_kwargs: Any) -> None:
            pass

    t_next_dir = tmp_path / "treaty_next_run"
    t_next_dir.mkdir()
    as_builder_input("treaties", [Path(t_res["output_parquet"])], prior_scratch_path(t_next_dir, "treaties"))
    held_t, _ = _held_revision_rows(prior_scratch_path(t_next_dir, "treaties"), INDEX_SPECS["treaties"])
    inh_t: Any = _InheritingEvidence(sel_events[0])
    assert _unevidenced(held_t, INDEX_SPECS["treaties"], inh_t) == set()
    t_reader = _StubLiveReader(list_by_path={"treaty/119": [t1_list]})
    build_treaties(
        t_next_dir,
        reader=t_reader,  # type: ignore[arg-type]
        congresses=[119],
        max_details=10,
        download_prior=no_download,
        evidence=inh_t,
    )
    assert t_reader.detail_calls == [], "Inherited cutover selection must avoid re-fetching all held treaty details"

    # 2. Same follow-up inheritance proof for nominations + parity failure on committees_json/hearings_json regression!
    pn10 = {
        "citation": "PN10",
        "congress": 119,
        "number": 10,
        "partNumber": "00",
        "description": "Nominee",
        "organization": "State",
        "receivedDate": "2025-01-20",
        "nominationType": {"isCivilian": True, "isMilitary": False},
        "latestAction": {"actionDate": "2025-02-01", "text": "Referred"},
        "updateDate": "2025-02-01T10:00:00Z",
        "url": "https://api.congress.gov/v3/nomination/119/10?format=json",
    }
    fake_nom = _FakeR2Objects()
    se_n = fake_nom.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/119?format=json&limit=250", {"nominations": [pn10]}),
            ("https://api.congress.gov/v3/nomination/119/10?format=json&limit=1", {"nomination": pn10}),
            ("https://api.congress.gov/v3/nomination/119/10/committees?format=json&limit=250", {"committees": [{"systemCode": "ssfr00"}]}),
            ("https://api.congress.gov/v3/nomination/119/10/hearings?format=json&limit=250", {"hearings": []}),
        ],
    )
    shaped_n = shape_nomination(pn10, {**pn10, "committee_records": [{"systemCode": "ssfr00"}], "hearing_records": []})
    nom_pre_cols = [
        ("nomination_id", pa.string()),
        ("citation", pa.string()),
        ("congress", pa.string()),
        ("number", pa.string()),
        ("part_number", pa.string()),
        ("description", pa.string()),
        ("organization", pa.string()),
        ("received_date", pa.string()),
        ("is_civilian", pa.bool_()),
        ("is_military", pa.bool_()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("update_date", pa.string()),
        ("committees_json", pa.string()),
        ("hearings_json", pa.string()),
    ]
    live_n_bytes = _write_pre_revision_parquet([{**shaped_n, "is_civilian": True, "is_military": False}], nom_pre_cols)
    gen_n = fake_nom.add_generation("nominations", source_evidence=se_n, parquet_bytes=live_n_bytes)
    fake_nom.set_index({"nominations": gen_n})

    n_out_dir = tmp_path / "nom_followup"
    n_res = cutover.rebuild_family(
        "nominations",
        output_dir=n_out_dir,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=n_out_dir / "_cache", fetch=fake_nom.fetch),
    )
    n_staged = json.loads(Path(n_res["staged_manifest"]).read_text())
    n_journal = [
        json.loads(ln)
        for ln in (Path(n_staged["evidence_dir"]) / "journal.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    n_sel = [e for e in n_journal if e.get("event") == "congress-index-selection" and e.get("table") == "nominations"]
    assert len(n_sel) == 1 and n_sel[0]["unevidenced"] == [] and n_sel[0]["shape_version"] == INDEX_SPECS["nominations"].shape_version

    n_next_dir = tmp_path / "nom_next_run"
    n_next_dir.mkdir()
    as_builder_input("nominations", [Path(n_res["output_parquet"])], prior_scratch_path(n_next_dir, "nominations"))
    n_reader = _StubLiveReader(list_by_path={"nomination/119": [pn10]})
    build_nominations(
        n_next_dir,
        reader=n_reader,  # type: ignore[arg-type]
        congresses=[119],
        max_details=10,
        download_prior=no_download,
        evidence=_InheritingEvidence(n_sel[0]),  # type: ignore[arg-type]
    )
    assert n_reader.detail_calls == [], "Inherited cutover selection must avoid re-fetching all held nomination details"

    # 3. Per-key field parity regression checks for nominations (committees_json), treaties (package_id), amendments (sponsor).
    live_n_path = Path(n_staged["live_parquet"])
    bad_nom_row = cutover._shape_family_row(
        "nominations", pn10, list_digest=list_record_sha256("nominations", pn10), detail_record=pn10
    )
    bad_nom_path = cutover._write_rebuilt_public_parquet("nominations", [bad_nom_row], tmp_path / "bad_nom")
    with pytest.raises(cutover.CutoverParityError, match="regressed in detail/relationship fields"):
        cutover.verify_cutover_parity("nominations", bad_nom_path, live_n_path)

    live_t_path = Path(t_staged["live_parquet"])
    t1_no_pkg = cutover._shape_family_row(
        "treaties",
        t1_list,
        list_digest=list_record_sha256("treaties", t1_list),
        detail_record={**t1_detail_doc["treaty"][0], "titles": []},
    )
    t1_no_pkg["package_id"] = None
    bad_t_path = cutover._write_rebuilt_public_parquet("treaties", [t1_no_pkg], tmp_path / "bad_treaty")
    with pytest.raises(cutover.CutoverParityError, match="regressed in detail/package_id"):
        cutover.verify_cutover_parity("treaties", bad_t_path, live_t_path)

    a_sp = _amendment_list_item(112, 50, "2020-12-01T00:00:00Z")
    d_sp = _amendment_detail_item(112, 50, sponsor="S050", bill=(112, "S", "5"))
    live_sp_path = tmp_path / "live_sp.parquet"
    live_sp_path.write_bytes(
        _pre_revision_amendments_bytes([shape_amendment({**a_sp, **d_sp})], checked_through={"112": "2026-12-02"})
    )
    d_no_sp = {k: v for k, v in d_sp.items() if k != "sponsors"}
    bad_sp_row = cutover._shape_family_row(
        "amendments", a_sp, list_digest=list_record_sha256("amendments", a_sp), detail_record=d_no_sp
    )
    bad_sp_path = cutover._write_rebuilt_public_parquet(
        "amendments", [bad_sp_row], tmp_path / "bad_sp", checked_through={"112": date(2026, 12, 2)}
    )
    with pytest.raises(cutover.CutoverParityError, match="regressed non-null sponsor_bioguide_id"):
        cutover.verify_cutover_parity("amendments", bad_sp_path, live_sp_path)


def test_discovery_a_frozen_list_replay_and_gap_fill_and_discovery_b_stub_coalescing(tmp_path: Path) -> None:
    """Covers Discovery A (6890 same-hop frozen list+detail, 6888 list-only frozen refresh + fail-closed unchanged detail, non-latestAction fail-closed) and Discovery B (+1s stub coalescing)."""
    frozen_ts = "2026-11-12T16:45:47Z"
    # 6890: Hop 1 list+detail (Nov 12), Hop 2 frozen list (new latestAction) + newer detail (Nov 17), Hop 3 list-only repeat (Nov 17).
    a6890_l1 = _amendment_list_item(119, 6890, frozen_ts, purpose="P6890", action_date="2026-11-11", action_text="Considered by Senate.")
    a6890_d1 = _amendment_detail_item(119, 6890, sponsor="S6890", bill=(119, "S", "10"), update_date="2026-11-12T16:45:48Z")
    a6890_l2 = _amendment_list_item(119, 6890, frozen_ts, purpose="P6890", action_date="2026-11-16", action_text="SA 6890 fell when SA 6889 fell.")
    a6890_d2 = {
        **_amendment_detail_item(119, 6890, sponsor="S6890", bill=(119, "S", "10"), update_date="2026-11-17T12:08:48Z"),
        "latestAction": {"actionDate": "2026-11-16", "text": "SA 6890 fell when SA 6889 fell."},
    }

    # 6888: Hop 1 list+detail (Nov 12), Hop 2 frozen list ONLY (new latestAction, no detail in R2!) -> queued in frozen_list_refresh.
    a6888_l1 = _amendment_list_item(119, 6888, frozen_ts, purpose="P6888", action_date="2026-11-11", action_text="Considered by Senate.")
    a6888_d1 = _amendment_detail_item(119, 6888, sponsor="S6888", bill=(119, "S", "10"), update_date="2026-11-12T16:45:48Z")
    a6888_l2 = _amendment_list_item(119, 6888, frozen_ts, purpose="P6888", action_date="2026-11-16", action_text="SA 6888 fell.")
    a6888_d2 = {
        **_amendment_detail_item(119, 6888, sponsor="S6888", bill=(119, "S", "10"), update_date="2026-11-17T00:24:57Z"),
        "latestAction": {"actionDate": "2026-11-16", "text": "SA 6888 fell."},
    }

    # 100 (Discovery B): Hop 1 list-only stub at T, Hop 2 detail-only at T+1s -> MUST coalesce to 1 revision (NOT multi-revision!).
    a100_l = _amendment_list_item(112, 100, "2025-05-13T11:06:21Z", purpose="Stub test")
    a100_d = _amendment_detail_item(112, 100, sponsor="S100", bill=(112, "S", "1"), update_date="2025-05-13T11:06:22Z")

    fake_r2 = _FakeR2Objects()
    se1 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a6890_l1, a6888_l1]}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6890?format=json", {"amendment": a6890_d1}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6888?format=json", {"amendment": a6888_d1}),
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a100_l]}),
        ],
    )
    g1 = fake_r2.add_generation("amendments", source_evidence=se1)

    se2 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a6890_l2, a6888_l2]}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6890?format=json", {"amendment": a6890_d2}),
            ("https://api.congress.gov/v3/amendment/112/samdt/100?format=json", {"amendment": a100_d}),
        ],
    )
    g2 = fake_r2.add_generation("amendments", source_evidence=se2, prior=g1)

    se3 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a6890_l2]}),
        ],
    )
    live_bytes = _pre_revision_amendments_bytes(
        [
            shape_amendment({**a6890_l2, **a6890_d2}),
            shape_amendment({**a6888_l1, **a6888_d1}),
            shape_amendment({**a100_l, **a100_d}),
        ],
        checked_through={"112": "2026-12-02", "119": "2026-12-02"},
    )
    g3 = fake_r2.add_generation("amendments", source_evidence=se3, prior=g2, parquet_bytes=live_bytes)
    fake_r2.set_index({"amendments": g3})

    # 1. Dry-run verifies 0 conflicts, 1 multi-revision key (6890 only, NOT 100!), and 6888 queued in frozen_list_refresh.
    out_dry = tmp_path / "dry"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dry / "_cache", fetch=fake_r2.fetch)
    dry_report = cutover.rebuild_family("amendments", output_dir=out_dry, store=store, dry_run=True)
    gp = dry_report["gap_plan"]
    assert gp["multi_revision_key_count"] == 1, "Only 6890 should be multi-revision; 100's +1s stub must coalesce"
    assert gp["replayed_current_count"] == 3
    assert gp["replayed_revision_count"] == 4  # 2 for 6890, 1 for 6888, 1 for 100 (stub coalesced!)
    assert gp["frozen_list_refresh_key_count"] == 1
    assert gp["frozen_list_refresh_keys"] == ["119-samdt-6888"]
    assert gp["detail_gap_key_count"] == 1

    # 2. Live gap-fill where 6888 detail advances to Nov 17 succeeds and writes both revisions for 6888 & 6890 + 1 for 100!
    out_full = tmp_path / "full"
    live_reader = _StubLiveReader(details_by_path={"amendment/119/samdt/6888": a6888_d2})
    full_report = cutover.rebuild_family(
        "amendments",
        output_dir=out_full,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_full / "_cache", fetch=fake_r2.fetch),
        reader=live_reader,
    )
    assert live_reader.detail_calls == ["amendment/119/samdt/6888"]
    assert full_report["parity"]["total_rows"] == 5  # 2 for 6890, 2 for 6888, 1 for 100
    assert full_report["parity"]["multi_revision_keys"] == 2
    out_rows = pq.read_table(out_full / "amendments.parquet").to_pylist()
    assert sorted(r["update_date"] for r in out_rows if r["amendment_id"] == "119-samdt-6888") == [
        "2026-11-12T16:45:48Z",
        "2026-11-17T00:24:57Z",
    ]
    assert [r["update_date"] for r in out_rows if r["amendment_id"] == "112-samdt-100"] == ["2025-05-13T11:06:22Z"]

    # 3. Fail-closed when frozen-list refresh /detail does NOT advance updateDate!
    out_unchanged = tmp_path / "unchanged"
    bad_reader = _StubLiveReader(details_by_path={"amendment/119/samdt/6888": a6888_d1})
    with pytest.raises(cutover.CutoverConflictError, match="did not advance update_date"):
        cutover.rebuild_family(
            "amendments",
            output_dir=out_unchanged,
            store=cutover.R2ArtifactStore(
                base_url="https://r2.test", cache_dir=out_unchanged / "_cache", fetch=fake_r2.fetch
            ),
            reader=bad_reader,
        )

    # 4. Fail-closed when non-latestAction field (purpose) mutates silently at frozen list.updateDate!
    bad_r2 = _FakeR2Objects()
    se_ok = bad_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a6888_l1]}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6888?format=json", {"amendment": a6888_d1}),
        ],
    )
    bg1 = bad_r2.add_generation("amendments", source_evidence=se_ok)
    a6888_mut = _amendment_list_item(119, 6888, frozen_ts, purpose="SILENTLY MUTATED", action_date="2026-11-16", action_text="SA 6888 fell.")
    se_bad = bad_r2.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a6888_mut]})],
    )
    bg2 = bad_r2.add_generation("amendments", source_evidence=se_bad, prior=bg1, parquet_bytes=live_bytes)
    bad_r2.set_index({"amendments": bg2})
    bad_store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "bad_mut_cache", fetch=bad_r2.fetch)
    bad_lineage = cutover.walk_retained_lineage(bad_store, bad_store.get_index(), "amendments")
    with pytest.raises(cutover.CutoverConflictError, match="conflicting same-date"):
        cutover.replay_retained_captures(bad_store, bad_lineage)


def test_findings_1_2_4_7_cutover_frozen_clearing_exact_digest_orphan_detail_only_and_followup(
    tmp_path: Path,
) -> None:
    """Covers Finding 1 (frozen_list_refresh cleared on newer list_dt in replay & live walk), Finding 2 (mismatched list_digest stub preserved), Finding 4 (Hop 3 idempotent Rev 1 preserves frozen_list_refresh & Hop 4 detail-only pairs cleanly), and Finding 7 (unlisted split-parent nomination resolved honestly from orphan_details + follow-up build_nominations)."""
    from spicy_regs.congress_revisions import list_record_sha256, revision_sha256
    from spicy_regs.congress_tables import as_builder_input
    from spicy_regs.transforms.build_congress_index import build_nominations

    frozen_ts = "2026-11-12T16:45:47Z"
    a_l1 = _amendment_list_item(119, 6888, frozen_ts, purpose="P6888", action_date="2026-11-11", action_text="Considered")
    a_d1 = _amendment_detail_item(119, 6888, sponsor="S6888", bill=(119, "S", "10"), update_date="2026-11-12T16:45:48Z")
    a_l2 = _amendment_list_item(119, 6888, frozen_ts, purpose="P6888", action_date="2026-11-16", action_text="SA 6888 fell.")
    a_d2 = {
        **_amendment_detail_item(119, 6888, sponsor="S6888", bill=(119, "S", "10"), update_date="2026-11-17T00:24:57Z"),
        "latestAction": {"actionDate": "2026-11-16", "text": "SA 6888 fell."},
    }

    # --- Finding 4: Hop 2 frozen_list_refresh survives Hop 3 idempotent (list1, detail1) AND pairs cleanly with Hop 4 detail-only detail2 ---
    r2_f4 = _FakeR2Objects()
    se1 = r2_f4.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a_l1]}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6888?format=json", {"amendment": a_d1}),
        ],
    )
    g1 = r2_f4.add_generation("amendments", source_evidence=se1)
    se2 = r2_f4.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a_l2]})],
    )
    g2 = r2_f4.add_generation("amendments", source_evidence=se2, prior=g1)
    se3 = r2_f4.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a_l1]}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6888?format=json", {"amendment": a_d1}),
        ],
    )
    live_f4_bytes = _pre_revision_amendments_bytes(
        [shape_amendment({**a_l1, **a_d1})],
        checked_through={"119": "2026-12-02"},
    )
    g3 = r2_f4.add_generation("amendments", source_evidence=se3, prior=g2, parquet_bytes=live_f4_bytes)
    r2_f4.set_index({"amendments": g3})
    st_f4 = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "f4_c1", fetch=r2_f4.fetch)
    rep_g3 = cutover.replay_retained_captures(st_f4, cutover.walk_retained_lineage(st_f4, st_f4.get_index(), "amendments"))
    assert ("119-samdt-6888",) in rep_g3.frozen_list_refresh, "Idempotent Hop 3 Rev 1 must NOT discard Hop 2 frozen_list_refresh"

    se4 = r2_f4.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/119/samdt/6888?format=json", {"amendment": a_d2})],
    )
    g4 = r2_f4.add_generation("amendments", source_evidence=se4, prior=g3, parquet_bytes=live_f4_bytes)
    r2_f4.set_index({"amendments": g4})
    st_f4b = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "f4_c2", fetch=r2_f4.fetch)
    rep_g4 = cutover.replay_retained_captures(st_f4b, cutover.walk_retained_lineage(st_f4b, st_f4b.get_index(), "amendments"))
    assert ("119-samdt-6888",) not in rep_g4.frozen_list_refresh
    assert sorted(r["update_date"] for r in rep_g4.all_rows()) == ["2026-11-12T16:45:48Z", "2026-11-17T00:24:57Z"]
    rev2_row = next(r for r in rep_g4.all_rows() if r["update_date"] == "2026-11-17T00:24:57Z")
    assert rev2_row["source_revision_sha256"] == revision_sha256(
        "amendments", list_sha256=list_record_sha256("amendments", a_l2), detail_record=a_d2
    ), "Hop 4 detail-only must pair with Hop 2 frozen_list_refresh list2, not stale list1"

    # --- Finding 1: stale live_dt > replayed_dt triggers Congress 119 live list walk (both still-frozen AND unfrozen T_new > frozen_ts!) ---
    live_stale_bytes = _pre_revision_amendments_bytes(
        [shape_amendment({**a_l2, **a_d2})],
        checked_through={"119": "2026-12-02"},
    )
    # Use Hop 1 -> Hop 2 where live R2 has 2026-11-17T00:24:57Z (> replayed 2026-11-12T16:45:48Z) so live_dt > replayed_dt!
    r2_f1 = _FakeR2Objects()
    f1_se1 = r2_f1.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a_l1]}),
            ("https://api.congress.gov/v3/amendment/119/samdt/6888?format=json", {"amendment": a_d1}),
        ],
    )
    f1_g1 = r2_f1.add_generation("amendments", source_evidence=f1_se1)
    f1_se2 = r2_f1.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [a_l2]})],
    )
    f1_g2 = r2_f1.add_generation("amendments", source_evidence=f1_se2, prior=f1_g1, parquet_bytes=live_stale_bytes)
    r2_f1.set_index({"amendments": f1_g2})

    # 1a. Live Congress 119 list is STILL frozen -> keeps frozen_list_refresh armed & resolves via a_d2.
    out_f1a = tmp_path / "f1_still_frozen"
    rdr_f1a = _StubLiveReader(
        list_by_path={"amendment/119": [a_l2]},
        details_by_path={"amendment/119/samdt/6888": a_d2},
    )
    rep_f1a = cutover.rebuild_family(
        "amendments",
        output_dir=out_f1a,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_f1a / "_cache", fetch=r2_f1.fetch),
        reader=rdr_f1a,
    )
    assert rep_f1a["gap_fill"]["live_list_congresses_walked"] == [119]
    assert rep_f1a["parity"]["total_rows"] == 2

    # 1b. Live Congress 119 list UNFROZE to T_new > frozen_ts -> clears frozen_list_refresh & pairs detail with T_new!
    a_l3_unfrozen = _amendment_list_item(
        119, 6888, "2026-11-18T10:00:00Z", purpose="P6888", action_date="2026-11-18", action_text="Unfrozen action"
    )
    a_d3_unfrozen = {
        **_amendment_detail_item(119, 6888, sponsor="S6888", bill=(119, "S", "10"), update_date="2026-11-18T10:00:01Z"),
        "latestAction": {"actionDate": "2026-11-18", "text": "Unfrozen action"},
    }
    out_f1b = tmp_path / "f1_unfrozen"
    rdr_f1b = _StubLiveReader(
        list_by_path={"amendment/119": [a_l3_unfrozen]},
        details_by_path={"amendment/119/samdt/6888": a_d3_unfrozen},
    )
    rep_f1b = cutover.rebuild_family(
        "amendments",
        output_dir=out_f1b,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_f1b / "_cache", fetch=r2_f1.fetch),
        reader=rdr_f1b,
    )
    assert rep_f1b["gap_fill"]["live_list_congresses_walked"] == [119]
    rows_f1b = sorted(pq.read_table(out_f1b / "amendments.parquet").to_pylist(), key=lambda r: r["update_date"])
    assert [r["update_date"] for r in rows_f1b] == ["2026-11-12T16:45:48Z", "2026-11-18T10:00:01Z"]
    assert rows_f1b[1]["list_update_date"] == "2026-11-18T10:00:00Z"
    assert rows_f1b[1]["source_revision_sha256"] == revision_sha256(
        "amendments", list_sha256=list_record_sha256("amendments", a_l3_unfrozen), detail_record=a_d3_unfrozen
    )

    # --- Finding 2 (rebuild_congress_revisions.py): stub with mismatched list_digest is NOT coalesced ---
    st_f2 = cutover.ReplayState(family="amendments")
    stub_a = cutover._shape_family_row("amendments", a_l1, list_digest=list_record_sha256("amendments", a_l1))
    det_b = cutover._shape_family_row("amendments", a_l2, list_digest=list_record_sha256("amendments", a_l2), detail_record=a_d2)
    cutover._record_revision(st_f2, ("119-samdt-6888",), stub_a, list_record=a_l1, list_digest=list_record_sha256("amendments", a_l1))
    cutover._record_revision(st_f2, ("119-samdt-6888",), det_b, list_digest=list_record_sha256("amendments", a_l2))
    assert sorted(r["update_date"] for r in st_f2.all_rows()) == [frozen_ts, "2026-11-17T00:24:57Z"], (
        "Stub with mismatched list_digest must NOT be coalesced"
    )

    # --- Finding 7: Unlisted split-parent nomination PN1189 resolved honestly from retained orphan_detail + follow-up build_nominations ---
    pn_listed = {
        "citation": "PN1189-1",
        "congress": 119,
        "number": 1189,
        "partNumber": "01",
        "description": "Split child 1",
        "organization": "Army",
        "receivedDate": "2026-09-20",
        "nominationType": {"isMilitary": True},
        "latestAction": {"actionDate": "2026-09-24", "text": "Referred"},
        "updateDate": "2026-09-24T11:03:10Z",
        "url": "https://api.congress.gov/v3/nomination/119/1189-1?format=json",
    }
    pn_parent_detail = {
        "citation": "PN1189",
        "congress": 119,
        "number": 1189,
        "partNumber": "00",
        "description": "Split parent military nomination",
        "organization": "Army",
        "receivedDate": "2026-09-20",
        "nominationType": {"isMilitary": True},
        "latestAction": {"actionDate": "2026-09-24", "text": "Split into parts"},
        "updateDate": "2026-09-24T11:03:06Z",
    }
    r2_f7 = _FakeR2Objects()
    # Hop 1 retains detail + committees + hearings for unlisted PN1189 (no list record for PN1189!), plus normal PN1189-1.
    f7_se = r2_f7.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/119?format=json&limit=250", {"nominations": [pn_listed]}),
            ("https://api.congress.gov/v3/nomination/119/1189-1?format=json&limit=1", {"nomination": pn_listed}),
            ("https://api.congress.gov/v3/nomination/119/1189-1/committees?format=json&limit=250", {"committees": []}),
            ("https://api.congress.gov/v3/nomination/119/1189-1/hearings?format=json&limit=250", {"hearings": []}),
            ("https://api.congress.gov/v3/nomination/119/1189?format=json&limit=1", {"nomination": pn_parent_detail}),
            ("https://api.congress.gov/v3/nomination/119/1189/committees?format=json&limit=250", {"committees": [{"systemCode": "ssas00"}]}),
            ("https://api.congress.gov/v3/nomination/119/1189/hearings?format=json&limit=250", {"hearings": []}),
        ],
    )
    nom_pre_cols = [
        ("nomination_id", pa.string()),
        ("citation", pa.string()),
        ("congress", pa.string()),
        ("number", pa.string()),
        ("part_number", pa.string()),
        ("description", pa.string()),
        ("organization", pa.string()),
        ("received_date", pa.string()),
        ("is_civilian", pa.bool_()),
        ("is_military", pa.bool_()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("update_date", pa.string()),
        ("committees_json", pa.string()),
        ("hearings_json", pa.string()),
    ]
    sh_child = shape_nomination(pn_listed, {**pn_listed, "committee_records": [], "hearing_records": []})
    sh_parent = shape_nomination(
        pn_parent_detail,
        {**pn_parent_detail, "committee_records": [{"systemCode": "ssas00"}], "hearing_records": []},
    )
    live_f7_bytes = _write_pre_revision_parquet(
        [
            {**sh_child, "is_civilian": False, "is_military": True},
            {**sh_parent, "is_civilian": False, "is_military": True},
        ],
        nom_pre_cols,
    )
    f7_g = r2_f7.add_generation("nominations", source_evidence=f7_se, parquet_bytes=live_f7_bytes)
    r2_f7.set_index({"nominations": f7_g})

    out_f7 = tmp_path / "f7_split_parent"
    # Live Congress 119 list walk STILL omits PN1189 (unlisted after split!).
    rdr_f7 = _StubLiveReader(list_by_path={"nomination/119": [pn_listed]})
    rep_f7 = cutover.rebuild_family(
        "nominations",
        output_dir=out_f7,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_f7 / "_cache", fetch=r2_f7.fetch),
        reader=rdr_f7,
    )
    assert rep_f7["gap_fill"]["detail_only_retained_resolved"] == 1
    assert rep_f7["gap_fill"]["live_details_fetched"] == 0
    assert rdr_f7.detail_calls == []

    out_f7_rows = pq.read_table(out_f7 / "nominations.parquet").to_pylist()
    parent_out = next(r for r in out_f7_rows if r["citation"] == "PN1189")
    assert parent_out["list_update_date"] is None
    assert parent_out["detail_update_date"] == "2026-09-24T11:03:06Z"
    assert parent_out["update_date"] == "2026-09-24T11:03:06Z"
    assert parent_out["detail_read"] == "true"
    assert parent_out["source_revision_sha256"] == revision_sha256(
        "nominations",
        detail_record={**pn_parent_detail, "committee_records": [{"systemCode": "ssas00"}], "hearing_records": []},
    )

    # Verify cutover-detail-only-retained evidence event was journaled.
    f7_staged = json.loads(Path(rep_f7["staged_manifest"]).read_text())
    f7_journal = [
        json.loads(ln)
        for ln in (Path(f7_staged["evidence_dir"]) / "journal.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    det_only_events = [e for e in f7_journal if e.get("event") == "cutover-detail-only-retained"]
    assert len(det_only_events) == 1 and det_only_events[0]["logical_key"] == ["119", "PN1189"]

    # Verify the rebuilt nominations table survives a follow-up build_nominations run cleanly with ZERO detail calls!
    f7_next = tmp_path / "f7_next"
    f7_next.mkdir()
    as_builder_input("nominations", [out_f7 / "nominations.parquet"], prior_scratch_path(f7_next, "nominations"))
    f7_sel = next(e for e in f7_journal if e.get("event") == "congress-index-selection" and e.get("table") == "nominations")

    class _FollowupEv:
        def inherited_event(self, event: str, **match: Any) -> dict[str, Any] | None:
            return f7_sel if event == "congress-index-selection" and all(f7_sel.get(k) == v for k, v in match.items()) else None

        def event(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def refusal(self, *_args: Any, **_kwargs: Any) -> None:
            pass

    rdr_next: Any = _StubLiveReader(list_by_path={"nomination/119": [pn_listed]})
    followup_ev: Any = _FollowupEv()
    f7_next_out = build_nominations(
        f7_next,
        reader=rdr_next,
        congresses=[119],
        max_details=10,
        download_prior=no_download,
        evidence=followup_ev,
    )
    assert rdr_next.detail_calls == []
    assert {r["citation"] for r in pq.read_table(f7_next_out).to_pylist()} == {"PN1189", "PN1189-1"}

    # Truly vanished nomination without ANY retained orphan_detail STILL raises CutoverParityError!
    r2_vanished = _FakeR2Objects()
    v_se = r2_vanished.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/119?format=json&limit=250", {"nominations": [pn_listed]}),
            ("https://api.congress.gov/v3/nomination/119/1189-1?format=json&limit=1", {"nomination": pn_listed}),
            ("https://api.congress.gov/v3/nomination/119/1189-1/committees?format=json&limit=250", {"committees": []}),
            ("https://api.congress.gov/v3/nomination/119/1189-1/hearings?format=json&limit=250", {"hearings": []}),
        ],
    )
    v_g = r2_vanished.add_generation("nominations", source_evidence=v_se, parquet_bytes=live_f7_bytes)
    r2_vanished.set_index({"nominations": v_g})
    out_vanished = tmp_path / "f7_vanished"
    with pytest.raises(cutover.CutoverParityError, match="absent from retained source-evidence"):
        cutover.rebuild_family(
            "nominations",
            output_dir=out_vanished,
            store=cutover.R2ArtifactStore(
                base_url="https://r2.test", cache_dir=out_vanished / "_cache", fetch=r2_vanished.fetch
            ),
            reader=_StubLiveReader(list_by_path={"nomination/119": [pn_listed]}),
        )


def test_nominations_companion_detail_reads_carried_forward_and_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live nominations family membership includes nominations_detail_reads.parquet; cutover preserves it."""
    from spicy_regs.navigation_read_outcomes import POLICIES as NAV_POLICIES
    from tests.generation_fakes import Store

    pn = {
        "congress": 119,
        "citation": "PN77",
        "number": "77",
        "partNumber": "00",
        "organization": "Treasury",
        "receivedDate": "2026-09-01",
        "updateDate": "2026-09-20T12:00:00Z",
        "latestAction": {"actionDate": "2026-09-19", "text": "Confirmed."},
        "nominationType": {"isCivilian": True},
        "url": "https://api.congress.gov/v3/nomination/119/77?format=json",
    }
    pn_row = {
        "nomination_id": "119-pn-77",
        "congress": "119",
        "citation": "PN77",
        "number": "77",
        "part_number": "00",
        "organization": "Treasury",
        "received_date": "2026-09-01",
        "update_date": "2026-09-20T12:00:00Z",
        "latest_action_date": "2026-09-19",
        "latest_action_text": "Confirmed.",
        "is_civilian": True,
        "is_military": False,
        "committees_json": "[]",
        "hearings_json": "[]",
    }
    nom_pre_cols = [
        ("nomination_id", pa.string()),
        ("citation", pa.string()),
        ("congress", pa.string()),
        ("number", pa.string()),
        ("part_number", pa.string()),
        ("description", pa.string()),
        ("organization", pa.string()),
        ("received_date", pa.string()),
        ("is_civilian", pa.bool_()),
        ("is_military", pa.bool_()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("update_date", pa.string()),
        ("committees_json", pa.string()),
        ("hearings_json", pa.string()),
    ]
    live_nom_bytes = _write_pre_revision_parquet([pn_row], nom_pre_cols)
    dr_schema = NAV_POLICIES["nominations_detail_reads"].subject_schema
    dr_sink = pa.BufferOutputStream()
    pq.write_table(
        pa.Table.from_pylist([], schema=dr_schema),
        dr_sink,
        compression="zstd",
    )
    dr_bytes = dr_sink.getvalue().to_pybytes()

    fake_r2 = _FakeR2Objects()
    se = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/119?format=json&limit=250", {"nominations": [pn]}),
            ("https://api.congress.gov/v3/nomination/119/77?format=json&limit=1", {"nomination": pn}),
            ("https://api.congress.gov/v3/nomination/119/77/committees?format=json&limit=250", {"committees": []}),
            ("https://api.congress.gov/v3/nomination/119/77/hearings?format=json&limit=250", {"hearings": []}),
        ],
    )
    gen = fake_r2.add_generation(
        "nominations",
        source_evidence=se,
        parquet_bytes=live_nom_bytes,
        extra_tables={"nominations_detail_reads.parquet": dr_bytes},
    )
    idx = fake_r2.set_index({"nominations": gen})

    out_dir = tmp_path / "nom_companion"
    report = cutover.rebuild_family(
        "nominations",
        output_dir=out_dir,
        store=cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch),
        reader=_StubLiveReader(),
    )
    assert report["parity"]["rebuilt_logical_keys"] == 1
    assert (out_dir / "nominations_detail_reads.parquet").read_bytes() == dr_bytes

    r2_store = Store()
    r2_store.put_object(Bucket="test-bucket", Key=publication.INDEX_V2_KEY, Body=json.dumps(idx).encode("utf-8"))
    r2_store.put_object(
        Bucket="test-bucket",
        Key=f"{gen['prefix']}/nominations_detail_reads.parquet",
        Body=dr_bytes,
    )
    monkeypatch.setattr(cutover.r2, "require_credentials", lambda _op: None)
    monkeypatch.setattr(cutover.r2, "get_r2_client", lambda: r2_store)
    monkeypatch.setenv("R2_BUCKET_NAME", "test-bucket")
    monkeypatch.setattr("spicy_regs.sources.cloudflare.purge_urls", lambda _urls: None)

    pub_res = cutover.publish_staged_family("nominations", output_dir=out_dir)
    published_idx = json.loads(r2_store.objects[publication.INDEX_V2_KEY])
    assert set(published_idx["families"]["nominations"]["tables"]) == {
        "nominations.parquet",
        "nominations_detail_reads.parquet",
    }
    assert published_idx["families"]["nominations"]["artifactDigest"] == pub_res["published_generation_digest"]

