"""Native observations retain searchable facts, receipt pointers and strict bounds."""

import hashlib
import io
import json
from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest
from spicy_docs.storage.raw_archive import CentralRawArchiveStore

from spicy_regs.source_catalog import file_inventory as native
from spicy_regs.source_catalog.exporter import export
from spicy_regs.source_catalog.importer import build
from spicy_regs.source_catalog.storage import connect

GEN = "sha256:" + "a" * 64


def record(**fields):
    row = {field.name: None for field in native.schema(GEN, "source", "active")}
    row.update(
        alias_id="an-existing-nonraw-alias",
        dataset_id="source",
        inventory_kind="active",
        name="original.json",
        status="held",
        provenance_basis="unknown",
        availability="local",
    )
    row.update(fields)
    return row


def test_codec_preserves_native_values_and_has_only_declared_footer_metadata():
    row = record(
        provenance_basis="receipt-backed",
        content_sha256=bytes.fromhex("b" * 64),
        original_bytes=2**53 + 1,
        captured_at=datetime(2026, 10, 28, 1, 2, 3, 456789, tzinfo=UTC),
        source_urls=["https://example.gov/request", "https://example.gov/result"],
        periods=[
            {"kind": "year", "label": "2020", "basis": "Publisher record", "start": "2020", "end": "2020"},
            {"kind": "congress", "label": "116", "basis": "Native congress", "start": None, "end": None},
        ],
    )
    body = native.encode([row], generation=GEN, dataset_id="source", inventory_kind="active")
    assert native.validate(body, generation=GEN, dataset_id="source", inventory_kind="active") == [row]
    file = pq.ParquetFile(io.BytesIO(body))
    assert {key.decode() for key in file.metadata.metadata} == native.METADATA_KEYS
    assert b"ARROW:schema" not in file.metadata.metadata
    assert file.schema_arrow.field("original_bytes").type.bit_width == 64


@pytest.mark.parametrize(
    "fields",
    [
        {"name": "/Users/private/file"},
        {"source_url": "https://example.gov/?token=private"},
        {"source_url": "https://example.gov/a", "source_urls": ["https://example.gov/a", "https://example.gov/b"]},
        {"receipt_key": "../escape", "receipt_sha256": bytes(32), "receipt_entry": 1, "receipt_kind": "frozen-index"},
        {"original_receipt_pointer": "/Users/private"},
        {
            "period_kind": "year",
            "period_label": "2020",
            "periods": [{"kind": "year", "label": "2020"}, {"kind": "year", "label": "2021"}],
        },
    ],
)
def test_native_privacy_and_ambiguous_duplicate_fields_fail(fields):
    body = native.encode([record(**fields)], generation=GEN, dataset_id="source", inventory_kind="active")
    with pytest.raises(ValueError):
        native.validate(body, generation=GEN, dataset_id="source", inventory_kind="active")


def test_codec_rejects_wrong_scope_metadata_and_duplicate_observations():
    body = native.encode([record()], generation=GEN, dataset_id="source", inventory_kind="active")
    with pytest.raises(ValueError):
        native.validate(body, generation=GEN, dataset_id="other", inventory_kind="active")
    duplicate = native.encode([record(), record()], generation=GEN, dataset_id="source", inventory_kind="active")
    with pytest.raises(ValueError, match="duplicate"):
        native.validate(duplicate, generation=GEN, dataset_id="source", inventory_kind="active")


def test_content_period_keeps_its_origin_without_a_private_locator():
    class References:
        def indexed(self, ref):
            return None
        def original(self, digest):
            return None

    row = native.native_row(
        {"id": "alias", "name": "source", "status": "held", "sha256": None, "bytes": 0},
        {"mapping": {"periods": [
            {"kind": "publication-date", "label": "2026-10-15", "origin": "content",
             "basis": "Original /results/0/publication_date; observed record, not completeness"},
            {"kind": "requested-publication-range", "label": "2026-10-01/2026-10-31",
             "basis": "Requested dates"},
        ]}},
        dataset_id="source", publisher=None, inventory_kind="active", references=References(),
    )
    assert row["periods"][0]["basis"] == "Observed in source content"
    assert row["periods"][1]["basis"] == "Requested dates"
    assert "/results/" not in str(row)
    assert "period-basis-withheld" not in (row["conflict_fields"] or [])


@pytest.mark.parametrize(("body", "expected"), [
    (b'{"results":[{"document_number":"2026-00001","publication_date":"2026-10-15","type":"Notice"}]}', "2026-10-15"),
    (b'<html><head><title>Federal Register, Volume 61 Issue 216 (Wednesday, November 6, 1996)</title></head></html>', "1996-11-06"),
])
def test_exported_register_date_is_identified_as_a_content_observation(tmp_path, body, expected):
    root = tmp_path / "raw"
    store = CentralRawArchiveStore(root)
    sha = "sha256:" + hashlib.sha256(body).hexdigest()
    store.put_blob(sha, len(body), [body])
    store.record_receipt(files=[{"sha256": sha, "bytes": len(body),
                                 "dataset_id": "family:federal-register",
                                 "source_url": "https://www.federalregister.gov/api/v1/documents.json"}],
                         receipt={"status": "captured"})
    config = tmp_path / "registry.json"
    config.write_text("{}")
    index = tmp_path / "index.sqlite"
    build(root, index, config=config)
    output = tmp_path / "public"
    manifest = export(index, output)
    collection = next(c for c in manifest["collections"] if c["id"] == "family:federal-register")
    detail = json.loads((output / collection["detailPath"]).read_text())
    part = detail["files"]["pages"][0]
    rows = native.validate((output / part["path"]).read_bytes(), generation=manifest["generation"],
                           dataset_id="family:federal-register", inventory_kind="active")
    assert rows[0]["period_kind"] == "publication-date"
    assert rows[0]["period_label"] == expected
    assert rows[0]["period_basis"] == "Observed in source content"


@pytest.mark.parametrize(
    "timestamp", ["2026-10-28", "2026-10-28T01:02:03", "2026-10-28T01:02:03.123456789Z", "not-a-date"]
)
def test_naive_invalid_and_unsupported_precision_are_unknown_with_reason(timestamp):
    class References:
        def indexed(self, ref):
            return None

    row = native.native_row(
        {"id": "alias", "name": "source", "status": "held", "sha256": None, "bytes": 0},
        {
            "receipt_object": "acquisitions/sha256/aa/" + "a" * 64,
            "mapping": {"acquired_at": timestamp, "receipt_evidence_ref": {"sha256": GEN, "entry": 1}},
        },
        dataset_id="source",
        publisher=None,
        inventory_kind="active",
        references=References(),
    )
    assert row["captured_at"] is None
    assert "capture-time-invalid-or-unsupported" in row["conflict_fields"]


def test_archive_refs_resolve_exact_receipt_entry_and_original_pointer_without_raw_rebuild(tmp_path):
    root = tmp_path / "raw"
    store = CentralRawArchiveStore(root)
    original_receipt = b'{"originals":[{"observed_at":"2026-09-14T22:05:06.284509+00:00"}]}'
    sha = "sha256:" + hashlib.sha256(original_receipt).hexdigest()
    store.put_blob(sha, len(original_receipt), [original_receipt])
    store.record_receipt(
        files=[{"sha256": sha, "bytes": len(original_receipt), "role": "acquisition-receipt"}],
        receipt={"status": "retained-original"},
    )
    body = b'{"publisher":"literal response"}'
    body_sha = "sha256:" + hashlib.sha256(body).hexdigest()
    store.put_blob(body_sha, len(body), [body])
    acquisition = store.record_receipt(
        files=[
            {
                "sha256": body_sha,
                "bytes": len(body),
                "dataset_id": "source",
                "native_id": "source-record-42",
                "source_version": "reviewed-v1",
                "source_url": "https://example.gov/original",
                "acquired_at": "2026-09-14T22:05:06.284509+00:00",
                "receipt_context": {"original_receipt_sha256": sha, "original_receipt_pointer": "/originals/0"},
                "covered_period": {"kind": "year", "label": "2020", "start": "2020-01-01", "end": "2020-12-31"},
            }
        ],
        receipt={"status": "captured"},
    )
    config = tmp_path / "registry.json"
    config.write_text("{}")
    index = tmp_path / "index.sqlite"
    build(root, index, config=config)
    with connect(index, readonly=True, scope="all") as db:
        before = db.execute("SELECT count(*) FROM main.files").fetchone()[0]
    output = tmp_path / "public"
    manifest = export(index, output)
    assert manifest["version"] == 3
    assert [c["id"] for c in manifest["collections"]] == ["source"]
    assert manifest["totals"]["collections"] == 1 and manifest["totals"]["aliases"] == 1
    collection = manifest["collections"][0]
    detail = json.loads((output / collection["detailPath"]).read_text())
    part = detail["files"]["pages"][0]
    shard_bytes = (output / part["path"]).read_bytes()
    assert part["format"] == "parquet" and part["bytes"] == (output / part["path"]).stat().st_size
    assert part["sha256"] == "sha256:" + hashlib.sha256(shard_bytes).hexdigest()
    shard_columns = pq.ParquetFile(io.BytesIO(shard_bytes)).schema_arrow.names
    assert not native.KEY_FIELDS.intersection(shard_columns)
    assert native.ENCODING_FIELDS <= set(shard_columns)
    rows = native.validate(
        shard_bytes,
        generation=manifest["generation"],
        dataset_id="source",
        inventory_kind="active",
    )
    assert len(rows) == 1
    row = rows[0]
    resolved = native.resolve_keys(row)
    expected_body = store.describe_blob(body_sha, len(body))
    expected_orig = store.describe_blob(sha, len(original_receipt))
    assert row["source_id"] == "source-record-42" and row["source_version"] == "reviewed-v1"
    assert row["content_encoding"] == expected_body["encoding"]
    assert resolved["content_key"] == expected_body["object"]
    assert (
        resolved["receipt_key"] == acquisition["object"]
        and row["receipt_kind"] == "acquisition"
        and row["receipt_entry"] == 1
    )
    assert row["original_receipt_encoding"] == expected_orig["encoding"]
    assert resolved["original_receipt_key"] == expected_orig["object"]
    assert row["original_receipt_pointer"] == "/originals/0" and row["original_receipt_sha256"] == bytes.fromhex(
        sha[7:]
    )
    assert row["captured_at"] == datetime(2026, 9, 14, 22, 5, 6, 284509, tzinfo=UTC)
    with connect(index, readonly=True, scope="all") as db:
        assert db.execute("SELECT count(*) FROM main.files").fetchone()[0] == before


def test_compressed_byte_bound_splits_shards_without_dropping_aliases(tmp_path, monkeypatch):
    import random

    from tests.source_catalog.test_export_reporting import index_with_collection

    index = index_with_collection(tmp_path)
    randomness = random.Random(1729)
    expected = set()
    with connect(index) as db:
        for i in range(8):
            alias = f"alias-{i}"
            expected.add(alias)
            name = randomness.randbytes(18000).hex()
            db.execute(
                "INSERT INTO files VALUES(?,?,NULL,?,?,NULL,NULL,NULL,?)", (alias, "publication", name, "held", "{}")
            )
        db.commit()
    monkeypatch.setattr(native, "MAX_BYTES", 32000)
    output = tmp_path / "public"
    manifest = export(index, output, page_size=5000)
    detail = json.loads((output / manifest["collections"][0]["detailPath"]).read_text())
    pages = detail["files"]["pages"]
    assert len(pages) > 1
    seen = []
    for page in pages:
        assert page["bytes"] <= 32000 and page["rows"] <= 5000
        rows = native.validate(
            (output / page["path"]).read_bytes(),
            generation=manifest["generation"],
            dataset_id="publication",
            inventory_kind="active",
        )
        seen.extend(row["alias_id"] for row in rows)
    assert len(seen) == len(expected) and set(seen) == expected


def test_existing_route_identity_remains_a_native_searchable_column():
    class References:
        def indexed(self, ref):
            return None

    row = native.native_row(
        {"id": "alias", "route_id": "route-current", "name": "source", "status": "held", "sha256": None, "bytes": 0},
        {},
        dataset_id="source",
        publisher=None,
        inventory_kind="active",
        references=References(),
    )
    assert row["route_id"] == "route-current"
    body = native.encode([row], generation=GEN, dataset_id="source", inventory_kind="active")
    assert (
        native.validate(body, generation=GEN, dataset_id="source", inventory_kind="active")[0]["route_id"]
        == "route-current"
    )


def test_slimmed_shard_omits_derivable_keys_matches_spicygov_column_order_and_shrinks_bytes():
    import random

    rng = random.Random(42)
    rows = []
    for i in range(400):
        content_sha = rng.randbytes(32)
        receipt_sha = rng.randbytes(32)
        orig_sha = rng.randbytes(32)
        gz = i % 2 == 0
        c_hex, r_hex, o_hex = content_sha.hex(), receipt_sha.hex(), orig_sha.hex()
        rows.append(
            record(
                alias_id=f"file:{i:064x}",
                provenance_basis="receipt-backed",
                content_sha256=content_sha,
                original_bytes=1024,
                content_key=f"objects/sha256/{c_hex[:2]}/{c_hex}" + (".gz" if gz else ""),
                stored_bytes=512 if gz else 1024,
                receipt_key=f"acquisitions/sha256/{r_hex[:2]}/{r_hex}",
                receipt_sha256=receipt_sha,
                receipt_entry=i + 1,
                receipt_kind="acquisition",
                original_receipt_key=f"objects/sha256/{o_hex[:2]}/{o_hex}" + (".gz" if gz else ""),
                original_receipt_sha256=orig_sha,
                original_receipt_pointer="/originals/0",
            )
        )
    legacy_body = native.encode(
        rows,
        generation=GEN,
        dataset_id="source",
        inventory_kind="active",
        include_keys=native.KEY_FIELDS,
        include_encodings=False,
    )
    slim_body = native.encode(rows, generation=GEN, dataset_id="source", inventory_kind="active")

    legacy_cols = pq.ParquetFile(io.BytesIO(legacy_body)).schema_arrow.names
    slim_cols = pq.ParquetFile(io.BytesIO(slim_body)).schema_arrow.names
    assert native.KEY_FIELDS <= set(legacy_cols)
    assert not native.ENCODING_FIELDS.intersection(legacy_cols)
    assert not native.KEY_FIELDS.intersection(slim_cols)
    assert slim_cols == [
        "alias_id", "dataset_id", "publisher", "inventory_kind", "name", "status", "provenance_basis", "availability",
        "source_id", "source_version", "route_id", "content_sha256", "original_bytes", "content_encoding",
        "stored_bytes", "captured_at", "source_url", "source_urls",
        "period_kind", "period_label", "period_basis", "period_start", "period_end", "periods", "conflict_fields",
        "receipt_sha256", "receipt_entry", "receipt_kind",
        "original_receipt_encoding", "original_receipt_sha256", "original_receipt_pointer",
    ]
    assert len(slim_body) < len(legacy_body) * 0.6

    legacy_rows = native.validate(legacy_body, generation=GEN, dataset_id="source", inventory_kind="active")
    slim_rows = native.validate(slim_body, generation=GEN, dataset_id="source", inventory_kind="active")
    assert [native.resolve_keys(r) for r in slim_rows] == [native.resolve_keys(r) for r in legacy_rows]


def test_derivation_roundtrip_handles_gzip_raw_identity_equal_bytes_and_unindexed_nulls():
    c_sha = bytes.fromhex("2" * 64)
    r_sha = bytes.fromhex("3" * 64)
    o_sha = bytes.fromhex("4" * 64)
    cases = [
        # Gzipped object with smaller stored_bytes and acquisition receipt
        record(
            alias_id="gz-normal",
            content_sha256=c_sha,
            original_bytes=100,
            content_encoding="gzip",
            stored_bytes=60,
            receipt_sha256=r_sha,
            receipt_entry=1,
            receipt_kind="acquisition",
            original_receipt_sha256=o_sha,
            original_receipt_encoding="gzip",
            original_receipt_pointer="/files/0",
        ),
        # Gzipped object where stored_bytes == original_bytes (heuristic alone would misclassify as raw)
        record(
            alias_id="gz-equal-bytes",
            content_sha256=c_sha,
            original_bytes=100,
            content_encoding="gzip",
            stored_bytes=100,
            receipt_sha256=r_sha,
            receipt_entry=2,
            receipt_kind="frozen-index",
            original_receipt_sha256=o_sha,
            original_receipt_encoding="raw",
            original_receipt_pointer="/files/1",
        ),
        # Uncompressed raw + identity encodings and retained-manifest receipt
        record(
            alias_id="identity-uncompressed",
            content_sha256=c_sha,
            original_bytes=100,
            content_encoding="identity",
            stored_bytes=100,
            receipt_sha256=r_sha,
            receipt_entry=3,
            receipt_kind="retained-manifest",
            original_receipt_sha256=o_sha,
            original_receipt_encoding="identity",
        ),
        # Unindexed local row with sha256 but no raw_objects entry: must NOT invent content_key
        record(
            alias_id="unindexed-local",
            availability="local",
            content_sha256=c_sha,
            original_bytes=100,
            content_encoding=None,
            stored_bytes=None,
        ),
        # Unavailable receipt + unavailable original receipt: preserve fingerprints, invent NO keys
        record(
            alias_id="unavailable-refs",
            availability="missing",
            content_sha256=None,
            receipt_sha256=r_sha,
            receipt_entry=1,
            receipt_kind=None,
            original_receipt_sha256=o_sha,
            original_receipt_encoding=None,
            conflict_fields=["receipt-reference-unavailable"],
        ),
    ]
    body = native.encode(cases, generation=GEN, dataset_id="source", inventory_kind="active")
    cols = pq.ParquetFile(io.BytesIO(body)).schema_arrow.names
    assert not native.KEY_FIELDS.intersection(cols)
    decoded = native.validate(body, generation=GEN, dataset_id="source", inventory_kind="active")
    resolved = {row["alias_id"]: native.resolve_keys(row) for row in decoded}

    assert resolved["gz-normal"] == {
        "content_key": "objects/sha256/22/" + "2" * 64 + ".gz",
        "receipt_key": "acquisitions/sha256/33/" + "3" * 64,
        "original_receipt_key": "objects/sha256/44/" + "4" * 64 + ".gz",
    }
    assert resolved["gz-equal-bytes"] == {
        "content_key": "objects/sha256/22/" + "2" * 64 + ".gz",
        "receipt_key": "files.jsonl.gz",
        "original_receipt_key": "objects/sha256/44/" + "4" * 64,
    }
    assert resolved["identity-uncompressed"] == {
        "content_key": "objects/sha256/22/" + "2" * 64,
        "receipt_key": "objects/sha256/33/" + "3" * 64,
        "original_receipt_key": "objects/sha256/44/" + "4" * 64,
    }
    assert resolved["unindexed-local"] == {
        "content_key": None,
        "receipt_key": None,
        "original_receipt_key": None,
    }
    assert resolved["unavailable-refs"] == {
        "content_key": None,
        "receipt_key": None,
        "original_receipt_key": None,
    }


def test_non_derivable_receipt_key_falls_back_per_shard_without_corrupting_siblings():
    r_sha = bytes.fromhex("3" * 64)
    c_sha = bytes.fromhex("2" * 64)
    rows = [
        record(
            alias_id="standard-row",
            content_sha256=c_sha,
            original_bytes=10,
            content_encoding="gzip",
            stored_bytes=7,
            receipt_sha256=r_sha,
            receipt_entry=1,
            receipt_kind="acquisition",
        ),
        record(
            alias_id="custom-manifest-row",
            content_sha256=c_sha,
            original_bytes=10,
            content_encoding="raw",
            stored_bytes=10,
            receipt_key="receipts/listing.json",
            receipt_sha256=r_sha,
            receipt_entry=2,
            receipt_kind="retained-manifest",
        ),
        record(
            alias_id="gz-retained-manifest-row",
            receipt_key="objects/sha256/33/" + "3" * 64 + ".gz",
            receipt_sha256=r_sha,
            receipt_entry=3,
            receipt_kind="retained-manifest",
        ),
    ]
    body = native.encode(rows, generation=GEN, dataset_id="source", inventory_kind="active")
    cols = set(pq.ParquetFile(io.BytesIO(body)).schema_arrow.names)
    assert "receipt_key" in cols
    assert "content_key" not in cols and "original_receipt_key" not in cols
    decoded = native.validate(body, generation=GEN, dataset_id="source", inventory_kind="active")
    resolved = {row["alias_id"]: native.resolve_keys(row) for row in decoded}
    assert resolved["standard-row"]["receipt_key"] == "acquisitions/sha256/33/" + "3" * 64
    assert resolved["custom-manifest-row"]["receipt_key"] == "receipts/listing.json"
    assert resolved["gz-retained-manifest-row"]["receipt_key"] == "objects/sha256/33/" + "3" * 64 + ".gz"


def test_validate_reads_legacy_32_col_and_29_col_shards_backward_compatibly():
    c_sha = bytes.fromhex("2" * 64)
    r_sha = bytes.fromhex("3" * 64)
    o_sha = bytes.fromhex("4" * 64)
    legacy_row = record(
        alias_id="legacy-1",
        content_sha256=c_sha,
        original_bytes=20,
        content_key="objects/sha256/22/" + "2" * 64 + ".gz",
        stored_bytes=12,
        receipt_key="acquisitions/sha256/33/" + "3" * 64,
        receipt_sha256=r_sha,
        receipt_entry=1,
        receipt_kind="acquisition",
        original_receipt_key="objects/sha256/44/" + "4" * 64,
        original_receipt_sha256=o_sha,
        original_receipt_pointer="/files/0",
    )
    legacy_body = native.encode(
        [legacy_row],
        generation=GEN,
        dataset_id="source",
        inventory_kind="active",
        include_keys=native.KEY_FIELDS,
        include_encodings=False,
    )
    assert len(pq.ParquetFile(io.BytesIO(legacy_body)).schema_arrow.names) == 32
    legacy_decoded = native.validate(legacy_body, generation=GEN, dataset_id="source", inventory_kind="active")
    assert native.resolve_keys(legacy_decoded[0]) == {
        "content_key": "objects/sha256/22/" + "2" * 64 + ".gz",
        "receipt_key": "acquisitions/sha256/33/" + "3" * 64,
        "original_receipt_key": "objects/sha256/44/" + "4" * 64,
    }

    # 29-column shard (both *_key and *_encoding omitted), matching spicygov#69 slim-omitted-keys
    minimal_body = native.encode(
        [legacy_row],
        generation=GEN,
        dataset_id="source",
        inventory_kind="active",
        include_keys=(),
        include_encodings=False,
    )
    assert len(pq.ParquetFile(io.BytesIO(minimal_body)).schema_arrow.names) == 29
    minimal_decoded = native.validate(minimal_body, generation=GEN, dataset_id="source", inventory_kind="active")
    assert native.resolve_keys(minimal_decoded[0]) == native.resolve_keys(legacy_decoded[0])


@pytest.mark.parametrize(
    ("fields", "encode_kwargs"),
    [
        ({"content_sha256": bytes.fromhex("2" * 64), "content_encoding": "brotli"}, {}),
        ({"content_sha256": None, "content_encoding": "gzip"}, {}),
        ({"original_receipt_sha256": None, "original_receipt_encoding": "raw"}, {}),
        ({"receipt_sha256": None, "receipt_kind": "acquisition"}, {}),
        ({"original_receipt_sha256": bytes.fromhex("4" * 64), "original_receipt_encoding": None, "original_receipt_pointer": "/a/0"}, {}),
        (
            {
                "content_sha256": bytes.fromhex("2" * 64),
                "content_key": "objects/sha256/22/" + "2" * 64,
                "content_encoding": "gzip",
            },
            {"include_keys": ("content_key",), "include_encodings": True},
        ),
        (
            {
                "content_sha256": bytes.fromhex("2" * 64),
                "content_key": None,
                "content_encoding": "gzip",
            },
            {"include_keys": ("content_key",), "include_encodings": True},
        ),
        (
            {
                "original_receipt_sha256": bytes.fromhex("4" * 64),
                "original_receipt_key": None,
                "original_receipt_encoding": "gzip",
            },
            {"include_keys": ("original_receipt_key",), "include_encodings": True},
        ),
    ],
)
def test_slim_validation_rejects_inconsistent_encodings_and_missing_fingerprints(fields, encode_kwargs):
    body = native.encode([record(**fields)], generation=GEN, dataset_id="source", inventory_kind="active", **encode_kwargs)
    with pytest.raises(ValueError):
        native.validate(body, generation=GEN, dataset_id="source", inventory_kind="active")


def test_archive_receipts_excluded_from_public_export_but_retained_in_sqlite_and_internal(tmp_path):
    from spicy_regs.source_catalog.scope import install_scope

    root = tmp_path / "raw"
    store = CentralRawArchiveStore(root)
    receipt_body = b'{"meta":"raw acquisition receipt"}'
    receipt_sha = "sha256:" + hashlib.sha256(receipt_body).hexdigest()
    store.put_blob(receipt_sha, len(receipt_body), [receipt_body])
    store.record_receipt(
        files=[{"sha256": receipt_sha, "bytes": len(receipt_body), "role": "acquisition-receipt"}],
        receipt={"status": "retained-original"},
    )
    source_body = b'{"data":"publisher content"}'
    source_sha = "sha256:" + hashlib.sha256(source_body).hexdigest()
    store.put_blob(source_sha, len(source_body), [source_body])
    store.record_receipt(
        files=[
            {
                "sha256": source_sha,
                "bytes": len(source_body),
                "dataset_id": "source",
                "source_url": "https://example.gov/data.json",
                "receipt_context": {"original_receipt_sha256": receipt_sha, "original_receipt_pointer": "/meta"},
            }
        ],
        receipt={"status": "captured"},
    )
    config = tmp_path / "registry.json"
    config.write_text("{}")
    index = tmp_path / "index.sqlite"
    build(root, index, config=config)

    # SQLite keeps archive:receipts intact for internal custody and original-receipt lookups.
    with connect(index, readonly=True, scope="all") as db:
        assert db.execute("SELECT count(*) FROM files WHERE collection_id='archive:receipts'").fetchone()[0] == 1
        with pytest.raises(ValueError, match="archive:receipts"):
            native.export_pages(
                db,
                tmp_path / "forbidden",
                dataset_id="archive:receipts",
                publisher=None,
                folder="generations/test",
                generation=GEN,
                page_size=100,
                inventory_kind="active",
                references=native.ReceiptReferences(db),
            )

    # Public export excludes archive:receipts from collections, totals, detail JSON, and Parquet shards.
    public = tmp_path / "public"
    manifest = export(index, public)
    assert [c["id"] for c in manifest["collections"]] == ["source"]
    assert manifest["totals"] == {
        "collections": 1,
        "aliases": 1,
        "objects": 1,
        "decodedBytes": len(source_body),
        "missing": 0,
    }
    assert len(list(public.rglob("*.parquet"))) == 1
    assert "archive:receipts" not in (public / "manifest.json").read_text()

    # Scope policy refuses marking archive:receipts active.
    with connect(index) as db:
        with pytest.raises(ValueError, match="archive:receipts"):
            install_scope(
                db,
                {
                    "format": "spicy-source-scope",
                    "version": 2,
                    "collections": [
                        {"id": "source", "disposition": "active", "reason": "Active source."},
                        {"id": "archive:receipts", "disposition": "active", "reason": "Not allowed."},
                    ],
                    "excluded_objects": [],
                },
            )

    # Internal export retains archive:receipts for local debugging/custody audits.
    internal = tmp_path / "internal"
    internal_manifest = export(index, internal, internal=True)
    assert {c["id"] for c in internal_manifest["collections"]} == {"archive:receipts", "source"}


def test_selection_public_members_accepts_legacy_32_column_shards(tmp_path):
    from spicy_regs.source_catalog import selection
    from spicy_regs.source_catalog.storage import schema as init_schema

    index = tmp_path / "index.sqlite"
    c_sha = "sha256:" + "2" * 64
    with connect(index) as db:
        init_schema(db)
        db.executemany(
            "INSERT INTO metadata VALUES(?,?)",
            [("generation", json.dumps(GEN)), ("generatedAt", json.dumps("2026-10-28T00:00:00Z"))],
        )
        db.execute("INSERT INTO collections VALUES('source','Source','{}')")
        db.execute("INSERT INTO objects VALUES(?,10)", (c_sha,))
        db.execute(
            "INSERT INTO files VALUES('alias-1','source',NULL,'data.json','held',?,10,NULL,'{}')",
            (c_sha,),
        )
        db.commit()

    public = tmp_path / "public"
    manifest = export(index, public)
    detail_path = public / manifest["collections"][0]["detailPath"]
    detail = json.loads(detail_path.read_text())
    page = detail["files"]["pages"][0]
    page_path = public / page["path"]

    # Overwrite the shard with a legacy 32-column Parquet shard (explicit *_key, no *_encoding).
    legacy_row = record(
        alias_id="alias-1",
        name="data.json",
        availability="unknown",
        content_sha256=bytes.fromhex("2" * 64),
        original_bytes=10,
        content_key="objects/sha256/22/" + "2" * 64 + ".gz",
        stored_bytes=7,
    )
    legacy_body = native.encode(
        [legacy_row],
        generation=GEN,
        dataset_id="source",
        inventory_kind="active",
        include_keys=native.KEY_FIELDS,
        include_encodings=False,
    )
    page_path.write_bytes(legacy_body)
    page["bytes"] = len(legacy_body)
    page["sha256"] = "sha256:" + hashlib.sha256(legacy_body).hexdigest()
    detail_path.write_text(json.dumps(detail, separators=(",", ":")) + "\n")

    members, _ = selection.public_members(public, GEN)
    assert any(m["path"] == page["path"] and m["sha256"] == page["sha256"] for m in members)


def test_validate_rejects_unknown_columns_missing_core_and_reordered_optional_fields():
    import pyarrow as pa

    base_schema = native.schema(GEN, "source", "active")
    base_row = record()

    def write_custom(fields, row_dict):
        custom = pa.schema(fields, metadata=base_schema.metadata)
        table = pa.Table.from_pylist([{f.name: row_dict.get(f.name) for f in custom}], schema=custom)
        buf = io.BytesIO()
        with pq.ParquetWriter(buf, custom, compression="zstd", store_schema=False) as writer:
            writer.add_key_value_metadata(custom.metadata)
            writer.write_table(table)
        return buf.getvalue()

    # Unknown extra column
    extra = write_custom([*list(base_schema), pa.field("extra_col", pa.string())], {**base_row, "extra_col": "x"})
    with pytest.raises(ValueError, match="schema"):
        native.validate(extra, generation=GEN, dataset_id="source", inventory_kind="active")

    # Missing required core column
    missing_core = write_custom([f for f in base_schema if f.name != "content_sha256"], base_row)
    with pytest.raises(ValueError, match="schema"):
        native.validate(missing_core, generation=GEN, dataset_id="source", inventory_kind="active")

    # Misordered optional encoding column (content_encoding moved to end)
    reordered_fields = [f for f in base_schema if f.name != "content_encoding"] + [base_schema.field("content_encoding")]
    reordered = write_custom(reordered_fields, base_row)
    with pytest.raises(ValueError, match="schema"):
        native.validate(reordered, generation=GEN, dataset_id="source", inventory_kind="active")


def test_end_to_end_export_preserves_raw_and_gzip_encodings_for_content_and_original_receipts(tmp_path):
    import gzip

    root = tmp_path / "raw"
    store = CentralRawArchiveStore(root)

    small_body = b"tiny"
    large_body = b'{"record":"repetitive federal register text"}\n' * 200
    small_orig_receipt = b'{"ok":1}'
    large_orig_receipt = b'{"originals":["' + b"x" * 2000 + b'"]}'

    descriptors = {}
    for label, payload, compress in (
        ("small_body", small_body, False),
        ("large_body", large_body, True),
        ("small_receipt", small_orig_receipt, False),
        ("large_receipt", large_orig_receipt, True),
    ):
        digest = hashlib.sha256(payload).hexdigest()
        sha = "sha256:" + digest
        if compress:
            target = root / f"objects/sha256/{digest[:2]}/{digest}.gz"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(gzip.compress(payload, mtime=0))
        else:
            store.put_blob(sha, len(payload), [payload])
        descriptors[label] = (sha, store.describe_blob(sha, len(payload)))

    assert descriptors["small_body"][1]["encoding"] == "raw"
    assert descriptors["large_body"][1]["encoding"] == "gzip"
    assert descriptors["small_receipt"][1]["encoding"] == "raw"
    assert descriptors["large_receipt"][1]["encoding"] == "gzip"

    store.record_receipt(
        files=[
            {"sha256": descriptors["small_receipt"][0], "bytes": len(small_orig_receipt), "role": "acquisition-receipt"},
            {"sha256": descriptors["large_receipt"][0], "bytes": len(large_orig_receipt), "role": "acquisition-receipt"},
        ],
        receipt={"status": "retained-original"},
    )
    acq = store.record_receipt(
        files=[
            {
                "sha256": descriptors["small_body"][0],
                "bytes": len(small_body),
                "dataset_id": "source",
                "name": "small.txt",
                "receipt_context": {
                    "original_receipt_sha256": descriptors["small_receipt"][0],
                    "original_receipt_pointer": "/ok",
                },
            },
            {
                "sha256": descriptors["large_body"][0],
                "bytes": len(large_body),
                "dataset_id": "source",
                "name": "large.jsonl",
                "receipt_context": {
                    "original_receipt_sha256": descriptors["large_receipt"][0],
                    "original_receipt_pointer": "/originals/0",
                },
            },
        ],
        receipt={"status": "captured"},
    )

    config = tmp_path / "registry.json"
    config.write_text("{}")
    index = tmp_path / "index.sqlite"
    build(root, index, config=config)
    public = tmp_path / "public"
    manifest = export(index, public)

    assert [c["id"] for c in manifest["collections"]] == ["source"]
    detail = json.loads((public / manifest["collections"][0]["detailPath"]).read_text())
    shard_bytes = (public / detail["files"]["pages"][0]["path"]).read_bytes()
    shard_cols = pq.ParquetFile(io.BytesIO(shard_bytes)).schema_arrow.names
    assert not native.KEY_FIELDS.intersection(shard_cols)
    rows = {
        row["name"]: row
        for row in native.validate(
            shard_bytes, generation=manifest["generation"], dataset_id="source", inventory_kind="active"
        )
    }

    assert rows["small.txt"]["content_encoding"] == "raw"
    assert rows["small.txt"]["original_receipt_encoding"] == "raw"
    assert native.resolve_keys(rows["small.txt"]) == {
        "content_key": descriptors["small_body"][1]["object"],
        "receipt_key": acq["object"],
        "original_receipt_key": descriptors["small_receipt"][1]["object"],
    }

    assert rows["large.jsonl"]["content_encoding"] == "gzip"
    assert rows["large.jsonl"]["original_receipt_encoding"] == "gzip"
    assert native.resolve_keys(rows["large.jsonl"]) == {
        "content_key": descriptors["large_body"][1]["object"],
        "receipt_key": acq["object"],
        "original_receipt_key": descriptors["large_receipt"][1]["object"],
    }
