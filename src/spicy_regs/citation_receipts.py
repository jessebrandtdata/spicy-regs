"""Private citation inputs from verified public members or legacy ETL receipts."""
from __future__ import annotations

from collections.abc import Mapping
import json
import hashlib
import threading
import weakref
from contextlib import contextmanager, nullcontext
from pathlib import Path

from spicy_regs.runtime_bounds import bounded_connection, checkpoint

from spicy_regs.fec_receipt_adapter import receipt_owner
from spicy_regs.sources.publication import table_owner

INPUT_RECORD = "_spicy_citation_inputs"
PROCESSING_PREFIX = "_spicy_citation_processing_"
SOURCE_DIGEST_PREFIX = "_spicy_citation_digests_"
PROCESSING_TABLES = ("document_citations", "document_citation_reads", "house_activity_reports", "budget_volumes")
READ_OUTCOMES = "document_citation_read_outcomes"
_initialization_locks = weakref.WeakKeyDictionary()
_registry_lock = threading.Lock()


@contextmanager
def _bounded_lock(lock):
    while not lock.acquire(timeout=.05):
        checkpoint()
    try:
        checkpoint()
        yield
    finally:
        lock.release()


def _input_record(cursor):
    import duckdb

    try:
        value = cursor.execute(f"SELECT snapshot FROM {INPUT_RECORD}").fetchone()
    except duckdb.CatalogException:
        return None
    return json.loads(value[0]) if value is not None else None


def _write_inputs(connection, record, previous):
    if previous is None:
        connection.execute(f"CREATE TABLE {INPUT_RECORD} (snapshot VARCHAR)")
        connection.execute(f"INSERT INTO {INPUT_RECORD} VALUES (?)", [json.dumps(record)])
    else:
        merged = {**previous, **record}
        for name in ("tables", "sources", "publication"):
            merged[name] = {**previous[name], **record[name]}
        merged["receipt_signatures"] = {**previous.get("receipt_signatures", {}), **record.get("receipt_signatures", {})}
        connection.execute(f"UPDATE {INPUT_RECORD} SET snapshot = ?", [json.dumps(merged)])


def _copy_inputs(source, destination, record, previous):
    """Transfer verified private rows; the caller commits the readiness record last."""
    names = dict.fromkeys((*record["tables"].values(), *record["sources"].values()))
    for name in names:
        checkpoint()
        if not name.startswith((PROCESSING_PREFIX, SOURCE_DIGEST_PREFIX)):
            raise ValueError("Citation input binding names a nonprivate table")
        quoted = '"' + name.replace('"', '""') + '"'
        columns = [(row[0], row[1]) for row in source.execute(f"DESCRIBE {quoted}").fetchall()]
        ddl = ", ".join('"' + col_name.replace('"', '""') + f'" {col_type}' for col_name, col_type in columns)
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = f"INSERT INTO {quoted} VALUES ({placeholders})"
        destination.execute(f"CREATE TABLE {quoted} ({ddl})")
        cursor = source.execute(f"SELECT * FROM {quoted}")
        while batch := cursor.fetchmany(2000):
            checkpoint()
            destination.executemany(insert_sql, batch)
        source.execute(f"DROP TABLE {quoted}")
    _write_inputs(destination, record, previous)


def assert_citation_receipts_unchanged(record, kind):
    """Recheck only the prepared receipt files used for this document kind."""
    from spicy_regs.citation_resolution import SOURCE_TABLES
    from spicy_regs.citation_sources import TEXT_SOURCES
    from spicy_regs.local_data import assert_local_members_unchanged

    source = kind if kind in TEXT_SOURCES else SOURCE_TABLES.get(kind)
    signatures = record.get("receipt_signatures", {})
    for name in (*PROCESSING_TABLES[:2], source):
        assert_local_members_unchanged(signatures.get(name, {}))


def ensure_citation_inputs(connection, cursor, index, base_url, available, *,
                           kind=None, local_directory=None, local_selection=None, memory_limit=None, temp_directory=None):
    """Prepare on demand without changing the serving connection's locked file access.

    A private database validates downloaded sidecars and native receipts. Only
    verified Arrow batches cross into serving, atomically. Locks retain neither
    connections nor source readers; a failed request may be retried explicitly.
    """
    import duckdb
    from spicy_regs.citation_resolution import SOURCE_TABLES
    from spicy_regs.fec_receipt_adapter import ReceiptAdapter
    from spicy_regs.local_data import assert_local_members_unchanged

    with _registry_lock:
        lock = _initialization_locks.setdefault(connection, threading.Lock())
    with _bounded_lock(lock), bounded_connection(cursor):
        previous = _input_record(cursor)
        parent = SOURCE_TABLES[kind] if kind is not None else None
        if previous is not None:
            assert_citation_receipts_unchanged(previous, kind)
        if previous is not None and (
            parent not in available or kind in previous["sources"] or parent in previous["tables"]
        ):
            return
        selected = local_selection or {}
        with duckdb.connect(config={"threads": 2, "allow_persistent_secrets": False}) as private:
            with bounded_connection(private):
                if memory_limit is not None:
                    private.execute("SET memory_limit=?", [memory_limit])
                if temp_directory is not None:
                    private.execute("SET temp_directory=?", [temp_directory])
                adapter = ReceiptAdapter(
                    private, index, base_url, local_directory=local_directory,
                    local_receipts=(selected.get("receipt_members", {}) if local_selection is not None else None),
                    local_native=selected.get("native", {}),
                    local_public={
                        name: {"subjects": paths, "generation_id": selected["native_receipt_free"][name]}
                        for name, paths in selected.get("native_public_members", {}).items()
                    },
                )
                record = install_citation_inputs(adapter, available, kind=kind, previous=previous)
                cursor.execute("BEGIN TRANSACTION")
                try:
                    _copy_inputs(private, cursor, record, previous)
                    for signatures in record.get("receipt_signatures", {}).values():
                        assert_local_members_unchanged(signatures)
                    cursor.execute("COMMIT")
                except BaseException:
                    cursor.execute("ROLLBACK")
                    raise


def _public_pin(adapter, table):
    native = adapter.local_public.get(table) or adapter.local_native.get(table)
    if native is not None:
        return {"status": "native_selected", "generation_id": native["generation_id"]}
    owner = table_owner(adapter.index, table + ".parquet")
    if owner is not None:
        return {"status": "published", "family": owner[0], "artifact_digest": owner[1]["artifactDigest"]}
    return None


def _receipt_pin(adapter, table):
    native = adapter.local_native.get(table)
    if native is not None:
        return {"status": "native_selected", "generation_id": native["generation_id"]}
    owner = receipt_owner(adapter.index, table)
    if owner is not None:
        receipt = owner[1]["etlReceipts"]
        return {"status": "published", "family": owner[0], "artifact_digest": owner[1]["artifactDigest"],
                "generation_id": receipt["generationId"], "receipt_sha256": receipt["sha256"]}
    return None


def _local_receipt_signature(adapter, table):
    """Check the exact local receipt opened by a fallback and guard the read."""
    from spicy_regs.local_data import file_signature, verify_local_receipt
    from spicy_regs.sources.publication import receipt_members

    if (native := adapter.local_native.get(table)) is not None:
        if "receipt_sha256" in native:
            path = Path(native["receipts"])
            return {str(path): verify_local_receipt(path, native["receipt_sha256"])}
    elif adapter.local_receipts is not None:
        for member in receipt_members(adapter.index, dataset=table):
            if path := adapter.local_receipts.get(member.path):
                # The adapter verifies the download's SHA-256 and size.
                return {str(path): file_signature(Path(path))}
    return {}


def _public_processing_rows(adapter, dataset, public_table, normalize):
    from spicy_regs.legislative_tables import iter_source_batches

    with adapter.public_members(public_table) as members:
        for rows in iter_source_batches(dataset, members):
            for row in rows:
                yield normalize(row, row["document_key"]) if dataset in PROCESSING_TABLES[:2] else row


def _processing_relation(adapter, dataset, schema, public_table=None):
    from spicy_regs.citation_resolution import normalize_citation_key
    from spicy_regs.legislative_documents import recorded_subject

    court_keys = {}

    def normalize(row, key):
        return normalize_citation_key(row, key, court_keys)

    def original(row):
        raw = row.get("raw_source_row")
        if not isinstance(raw, Mapping):
            raise ValueError(f"{dataset}: citation source input is missing from the selected receipt")
        mapped = recorded_subject(dataset, raw, row)
        if mapped is not None and any(row.get(name) != value for name, value in mapped.items()):
            raise ValueError(f"{dataset}: citation source input differs from its selected native subject")
        if dataset in PROCESSING_TABLES[:2]:
            key = row["document_key"] if dataset == "document_citations" else raw["document_key"]
            return normalize(raw, key)
        return raw

    if public_table is not None:
        return adapter.restore_rows(PROCESSING_PREFIX + dataset, schema,
                                    _public_processing_rows(adapter, dataset, public_table, normalize))
    return adapter.restore_originals(dataset, schema, original, prefix=PROCESSING_PREFIX)


def _parquet_column_names(path) -> list[str]:
    import duckdb

    with duckdb.connect(config={"threads": 1, "allow_persistent_secrets": False}) as con, bounded_connection(con):
        return [row[0] for row in con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [str(path)]
        ).fetchall()]


def _public_text_rows(table, fields, members):
    import duckdb

    with duckdb.connect(config={"threads": 2, "allow_persistent_secrets": False}) as con, bounded_connection(con):
        con.execute("SET preserve_insertion_order=true")
        select_cols = ", ".join('"' + name.replace('"', '""') + '"' for name in fields)
        for member in members:
            path_str = str(member)
            actual = {row[0] for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [path_str]
            ).fetchall()}
            if missing := set(fields) - actual:
                raise ValueError(f"{table}: selected public table lacks held fields {', '.join(sorted(missing))}")
            cursor = con.execute(
                f"SELECT {select_cols} FROM read_parquet(?, hive_partitioning=false)", [path_str]
            )
            while batch := cursor.fetchmany(2000):
                checkpoint()
                for values in batch:
                    yield dict(zip(fields, values, strict=True))


def _source_digest_relation(adapter, kind, spec, receipt_signatures):
    from spicy_regs.citation_sources import held_field_value

    table, keys, field = spec.table, spec.keys, spec.field
    target = SOURCE_DIGEST_PREFIX + kind
    # Match the key API's VARCHAR comparison across native schemas.
    schema = [(name, "VARCHAR") for name in (*keys, "sha256_" + field)]

    def digests(row):
        value = held_field_value(table, field, row)
        return ({name: None if row[name] is None else str(row[name]) for name in keys} |
                {"sha256_" + field: "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()
                 if value is not None else None})

    native = adapter.local_native.get(table)
    with (nullcontext(native["subjects"]) if native is not None else adapter.public_members(table)) as members:
        if (kind == "communication_record_entry"
                and any(field not in _parquet_column_names(member) for member in members)
                and _receipt_pin(adapter, table) is not None):
            receipt_signatures[kind] = _local_receipt_signature(adapter, table)
            return adapter.restore_rows(target, schema, (digests(row) for row in adapter.selected_rows(table)))
        return adapter.restore_rows(target, schema,
                                    (digests(row) for row in _public_text_rows(table, (*keys, field), members)))


def install_citation_inputs(adapter, available, *, kind=None, previous=None):
    """Prepare shared citation rows once and bind only the requested source."""
    from spicy_regs.citation_resolution import SOURCE_TABLES
    from spicy_regs.citation_sources import TEXT_SOURCES
    from spicy_regs.legislative_documents import field_registry

    registry = field_registry()
    tables = {}
    pins = {}
    sources = {}
    receipt_signatures = {}

    def bind(table, pin, public_table=None):
        schema = [(field["name"], "VARCHAR") for field in registry[table]["fields"]]
        if public_table is None:
            receipt_signatures[table] = _local_receipt_signature(adapter, table)
        tables[table] = _processing_relation(adapter, table, schema, public_table)
        pins[public_table or table] = pin

    if previous is None:
        citations, reads = PROCESSING_TABLES[:2]
        receipt = _receipt_pin(adapter, citations)
        public = _public_pin(adapter, citations)
        if citations not in available or (receipt is None and public is None):
            raise ValueError("Citation resolution requires selected native ETL receipts or verified public tables")
        outcomes = _public_pin(adapter, READ_OUTCOMES) if READ_OUTCOMES in available else None
        if receipt is not None:
            bind(citations, receipt)
            if pin := _receipt_pin(adapter, reads):
                bind(reads, pin)
                outcomes = None
        else:
            if outcomes is None:
                raise ValueError(f"Incomplete citation selection: select {READ_OUTCOMES} with {citations}")
            bind(citations, public, citations)
        if outcomes is not None:
            if not (outcomes.get("artifact_digest") or outcomes.get("generation_id")) or outcomes != public:
                raise ValueError("Citation read outcomes are outside the selected citation generation")
            bind(reads, outcomes, READ_OUTCOMES)

    if kind is not None and (parent := SOURCE_TABLES[kind]) in available:
        if kind in TEXT_SOURCES and _public_pin(adapter, parent) is not None:
            sources[kind] = _source_digest_relation(adapter, kind, TEXT_SOURCES[kind], receipt_signatures)
        elif kind not in TEXT_SOURCES:
            if pin := _receipt_pin(adapter, parent):
                bind(parent, pin)
            elif pin := _public_pin(adapter, parent):
                bind(parent, pin, parent)
        if kind not in sources and parent not in tables:
            raise ValueError(f"Citation source {parent} requires selected native ETL receipts or verified public tables")
    return {"tables": tables, "publication": pins, "sources": sources, "receipt_signatures": receipt_signatures}


def selected_citation_inputs(cursor):
    """Only a verified private binding can supply processing evidence to the tool."""
    record = _input_record(cursor)
    if record is None:
        raise ValueError("Citation resolution is missing its verified input binding")
    return record
