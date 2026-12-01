"""Native regulatory catalog rows and their receipts commit in one transaction.

Native subjects and shared receipts are the only catalog authority. Processing
reads return the exact retained source observations after validating their
current native subject joins; they never reconstruct an older storage format.
"""
from __future__ import annotations

from collections.abc import Collection, Sequence
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory, NamedTemporaryFile
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.comment_partitions import CommentRestoreFile, copy_restore_with_receipts
from spicy_regs.duckdb_settings import ExportResources
from spicy_regs.etl_receipts import RECEIPT_SCHEMA, rebind_receipt, read_with_receipts, subject_identity
from spicy_regs.native_types import described_schema
from spicy_regs.transforms.parquet_rows import write_rows
from spicy_regs.transforms.regulations_receipts import policy, write_records
from spicy_regs.transforms.regulations_shape import SOURCE_COLUMNS, TYPES

DATASETS = frozenset({'dockets', 'documents', 'comments'})


class CatalogConversionRefused(ValueError):
    """Conversion failed; the separately staged attempts survive transaction rollback."""
    def __init__(self, receipt_path):
        with NamedTemporaryFile(prefix='catalog-refusal-', suffix='.parquet', delete=False) as retained:
            self.receipt_path = Path(retained.name)
        shutil.copyfile(receipt_path, self.receipt_path)
        super().__init__('Catalog conversion refused source rows; source state was not changed')


def retain_refusal(con, error):
    """After rollback, persist only failed attempts; no subject becomes accepted."""
    while error is not None and not isinstance(error, CatalogConversionRefused):
        error = error.__cause__
    if error is None:
        return
    from . import iceberg
    try:
        con.execute(f'CREATE SCHEMA IF NOT EXISTS {iceberg._CATALOG_ALIAS}."{namespace()}"')
        with _transaction(con):
            con.execute(f'CREATE TABLE IF NOT EXISTS {receipts_table()} ({_ddl(RECEIPT_SCHEMA)})')
            con.execute(f"INSERT INTO {receipts_table()} SELECT * FROM read_parquet(?) WHERE outcome<>'accepted'",
                        [str(error.receipt_path)])
    except BaseException as persistence_error:
        error.add_note(f'Refusal receipts remain recoverable at {error.receipt_path}')
        raise error from persistence_error
    else:
        error.receipt_path.unlink(missing_ok=True)


def rejected_attempts(con, source, dataset, work, generation, *, reason):
    """Keep unselected exact source observations as processing evidence."""
    from spicy_regs.etl_receipts import ReceiptContext, failure_receipt, exact_json
    path = work / ('rejected-source-' + uuid4().hex + '.parquet')
    _copy(con, f'SELECT * FROM {source}', path, resources=_layout(dataset), ordered=False)
    def records():
        for i, row in enumerate(_rows(path)):
            witness = {'source_id': source, 'source_uri': None,
                       'sha256': sha256(exact_json(row).encode()).hexdigest(),
                       'locator': 'receipt.values.raw_source_record (canonical exact_json)',
                       'body_version': generation}
            context = ReceiptContext(generation, f'unselected-row:{i}', 'regulatory-catalog-native-v1',
                                     [witness], {'reason': reason})
            yield failure_receipt(policy(dataset), context, outcome='rejected', raw_fields={'raw_source_record': row})
    receipts = work / ('rejected-receipts-' + uuid4().hex + '.parquet')
    write_rows(records(), receipts, RECEIPT_SCHEMA)
    con.execute(f'INSERT INTO {receipts_table()} SELECT * FROM read_parquet(?)', [str(receipts)])


def supports(record_type):
    return record_type.name in DATASETS


def namespace():
    from . import iceberg
    return iceberg._namespace() + '_native'


def qualified(record_type):
    from . import iceberg
    return f'{iceberg._CATALOG_ALIAS}."{namespace()}"."{record_type.name}"'


def receipts_table():
    from . import iceberg
    return f'{iceberg._CATALOG_ALIAS}."{namespace()}"."etl_receipts"'


def _exists(con, name):
    # A failed SELECT on an absent Iceberg namespace caches that negative lookup
    # for the connection. Inspect metadata instead so a preview can precede DDL.
    import re
    parts = [part[1:-1].replace('""', '"') if part.startswith('"') else part
             for part in re.findall(r'"(?:[^"]|"")*"|[^.]+', name)]
    if len(parts) != 3:
        raise ValueError('Catalog existence lookup requires a qualified table name')
    return con.execute('SELECT 1 FROM information_schema.tables WHERE table_catalog=? '
                       'AND table_schema=? AND table_name=? LIMIT 1', parts).fetchone() is not None


def _ddl(schema):
    return ', '.join('"' + name.replace('"', '""') + '" ' + dtype for name, dtype in described_schema(schema))


def _layout(dataset):
    """Row-group targets for a whole-row copy of ``dataset``: bounded for comments, DuckDB's default otherwise.

    DuckDB 1.5.5 cuts a row group at 122,880 rows whatever its bytes, and the writer then holds that group's
    strings again in buffers it cannot spill. In the published comments (26,418,078 rows, 61 GB uncompressed)
    122,880 consecutive rows hold up to 1.1 GiB and ``text_content`` alone up to 866 MiB. The bounded layout cuts
    a group once 16 MB is buffered; the most one 2,048-row scan chunk can add is 158 MiB.
    """
    return ExportResources() if dataset == 'comments' else None


def _copy(con, sql, path, *, resources: ExportResources | None = None, parameters=None, ordered: bool = True):
    from .iceberg import _sql_str
    options = 'FORMAT PARQUET, COMPRESSION ZSTD'
    restore_order = False
    if (resources is not None and not ordered
            and con.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0]):
        con.execute('SET preserve_insertion_order = false')
        restore_order = True
    try:
        if resources is not None:
            options += f', ROW_GROUP_SIZE {resources.row_group_rows}'
            # DuckDB permits the byte target only when the caller allows reordering.
            if not con.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0]:
                options += f", ROW_GROUP_SIZE_BYTES '{_sql_str(resources.row_group_bytes)}'"
        statement = f"COPY ({sql}) TO '{_sql_str(str(path))}' ({options})"
        if parameters is None:
            con.execute(statement)
        else:
            con.execute(statement, parameters)
    finally:
        if restore_order:
            con.execute('SET preserve_insertion_order = true')


def _rows(path, *, columns=None):
    for batch in pq.ParquetFile(path).iter_batches(batch_size=2000, columns=columns):
        yield from batch.to_pylist()


def _validate_source_columns(con, source, dataset):
    """Require declared mapper input columns before retaining a source observation."""
    types = {r[0]: r[1] for r in con.execute(f'DESCRIBE SELECT * FROM {source}').fetchall()}
    held = set(types)
    wrong = [name for name, dtype in SOURCE_COLUMNS[dataset]
             if dtype == 'VARCHAR' and name in held and types[name] != 'VARCHAR']
    if wrong:
        raise ValueError(f'{dataset}: source string columns have incompatible types: {wrong}')
    unknown = held - {c for c, _ in SOURCE_COLUMNS[dataset]}
    if unknown:
        raise ValueError(f'{dataset}: unclassified source columns {sorted(unknown)}')
    return ', '.join(f'CAST("{name}" AS {dtype}) AS "{name}"' if name in held
                     else f'CAST(NULL AS {dtype}) AS "{name}"' for name, dtype in SOURCE_COLUMNS[dataset])


def normalize_source_record(dataset, row):
    """Validate and normalize the declared source fields without losing raw values."""
    key = policy(dataset).identity_fields[0]
    from datetime import date, datetime
    shaped = {}
    identity = row.get(key)
    if not isinstance(identity, str) or not identity.strip():
        raise ValueError(f'{dataset}: source identity must be nonblank text')
    for name, dtype in SOURCE_COLUMNS[dataset]:
        value = row.get(name)
        if isinstance(value, str) and dtype in {'INTEGER', 'BIGINT'}:
            import re
            if not re.fullmatch(r'[+-]?[0-9]+', value):
                raise ValueError(f'{dataset}.{name}: invalid integer')
            value = int(value)
        elif isinstance(value, str) and dtype == 'BOOLEAN':
            if value.lower() not in {'true', 'false'}:
                raise ValueError(f'{dataset}.{name}: invalid boolean')
            value = value.lower() == 'true'
        elif isinstance(value, str) and dtype == 'DATE':
            value = date.fromisoformat(value)
        elif isinstance(value, str) and dtype.startswith('TIMESTAMP'):
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        elif isinstance(value, str) and dtype == 'DOUBLE':
            value = float(value)
        shaped[name] = value
    return shaped


def _stage(con, source, dataset, work, generation, *, prior_receipts=None, bulk=True):
    from spicy_regs.etl_receipts import ReceiptContext
    source_path = work / 'source.parquet'
    restore = source if isinstance(source, CommentRestoreFile) else None
    source_label = restore.label if restore else source
    if restore:
        source = restore.scan(dataset)
    _validate_source_columns(con, source, dataset)  # Refuse unclassified columns before conversion.
    key = policy(dataset).identity_fields[0]
    source_query = f'SELECT * FROM {source}'
    has_prior = prior_receipts is not None and con.execute(f'SELECT 1 FROM {prior_receipts} LIMIT 1').fetchone() is not None
    if has_prior:
        source_query = f'SELECT s.*, w.receipt AS _prior_receipt FROM {source} s LEFT JOIN {prior_receipts} w USING ("{key}")'
    # Its private receipt writer reads these wide strings next. The caller's connection
    # and ordering settings are preserved.
    if restore and has_prior:
        schema = con.execute(source_query + " LIMIT 0").to_arrow_table().schema
        copy_restore_with_receipts(con, restore, prior_receipts, schema, source_path)
    else:
        _copy(con, source_query, source_path, resources=_layout(dataset))
    def observations():
        from spicy_regs.etl_receipts import exact_json
        for i, row in enumerate(_rows(source_path)):
            prior = row.pop('_prior_receipt', None)
            # The exact source record is retained in this receipt; its canonical bytes
            # remain reconstructable after temporary staging files are removed.
            witness = {'source_id': source_label, 'source_uri': None,
                       'sha256': sha256(exact_json(row).encode()).hexdigest(),
                       'locator': 'receipt.values.raw_source_record (canonical exact_json)',
                       'body_version': generation}
            context = ReceiptContext(generation, f'row:{i}', 'regulatory-catalog-native-v1', [witness])
            if prior is not None:
                from spicy_regs.etl_receipts import inherit_receipt
                context = inherit_receipt(context, prior)
            yield row, context
    records = observations()
    def normalized(row):
        return normalize_source_record(dataset, row)
    subject = receipts = None
    # Fresh Comments keeps one current original input and uses the batch mapper.
    # Replacements carry exact prior evidence through the shared row writer.
    if dataset == 'comments' and bulk and not has_prior:
        from spicy_regs import comments_bulk, etl_bulk
        from spicy_regs.etl_receipts import exact_json
        from spicy_regs.transforms.regulations_receipts import map_regulations_attempt
        def row_attempt(row, ordinal):
            witness = {'source_id': source_label, 'source_uri': None,
                       'sha256': sha256(exact_json(row).encode()).hexdigest(),
                       'locator': 'receipt.values.raw_source_record (canonical exact_json)',
                       'body_version': generation}
            context = ReceiptContext(generation, f'row:{ordinal}', 'regulatory-catalog-native-v1', [witness])
            return map_regulations_attempt(dataset, row, context, project=normalized)
        mapped = work / 'mapped'
        mapped.mkdir(parents=True, exist_ok=True)
        subject, receipts = mapped / 'comments.parquet', mapped / 'receipts.parquet'
        try:
            comments_bulk.write_bundle(source_path, subject, receipts, policy=policy(dataset),
                generation_id=generation, source_label=source_label, row_attempt=row_attempt)
        except etl_bulk.NotBulkEligible as error:
            etl_bulk.log_row_fallback("comments write", error, dataset=dataset)
            subject = receipts = None
    if subject is None:
        subject, receipts = write_records(dataset, records, work / 'mapped', project=normalized)
    if pq.ParquetFile(subject).metadata.num_rows != pq.ParquetFile(source_path).metadata.num_rows:
        source_path.unlink(missing_ok=True)
        raise CatalogConversionRefused(receipts)
    source_path.unlink(missing_ok=True)
    return subject, receipts


@contextmanager
def _transaction(con, *, retain_failed=False):
    con.execute('BEGIN')
    try:
        yield
        con.execute('COMMIT')
    except BaseException as error:
        try:
            con.execute('ROLLBACK')
        except Exception:
            pass
        if retain_failed:
            retain_refusal(con, error)
        raise


def initialized(con, dataset):
    """Selection requires one checked shared receipt for completed initialization."""
    if not _exists(con, receipts_table()):
        return False
    rows = con.execute(f"SELECT * FROM {receipts_table()} WHERE dataset=? "
                       "AND processor='regulatory-catalog-initialization-v1'",
                       [dataset]).to_arrow_table().to_pylist()
    if not rows:
        return False
    if len(rows) != 1:
        raise ValueError('Native catalog has ambiguous initialization receipts')
    row = rows[0]
    from spicy_regs.etl_receipts import exact_json, ReceiptContext, receipt_policies
    ReceiptContext(row['generation_id'], row['attempt_id'], row['processor'], row['witnesses'])
    rebind_receipt(row, generation_id=row['generation_id'])  # Verify the exact receipt digest.
    # The marker states that an empty catalog was initialized, once. A later field-policy version does not undo that:
    # comments moved to regulations-native-v2 on 2026-10-06 and the live marker is still v1 (every nightly check failed).
    # Any declared version of the dataset's policy lineage qualifies it.
    if (row['outcome'] != 'observed'
            or row['policy_version'] not in {p.policy_version for p in receipt_policies(policy(dataset))}
            or row['record_id'] is not None or row['subject_version'] is not None
            or row['processing_json'] != exact_json({'input_metadata': {'catalog_initialized': True}})):
        raise ValueError('Native catalog initialization receipt differs from field policy')
    return True


def _schema_difference(observed, declared) -> str:
    """Name what differs, so a refusal says which columns and types to migrate (it once said only "differs")."""
    held, wanted = dict(observed), dict(declared)
    parts = []
    if missing := [n for n, _ in declared if n not in held]:
        parts.append(f'missing {missing}')
    if extra := [n for n, _ in observed if n not in wanted]:
        parts.append(f'unexpected {extra}')
    if retyped := [f'{n}: {held[n]} != {wanted[n]}' for n, _ in declared if n in held and held[n] != wanted[n]]:
        parts.append(f'retyped {retyped}')
    if not parts:
        parts.append('same columns in a different order')
    return '; '.join(parts)


def schema_difference(con, record_type) -> str | None:
    """How the catalog table's ``DESCRIBE`` differs from the declared policy, or ``None``: the one schema rule."""
    observed = [(r[0], r[1]) for r in con.execute(f'DESCRIBE {qualified(record_type)}').fetchall()]
    declared = described_schema(policy(record_type.name).subject_schema)
    return None if observed == declared else _schema_difference(observed, declared)


def require_initialized(con, record_type):
    """Refuse an absent or merely prepared catalog; physical existence is not selection."""
    if not supports(record_type):
        raise ValueError(f'Unsupported regulatory catalog dataset: {record_type.name}')
    target = qualified(record_type)
    if not _exists(con, target) or not initialized(con, record_type.name):
        raise ValueError('Native catalog has no qualified initialization receipt')
    if difference := schema_difference(con, record_type):
        raise ValueError('Native catalog schema differs from declared policy: ' + difference)


def _remote_catalog(con):
    """True when ``con`` holds the R2 Data Catalog (type ``iceberg``), not a local DuckDB test or scratch catalog."""
    from . import iceberg
    kind = con.execute('SELECT type FROM duckdb_databases() WHERE database_name=?',
                       [iceberg._CATALOG_ALIAS]).fetchone()
    return kind is not None and kind[0] != 'duckdb'


def _published_generation(con, dataset):
    """The live family and digest publishing ``dataset`` when ``con`` holds the remote catalog, else ``None``."""
    from . import publication
    from spicy_regs.public_url import resolve_r2_base_url
    if not _remote_catalog(con):
        return None
    owner = publication.table_owner(publication.current_index(resolve_r2_base_url()), dataset + '.parquet')
    return None if owner is None else (owner[0], owner[1].get('artifactDigest'))


def ensure_native(con, record_type):
    """Initialize an empty native dataset; never read or migrate another namespace.

    Storage preparation and initialization are separate transactions because the
    Iceberg engine does not retain manifests from a multi-table CREATE+data commit.
    Readers require the checked initialization receipt, including after interruption.

    An empty dataset is initialized only when nothing publishes it. Otherwise writers would
    merge the day's rows into an empty table whose export loses the published population:
    the unseeded dockets table did exactly that from 2026-10-03 (run 42574758742). A
    published dataset is seeded from its generation (``scripts/rebuild_native_catalog.py``).
    """
    from . import iceberg
    if not supports(record_type):
        raise ValueError(f'Unsupported regulatory catalog dataset: {record_type.name}')
    dataset = record_type.name
    declared = policy(dataset)
    target = qualified(record_type)
    if _exists(con, target) and initialized(con, dataset):
        require_initialized(con, record_type)
        return
    if published := _published_generation(con, dataset):
        raise ValueError(f'Native catalog has no initialized {dataset} table, but family {published[0]} publishes it '
                         f'({published[1]}); seed the catalog from that generation instead of starting empty')
    con.execute(f'CREATE SCHEMA IF NOT EXISTS {iceberg._CATALOG_ALIAS}."{namespace()}"')
    with _transaction(con):
        con.execute(f'CREATE TABLE IF NOT EXISTS {receipts_table()} ({_ddl(RECEIPT_SCHEMA)})')
        con.execute(f'CREATE TABLE IF NOT EXISTS {target} ({_ddl(declared.subject_schema)})')
    with TemporaryDirectory(prefix='catalog-initialize-') as temporary, _transaction(con):
        if initialized(con, dataset):
            return
        if con.execute(f'SELECT count(*) FROM {target}').fetchone()[0]:
            raise ValueError('Uninitialized native catalog contains unselected rows')
        marker_path = _initialization_marker(dataset, Path(temporary) / 'initialization.parquet')
        con.execute(f'INSERT INTO {receipts_table()} SELECT * FROM read_parquet(?)', [str(marker_path)])
        require_initialized(con, record_type)


def _initialization_marker(dataset, path):
    """Write the one checked initialization receipt of an empty native dataset to ``path``."""
    from spicy_regs.etl_receipts import ReceiptContext, observation_receipt
    generation = 'initialize-' + uuid4().hex
    context = ReceiptContext(generation, 'initialize', 'regulatory-catalog-initialization-v1',
        [{'source_id': dataset, 'source_uri': None, 'sha256': None,
          'locator': 'empty native catalog initialization', 'body_version': generation}])
    marker = observation_receipt(policy(dataset), context, processing_fields={
        'input_metadata': {'catalog_initialized': True}})
    write_rows([marker], path, RECEIPT_SCHEMA)
    return path


def _restore_catalog_selection(con, dataset, subject, receipts, restored, generation, *, admitted=None):
    """Restore a single policy selection with the existing bounded receipt readers."""
    from spicy_regs.transforms.regulations_receipts import COMMENTS_PROMOTION_PROCESSOR, _processor_input

    declared = admitted or policy(dataset)
    if dataset == 'comments':
        from spicy_regs import comments_bulk, etl_bulk
        try:
            comments_bulk.restore_catalog(subject, receipts, restored, generation_id=generation, admitted=declared)
            return
        except etl_bulk.NotBulkEligible as error:
            etl_bulk.log_row_fallback("comments restore", error, dataset=dataset)

    def source_rows():
        processors = None
        if dataset == 'comments':
            has_promotions = con.execute(
                'SELECT 1 FROM read_parquet(?) WHERE processor=? LIMIT 1',
                [str(receipts), COMMENTS_PROMOTION_PROCESSOR],
            ).fetchone()
            if has_promotions:
                processors = comments_bulk.receipt_processors(subject, receipts, directory=restored.parent)
        for row in read_with_receipts([subject], [receipts], declared, generation_id=generation,
                                      processing_by_ordinal=dataset == 'comments'):
            processor = None
            if processors is not None:
                comment_id, processor = next(processors, (None, None))
                if comment_id != row['comment_id']:
                    raise ValueError('comments: receipt processors differ from the admitted subject order')
            yield _processor_input(dataset, row, processor=processor, selected=declared)
        if processors is not None and next(processors, None) is not None:
            raise ValueError('comments: receipt processors differ from the admitted subject order')

    write_rows(source_rows(), restored, pa.schema([(n, TYPES[t]) for n, t in SOURCE_COLUMNS[dataset]]))


def _restore_comments_catalog(con, subject, receipts, work, generation):
    """Verify v2 receipts against their exact subject before replaying a mixed catalog."""
    from spicy_regs.policy_migrations import earlier_policy
    from spicy_regs.transforms.regulations_shape import COMMENT_ATTACHMENT_METADATA

    restored = work / 'processing.parquet'
    v2 = earlier_policy('comments', 'regulations-native-v2')
    if not con.execute("SELECT 1 FROM read_parquet(?) WHERE policy_version=? LIMIT 1",
                       [str(receipts), v2.policy_version]).fetchone():
        _restore_catalog_selection(con, 'comments', subject, receipts, restored, generation)
        return [restored]

    # An original v2 accepted receipt selects a row only for verification. The strict reader
    # still checks its digest, natural key, exact historical subject version, and one-to-one join.
    from .iceberg import _sql_str

    subject_input = f"read_parquet('{_sql_str(str(subject))}')"
    receipts_input = f"read_parquet('{_sql_str(str(receipts))}')"
    legacy_receipts = f"SELECT * FROM {receipts_input} WHERE policy_version='{v2.policy_version}'"
    legacy_join = (f"FROM {subject_input} n {{join}} ({legacy_receipts}) r "
                   "ON n.comment_id=json_extract_string(r.identity_json, '$[1][0][1][1][1]')")
    legacy = legacy_join.format(join='SEMI JOIN')
    # Only the metadata fields were appended. Refuse any attempt to hide a populated field
    # by recasting an expanded row to the earlier Arrow schema.
    populated = ' OR '.join(f'a."{name}" IS NOT NULL' for _, name, _ in COMMENT_ATTACHMENT_METADATA)
    if con.execute(f'SELECT 1 {legacy} WHERE len(list_filter(n.attachments, a -> {populated})) > 0 LIMIT 1').fetchone():
        raise ValueError('comments: v2 receipt cannot attest to populated attachment metadata')

    current = policy('comments')
    if not pq.read_schema(subject).equals(current.subject_schema):
        raise ValueError('comments: catalog subject schema differs from the installed policy')
    attachments = dict(described_schema(v2.subject_schema))['attachments']
    subjects_query = f'SELECT n.* REPLACE (CAST(n.attachments AS {attachments}) AS attachments)'
    result = []
    for label, selected, subjects_query, input_receipts in (
        ('v2', v2, f'{subjects_query} {legacy}', legacy_receipts),
        ('v3', current, f'SELECT n.* {legacy_join.format(join="ANTI JOIN")}',
         f"SELECT * FROM {receipts_input} WHERE policy_version IS DISTINCT FROM '{v2.policy_version}'"),
    ):
        rows = work / f'{label}-subjects.parquet'
        evidence = work / f'{label}-receipts.parquet'
        output = work / f'{label}-processing.parquet'
        _copy(con, subjects_query, rows, resources=_layout('comments'), ordered=False)
        _copy(con, input_receipts, evidence, resources=_layout('comments'), ordered=False)
        _restore_catalog_selection(con, 'comments', rows, evidence, output, generation, admitted=selected)
        result.append(output)
    return result


def _drop_relation(con, name: str) -> None:
    """Drop a temporary table or view without aborting an active transaction on kind mismatch."""
    unquoted = name[1:-1].replace('""', '"') if name.startswith('"') and name.endswith('"') else name
    is_view = con.execute(
        'SELECT 1 FROM duckdb_views() WHERE temporary AND view_name = ? LIMIT 1', [unquoted]
    ).fetchone() is not None
    con.execute(f'DROP {"VIEW" if is_view else "TABLE"} {name}')


def _row_digest_sql(dataset: str, key_sql: str) -> str:
    """Narrow exact-value multiset key for ``EXCEPT ALL`` comparisons without wide-row hash spills."""
    packed = ', '.join(f'"{name}" := "{name}"' for name, _ in SOURCE_COLUMNS[dataset])
    return f'{key_sql}, sha256(to_json(struct_pack({packed}))) AS _row_sha256'


def _comment_footer_fields(schema):
    """Expected Parquet tree in footer order, including Iceberg list element IDs."""
    if schema['type'] != 'struct':
        raise ValueError('Expected an Iceberg struct for the comment schema')
    ids = set()
    types = {'string': ('BYTE_ARRAY', 'VARCHAR'), 'long': ('INT64', 'BIGINT'), 'int': ('INT32', 'INTEGER')}

    def field(name, dtype, required, field_id):
        if type(field_id) is not int or field_id <= 0 or field_id in ids or type(required) is not bool:
            raise ValueError('Invalid Iceberg comment field ID or nullability')
        ids.add(field_id)
        repetition = 'REQUIRED' if required else 'OPTIONAL'
        if isinstance(dtype, str):
            if dtype not in types:
                raise ValueError(f'Unsupported Iceberg comment type: {dtype}')
            physical, logical = types[dtype]
            yield name, field_id, repetition, None, physical, logical, False
        elif dtype['type'] == 'list':
            yield name, field_id, repetition, 1, None, None, True
            yield 'list', None, 'REPEATED', 1, None, None, False
            yield from field('element', dtype['element'], dtype['element-required'], dtype['element-id'])
        elif dtype['type'] == 'struct':
            yield name, field_id, repetition, len(dtype['fields']), None, None, False
            yield from children(dtype)
        else:
            raise ValueError('Unsupported Iceberg comment field type')

    def children(parent):
        for child in parent['fields']:
            yield from field(child['name'], child['type'], child['required'], child['id'])

    return list(children(schema))


def _legacy_comment_specs(current_schema, *, target_attachments_sql: str, schemas):
    """Return validated pre-migration comments schema specs that safely widen into the current schema."""
    from spicy_regs.policy_migrations import earlier_policy
    from spicy_regs.transforms.regulations_shape import COMMENT_ATTACHMENT_METADATA

    added = [name for _, name, _ in COMMENT_ATTACHMENT_METADATA]
    v2 = earlier_policy('comments', 'regulations-native-v2')
    v2_declared = described_schema(v2.subject_schema)
    specs = []
    for schema in schemas:
        if schema['schema-id'] == current_schema['schema-id'] or len(schema['fields']) != len(current_schema['fields']):
            continue
        if any(
            (s_field != c_field if c_field['name'] != 'attachments' else False)
            for s_field, c_field in zip(schema['fields'], current_schema['fields'], strict=True)
        ):
            continue
        s_att = next((f for f in schema['fields'] if f['name'] == 'attachments'), None)
        c_att = next((f for f in current_schema['fields'] if f['name'] == 'attachments'), None)
        if s_att is None or c_att is None:
            continue
        if (s_att.get('id'), s_att.get('name'), s_att.get('required')) != (
            c_att.get('id'), c_att.get('name'), c_att.get('required')
        ):
            continue
        s_type, c_type = s_att.get('type'), c_att.get('type')
        if not isinstance(s_type, dict) or not isinstance(c_type, dict):
            continue
        if (s_type.get('type'), s_type.get('element-id'), s_type.get('element-required')) != (
            'list', c_type.get('element-id'), c_type.get('element-required')
        ) or c_type.get('type') != 'list':
            continue
        s_elem_type, c_elem_type = s_type.get('element'), c_type.get('element')
        if (not isinstance(s_elem_type, dict) or not isinstance(c_elem_type, dict)
                or s_elem_type.get('type') != 'struct' or c_elem_type.get('type') != 'struct'):
            continue
        s_elem = s_elem_type.get('fields', [])
        c_elem = c_elem_type.get('fields', [])
        if (len(c_elem) != len(s_elem) + len(added)
                or s_elem != c_elem[:-len(added)]
                or [f.get('name') for f in c_elem[-len(added):]] != added
                or any(f.get('required') is not False for f in c_elem[-len(added):])):
            continue
        specs.append((
            _comment_footer_fields(schema),
            len(schema['fields']),
            v2_declared,
            f'p.* EXCLUDE (filename, file_row_number) REPLACE (CAST(p.attachments AS {target_attachments_sql}) AS attachments)',
        ))
    return specs


def _comment_read_projection(con, path: str, *, current_spec, legacy_specs) -> str:
    """Validate physical Parquet columns and Iceberg field IDs for ``path`` and return its SELECT projection."""
    footer = con.execute('''SELECT name, field_id, repetition_type, num_children, type, duckdb_type,
        coalesce(converted_type='LIST' OR logical_type LIKE 'ListType%', false)
        FROM parquet_schema(?) ORDER BY column_id''', [path]).fetchall()
    logical = [(r[0], r[1]) for r in con.execute(
        'DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)', [path]).fetchall()]
    matched_columns = False
    for expected_fields, top_count, expected_declared, projection in (current_spec, *legacy_specs):
        if logical != expected_declared:
            continue
        matched_columns = True
        if footer[1:] == expected_fields and footer[0][1:] == (None, 'REQUIRED', top_count, None, None, False):
            return projection
    if matched_columns:
        raise ValueError(f'Physical comment schema or field IDs differ in {path}')
    raise ValueError(f'Physical comment columns differ from declared policy in {path}')


def _copy_visible_comments(con, record_type, keys, where, subject):
    """Resolve positions through Iceberg deletes before reading selected physical subjects."""
    from . import iceberg
    addresses = '_comment_locations_' + uuid4().hex
    target = qualified(record_type)
    con.execute(f'''CREATE TEMP TABLE {addresses} AS SELECT comment_id, filename, file_row_number
        FROM {target} WHERE comment_id IN (SELECT comment_id FROM {keys})''')
    try:
        count, distinct_keys, distinct_positions, invalid = con.execute(f'''SELECT count(*),
            count(DISTINCT comment_id), count(DISTINCT (filename, file_row_number)),
            count(*) FILTER (WHERE filename IS NULL OR file_row_number IS NULL OR file_row_number < 0
                                   OR ({where}) IS NOT TRUE) FROM {addresses}''').fetchone()
        expected = con.execute(f'SELECT count(*) FROM {keys}').fetchone()[0]
        if invalid or not (expected == count == distinct_keys == distinct_positions):
            raise ValueError('Missing, duplicate or out-of-scope visible comment location')
        bounds = con.execute(f'SELECT filename, count(*), min(file_row_number), max(file_row_number) '
                             f'FROM {addresses} GROUP BY filename').fetchall()
        paths = [path for path, _, _, _ in bounds]
        if not paths or any(not (p.startswith('s3://') or Path(p).is_absolute())
                            or any(c in p for c in '*?[]{}') for p in paths):
            raise ValueError('Expected literal comment data file paths')
        metadata = iceberg._table_metadata(con, record_type, namespace=namespace())
        schema, = [s for s in metadata['schemas'] if s['schema-id'] == metadata['current-schema-id']]
        declared = described_schema(policy('comments').subject_schema)
        current_spec = (_comment_footer_fields(schema), len(schema['fields']), declared,
                        'p.* EXCLUDE (filename, file_row_number)')
        legacy_specs = _legacy_comment_specs(
            schema, target_attachments_sql=dict(declared)['attachments'], schemas=metadata['schemas'],
        )
        # Validate each file independently so mixed pre/post-migration Parquet schemas never collide,
        # and verify per-file row counts before projecting bounded row ranges.
        scan = 'read_parquet(?, filename=true, file_row_number=true, hive_partitioning=false)'
        join = f'FROM {scan} p SEMI JOIN {addresses} a USING (filename, file_row_number, comment_id)'
        queries = []
        parameters = []
        for path, file_count, first, last in bounds:
            projection = _comment_read_projection(con, path, current_spec=current_spec, legacy_specs=legacy_specs)
            bound_filter = 'WHERE p.file_row_number BETWEEN ? AND ? AND p.filename=?'
            if con.execute(f'SELECT count(*) {join} {bound_filter}', [path, first, last, path]).fetchone()[0] != file_count:
                raise ValueError('Raw comment key or position differs from the visible Iceberg location')
            queries.append(f'SELECT {projection} {join} {bound_filter}')
            parameters.extend([path, first, last, path])
        _copy(con, ' UNION ALL '.join(queries), subject, parameters=parameters,
              resources=_layout('comments'), ordered=False)
    finally:
        con.execute(f'DROP TABLE {addresses}')


def processing_table(con, record_type, *, where: str | None = None, in_transaction=False,
                     selected_receipts: Path | None = None, include_comment_promotion=False,
                     output_dir: Path | None = None, location_keys: str | None = None,
                     expected_receipts: Path | None = None):
    """Return exact retained mapper observations after checking native subject joins.

    The receipt owns the original processing input. Native business columns are
    not converted back into strings or JSON to manufacture an older table shape.
    A caller-owned ``selected_receipts`` file retains the original accepted
    receipts from this same read for history inheritance, before rebinding.
    When ``output_dir`` is supplied, restored Parquet file(s) are kept there and
    exposed as a temporary view so wide rows are not materialized in DuckDB RAM.
    """
    from . import iceberg
    from contextlib import nullcontext
    dataset = record_type.name
    if include_comment_promotion and dataset != 'comments':
        raise ValueError('Only comments have attachment promotion receipts')
    target = qualified(record_type)
    temporary_name = '_processing_' + dataset + '_' + uuid4().hex
    predicate = f' WHERE {where}' if where else ''
    with TemporaryDirectory(prefix='catalog-read-') as temporary:
        work = Path(temporary)
        with (nullcontext() if in_transaction else _transaction(con)):
            generation = 'read-' + uuid4().hex
            require_initialized(con, record_type)
            subject = work / 'subjects.parquet'
            if location_keys is None:
                _copy(con, f'SELECT * FROM {target}{predicate}', subject, resources=_layout(dataset), ordered=False)
            else:
                if dataset != 'comments' or not where or not in_transaction:
                    raise ValueError('Physical comment readback requires a scoped write transaction')
                _copy_visible_comments(con, record_type, location_keys, where, subject)
            ids = work / 'identities.parquet'
            if where:
                declared = policy(dataset)
                columns = list(declared.identity_fields) if dataset == 'comments' else None
                write_rows(({'record_id': subject_identity(declared, row)[0]}
                            for row in _rows(subject, columns=columns)),
                           ids, pa.schema([('record_id', pa.string())]))
            raw_receipts = selected_receipts if selected_receipts is not None else work / 'selected-receipts.parquet'
            # Full reads also detect orphan receipts (for example an unpaired DELETE).
            # Scoped reads join only selected identities and avoid restoring unrelated agencies.
            selected_ids = (f" SEMI JOIN read_parquet('{iceberg._sql_str(str(ids))}') i USING (record_id)"
                            if where else '')
            receipt_predicate = f"r.dataset='{dataset}' AND r.outcome='accepted'"
            parameters = None
            if where:
                # Hashed identities span nearly every file's bounds. Read only
                # narrow headers first; generation bounds can then prune payload
                # files. Both reads retain the same transaction and exact IDs.
                generations = con.execute(
                    f'SELECT DISTINCT r.generation_id FROM {receipts_table()} r{selected_ids} '
                    f'WHERE {receipt_predicate}').fetchall()
                parameters = [value for (value,) in generations if value is not None]
                choices = []
                if parameters:
                    choices.append('r.generation_id IN (' + ','.join('?' for _ in parameters) + ')')
                if any(value is None for (value,) in generations):
                    choices.append('r.generation_id IS NULL')
                # Malformed generations remain selected for the reference reader
                # to refuse; duplicate accepted receipts also remain visible.
                receipt_predicate += ' AND (' + (' OR '.join(choices) or 'FALSE') + ')'
            _copy(con, f"SELECT r.* FROM {receipts_table()} r{selected_ids} "
                       f'WHERE {receipt_predicate}', raw_receipts, resources=_layout(dataset),
                  parameters=parameters, ordered=False)
            if expected_receipts is not None:
                # rebind_receipt verifies the full original body against receipt_id before changing generation.
                if con.execute('''SELECT 1 FROM (
                    SELECT record_id, generation_id, receipt_id, 1 AS n FROM read_parquet(?)
                    UNION ALL SELECT record_id, generation_id, receipt_id, -1 FROM read_parquet(?)
                ) GROUP BY record_id, generation_id, receipt_id HAVING sum(n) <> 0 LIMIT 1''',
                               [str(raw_receipts), str(expected_receipts)]).fetchone():
                    raise ValueError('Accepted comment receipts differ from the staged write')
            receipts = work / 'receipts.parquet'
            write_rows((rebind_receipt(row, generation_id=generation) for row in _rows(raw_receipts)),
                       receipts, RECEIPT_SCHEMA, batch_size=500 if dataset == 'comments' else 2_000)
            if dataset == 'comments':
                restored = _restore_comments_catalog(con, subject, receipts, work, generation)
            else:
                restored = [work / 'processing.parquet']
                _restore_catalog_selection(con, dataset, subject, receipts, restored[0], generation)
            paths = [str(path) for path in restored]
            if include_comment_promotion:
                from spicy_regs.transforms.regulations_receipts import (
                    COMMENTS_PROMOTION_PROCESSOR,
                    has_comments_promotion_ancestor,
                )
                # Read the actual selected receipt before the replay rebind adds diagnostic history.
                # First filter by processor and candidate marker in DuckDB; verify lineage only for
                # ordinary receipts with a possible promotion predecessor.
                ancestor_ids = work / 'promotion-ancestors.parquet'
                candidates = con.execute("""
                    SELECT json_extract_string(identity_json, '$[1][0][1][1][1]') AS comment_id,
                           r AS receipt
                    FROM read_parquet(?) r
                    WHERE processor='regulatory-catalog-native-v1' AND contains(diagnostic_json, ?)
                """, [str(raw_receipts), COMMENTS_PROMOTION_PROCESSOR]).to_arrow_reader(500)
                write_rows(
                    ({'comment_id': row['comment_id']} for batch in candidates for row in batch.to_pylist()
                     if has_comments_promotion_ancestor(row['receipt'])),
                    ancestor_ids, pa.schema([('comment_id', pa.string())]),
                )
                promotion_sql = """
                    SELECT p.*, r.comment_id IS NOT NULL AS _promoted_v2
                    FROM read_parquet(?) p
                    LEFT JOIN (
                        SELECT json_extract_string(identity_json, '$[1][0][1][1][1]') AS comment_id
                        FROM read_parquet(?)
                        WHERE policy_version='regulations-native-v2' AND processor=?
                        UNION ALL
                        SELECT comment_id FROM read_parquet(?)
                    ) r USING (comment_id)
                """
                promotion_params = [paths, str(raw_receipts), COMMENTS_PROMOTION_PROCESSOR, str(ancestor_ids)]
                if output_dir is not None:
                    dest_dir = Path(output_dir)
                    dest_dir.mkdir(parents=True, exist_ok=True)
                    out_path = dest_dir / f'{temporary_name}.parquet'
                    _copy(con, promotion_sql, out_path, resources=_layout(dataset),
                          parameters=promotion_params, ordered=False)
                    con.execute(
                        f'CREATE TEMP VIEW "{temporary_name}" AS SELECT * FROM '
                        f"read_parquet('{iceberg._sql_str(str(out_path))}')"
                    )
                else:
                    con.execute(f'CREATE TEMP TABLE "{temporary_name}" AS {promotion_sql}', promotion_params)
            elif output_dir is not None:
                dest_dir = Path(output_dir)
                dest_dir.mkdir(parents=True, exist_ok=True)
                kept: list[Path] = []
                for index, path in enumerate(restored):
                    dest = dest_dir / f'{temporary_name}-{index}.parquet'
                    shutil.move(str(path), str(dest))
                    kept.append(dest)
                quoted = ', '.join(f"'{iceberg._sql_str(str(path))}'" for path in kept)
                con.execute(f'CREATE TEMP VIEW "{temporary_name}" AS SELECT * FROM read_parquet([{quoted}])')
            else:
                con.execute(f'CREATE TEMP TABLE "{temporary_name}" AS SELECT * FROM read_parquet(?)', [paths])
    return '"' + temporary_name + '"'


def _append_restore_receipts(con, path: Path, expected_rows: int):
    """Append the admitted receipt file in order, on the caller's transaction."""
    from spicy_regs import etl_bulk

    relation = '_undo_receipt_slice_' + uuid4().hex
    inserted = 0
    with pq.ParquetFile(path) as parquet:
        if parquet.metadata.num_rows != expected_rows or not parquet.schema_arrow.equals(RECEIPT_SCHEMA):
            raise ValueError('Staged restore receipts differ from the expected count or schema')
        for piece in etl_bulk._source_pieces(parquet, etl_bulk._BATCH, etl_bulk._INSERT_BYTES):
            # A consumed stream releases its batch even while DuckDB retains the
            # transactional view definition until commit.
            con.register(relation, pa.RecordBatchReader.from_batches(piece.schema, [piece]))
            try:
                added, = con.execute(f'INSERT INTO {receipts_table()} SELECT * FROM {relation}').fetchone()
                if added != piece.num_rows:
                    raise RuntimeError('Catalog did not insert every row of the restore receipt slice')
            except BaseException as error:
                try:
                    con.unregister(relation)
                except Exception as cleanup:
                    error.add_note(f'Could not unregister {relation}: {cleanup}')
                raise
            con.unregister(relation)
            inserted += added
    if inserted != expected_rows:
        raise RuntimeError('Catalog did not insert every staged restore receipt')


def replace_native(con, record_type, source, *, expected_prior=None, scope=None, expected_snapshot=None,
                   in_transaction=False, delete_scope=False, rejected_source=None,
                   source_files: Sequence[str] | None = None, before_files: Collection[str] | None = None,
                   file_column: str = 'filename'):
    """Replace selected rows and current receipts in one multi-table catalog commit."""
    from . import iceberg
    from contextlib import nullcontext
    if source_files is None:
        if before_files is not None:
            raise ValueError('before_files requires source_files')
        file_col_sql = source_files_sql = verified_file_scope = None
    else:
        if isinstance(source_files, (str, bytes)) or not source_files:
            raise ValueError('File-scoped catalog replacement requires a non-empty sequence of source_files')
        if before_files is None or isinstance(before_files, (str, bytes)):
            raise ValueError('File-scoped catalog replacement requires before_files')
        if delete_scope:
            raise ValueError('File-scoped catalog replacement cannot be combined with delete_scope')
        if not isinstance(file_column, str) or not file_column.strip():
            raise ValueError('File-scoped catalog replacement requires a nonblank file_column')
        file_col_sql = '"' + file_column.replace('"', '""') + '"'
        unique_source_files = list(dict.fromkeys(source_files))
        source_files_sql = ', '.join(f"'{iceberg._sql_str(path)}'" for path in unique_source_files)
        if before_files:
            before_files_sql = ', '.join(f"'{iceberg._sql_str(path)}'" for path in sorted(set(before_files)))
            verified_file_scope = f'({file_col_sql} IN ({source_files_sql}) OR {file_col_sql} NOT IN ({before_files_sql}))'
        else:
            verified_file_scope = None
    if not in_transaction:
        ensure_native(con, record_type)
    stage_source = source
    if isinstance(source, CommentRestoreFile):
        source = source.scan(record_type.name)
    key = record_type.dedup_key
    key_sql = '"' + key.replace('"', '""') + '"'
    scope_sql = iceberg._scope_predicate(record_type, scope)
    count, distinct, missing, outside = con.execute(f'''SELECT count(*), count(DISTINCT {key_sql}),
        count(*) FILTER (WHERE {key_sql} IS NULL OR trim({key_sql})=''),
        count(*) FILTER (WHERE ({scope_sql}) IS NOT TRUE) FROM {source}''').fetchone()
    if missing or count != distinct or outside:
        raise ValueError('Catalog replacements require distinct, nonblank identities within scope')
    if delete_scope and not scope:
        raise ValueError('Replacing a whole scope requires an explicit scope')
    if not count and not delete_scope and rejected_source is None:
        return
    with TemporaryDirectory(prefix='catalog-replace-') as temporary:
        work = Path(temporary)
        generation = 'write-' + uuid4().hex
        with (nullcontext() if in_transaction else _transaction(con, retain_failed=True)):
            if expected_snapshot is not None and iceberg._read_snapshot(con, record_type) != expected_snapshot:
                raise RuntimeError('Catalog snapshot changed after preparation; rerun the operation')
            if source_files_sql is not None:
                if con.execute(
                    f'SELECT 1 FROM {qualified(record_type)} '
                    f'WHERE {key_sql} IN (SELECT {key_sql} FROM {source}) '
                    f'AND ({file_col_sql} NOT IN ({source_files_sql}) OR {file_col_sql} IS NULL) LIMIT 1'
                ).fetchone():
                    raise ValueError('Catalog replacement identity exists outside source_files')
            prior_where = scope_sql if delete_scope else f'{key_sql} IN (SELECT {key_sql} FROM {source}) AND {scope_sql}'
            table_prior_where = (
                f'{file_col_sql} IN ({source_files_sql}) AND ({prior_where})'
                if source_files_sql is not None else prior_where
            )
            selected_receipts = work / 'prior-receipts.parquet'
            prior_dir = work / 'prior-processing'
            prior = processing_table(con, record_type, where=table_prior_where, in_transaction=True,
                                     selected_receipts=selected_receipts, output_dir=prior_dir)
            row_digest = _row_digest_sql(record_type.name, key_sql)
            if expected_prior is not None:
                expected_columns = _validate_source_columns(con, expected_prior, record_type.name)
                expected_prior = f'(SELECT {expected_columns} FROM {expected_prior} WHERE {prior_where})'
                delta = con.execute(f'''SELECT count(*) FROM (
                    (SELECT {row_digest} FROM {prior} EXCEPT ALL SELECT {row_digest} FROM {expected_prior})
                    UNION ALL
                    (SELECT {row_digest} FROM {expected_prior} EXCEPT ALL SELECT {row_digest} FROM {prior})
                )''').fetchone()[0]
                if delta:
                    raise RuntimeError('Catalog changed after preparation; rerun the operation')
            if scope and con.execute(f'SELECT 1 FROM {qualified(record_type)} WHERE {key_sql} IN '
                                     f'(SELECT {key_sql} FROM {source}) AND ({scope_sql}) IS NOT TRUE LIMIT 1').fetchone():
                raise ValueError('Catalog replacement identity belongs to another scope')
            identities = work / 'prior-identities.parquet'
            reader = con.execute(f'SELECT {key_sql} FROM {prior}').to_arrow_reader(2000)
            write_rows(({'record_id': subject_identity(policy(record_type.name), row)[0], key: row[key]}
                        for batch in reader for row in batch.to_pylist()), identities,
                       pa.schema([('record_id', pa.string()), (key, pa.string())]))
            prior_receipts = '_prior_receipts_' + uuid4().hex
            # Reuse the exact originals already selected and admitted above without materializing wide
            # receipts in RAM. Rebound read receipts would manufacture an extra history entry.
            con.execute(
                f'CREATE TEMP VIEW {prior_receipts} AS SELECT i.{key_sql}, r AS receipt '
                f"FROM read_parquet('{iceberg._sql_str(str(selected_receipts))}') r "
                f"JOIN read_parquet('{iceberg._sql_str(str(identities))}') i USING (record_id) "
                f"WHERE r.dataset='{iceberg._sql_str(record_type.name)}' AND r.outcome='accepted'"
            )
            subject, receipts = _stage(con, stage_source, record_type.name, work, generation,
                                      prior_receipts=prior_receipts)
            native = '_native_replacement_' + uuid4().hex
            pending = '_receipt_replacement_' + uuid4().hex
            con.execute(f"CREATE TEMP VIEW {native} AS SELECT * FROM read_parquet('{iceberg._sql_str(str(subject))}')")
            con.execute(f"CREATE TEMP VIEW {pending} AS SELECT * FROM read_parquet('{iceberg._sql_str(str(receipts))}')")
            if delete_scope:
                removed = work / 'removed-identities.parquet'
                from spicy_regs.transforms.regulations_shape import shape_record
                write_rows(({'record_id': subject_identity(policy(record_type.name), shape_record(record_type.name, row))[0]}
                            for batch in con.execute(f'SELECT * FROM {prior} WHERE {key_sql} NOT IN '
                                                   f'(SELECT {key_sql} FROM {source})').to_arrow_reader(2000)
                            for row in batch.to_pylist()),
                           removed, pa.schema([('record_id', pa.string())]))
                from spicy_regs.etl_receipts import retire_receipt
                retired = work / 'retired-receipts.parquet'
                prior_rows = con.execute(f'SELECT receipt FROM {prior_receipts} WHERE "{key}" NOT IN '
                                         f'(SELECT {key_sql} FROM {source})').to_arrow_reader(2000)
                write_rows((retire_receipt(row['receipt'], generation_id=generation,
                                          reason='explicit scope replacement')
                            for batch in prior_rows for row in batch.to_pylist()), retired, RECEIPT_SCHEMA)
                con.execute(f'INSERT INTO {receipts_table()} SELECT * FROM read_parquet(?)', [str(retired)])
                con.execute(f'DELETE FROM {receipts_table()} WHERE dataset=? AND outcome=\'accepted\' AND record_id IN '
                            '(SELECT record_id FROM read_parquet(?))', [record_type.name, str(removed)])
                con.execute(f'DELETE FROM {qualified(record_type)} WHERE {scope_sql} AND {key_sql} NOT IN '
                            f'(SELECT {key_sql} FROM {source})')
            _drop_relation(con, prior)
            shutil.rmtree(prior_dir, ignore_errors=True)
            con.execute(f'DROP VIEW {prior_receipts}')
            selected_receipts.unlink(missing_ok=True)
            columns = policy(record_type.name).subject_schema.names
            assignments = ', '.join(f'"{c}"=s."{c}"' for c in columns)
            names = ', '.join(f'"{c}"' for c in columns)
            values = ', '.join(f's."{c}"' for c in columns)
            merge_on = f't.{key_sql}=s.{key_sql}'
            if source_files_sql is not None:
                merge_on += f' AND t.{file_col_sql} IN ({source_files_sql})'
            changed = con.execute(f'''MERGE INTO {qualified(record_type)} t USING {native} s ON {merge_on}
                WHEN MATCHED THEN UPDATE SET {assignments}
                WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})''').fetchone()[0]
            if changed != count:
                raise RuntimeError('Catalog replacement changed an unexpected number of rows')
            con.execute(f'DROP VIEW {native}')
            subject.unlink(missing_ok=True)
            con.execute(f'''DELETE FROM {receipts_table()} WHERE dataset=? AND outcome='accepted'
                AND record_id IN (SELECT record_id FROM {pending})''', [record_type.name])
            if isinstance(stage_source, CommentRestoreFile) and count:
                _append_restore_receipts(con, receipts, count)
            else:
                con.execute(f'INSERT INTO {receipts_table()} SELECT * FROM {pending}')
            con.execute(f'DROP VIEW {pending}')
            physical = count > 0 and record_type.name == 'comments' and source_files is not None and file_column == 'filename'
            if not physical:
                receipts.unlink(missing_ok=True)
            if rejected_source is not None:
                rejected_attempts(con, rejected_source, record_type.name, work, generation,
                                  reason='not selected: duplicate or not newer than current subject')
            verified_where = f'{key_sql} IN (SELECT {key_sql} FROM {source})'
            if verified_file_scope is not None:
                verified_where = f'{verified_file_scope} AND {verified_where}'
            verified_dir = work / 'verified-processing'
            verified = processing_table(con, record_type, where=verified_where, in_transaction=True,
                                        output_dir=verified_dir, location_keys=source if physical else None,
                                        expected_receipts=receipts if physical else None)
            source_columns = _validate_source_columns(con, source, record_type.name)
            comparison = f'(SELECT {source_columns} FROM {source})'
            delta = con.execute(f'''SELECT count(*) FROM (
                (SELECT {row_digest} FROM {verified} EXCEPT ALL SELECT {row_digest} FROM {comparison})
                UNION ALL
                (SELECT {row_digest} FROM {comparison} EXCEPT ALL SELECT {row_digest} FROM {verified})
            )''').fetchone()[0]
            if delta:
                raise RuntimeError('Catalog replacement changed source values')
            _drop_relation(con, verified)
            shutil.rmtree(verified_dir, ignore_errors=True)


#: Columns regulations-native-v2 inserted into the v1 comments table (6th, 20th, 21st of 24).
V2_COMMENT_COLUMNS = frozenset({'comment_reference_values_json', 'text_extraction_status', 'pdf_extraction_results_json'})


#: A published receipt file may carry its own catalog's marker; the rebuild writes exactly one fresh marker instead.
_NOT_MARKER = "processor <> 'regulatory-catalog-initialization-v1'"


def rebuild_state(con, record_type):
    """Classify the live comments catalog for a rebuild; refuse any state a rerun cannot safely continue.

    ``v1`` (the 21-column table), ``absent`` (dropped, receipts gone), ``empty`` (v2 table, nothing in it) are
    writable states; ``done`` is a finished v2 catalog. Rows or receipts without the marker are a partial copy.
    """
    dataset = record_type.name
    target = qualified(record_type)
    declared = described_schema(policy(dataset).subject_schema)
    receipts = (con.execute(f'SELECT count(*) FROM {receipts_table()} WHERE dataset=?', [dataset]).fetchone()[0]
                if _exists(con, receipts_table()) else 0)
    if not _exists(con, target):
        if receipts:
            raise ValueError(f'{dataset} receipts exist without a catalog table; refusing a partial state')
        return 'absent'
    observed = [(r[0], r[1]) for r in con.execute(f'DESCRIBE {target}').fetchall()]
    if observed == declared:
        if not con.execute(f'SELECT count(*) FROM {target}').fetchone()[0] and not receipts:
            return 'empty'
        if initialized(con, dataset):
            return 'done'
        raise ValueError('Native catalog holds rows or receipts without an initialization marker (partial copy)')
    if observed == [column for column in declared if column[0] not in V2_COMMENT_COLUMNS]:
        return 'v1'
    raise ValueError(f'Live {dataset} columns are neither the v1 nor the declared v2 shape: {observed}')


def rebuild_native(con, record_type, pair, *, expected_snapshot, expected_prior, dry_run=False):
    """Recreate the comments catalog in the declared (v2) shape from the published generation, in bulk.

    ``pair`` is the verified published subject and receipt files; ``expected_prior`` is the published subject
    Parquet the live v1 catalog must equal on the columns they share. Guards, in order: published pair shape;
    live state; snapshot pin; per-key SHA-256 equality of the shared columns. Then transaction A drops the v1
    table and its receipts (snapshot rechecked), B creates the v2 table, C inserts rows, their receipts verbatim
    and one initialization marker. A rerun resumes from ``absent`` or ``empty``. ``dry_run`` does every read and
    check and writes nothing. Returns the plan.
    """
    from . import iceberg
    dataset = record_type.name
    if dataset != 'comments':
        raise ValueError('rebuild_native rebuilds only the comments catalog')
    declared = policy(dataset)
    columns = declared.subject_schema.names
    key = '"' + record_type.dedup_key + '"'
    if pair.dataset != dataset:
        raise ValueError('Published pair belongs to another dataset')
    (subjects,) = pair.subjects
    if not Path(subjects).samefile(expected_prior):
        raise ValueError('Expected prior must be the same published subject that will be copied')
    # Published pair: exactly the declared columns, one accepted receipt per subject row.
    if not pq.read_schema(subjects).equals(declared.subject_schema, check_metadata=False):
        raise ValueError('Published subject schema differs from the declared policy')
    if not pq.read_schema(pair.receipts).equals(RECEIPT_SCHEMA, check_metadata=False):
        raise ValueError('Published receipt schema differs from the declared schema')
    rows = pq.ParquetFile(subjects).metadata.num_rows
    receipt_rows, accepted = con.execute(
        f"SELECT count(*), count(*) FILTER (WHERE outcome='accepted') FROM read_parquet(?) WHERE dataset=? AND {_NOT_MARKER}",
        [str(pair.receipts), dataset]).fetchone()
    if accepted != rows:
        raise ValueError(f'Published receipts hold {accepted} accepted {dataset} rows for {rows} subjects')
    state = rebuild_state(con, record_type)
    if state == 'done':
        raise ValueError('Native catalog is already rebuilt; use the readback to verify it')
    plan = {'state': state, 'target': qualified(record_type), 'receipts_table': receipts_table(), 'rows': rows,
            'receipt_rows': receipt_rows, 'dry_run': dry_run}
    if state == 'v1':
        if expected_snapshot is None:
            raise ValueError('A v1 rebuild requires the catalog snapshot captured at preparation')
        namespace_name = iceberg._catalog_namespace(record_type)
        if iceberg._read_pair_snapshot(con, record_type, namespace=namespace_name) != expected_snapshot:
            raise RuntimeError('Catalog snapshot changed after preparation; rerun the operation')
        shared = [c for c in columns if c not in V2_COMMENT_COLUMNS]
        row = 'ROW(' + ', '.join('"' + c.replace('"', '""') + '"' for c in shared) + ')'
        live_count, live_keys, pub_count, pub_keys, mismatched = con.execute(f'''
            WITH l AS (SELECT {key} AS k, sha256(CAST({row} AS VARCHAR)) AS h FROM {plan['target']}),
                 p AS (SELECT {key} AS k, sha256(CAST({row} AS VARCHAR)) AS h FROM read_parquet(?))
            SELECT (SELECT count(*) FROM l), (SELECT count(DISTINCT k) FROM l),
                   (SELECT count(*) FROM p), (SELECT count(DISTINCT k) FROM p),
                   (SELECT count(*) FROM l FULL JOIN p ON l.k=p.k
                    WHERE l.k IS NULL OR p.k IS NULL OR l.h IS DISTINCT FROM p.h)''',
            [str(expected_prior)]).fetchone()
        if not (live_count == live_keys == pub_count == pub_keys) or mismatched:
            raise RuntimeError(f'Live catalog differs from the published subject: live {live_count} rows '
                               f'({live_keys} keys), published {pub_count} ({pub_keys}), {mismatched} mismatched keys')
        plan['live_rows'] = live_count
    if dry_run:
        return plan
    from loguru import logger
    logger.info('Rebuilding {}: {} rows, {} receipts (+1 marker); state {}', plan['target'], rows, accepted, state)
    names = ', '.join(f'"{c}"' for c in columns)
    receipt_names = ', '.join(f'"{c}"' for c in RECEIPT_SCHEMA.names)
    if state == 'v1':
        with _transaction(con):
            if iceberg._read_pair_snapshot(con, record_type, namespace=namespace()) != expected_snapshot:
                raise RuntimeError('Catalog snapshot changed after preparation; rerun the operation')
            con.execute(f'DELETE FROM {receipts_table()} WHERE dataset=?', [dataset])
            con.execute(f'DROP TABLE {plan["target"]}')
    if state in ('v1', 'absent'):
        con.execute(f'CREATE SCHEMA IF NOT EXISTS {iceberg._CATALOG_ALIAS}."{namespace()}"')
        with _transaction(con):  # The engine drops manifests of a CREATE+data commit.
            con.execute(f'CREATE TABLE IF NOT EXISTS {receipts_table()} ({_ddl(RECEIPT_SCHEMA)})')
            con.execute(f'CREATE TABLE {plan["target"]} ({_ddl(declared.subject_schema)})')
    with TemporaryDirectory(prefix='catalog-rebuild-') as temporary, _transaction(con):
        if (con.execute(f'SELECT count(*) FROM {plan["target"]}').fetchone()[0]
                or con.execute(f'SELECT count(*) FROM {receipts_table()} WHERE dataset=?', [dataset]).fetchone()[0]):
            raise ValueError('Rebuild target is not empty; refusing to append to a partial copy')
        marker = _initialization_marker(dataset, Path(temporary) / 'initialization.parquet')
        inserted = con.execute(f'INSERT INTO {plan["target"]} ({names}) SELECT {names} FROM read_parquet(?)',
                               [str(subjects)]).fetchone()[0]
        carried = con.execute(f'INSERT INTO {receipts_table()} ({receipt_names}) SELECT {receipt_names} '
                              f'FROM read_parquet(?) WHERE dataset=? AND {_NOT_MARKER}', [str(pair.receipts), dataset]).fetchone()[0]
        if inserted != rows or carried != receipt_rows:
            raise RuntimeError(f'Rebuild copied {inserted} rows and {carried} receipts, expected {rows} and {receipt_rows}')
        con.execute(f'INSERT INTO {receipts_table()} SELECT * FROM read_parquet(?)', [str(marker)])
        require_initialized(con, record_type)
    return plan


def verify_rebuilt(con, record_type, pair, *, smoke=True):
    """Check schemas/counts and a small deterministic sample against the verified published files.

    Compare every field of the first/middle/last subjects and their accepted receipts, plus the first
    nonaccepted receipt when present. This is sampled readback, not full-corpus validation. No full catalog
    export or second full-corpus validation database is built. The smallest-docket processing smoke uses a
    small validator and is capped at 100 rows within one catalog transaction.
    """
    dataset = record_type.name
    declared = policy(dataset)
    if dataset != 'comments' or pair.dataset != dataset:
        raise ValueError('Rebuild readback requires the comments pair')
    (subjects,) = pair.subjects
    rows = pq.ParquetFile(subjects).metadata.num_rows
    target = qualified(record_type)
    with _transaction(con):
        require_initialized(con, record_type)
        if [(r[0], r[1]) for r in con.execute(f'DESCRIBE {receipts_table()}').fetchall()] != described_schema(RECEIPT_SCHEMA):
            raise ValueError('Rebuilt receipt schema differs from the declared schema')
        counted = con.execute(f'SELECT count(*) FROM {target}').fetchone()[0]
        if counted != rows:
            raise RuntimeError(f'Rebuilt catalog holds {counted} rows, expected {rows}')
        receipt_rows, accepted, other_position = con.execute(
            f"SELECT count(*), count(*) FILTER (WHERE outcome='accepted'), "
            "min(file_row_number) FILTER (WHERE outcome<>'accepted') "
            f"FROM read_parquet(?, file_row_number=true) WHERE dataset=? AND {_NOT_MARKER}",
            [str(pair.receipts), dataset]).fetchone()
        copied, copied_accepted = con.execute(
            f"SELECT count(*), count(*) FILTER (WHERE outcome='accepted') FROM {receipts_table()} "
            f"WHERE dataset=? AND {_NOT_MARKER}", [dataset]).fetchone()
        if copied != receipt_rows or copied_accepted != accepted or accepted != rows:
            raise RuntimeError(f'Rebuilt comments receipts hold {copied} rows ({copied_accepted} accepted), '
                               f'expected {receipt_rows} ({rows} accepted), excluding the initialization marker')
        positions = sorted({0, rows // 2, rows - 1}) if rows else []
        sample = con.execute('SELECT * EXCLUDE (file_row_number) FROM read_parquet(?, file_row_number=true) '
                             'WHERE file_row_number IN (SELECT unnest(?))', [str(subjects), positions]).to_arrow_table()
        key = record_type.dedup_key
        actual = con.execute(f'SELECT * FROM {target} WHERE "{key}" IN (SELECT unnest(?)) LIMIT ?',
                             [sample[key].to_pylist(), len(positions) + 1]).to_arrow_table()
        if not sample.sort_by(key).equals(actual.sort_by(key)):
            raise RuntimeError('Sampled subjects differ from the published generation')
        identities = [subject_identity(declared, row)[0] for row in sample.to_pylist()]
        expected = con.execute('SELECT * EXCLUDE (file_row_number) FROM read_parquet(?, file_row_number=true) '
                               f"WHERE dataset=? AND {_NOT_MARKER} AND ((outcome='accepted' "
                               'AND record_id IN (SELECT unnest(?))) OR file_row_number=?) LIMIT ?',
                               [str(pair.receipts), dataset, identities, other_position, len(positions) + 2]).to_arrow_table()
        accepted_ids = [row['record_id'] for row in expected.to_pylist() if row['outcome'] == 'accepted']
        if sorted(accepted_ids) != sorted(identities):
            raise RuntimeError('Published sample lacks one accepted receipt per subject')
        other_ids = [row['receipt_id'] for row in expected.to_pylist() if row['outcome'] != 'accepted']
        actual = con.execute(f'SELECT * FROM {receipts_table()} WHERE dataset=? AND '
                             "((outcome='accepted' AND record_id IN (SELECT unnest(?))) "
                             'OR receipt_id IN (SELECT unnest(?))) LIMIT ?',
                             [dataset, identities, other_ids, len(expected) + 1]).to_arrow_table()
        if not expected.sort_by('receipt_id').equals(actual.sort_by('receipt_id')):
            raise RuntimeError('Sampled receipts differ from the published generation, including provenance')
    result = {'rows': counted, 'receipts': copied + 1, 'verification': 'sampled',
              'sampled_subjects': len(sample), 'sampled_receipts': len(expected)}
    if smoke and counted:
        with _transaction(con):
            docket, expected_rows = con.execute(f'SELECT docket_id, count(*) FROM {target} GROUP BY 1 ORDER BY 2, 1 LIMIT 1').fetchone()
            if expected_rows > 100:
                result['smoke_skipped'] = 'smallest docket exceeds 100 rows'
            else:
                predicate = 'docket_id IS NULL' if docket is None else f"docket_id = '{docket.replace(chr(39), chr(39) * 2)}'"
                restored = processing_table(con, record_type, where=predicate, in_transaction=True)
                try:
                    if con.execute(f'SELECT count(*) FROM {restored}').fetchone()[0] != expected_rows:
                        raise RuntimeError(f'Processing read of docket {docket} returned a different row count')
                finally:
                    con.execute(f'DROP TABLE {restored}')
                result['smoke_docket'] = docket
    return result


def export_pair(con, record_type, output_dir, *, generation_id, snapshot=None):
    """Export and qualify one native catalog read, preserving its source witnesses."""
    import json
    from dataclasses import asdict
    from loguru import logger
    from spicy_regs.transforms.regulations_receipts import ReceiptInput
    from . import iceberg
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    dataset = record_type.name
    subjects = output_dir / f'{dataset}.parquet'
    receipts = output_dir / 'etl_receipts.parquet'
    with TemporaryDirectory(prefix='catalog-export-') as temporary, _transaction(con):
        if not initialized(con, dataset):
            raise ValueError('Native catalog has no qualified initialization receipt')
        if snapshot is not None and iceberg._read_pair_snapshot(con, record_type) != snapshot:
            raise RuntimeError('Catalog snapshot changed before paired export; retry')
        # Both copies hold every comments row, and Arrow readers follow each. Unbounded, the subject copy
        # failed on the 3 GB hosted mirror growing one dictionary to 576 MiB (run 42730512414, ss-7flp).
        # Each stage reads the whole population and none reports progress: the hosted comments export ran
        # 110 minutes without a line before it failed (run 42738947666).
        logger.info('Paired export of {}: copying subjects', dataset)
        _copy(con, f'SELECT * FROM {qualified(record_type)}', subjects, resources=_layout(dataset), ordered=False)
        raw_receipts = Path(temporary) / 'receipts.parquet'
        logger.info('Paired export of {}: copying receipts', dataset)
        _copy(con, f"SELECT * FROM {receipts_table()} WHERE dataset='{dataset}'", raw_receipts,
              resources=_layout(dataset), ordered=False)
        logger.info('Paired export of {}: rebinding {:,} receipts', dataset, pq.ParquetFile(raw_receipts).metadata.num_rows)
        write_rows((rebind_receipt(row, generation_id=generation_id) for row in _rows(raw_receipts)),
                   receipts, RECEIPT_SCHEMA, batch_size=500 if dataset == 'comments' else 2_000)
        logger.info('Paired export of {}: admitting and replaying {:,} subjects', dataset,
                    pq.ParquetFile(subjects).metadata.num_rows)
        for _ in read_with_receipts([subjects], [receipts], policy(dataset), generation_id=generation_id):
            pass
    metadata = {'generation_id': generation_id, 'dataset': dataset}
    if snapshot is not None:
        metadata['snapshot'] = asdict(snapshot)
    (output_dir / 'generation.json').write_text(json.dumps(metadata, sort_keys=True) + '\n')
    return ReceiptInput(dataset, (subjects,), receipts, generation_id)
