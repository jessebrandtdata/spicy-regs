"""Court ETL policy declarations and local file witness helper."""
from __future__ import annotations

import hashlib
from pathlib import Path

from spicy_regs.court_subjects import IDENTITIES, POLICY_VERSIONS, RECEIPT_FIELDS, SUBJECT_SCHEMAS
from spicy_regs.etl_receipts import DatasetPolicy

POLICIES = {
    name: DatasetPolicy(name, schema, IDENTITIES[name], RECEIPT_FIELDS[name], policy_version=POLICY_VERSIONS[name])
    for name, schema in SUBJECT_SCHEMAS.items()
}


def file_witness(path: Path, *, source_id: str | None = None) -> dict:
    """Pin retained bytes, not a mutable filename or inferred edition."""
    with path.open('rb') as stream:
        digest = 'sha256:' + hashlib.file_digest(stream, 'sha256').hexdigest()
    return {'source_id': source_id or path.name, 'source_uri': None,
            'sha256': digest, 'locator': None, 'body_version': None}
