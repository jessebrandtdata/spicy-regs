"""FEC identity ETL policy declarations."""

from __future__ import annotations

from functools import cache

from spicy_regs.etl_receipts import DatasetPolicy
from .fec_identity_context_fields import REGISTRY, VERSION, subject_schema


@cache
def dataset_policy(table):
    rules = REGISTRY[table]
    return DatasetPolicy(
        table,
        subject_schema(table),
        tuple(rules["identity_fields"]),
        tuple(rules["receipt_fields"]),
        policy_version="fec-identity-context-receipts/3" if table == "fec_source_records" else VERSION,
        receipt_only=rules["receipt_only"],
    )
