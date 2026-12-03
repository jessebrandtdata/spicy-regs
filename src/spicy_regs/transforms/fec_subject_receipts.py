"""FEC subject ETL policy declarations."""

from __future__ import annotations

import pyarrow as pa

from spicy_regs.etl_receipts import DatasetPolicy
from .fec_native_subjects import FIELD_RULES, subject_schema

VERSION = "fec-subject-receipts/2"
_CONVERSIONS = "fec_conversion_inputs"
_INPUT_COLUMNS = "fec_input_columns"


def dataset_policy(table: str, input_schema: pa.Schema) -> DatasetPolicy:
    schema = subject_schema(table, input_schema)
    rule = FIELD_RULES[table]
    # One receipt field holds only moved/conversion values, never a second full subject.
    return DatasetPolicy(
        table,
        schema,
        tuple(rule.get("identity_fields", ("record_id",))),
        (_CONVERSIONS, _INPUT_COLUMNS),
        policy_version=("fec-subject-receipts/3" if "filing_association_target_generation_scope" in schema.names
                        or table == "fec_agency_mapping_dispositions" else VERSION),
        receipt_only=rule["receipt_only"],
    )
