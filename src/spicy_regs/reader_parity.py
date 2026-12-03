"""Consumer-side field and identity-key parity checks against maintained spicy-docs readers."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import lru_cache, partial
import json
from pathlib import Path
from typing import Any, cast


class ConsumerParityError(ValueError):
    """Raised when an emitted table or metadata descriptor drifts from its spicy-docs reader."""


@dataclass(frozen=True)
class ReaderTableParitySpec:
    """Declarative field and identity-key contract binding one emitted table to a spicy-docs reader."""

    family: str
    table: str
    reader_source: str
    reader_fields: Callable[[], Iterable[str]]
    field_mapping: Mapping[str, str] | Callable[[], Mapping[str, str]]
    exclusions: Mapping[str, str] | Callable[[], Mapping[str, str]]
    reader_identity_mapping: Mapping[str, str]
    expected_identity_columns: tuple[str, ...]
    emitted_columns: Callable[[], Iterable[str]]
    declared_identity_columns: Callable[[], Iterable[str]] | None = None


def _unique_sequence(values: Iterable[str], *, label: str) -> tuple[str, ...]:
    """Convert an iterable of names to a tuple while rejecting empty inputs or duplicates without assert."""
    items = tuple(values)
    if not items:
        raise ConsumerParityError(f"{label} must not be empty")
    seen: set[str] = set()
    duplicates: list[str] = []
    for item in items:
        if item in seen and item not in duplicates:
            duplicates.append(item)
        seen.add(item)
    if duplicates:
        raise ConsumerParityError(f"{label} contains duplicate entries: {duplicates}")
    return items


@lru_cache(maxsize=1)
def default_table_metadata() -> dict[str, dict[str, Any]]:
    """Load the checked-in table_metadata.json registry."""
    path = Path(__file__).resolve().parent / "table_metadata.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _resolve_mapping_source(source: Mapping[str, str] | Callable[[], Mapping[str, str]]) -> Mapping[str, str]:
    """Resolve either an inline mapping or a lazy mapping builder."""
    if isinstance(source, Mapping):
        return cast(Mapping[str, str], source)
    return source()


def verify_reader_table_parity(
    spec: ReaderTableParitySpec,
    *,
    metadata: Mapping[str, Mapping[str, Any]] | None = None,
    emitted_columns: Iterable[str] | None = None,
    declared_identity_columns: Iterable[str] | None = None,
) -> None:
    """Verify field coverage, exclusion freshness, and identity-key parity without assert statements."""
    reader_tuple = _unique_sequence(spec.reader_fields(), label=f"{spec.table} reader_fields")
    reader_set = set(reader_tuple)
    emitted_tuple = _unique_sequence(
        emitted_columns if emitted_columns is not None else spec.emitted_columns(),
        label=f"{spec.table} emitted_columns",
    )
    emitted_set = set(emitted_tuple)

    resolved_mapping = _resolve_mapping_source(spec.field_mapping)
    resolved_exclusions = _resolve_mapping_source(spec.exclusions)

    mapped_keys = set(resolved_mapping)
    excluded_keys = set(resolved_exclusions)
    if overlap := mapped_keys & excluded_keys:
        raise ConsumerParityError(
            f"{spec.table}: reader fields from {spec.reader_source} cannot be both mapped and excluded: {sorted(overlap)}"
        )
    if missing := reader_set - (mapped_keys | excluded_keys):
        raise ConsumerParityError(
            f"{spec.table}: upstream reader fields from {spec.reader_source} are neither mapped nor "
            f"explicitly excluded: {sorted(missing)}"
        )
    if stale_mapped := mapped_keys - reader_set:
        raise ConsumerParityError(
            f"{spec.table}: field_mapping names stale fields absent from {spec.reader_source}: {sorted(stale_mapped)}"
        )
    if stale_excluded := excluded_keys - reader_set:
        raise ConsumerParityError(
            f"{spec.table}: exclusions name stale fields absent from {spec.reader_source}: {sorted(stale_excluded)}"
        )
    if blank_rationales := sorted(
        key for key, reason in resolved_exclusions.items() if not isinstance(reason, str) or not reason.strip()
    ):
        raise ConsumerParityError(f"{spec.table}: exclusions require non-blank rationales for {blank_rationales}")
    if missing_targets := sorted(
        (reader_field, column)
        for reader_field, column in resolved_mapping.items()
        if column not in emitted_set
    ):
        raise ConsumerParityError(f"{spec.table}: mapped columns missing from emitted schema: {missing_targets}")

    if not spec.expected_identity_columns:
        raise ConsumerParityError(f"{spec.table}: expected_identity_columns must not be empty")
    if missing_identity := [col for col in spec.expected_identity_columns if col not in emitted_set]:
        raise ConsumerParityError(
            f"{spec.table}: identity columns {missing_identity} are missing from emitted schema"
        )
    if tuple(spec.reader_identity_mapping.values()) != spec.expected_identity_columns:
        raise ConsumerParityError(
            f"{spec.table}: reader_identity_mapping targets {tuple(spec.reader_identity_mapping.values())} "
            f"do not match expected_identity_columns {spec.expected_identity_columns}"
        )
    for reader_key, target_col in spec.reader_identity_mapping.items():
        if reader_key in excluded_keys:
            raise ConsumerParityError(f"{spec.table}: identity field {reader_key!r} cannot be excluded")
        if reader_key in reader_set and resolved_mapping.get(reader_key) != target_col:
            raise ConsumerParityError(
                f"{spec.table}: reader identity field {reader_key!r} maps to {resolved_mapping.get(reader_key)!r}, "
                f"expected identity column {target_col!r}"
            )

    resolved_declared_identity = declared_identity_columns
    if resolved_declared_identity is None and spec.declared_identity_columns is not None:
        resolved_declared_identity = spec.declared_identity_columns()
    if resolved_declared_identity is not None:
        declared_identity = tuple(resolved_declared_identity)
        if declared_identity != spec.expected_identity_columns:
            raise ConsumerParityError(
                f"{spec.table}: declared consumer identity keys {declared_identity} differ from "
                f"reader-aligned identity {spec.expected_identity_columns}"
            )

    if metadata is not None:
        entry = metadata.get(spec.table)
        if entry is None:
            raise ConsumerParityError(f"{spec.table}: missing from table_metadata.json")
        meta_identity = tuple(entry.get("identity_columns") or ())
        if meta_identity != spec.expected_identity_columns:
            raise ConsumerParityError(
                f"{spec.table}: table_metadata.json identity_columns {meta_identity} differ from "
                f"reader-aligned identity {spec.expected_identity_columns}"
            )
        meta_columns = entry.get("columns")
        if isinstance(meta_columns, Mapping):
            meta_col_names = tuple(meta_columns)
        elif isinstance(meta_columns, list) and all(
            isinstance(item, Mapping) and isinstance(item.get("column_name"), str) for item in meta_columns
        ):
            meta_col_names = tuple(item["column_name"] for item in meta_columns)
        else:
            raise ConsumerParityError(
                f"{spec.table}: table_metadata.json columns must be a mapping or list of column objects"
            )
        meta_col_set = set(_unique_sequence(meta_col_names, label=f"{spec.table} table_metadata.json columns"))
        if meta_col_set != emitted_set:
            raise ConsumerParityError(
                f"{spec.table}: table_metadata.json columns differ from emitted schema "
                f"(missing_in_meta={sorted(emitted_set - meta_col_set)}, "
                f"extra_in_meta={sorted(meta_col_set - emitted_set)})"
            )


def _fr_document_fields() -> Iterable[str]:
    from spicy_docs.sources.federal_register.native import DOCUMENT_FIELDS

    return DOCUMENT_FIELDS


def _fr_agency_fields() -> Iterable[str]:
    from spicy_docs.sources.federal_register.native import _AGENCY_FIELDS

    return _AGENCY_FIELDS


def _fr_cfr_reference_fields() -> Iterable[str]:
    from spicy_docs.sources.federal_register.native import _CFR_REFERENCE_FIELDS

    return _CFR_REFERENCE_FIELDS


def _ua_fields() -> Iterable[str]:
    from spicy_docs.sources.unified_agenda.records import _FIELDS

    return _FIELDS


def _ed_part_fields(part: str) -> tuple[str, ...]:
    from spicy_docs.sources.executive_disclosures import FIELDS, PART7_FIELDS

    return FIELDS if part == "facts" else PART7_FIELDS


def _house_columns() -> tuple[str, ...]:
    from spicy_docs.sources.house_disclosures import _COLUMNS

    return _COLUMNS


def _senate_headers() -> tuple[str, ...]:
    from spicy_docs.sources.senate_disclosures import HEADERS

    return HEADERS


def _fara_headers(kind: str) -> tuple[str, ...]:
    from spicy_docs.sources.fara import HEADERS

    return HEADERS[kind]


def _fjc_person_fields() -> tuple[str, ...]:
    from spicy_docs.sources.fjc import PERSON_FIELDS

    return PERSON_FIELDS


def _fjc_service_fields() -> tuple[str, ...]:
    from spicy_docs.sources.fjc import SERVICE_FIELDS

    return SERVICE_FIELDS


def _fr_layer1_cols(table: str) -> tuple[str, ...]:
    from spicy_regs.transforms import federal_register_layer1 as fr1

    if table == fr1.DOCUMENTS_TABLE:
        return tuple(fr1.document_schema().names)
    if table == fr1.AGENCIES_TABLE:
        return tuple(fr1.agencies_schema().names)
    if table == fr1.CFR_REFERENCES_TABLE:
        return tuple(fr1.cfr_references_schema().names)
    raise KeyError(table)


def _shape_cols(table: str) -> tuple[str, ...]:
    from spicy_regs.transforms.regulations_shape import subject_schema

    return tuple(subject_schema(table).names)


def _shape_identity(table: str) -> tuple[str, ...]:
    from spicy_regs.transforms.regulations_shape import IDENTITIES

    return tuple(IDENTITIES[table])


def _description_identity(table: str) -> tuple[str, ...]:
    from spicy_regs.data_dictionary import load_descriptions

    entry = load_descriptions().get(table) or {}
    identity = entry.get("identity_columns") or ()
    if not identity:
        raise ConsumerParityError(f"{table}: data_dictionary/descriptions.yaml lacks identity_columns")
    return tuple(identity)


def _fjc_appointment_mapping() -> dict[str, str]:
    from spicy_regs.transforms.build_fjc import APPOINTMENT_DATES, APPOINTMENT_TEXT

    return {
        **APPOINTMENT_TEXT,
        **APPOINTMENT_DATES,
        "Seat ID": "seat_id_raw",
        "Court Type": "court_label_id",
        "Court Name": "court_label_id",
    }


def _fjc_service_term_mapping() -> dict[str, str]:
    return {
        "Seat ID": "seat_id_raw",
        "Court Type": "court_label_id",
        "Court Name": "court_label_id",
        "Senior Status Date": "senior_status_date",
        "Termination Date": "termination_date",
        "Termination": "termination_reason_raw",
        "Service as Chief Judge, Begin": "chief_judge_periods_json",
        "Service as Chief Judge, End": "chief_judge_periods_json",
        "2nd Service as Chief Judge, Begin": "chief_judge_periods_json",
        "2nd Service as Chief Judge, End": "chief_judge_periods_json",
    }


def _fjc_appointment_only_exclusions() -> dict[str, str]:
    return {
        field: "Separated into fjc_service_terms (and retained verbatim in raw_service_json / raw_fields_json)."
        for field in (
            "Senior Status Date",
            "Termination",
            "Termination Date",
            "Service as Chief Judge, Begin",
            "Service as Chief Judge, End",
            "2nd Service as Chief Judge, Begin",
            "2nd Service as Chief Judge, End",
        )
    }


def _fjc_service_term_exclusions() -> dict[str, str]:
    from spicy_regs.transforms.build_fjc import APPOINTMENT_DATES, APPOINTMENT_TEXT

    return {
        field: "Separated into fjc_appointments (and retained verbatim in raw_appointment_json / raw_fields_json)."
        for field in (*APPOINTMENT_TEXT, *APPOINTMENT_DATES)
    }


def _schema_cols(module_path: str, table: str) -> tuple[str, ...]:
    import importlib

    module = importlib.import_module(module_path)
    return tuple(module.SCHEMAS[table].names)


@lru_cache(maxsize=1)
def registered_reader_specs() -> tuple[ReaderTableParitySpec, ...]:
    """Return the maintained reader-to-consumer parity specs across FR, Unified Agenda, and Wave B sources."""
    fr_identity = ("document_number", "publication_date")
    fr_child_identity = ("document_number", "publication_date", "position")
    fr_legacy_1to1_fields = (
        "abstract",
        "action",
        "agencies",
        "body_html_url",
        "cfr_references",
        "comments_close_on",
        "correction_of",
        "corrections",
        "disposition_notes",
        "docket_ids",
        "document_number",
        "effective_on",
        "end_page",
        "executive_order_notes",
        "executive_order_number",
        "html_url",
        "pdf_url",
        "publication_date",
        "regulation_id_numbers",
        "significant",
        "signing_date",
        "start_page",
        "subtype",
        "title",
        "topics",
        "volume",
    )
    fr_legacy_renames = {
        "type": "document_type",
        "president": "president_json",
        "regulations_dot_gov_info": "regulations_dot_gov_info_json",
    }
    fr_legacy_exclusions = {
        "agency_names": (
            "Excluded from legacy federal_register: SpicyDocs public projection emits structured "
            "agencies objects and agency_slugs instead; retained verbatim on federal_register_documents."
        ),
        "full_text_xml_url": (
            "Excluded from legacy federal_register schema pending historical backfill per PLAN.md; "
            "carried directly on federal_register_documents."
        ),
    }

    return (
        ReaderTableParitySpec(
            family="federal-register-typed",
            table="federal_register_documents",
            reader_source="spicy_docs.sources.federal_register.native.DOCUMENT_FIELDS",
            reader_fields=_fr_document_fields,
            field_mapping={
                field: field
                for field in (
                    "abstract", "action", "agencies", "agency_names", "body_html_url", "cfr_references",
                    "comments_close_on", "correction_of", "corrections", "disposition_notes", "docket_ids",
                    "document_number", "effective_on", "end_page", "executive_order_notes",
                    "executive_order_number", "full_text_xml_url", "html_url", "pdf_url", "president",
                    "publication_date", "regulation_id_numbers", "regulations_dot_gov_info", "significant",
                    "signing_date", "start_page", "subtype", "title", "topics", "type", "volume",
                )
            },
            exclusions={},
            reader_identity_mapping={"document_number": "document_number", "publication_date": "publication_date"},
            expected_identity_columns=fr_identity,
            emitted_columns=partial(_fr_layer1_cols, "federal_register_documents"),
            declared_identity_columns=partial(_description_identity, "federal_register_documents"),
        ),
        ReaderTableParitySpec(
            family="federal-register-typed",
            table="federal_register_agencies",
            reader_source="spicy_docs.sources.federal_register.native._AGENCY_FIELDS",
            reader_fields=_fr_agency_fields,
            field_mapping={field: field for field in ("id", "json_url", "name", "parent_id", "raw_name", "slug", "url")},
            exclusions={},
            reader_identity_mapping={
                "document_number": "document_number",
                "publication_date": "publication_date",
                "position": "position",
            },
            expected_identity_columns=fr_child_identity,
            emitted_columns=partial(_fr_layer1_cols, "federal_register_agencies"),
            declared_identity_columns=partial(_description_identity, "federal_register_agencies"),
        ),
        ReaderTableParitySpec(
            family="federal-register-typed",
            table="federal_register_cfr_references",
            reader_source="spicy_docs.sources.federal_register.native._CFR_REFERENCE_FIELDS",
            reader_fields=_fr_cfr_reference_fields,
            field_mapping={field: field for field in ("chapter", "citation_url", "part", "title")},
            exclusions={},
            reader_identity_mapping={
                "document_number": "document_number",
                "publication_date": "publication_date",
                "position": "position",
            },
            expected_identity_columns=fr_child_identity,
            emitted_columns=partial(_fr_layer1_cols, "federal_register_cfr_references"),
            declared_identity_columns=partial(_description_identity, "federal_register_cfr_references"),
        ),
        ReaderTableParitySpec(
            family="federal-register",
            table="federal_register",
            reader_source="spicy_docs.sources.federal_register.native.DOCUMENT_FIELDS",
            reader_fields=_fr_document_fields,
            field_mapping={**{field: field for field in fr_legacy_1to1_fields}, **fr_legacy_renames},
            exclusions=fr_legacy_exclusions,
            reader_identity_mapping={"document_number": "document_number", "publication_date": "publication_date"},
            expected_identity_columns=fr_identity,
            emitted_columns=partial(_shape_cols, "federal_register"),
            declared_identity_columns=partial(_shape_identity, "federal_register"),
        ),
        ReaderTableParitySpec(
            family="unified-agenda",
            table="unified_agenda",
            reader_source="spicy_docs.sources.unified_agenda.records._FIELDS",
            reader_fields=_ua_fields,
            field_mapping={
                "RIN": "rin",
                "PARENT_RIN": "parent_rin",
                "PUBLICATION": "agenda_edition",
                "CFR_LIST": "cfr_references",
                "LEGAL_AUTHORITY_LIST": "legal_authority",
                "LEGAL_DLINE_LIST": "legal_deadlines",
                "TIMETABLE_LIST": "timetable",
                "CHILD_RIN_LIST": "child_rins",
                "AGENCY": "agency_code",
                "RULE_TITLE": "title",
                "ABSTRACT": "abstract",
                "PRIORITY_CATEGORY": "priority_category",
                "RIN_STATUS": "rin_status",
                "RULE_STAGE": "rule_stage",
                "MAJOR": "major",
                "RELATED_RIN_LIST": "related_rins",
            },
            exclusions={
                "ADDITIONAL_INFO": (
                    "Excluded from unified_agenda: RefSpec-only legal-authority continuation field is "
                    "omitted from published unified_agenda."
                ),
                "PARENT_AGENCY": (
                    "Excluded from unified_agenda: agency normalization reads AGENCY only without falling "
                    "back to PARENT_AGENCY."
                ),
            },
            reader_identity_mapping={"RIN": "rin", "PUBLICATION": "agenda_edition"},
            expected_identity_columns=("rin", "agenda_edition"),
            emitted_columns=partial(_shape_cols, "unified_agenda"),
            declared_identity_columns=partial(_shape_identity, "unified_agenda"),
        ),
        ReaderTableParitySpec(
            family="executive-disclosures",
            table="executive_disclosure_facts",
            reader_source="spicy_docs.sources.executive_disclosures.FIELDS",
            reader_fields=partial(_ed_part_fields, "facts"),
            field_mapping={
                field: field
                for field in ("row_number_raw", "description_raw", "eif_raw", "value_raw", "income_type_raw", "income_amount_raw")
            },
            exclusions={},
            reader_identity_mapping={"fact_id": "fact_id"},
            expected_identity_columns=("fact_id",),
            emitted_columns=partial(
                _schema_cols, "spicy_regs.transforms.build_executive_disclosures", "executive_disclosure_facts"
            ),
            declared_identity_columns=partial(_description_identity, "executive_disclosure_facts"),
        ),
        ReaderTableParitySpec(
            family="executive-disclosures",
            table="executive_disclosure_transactions",
            reader_source="spicy_docs.sources.executive_disclosures.PART7_FIELDS",
            reader_fields=partial(_ed_part_fields, "transactions"),
            field_mapping={
                field: field
                for field in ("row_number_raw", "description_raw", "transaction_type_raw", "transaction_date_raw", "amount_raw")
            },
            exclusions={},
            reader_identity_mapping={"transaction_id": "transaction_id"},
            expected_identity_columns=("transaction_id",),
            emitted_columns=partial(
                _schema_cols, "spicy_regs.transforms.build_executive_disclosures", "executive_disclosure_transactions"
            ),
            declared_identity_columns=partial(_description_identity, "executive_disclosure_transactions"),
        ),
        ReaderTableParitySpec(
            family="house-disclosures",
            table="house_disclosure_filings",
            reader_source="spicy_docs.sources.house_disclosures._COLUMNS",
            reader_fields=_house_columns,
            field_mapping={
                "prefix": "prefix",
                "last": "last",
                "first": "first",
                "suffix": "suffix",
                "filingtype": "filing_type",
                "statedst": "state_district",
                "year": "year_raw",
                "filingdate": "filing_date_raw",
                "docid": "doc_id",
            },
            exclusions={},
            reader_identity_mapping={"filing_id": "filing_id"},
            expected_identity_columns=("filing_id",),
            emitted_columns=partial(_schema_cols, "spicy_regs.pipelines.house_disclosures", "house_disclosure_filings"),
            declared_identity_columns=partial(_description_identity, "house_disclosure_filings"),
        ),
        ReaderTableParitySpec(
            family="senate-disclosures",
            table="senate_disclosure_transactions",
            reader_source="spicy_docs.sources.senate_disclosures.HEADERS",
            reader_fields=_senate_headers,
            field_mapping={
                "#": "row_number",
                "Transaction Date": "transaction_date_raw",
                "Owner": "owner",
                "Ticker": "ticker_raw",
                "Asset Name": "asset_name",
                "Asset Type": "asset_type",
                "Type": "transaction_type",
                "Amount": "amount_raw",
                "Comment": "comment_raw",
            },
            exclusions={},
            reader_identity_mapping={"filing_year": "filing_year", "report_id": "report_id", "#": "row_number"},
            expected_identity_columns=("filing_year", "report_id", "row_number"),
            emitted_columns=partial(
                _schema_cols, "spicy_regs.schemas.senate_disclosures", "senate_disclosure_transactions"
            ),
            declared_identity_columns=partial(_description_identity, "senate_disclosure_transactions"),
        ),
        ReaderTableParitySpec(
            family="fara",
            table="fara_registrants",
            reader_source="spicy_docs.sources.fara.HEADERS['Registrants']",
            reader_fields=partial(_fara_headers, "Registrants"),
            field_mapping={
                "Registration Number": "registration_number",
                "Registration Date": "registration_date",
                "Termination Date": "termination_date",
                "Name": "registrant_name",
            },
            exclusions={
                field: "Retained verbatim in raw_fields_json; unpromoted registrant address/business metadata."
                for field in ("Business Name", "Address 1", "Address 2", "City", "State", "Zip")
            },
            reader_identity_mapping={"sourceRecordId": "source_record_id"},
            expected_identity_columns=("source_record_id",),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fara", "fara_registrants"),
            declared_identity_columns=partial(_description_identity, "fara_registrants"),
        ),
        ReaderTableParitySpec(
            family="fara",
            table="fara_foreign_principals",
            reader_source="spicy_docs.sources.fara.HEADERS['ForeignPrincipals']",
            reader_fields=partial(_fara_headers, "ForeignPrincipals"),
            field_mapping={
                "Foreign Principal Termination Date": "termination_date",
                "Foreign Principal": "principal_name",
                "Foreign Principal Registration Date": "registration_date",
                "Country/Location Represented": "country",
                "Registration Number": "registration_number",
            },
            exclusions={
                field: "Retained verbatim in raw_fields_json; registrant echo fields live in fara_registrants."
                for field in ("Registrant Date", "Registrant Name", "Address 1", "Address 2", "City", "State", "Zip")
            },
            reader_identity_mapping={"sourceRecordId": "source_record_id"},
            expected_identity_columns=("source_record_id",),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fara", "fara_foreign_principals"),
            declared_identity_columns=partial(_description_identity, "fara_foreign_principals"),
        ),
        ReaderTableParitySpec(
            family="fara",
            table="fara_filings",
            reader_source="spicy_docs.sources.fara.HEADERS['RegistrantDocs']",
            reader_fields=partial(_fara_headers, "RegistrantDocs"),
            field_mapping={
                "Date Stamped": "stamped_date",
                "Registration Number": "registration_number",
                "Document Type": "document_type",
                "Foreign Principal Name": "principal_name",
                "Foreign Principal Country": "principal_country",
                "URL": "document_url",
            },
            exclusions={
                field: "Retained verbatim in raw_fields_json; registrant label is normalized onto fara_registrants."
                for field in ("Registrant Name", "Short Form Name")
            },
            reader_identity_mapping={"sourceRecordId": "source_record_id"},
            expected_identity_columns=("source_record_id",),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fara", "fara_filings"),
            declared_identity_columns=partial(_description_identity, "fara_filings"),
        ),
        ReaderTableParitySpec(
            family="fara",
            table="fara_short_forms",
            reader_source="spicy_docs.sources.fara.HEADERS['ShortForms']",
            reader_fields=partial(_fara_headers, "ShortForms"),
            field_mapping={
                "Short Form Termination Date": "termination_date",
                "Short Form Date": "short_form_date",
                "Short Form Last Name": "short_form_last_name",
                "Short Form First Name": "short_form_first_name",
                "Registration Number": "registration_number",
                "Registration Date": "registration_date",
                "Registrant Name": "registrant_name",
                "Address 1": "address_1",
                "Address 2": "address_2",
                "City": "city",
                "State": "state",
                "Zip": "zip",
            },
            exclusions={},
            reader_identity_mapping={"sourceRecordId": "source_record_id"},
            expected_identity_columns=("source_record_id",),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fara", "fara_short_forms"),
            declared_identity_columns=partial(_description_identity, "fara_short_forms"),
        ),
        ReaderTableParitySpec(
            family="fjc-judicial-careers",
            table="fjc_judges",
            reader_source="spicy_docs.sources.fjc.PERSON_FIELDS",
            reader_fields=_fjc_person_fields,
            field_mapping={
                "nid": "nid",
                "jid": "jid_raw",
                "Last Name": "last_name",
                "First Name": "first_name",
                "Middle Name": "middle_name_raw",
                "Suffix": "suffix_raw",
                "Birth Month": "birth_month_raw",
                "Birth Day": "birth_day_raw",
                "Birth Year": "birth_year_raw",
                "Death Month": "death_month_raw",
                "Death Day": "death_day_raw",
                "Death Year": "death_year_raw",
                "Gender": "gender_raw",
                "Race or Ethnicity": "race_or_ethnicity_raw",
            },
            exclusions={
                field: "Retained verbatim in raw_fields_json; unpromoted judge birthplace/deathplace columns."
                for field in ("Birth City", "Birth State", "Death City", "Death State")
            },
            reader_identity_mapping={"snapshot_id": "snapshot_id", "nid": "nid"},
            expected_identity_columns=("snapshot_id", "nid"),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fjc", "fjc_judges"),
            declared_identity_columns=partial(_description_identity, "fjc_judges"),
        ),
        ReaderTableParitySpec(
            family="fjc-judicial-careers",
            table="fjc_appointments",
            reader_source="spicy_docs.sources.fjc.SERVICE_FIELDS",
            reader_fields=_fjc_service_fields,
            field_mapping=_fjc_appointment_mapping,
            exclusions=_fjc_appointment_only_exclusions,
            reader_identity_mapping={
                "snapshot_id": "snapshot_id",
                "nid": "nid",
                "service_ordinal": "service_ordinal",
            },
            expected_identity_columns=("snapshot_id", "nid", "service_ordinal"),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fjc", "fjc_appointments"),
            declared_identity_columns=partial(_description_identity, "fjc_appointments"),
        ),
        ReaderTableParitySpec(
            family="fjc-judicial-careers",
            table="fjc_service_terms",
            reader_source="spicy_docs.sources.fjc.SERVICE_FIELDS",
            reader_fields=_fjc_service_fields,
            field_mapping=_fjc_service_term_mapping,
            exclusions=_fjc_service_term_exclusions,
            reader_identity_mapping={
                "snapshot_id": "snapshot_id",
                "nid": "nid",
                "service_ordinal": "service_ordinal",
            },
            expected_identity_columns=("snapshot_id", "nid", "service_ordinal"),
            emitted_columns=partial(_schema_cols, "spicy_regs.transforms.build_fjc", "fjc_service_terms"),
            declared_identity_columns=partial(_description_identity, "fjc_service_terms"),
        ),
    )


def specs_for_family(family: str) -> tuple[ReaderTableParitySpec, ...]:
    """Return every registered reader parity spec belonging to ``family``."""
    return tuple(spec for spec in registered_reader_specs() if spec.family == family)


def verify_family_reader_parity(
    family: str,
    *,
    declared_schemas: Mapping[str, Any] | None = None,
    metadata: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[str, ...]:
    """Verify every registered reader parity spec for ``family``; return checked table names."""
    specs = specs_for_family(family)
    if not specs:
        return ()
    resolved_meta = default_table_metadata() if metadata is None else metadata
    checked: list[str] = []
    for spec in specs:
        if declared_schemas is not None:
            if spec.table not in declared_schemas:
                raise ConsumerParityError(f"{family}: missing schema declaration for {spec.table!r}")
            emitted = tuple(declared_schemas[spec.table].names)
        else:
            emitted = None
        verify_reader_table_parity(spec, metadata=resolved_meta, emitted_columns=emitted)
        checked.append(spec.table)
    return tuple(checked)


def verify_registered_reader_parity(
    *,
    metadata: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[str, ...]:
    """Verify every registered reader-to-consumer table parity contract across the repository."""
    resolved_meta = default_table_metadata() if metadata is None else metadata
    checked: list[str] = []
    for spec in registered_reader_specs():
        verify_reader_table_parity(spec, metadata=resolved_meta)
        checked.append(spec.table)
    return tuple(checked)
