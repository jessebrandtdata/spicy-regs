"""Locate exact scalar values in native and legacy publication fields."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from typing import Any, cast

import pyarrow as pa


# Exact native aliases from older publication layouts. Ordinary field paths
# retain the spelling used in the Parquet file actually read.
LEGACY_LISTS: dict[str, tuple[str, ...]] = {
    name: (name + "_json",)
    for name in (
        "action_recorded_votes",
        "amendments",
        "attachment_records",
        "cfr_references",
        "documents",
        "legal_authority",
        "legal_deadlines",
        "lobbying_activities",
        "meeting_documents",
        "proceedings",
        "related_bills",
        "related_docs",
        "related_materials",
        "restatements",
        "sections",
        "timetable",
        "titles",
        "topics",
        "videos",
        "witnesses",
    )
}
LEGACY_LISTS["title_history"] = ("title_history_json", "titles_json")
SERIALIZED_FIELDS = frozenset((*LEGACY_LISTS, "source_observation_json"))
FIELD_STEP = re.compile(r"\[\]|[^.\[\]]+")
FCC_NONCOMMENT_ROLES = frozenset(
    """
AMENDMENT|APPEAL|APPLICATION|APPLICATION FOR REVIEW|BRIEF|COMPLAINT|COMPLIANCE FILING|COMPLIANCE GUIDE|
JOINT STATEMENT|MEMORANDUM OPINION AND ORDER|NOTICE OF EXPARTE|NOTICE OF PROPOSED RULEMAKING|ORDER|PETITION|
PETITION FOR DECLARATORY RULING|PETITION FOR RECONSIDERATION|PETITION FOR REVIEW|PETITION FOR RULEMAKING|
PETITION FOR WAIVER|PROPOSED RULEMAKING|PUBLIC DRAFT|PUBLIC NOTICE|REPORT|REPORT AND ORDER|REQUEST|
REQUEST FOR EXTENSION OF TIME|RULEMAKING|STATEMENT|STATEMENT FOR THE RECORD|TESTIMONY|WAIVER
""".replace("\n", "").split("|")
)


def _has_field_path(field_type: pa.DataType, steps: tuple[str, ...]) -> bool:
    for step in steps:
        if step == "[]" and (
            pa.types.is_list(field_type)
            or pa.types.is_large_list(field_type)
            or pa.types.is_fixed_size_list(field_type)
        ):
            field_type = field_type.value_type
        elif pa.types.is_struct(field_type) and field_type.get_field_index(step) >= 0:
            field_type = field_type.field(step).type
        else:
            return False
    return pa.types.is_string(field_type) or pa.types.is_large_string(field_type)


def field_columns(schema: pa.Schema, fields: Iterable[str]) -> dict[str, tuple[str, ...]]:
    available = set(schema.names)
    found = {}
    for declared in fields:
        root, *steps = FIELD_STEP.findall(declared)
        column = next((name for name in (root, *LEGACY_LISTS.get(root, ())) if name in available), None)
        if column is None:
            continue
        field_type = schema.field(column).type
        if _has_field_path(field_type, tuple(steps)) or (
            steps and root in SERIALIZED_FIELDS and pa.types.is_string(field_type)
        ):
            found[declared] = (column, *steps)
    return found


def field_values(
    row: Mapping[str, Any],
    column: str,
    steps: tuple[str, ...],
    counters: Counter,
) -> Iterator[tuple[str, str, Mapping[str, Any] | None]]:
    cell = row.get(column)
    if steps and isinstance(cell, str):
        try:
            cell = json.loads(cell)
        except ValueError:
            counters["unsupported_values"] += 1
            return
    yield from _walk_field(cell, steps, column, None, counters)


def _walk_field(
    cell: Any,
    steps: tuple[str, ...],
    path: str,
    container: Mapping[str, Any] | None,
    counters: Counter,
) -> Iterator[tuple[str, str, Mapping[str, Any] | None]]:
    if cell is None:
        return
    if not steps:
        if isinstance(cell, str):
            if cell.strip():
                yield path, cell, container
        else:
            counters["unsupported_values"] += 1
        return
    head, tail = steps[0], steps[1:]
    if head == "[]" and isinstance(cell, list):
        for index, item in enumerate(cell):
            yield from _walk_field(item, tail, f"{path}[{index}]", container, counters)
    elif head != "[]" and isinstance(cell, Mapping):
        fields = cast(Mapping[str, Any], cell)
        yield from _walk_field(fields.get(head), tail, f"{path}.{head}", fields, counters)
    else:
        counters["unsupported_values"] += 1


# Tables without an asserted metadata primary key; native source evidence columns
# pair with immutable member and row position to distinguish siblings.
SOURCE_LOCATOR_COLUMNS: dict[str, str] = {
    'executive_order_observations': 'source_record_id',
    'grants_opportunity_observations': 'source_release_digest source_ordinal opportunity_id',
    'oira_meetings': 'source_sha256 meeting_id rin meeting_date',
    'oira_reviews': 'source_sha256 rin received_date',
    'treasury_statement_classification_cells': 'source_release_digest source_record_id',
    'treasury_statement_periods': 'source_release_digest source_record_id',
}

# Publisher date columns by native publication table (shared across citation & mention builders).
SOURCE_DATES: dict[str, tuple[str, ...]] = {
    'administration_policy_statements': ('date_issued',),
    'amendments': ('proposed_date', 'submitted_date'),
    'bill_actions': ('action_date',),
    'bill_publisher_summaries': ('action_date',),
    'bill_sections': ('version_date',),
    'bill_vote_references': ('date',),
    'budget_volumes': ('date_issued',),
    'cbo_cost_estimates': ('pub_date',),
    'cbo_estimate_cards': ('publication_date',),
    'cbo_feed_items': ('pub_date',),
    'committee_assignments': ('edition_date',),
    'committee_directory_entries': ('edition_date',),
    'committee_meetings': ('meeting_date',),
    'committee_report_cbo_letters': ('letter_date',),
    'committee_reports': ('date_issued',),
    'congress_bills': ('introduced_date',),
    'court_opinion_clusters': ('date_filed',),
    'crs_reports': ('published_date',),
    'document_attributes': ('author_date',),
    'documents': ('posted_date',),
    'executive_disclosure_transactions': ('transaction_date',),
    'executive_order_observations': ('signing_date', 'publication_date'),
    'fcc_filings': ('date_submission', 'date_received'),
    'fcc_proceedings': ('date_created',),
    'fec_agency_reports': ('publication_date',),
    'fec_allocated_disbursements': ('transaction_date',),
    'fec_bundled_contributions': ('transaction_date',),
    'fec_communication_costs': ('transaction_date',),
    'fec_coordinated_party_expenditures': ('expenditure_date',),
    'fec_disbursements': ('transaction_date',),
    'fec_electioneering_communications': ('communication_date',),
    'fec_inaugural_donations': ('transaction_date',),
    'fec_independent_expenditures': ('expenditure_date',),
    'fec_intercommittee_transactions': ('transaction_date',),
    'fec_legal_documents': ('document_date',),
    'fec_legal_events': ('event_date',),
    'fec_loan_terms': ('incurred_date',),
    'fec_loans': ('incurred_date',),
    'fec_receipts': ('transaction_date',),
    'fec_reference_filing_feed_items': ('published_at',),
    'federal_register': ('publication_date',),
    'federal_register_document_bodies': ('publication_date',),
    'federal_register_documents': ('publication_date',),
    'fr_docket_links': ('publication_date',),
    'gao_decisions': ('decided_date', 'released_date'),
    'gao_recommendations': ('publication_date',),
    'gao_reports': ('published_date',),
    'grants_opportunity_observations': ('post_date',),
    'hearing_bill_links': ('held_date',),
    'hearing_transcripts': ('held_date', 'date_issued'),
    'house_activity_reports': ('date_issued',),
    'house_communications': ('congressional_record_date',),
    'house_disbursement_pdf_rows': ('transaction_date',),
    'house_disbursements': ('transaction_date',),
    'house_disclosure_transactions': ('transaction_date',),
    'irs527_expenditures': ('expenditure_date',),
    'laws': ('approved_date',),
    'lobbying_conviction_disclosures': ('date',),
    'nominations': ('received_date',),
    'oira_meetings': ('meeting_date',),
    'oira_reviews': ('received_date',),
    'press_releases': ('pub_date_instant',),
    'public_activity_events': ('occurred_at',),
    'record_issues': ('issue_date',),
    'retained_native_prose': ('effective_date',),
    'roll_call_votes': ('vote_day',),
    'sam_opportunity_observations': ('posted_date_raw',),
    'scdb_cases': ('date_decision',),
    'scdb_justice_votes': ('date_decision',),
    'scorecard_items': ('item_date_text',),
    'senate_disclosure_reports': ('report_date',),
    'treaties': ('transmitted_date',),
    'white_house_action_versions': ('published_time',),
}

# Per-field date overrides when a column carries a different date than the parent row.
FIELD_DATES: dict[tuple[str, str], tuple[str, ...]] = {
    ('amendments', 'latest_action_text'): ('latest_action_date',),
    ('bill_actions', 'action_recorded_votes[].full_action_name'): (),
    ('congress_bills', 'latest_action_text'): ('latest_action_date',),
    ('congress_bills', 'related_bills[].latest_action_text'): (),
    ('congress_bills', 'related_bills[].title'): (),
    ('congress_bills', 'stage_source_text'): (),
    ('congress_bills', 'title_history[].title'): (),
    ('cbo_cost_estimates', 'restatements[].title'): (),
    ('cbo_cost_estimates', 'restatements[].description'): (),
    ('fcc_filings', 'proceedings[].name'): (),
    ('fcc_filings', 'proceedings[].description'): (),
    ('fcc_filings', 'proceedings[].description_display'): (),
    ('federal_register', 'regulations_dot_gov_supporting_documents[].title'): (),
    ('fec_allocated_disbursements', 'event_description'): ('event_purpose_date',),
    ('fec_loan_terms', 'authorized_title'): ('authorized_signed_date',),
    ('laws', 'latest_action_text'): ('latest_action_date',),
    ('nominations', 'latest_action_text'): ('latest_action_date',),
    ('oira_meetings', 'title'): (),
}
