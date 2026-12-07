"""Read text cells with the publication key and indexed path that own them."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import pyarrow.parquet as pq

from spicy_regs.transforms.engine_citation_fields import CIVIC_FIELDS, CIVIC_IDENTITIES, TEXT_FIELDS
from spicy_regs.transforms.html_text import strip_html_xml
from spicy_regs.transforms.native_publication_fields import (
    FCC_NONCOMMENT_ROLES,
    SOURCE_LOCATOR_COLUMNS,
    field_columns,
    field_values,
)

TABLE_METADATA = Path(__file__).parents[1] / "table_metadata.json"

# A body supersedes the optional vendor spelling only where the chosen text is present.
ALTERNATE_FIELDS = {
    "gao_reports": ("body_text", "text_content"),
    "gao_decisions": ("body_text", "text_content"),
    "press_releases": ("description_text", "description"),
}
CONDITIONAL_FIELDS = {
    "docket_attributes": ("field2",),
    "senate_expenditures": ("cells[]",),
}
# amounts[][].text is the printed spelling of a numeric column, with a parsed decimal beside it.
PROSE_LABELS = frozenset({"abstract", "description", "purpose", "summary"})
ROLES = {
    ("committee_meetings", "title"): "meeting_title",
    ("committee_meetings", "meeting_documents[].description"): "meeting_document_description",
    ("committee_meetings", "meeting_documents[].name"): "meeting_document_name",
    ("committee_meetings", "videos[].name"): "meeting_video_title",
    ("hearing_transcripts", "title"): "transcript_title",
    ("hearing_transcripts", "body_text"): "printed_transcript",
    ("hearing_bill_links", "evidence_text"): "publisher_relationship_evidence",
    ("court_opinion_texts", "markdown"): "opinion_rendition",
    ("uscode_edition_sections", "body_text"): "uscode_statutory_text",
}
HTML_FIELDS = frozenset({
    ("bill_publisher_summaries", "summary_html"),
    ("congress_bills", "constitutional_authority_statement_text"),
    ("court_opinion_clusters", "headmatter"),
    ("court_opinion_clusters", "headnotes"),
    ("court_opinion_clusters", "summary"),
    ("court_opinion_clusters", "syllabus"),
    ("press_releases", "description"),
    ("unified_agenda", "abstract"),
})
USCODE_SECTION_FIELD = "source_observation_json.fields[].text"
USCODE_SECTION_ROLES = {
    "head": "uscode_section_heading",
    "notes": "uscode_editorial_notes",
    "sourcecredit": "uscode_source_credit",
    "sectionreferredto": "uscode_cross_reference_note",
    "footnote": "uscode_footnote",
    "repealedhead": "uscode_section_heading",
    "repealsummary": "uscode_editorial_notes",
    "omittedhead": "uscode_section_heading",
}
KEY_ADDITIONS = {
    "hearing_transcripts": ("body_version_id",),
    "uscode_edition_sections": ("edition_id",),
}
AUXILIARY = {
    "congress_bills": ("congress",),
    "administration_policy_statements": ("congress",),
    "committee_meetings": ("meeting_date",),
    "gao_reports": ("report_number", "citation_product_id"),
    "oira_reviews": ("rin", "received_date", "source_sha256"),
    "hearing_transcripts": ("congress", "held_date", "date_issued", "page_offsets"),
    "docket_attributes": ("display_properties", "display_properties_json"),
    "documents": ("doc_type", "document_type"),
    "fcc_filings": ("submission_type", "express_comment"),
    "roll_call_votes": ("chamber", "congress", "documents"),
    "senate_expenditures": ("column_headers", "cells_ruled", "row_kind"),
    "uscode_edition_sections": ("source_kind",),
}
BASE_COLUMNS = ("source_url", "url")
CIVIC_COMMENT_TITLE = re.compile(
    r"^comment (?:from|submitted by)\b|\bsupplement(?:al)? comment\b|\bpublic hearing comment card\b", re.I,
)
CELL_INDEX = re.compile(r"cells\[(\d+)\]")


@dataclass(frozen=True, slots=True)
class CitationCell:
    table: str
    record_id: str
    field_path: str
    role: str
    exact_native_text: bool
    text: str
    row: Mapping
    catalog: str = "spicygov"
    parent_date: str | None = None


@lru_cache(maxsize=1)
def _metadata() -> dict:
    return json.loads(TABLE_METADATA.read_text(encoding="utf-8"))


def selected_inputs(
    directory: Path | None,
    selections: Iterable[str],
    *, catalog: str = "spicygov",
) -> dict[str, Path]:
    approved = CIVIC_FIELDS if catalog == "civictechdc" else TEXT_FIELDS
    inputs = {}
    if directory is not None:
        if not directory.is_dir():
            raise ValueError(f"Selected publication directory does not exist: {directory}")
        for table in approved:
            single, split = directory / f"{table}.parquet", directory / table
            if single.is_file() and split.is_dir():
                raise ValueError(f"Both single and partitioned publication inputs exist for {table}")
            if single.is_file() or split.is_dir():
                inputs[table] = single if single.is_file() else split
    explicit = set()
    for selection in selections:
        table, equals, path = selection.partition("=")
        if not equals or not path or table not in approved or table in explicit:
            raise ValueError(f"Expected a unique approved TABLE=PATH for --selected-table: {selection!r}")
        explicit.add(table)
        inputs[table] = Path(path)
    if not inputs:
        raise ValueError("No approved text tables found in the selected publication inputs")
    return inputs


def _record_keys(table: str, available: set[str]) -> tuple[str, ...]:
    metadata = _metadata()[table]
    rendition_identity = tuple(metadata.get("explorer_identity_columns", ()))
    if rendition_identity and set(rendition_identity) <= available:
        return rendition_identity
    declared = tuple(metadata["identity_columns"] or SOURCE_LOCATOR_COLUMNS.get(table, "").split())
    if not declared or not set(declared) <= available:
        missing = ", ".join(sorted(set(declared) - available))
        raise ValueError(f"{table} is missing declared source identity columns: {missing}")
    return (*declared, *(key for key in KEY_ADDITIONS.get(table, ()) if key in available))


def record_id(table: str, row: Mapping, identity: tuple[str, ...] | None = None) -> str:
    identity = identity or _record_keys(table, set(row))
    record = {key: row[key] for key in identity}
    if all(value is None or value == "" for value in record.values()):
        raise ValueError(f"{table} row has an empty source identity")
    return json.dumps(record, separators=(",", ":"), sort_keys=True, ensure_ascii=False, default=str)


def _conditional(table: str, field: str, path: str, row: Mapping) -> bool:
    if (table, field) == ("docket_attributes", "field2"):
        properties = row.get("display_properties")
        if properties is None and isinstance(raw := row.get("display_properties_json"), str):
            try:
                properties = json.loads(raw)
            except ValueError:
                return False
        labels = {
            prop.get("label", "").strip().casefold()
            for prop in (properties if isinstance(properties, list) else ())
            if isinstance(prop, Mapping)
            and str(prop.get("name", "")).lower() == "field2"
            and isinstance(prop.get("label"), str)
        }
        return len(labels) == 1 and labels <= PROSE_LABELS
    if (table, field) == ("senate_expenditures", "cells[]"):
        headers = row.get("column_headers")
        match = CELL_INDEX.fullmatch(path)
        if match is None or not isinstance(headers, list) or row.get("cells_ruled") is not True:
            return False
        i = int(match[1])
        return (
            row.get("row_kind") == "entry"
            and i < len(headers)
            and isinstance(headers[i], str)
            and headers[i].strip().casefold() in PROSE_LABELS
        )
    return True


def _admitted_values(table: str, row: Mapping, paths: Mapping, counts: Counter):
    alternates = ALTERNATE_FIELDS.get(table, ())
    preferred = next((field for field in alternates if isinstance(row.get(field), str) and row[field].strip()), None)
    for field, (column, *steps) in paths.items():
        if field in alternates and field != preferred:
            continue
        for path, text, owner in field_values(row, column, tuple(steps), counts):
            if not _conditional(table, field, path, row):
                continue
            if (table, field) == ("federal_register_documents", "cfr_references[]") and text.lstrip().startswith("{"):
                # A publisher reference object provides structured CFR coordinates, independent of prose.
                continue
            if (
                (table, field) == ("fcc_filings", "proceedings[].description_display")
                and owner is not None
                and owner.get("description") == text
            ):
                continue
            if field == USCODE_SECTION_FIELD:
                # The annual reader retains the complete outer notes block.
                # Its child fields repeat passages already in that block.
                if row.get("source_kind") != "annual" or owner is None or owner.get("depth") != 0:
                    continue
                name = owner.get("name")
                role = USCODE_SECTION_ROLES.get(name) if isinstance(name, str) else None
                if role is not None:
                    yield path, text, role, True
                continue
            rendered = (table, field) in HTML_FIELDS
            display = strip_html_xml(text) if rendered else text
            if display:
                role = "rendered_html" if rendered else ROLES.get((table, field), "publication_text")
                yield path, display, role, not rendered or display == text


def iter_cells(
    table: str, member: Path, *, limit: int | None = None, catalog: str = "spicygov",
    oira_provenance: Path | None = None, context_columns: tuple[str, ...] = (), date_parent: Path | None = None,
) -> Iterator[CitationCell]:
    civic = catalog == "civictechdc"
    declarations = CIVIC_FIELDS[table].split() if civic else (*TEXT_FIELDS[table].split(), *CONDITIONAL_FIELDS.get(table, ()))
    if table == "uscode_edition_sections":
        declarations += (USCODE_SECTION_FIELD,)
    paths = (
        (member,)
        if member.is_file()
        else tuple(sorted(
            path for path in member.rglob("*.parquet") if path.is_file() and not path.name.startswith(".")
        ))
    )
    if not paths:
        raise ValueError(f"No Parquet members for selected table {table}: {member}")
    remaining = limit
    for path in paths:
        with ExitStack() as resources:
            member_sha256 = None
            source = path
            if table == "oira_reviews":
                # The published review has no unique native key. Bind the physical
                # row to the exact member bytes read through the same open file.
                source = resources.enter_context(path.open("rb"))
                member_sha256 = hashlib.file_digest(source, "sha256").hexdigest()
                source.seek(0)
            parquet = pq.ParquetFile(source)
            available = set(parquet.schema_arrow.names)
            original_files = None
            held_ordinals = set()
            if (
                civic
                and table == "oira_reviews"
                and "source_sha256" not in available
                and oira_provenance is not None
                and member_sha256 is not None
            ):
                from spicy_regs.transforms.civic_oira_provenance import load_proof

                original_files, held_ordinals = load_proof(oira_provenance, member_sha256, parquet.metadata.num_rows)
                identity = ("source_file",)
            elif civic and table in CIVIC_IDENTITIES:
                identity = CIVIC_IDENTITIES[table]
                missing = set(identity) - available
                if missing:
                    raise ValueError(f"{table} is missing Civic source identity columns: {sorted(missing)}")
            else:
                identity = _record_keys(table, available)
            fields = field_columns(parquet.schema_arrow, declarations)
            if not fields:
                raise ValueError(f"No approved text fields available for selected table {table}: {path}")
            columns = sorted(
                (
                    set(BASE_COLUMNS)
                    | set(AUXILIARY.get(table, ()))
                    | set(context_columns)
                    | set(identity)
                    | {value[0] for value in fields.values()}
                )
                & available
            )
            dates = None
            if date_parent is not None:
                from spicy_regs.transforms.citation_parent_dates import parent_dates

                dates = parent_dates(table, path, date_parent, remaining)
                resources.callback(dates.close)
            counts = Counter()
            offset = 0
            for batch in parquet.iter_batches(columns=columns, batch_size=128):
                for ordinal, row in enumerate(batch.to_pylist(), offset):
                    if remaining == 0:
                        return
                    parent_date = next(dates) if dates is not None else None
                    if remaining is not None:
                        remaining -= 1
                    if original_files is not None:
                        if ordinal in held_ordinals:
                            continue
                        row["source_sha256"] = "sha256:" + original_files[row["source_file"]]
                    if table == "fcc_filings":
                        role = str(row.get("submission_type") or "").strip().upper()
                        flag = row.get("express_comment")
                        noncomment = flag is False or (civic and flag == "0")
                        if not noncomment or role not in FCC_NONCOMMENT_ROLES:
                            continue
                    if table == "documents":
                        document_type = str(row.get("document_type") or row.get("doc_type") or "")
                        if civic and (
                            "comment" in document_type.casefold() or CIVIC_COMMENT_TITLE.search(str(row.get("title") or ""))
                        ):
                            continue
                        if document_type.replace("_", " ").strip().casefold() == "public submission":
                            continue
                    if civic and table in {"state_actions", "state_stages"} and any(
                        row[key] is None or row[key] == "" for key in identity
                    ):
                        raise ValueError(f"{table} row has an incomplete Civic source identity")
                    native_id = (
                        json.dumps({"member_sha256": member_sha256, "row_ordinal": ordinal}, separators=(",", ":"))
                        if member_sha256 is not None
                        else record_id(table, row, identity)
                    )
                    for field_path, text, role, exact in _admitted_values(table, row, fields, counts):
                        if civic and table == "state_stages" and re.search(
                            r"public comments?|comment submissions?|responses? to comments", text, re.I,
                        ):
                            continue
                        yield CitationCell(table, native_id, field_path, role, exact, text, row, catalog, parent_date)
                offset += len(batch)
