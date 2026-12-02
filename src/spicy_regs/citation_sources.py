"""Exact held text fields shared by extraction and serving, without ETL imports."""

from dataclasses import dataclass
from collections.abc import Mapping
import hashlib
import json
import re


def opinion_body_id(opinion_id: str, source_sha256: str) -> str:
    """A stable business key for one opinion/body, independent of its extraction."""
    if not isinstance(opinion_id, str) or not re.fullmatch(r"[1-9][0-9]*", opinion_id):
        raise ValueError("Expected positive opinion identity")
    if not isinstance(source_sha256, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", source_sha256):
        raise ValueError("Expected complete captured body SHA-256")
    value = json.dumps([opinion_id, source_sha256], separators=(",", ":")).encode()
    return "court-opinion-body:" + hashlib.sha256(value).hexdigest()


@dataclass(frozen=True)
class TextSource:
    table: str
    keys: tuple[str, ...]
    field: str
    rendition: str
    derivation: str = "literal-held-field"
    excluded_rules: tuple[str, ...] = ()


TEXT_SOURCES = {
    "court_opinion_derived_pdf": TextSource(
        "court_opinion_pdf_extractions",
        ("opinion_body_id",),
        "text_content",
        "pdf",
        "derived_pdf",
        ("case_docket_number",),
    ),
    "communication_authority": TextSource(
        "house_communications", ("congress", "communication_type", "number"), "legal_authority", "txt"
    ),
    "communication_report_nature": TextSource(
        "house_communications", ("congress", "communication_type", "number"), "report_nature", "txt"
    ),
    "communication_record_entry": TextSource(
        "house_communications", ("congress", "communication_type", "number"), "record_entry_text", "txt"
    ),
    "bill_section": TextSource("bill_sections", ("bill_id", "version_code", "printing_id", "seq"), "body", "txt"),
    "report_section": TextSource("report_sections", ("package_id", "part_id", "last_modified", "seq"), "body", "txt"),
    "lobbying_activity": TextSource("lobbying_activities", ("filing_uuid", "activity_index"), "description", "txt"),
    "comment_inline": TextSource("comments", ("comment_id",), "comment", "htm"),
}


def held_field_value(table: str, field: str, row: Mapping):
    """Use the native field where present, including a stated null."""
    if field in row:
        return row[field]
    if table == "house_communications" and field == "record_entry_text":
        original = row.get("source_fields")
        if isinstance(original, Mapping):
            return original.get(field)
    raise ValueError(f"{table}: selected source lacks held field {field}")


def check_citation_key(seen: dict, normalized: str | tuple[str, str], spelling: str) -> None:
    """Keep historical key aliases from collapsing distinct source scopes."""
    if seen.setdefault(normalized, spelling) != spelling:
        raise ValueError("Historical citation keys converge on one native scope")


def document_key(kind: str, values: tuple[str, ...]) -> str:
    """Keep single native keys literal and encode composite keys without delimiter collisions."""
    spec = TEXT_SOURCES[kind]
    if len(values) != len(spec.keys) or any(not isinstance(value, str) or not value for value in values):
        raise ValueError(f"{kind} requires nonempty values for {spec.keys}")
    return values[0] if len(values) == 1 else json.dumps(values, ensure_ascii=False, separators=(",", ":"))


def key_values(kind: str, key: str) -> tuple[str, ...]:
    spec = TEXT_SOURCES[kind]
    parsed = [key] if len(spec.keys) == 1 else json.loads(key)
    if not isinstance(parsed, list):
        raise ValueError("A composite document key must be a JSON list")
    values = tuple(parsed)
    document_key(kind, values)
    return values


def source_digests(cursor, kind: str, key: str, *, table: str | None = None,
                   digest_field: str | None = None) -> list[tuple[str | None]]:
    """Read checked digests or hash the held field; keep duplicate source keys ambiguous."""
    spec = TEXT_SOURCES[kind]
    values = key_values(kind, key)
    relation = table or spec.table
    predicate = " AND ".join(f'CAST("{column}" AS VARCHAR) = ?' for column in spec.keys)
    digest = f'"{digest_field}"' if digest_field is not None else f'\'sha256:\' || sha256("{spec.field}")'
    return cursor.execute(
        f'SELECT {digest} FROM "{relation}" WHERE {predicate} LIMIT 2',
        list(values),
    ).fetchall()
