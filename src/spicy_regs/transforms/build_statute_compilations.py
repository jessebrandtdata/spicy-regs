"""Build typed Parquet tables from GovInfo Statute Compilations (``COMPS.zip``).

Reads keyless GovInfo ``bulkdata/COMPS/COMPS.zip`` (USLM 2.x ``<statuteCompilation>``
documents prepared by the House Office of the Legislative Counsel) into two
single-file ZSTD Parquet tables:

* ``statute_compilations``: one row per compiled Act (keyed by ``compilation_id``,
  e.g. ``COMPS-10542``), preserving native metadata, popular short titles, literal
  currency statements, normalized Public Law join keys, preface text (including
  stub pointers such as ``COMPS-3101``), and main-body remainder text.
* ``statute_compilation_sections``: one row per native section occurrence within
  each compilation's ``<main>`` body (both standard USLM ``<section>`` and legacy
  House Legislative Counsel ``comps-dtd:section`` blocks), preserving exact XPath
  locators, container hierarchy, quoted-block flags, and section-owned text.

Every archive member is identity-validated against its declared ``COMPS-{fileId}.xml``
file name through ``spicy_docs.sources.govinfo.uslm.validate_statute_compilation_xml``
before extraction, and section rows stream in bounded Arrow batches so peak memory
stays low across all ~605 MiB of uncompressed XML.
"""

from __future__ import annotations

from collections import Counter
from datetime import date
import hashlib
from pathlib import Path
import re
from typing import BinaryIO
from xml.etree import ElementTree as ET
import zipfile

import pyarrow as pa
from spicy_docs.reading.xml import parse_xml
from spicy_docs.reading.zip_archive import archive_members, open_archive, read_member
from spicy_docs.sources.govinfo.uslm import (
    DEFAULT_MAX_ARCHIVE_ENTRIES,
    DEFAULT_MAX_BYTES,
    DUBLIN_CORE_NAMESPACE,
    MAX_USLM_BYTES,
    USLM_NAMESPACE,
    StatuteCompilationSelection,
    UslmSourceError,
    statute_compilation_xml_locator,
    validate_statute_compilation_xml,
)
from spicy_docs_citations.govinfo import MAX_LAW_CONGRESS, MAX_LAW_NUMBER

from spicy_regs.parquet_layout import ParquetWriter, write_table

COMPILATIONS = "statute_compilations"
SECTIONS = "statute_compilation_sections"
READER_VERSION = "statute-compilations-uslm-v1"

COMPS_DTD_NAMESPACE = "http://schemas.gpo.gov/xml/comps-dtd"
XHTML_NAMESPACE = "http://www.w3.org/1999/xhtml"

_USLM_PREFIX = f"{{{USLM_NAMESPACE}}}"
_DTD_PREFIX = f"{{{COMPS_DTD_NAMESPACE}}}"
_DC_PREFIX = f"{{{DUBLIN_CORE_NAMESPACE}}}"
_XHTML_PREFIX = f"{{{XHTML_NAMESPACE}}}"

_ROW_GROUP_SIZE = 50_000
_SECTION_BATCH_SIZE = _ROW_GROUP_SIZE

_ISO_DATE_RE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})\Z")
_STAT_CITE_RE = re.compile(r"(?P<volume>[0-9]+[A-Z]?)\s+Stat\.\s+(?P<page>[0-9]+)", re.IGNORECASE)
_PRIVATE_LAW_RE = re.compile(r"\b(?:Private\s+Law|Pvt\.?\s*L\.?)\b", re.IGNORECASE)
_PUBLIC_LAW_RE = re.compile(
    r"(?:Public\s+Law|P\.?\s*L\.?)\s*([1-9][0-9]*)\s*[-\u2013\u2014]\s*([1-9][0-9]*)"
    r"|^([1-9][0-9]*)\s*[-\u2013\u2014]\s*([1-9][0-9]*)$",
    re.IGNORECASE,
)

# Structural containers that contribute to a section's ancestry chain (mirrors law_text.USLM + COMPS DTD).
_USLM_CONTAINERS = frozenset({
    "division",
    "title",
    "subtitle",
    "chapter",
    "subchapter",
    "part",
    "subpart",
    "level",
    "subdivision",
    "appropriations",
    "section",
    "quotedContent",
    "note",
    "editorialNote",
    "toc",
})
_DTD_CONTAINERS = frozenset({
    "division",
    "title",
    "subtitle",
    "chapter",
    "subchapter",
    "part",
    "subpart",
    "section",
    "account",
    "subaccount",
    "subsubaccount",
    "subsubsubaccount",
    "appropriations-block",
    "quoted-block",
    "toc",
})

# Print furniture excluded from body text (flagged in issues).
_USLM_FURNITURE = frozenset({"page", "centerRunningHead", "sidenote"})
_DTD_FURNITURE = frozenset({"page-num", "pagebreak"})

# Elements that keep text inline without introducing line breaks.
_USLM_INLINE = frozenset({
    "ref",
    "inline",
    "quotedText",
    "date",
    "term",
    "b",
    "i",
    "span",
    "shortTitle",
    "def",
    "amendingAction",
    "foreign",
    "sup",
    "sub",
    "elided",
    "target",
    "citableAs",
    "currentThroughPublicLaw",
    "docNumber",
    "headingText",
    "label",
    "designator",
})
_DTD_INLINE = frozenset({
    "italic",
    "bold",
    "quote",
    "usc-reference",
    "header-in-text",
    "fraction",
    "omitted-text",
    "committee-name",
    "subscript",
    "superscript",
    "internal-xref",
    "smallcaps",
    "short-title",
    "footnote-ref",
    "dangling-footnote-ref",
    "term",
    "inline-comment",
})

# Known block-level elements (each separates lines cleanly without raising unknown_element).
_USLM_BLOCKS = frozenset({
    *_USLM_CONTAINERS,
    "main",
    "preface",
    "subsection",
    "paragraph",
    "subparagraph",
    "clause",
    "subclause",
    "item",
    "subitem",
    "subsubitem",
    "heading",
    "num",
    "content",
    "chapeau",
    "p",
    "continuation",
    "proviso",
    "docTitle",
    "officialTitle",
    "longTitle",
    "enactingFormula",
    "sourceCredit",
    "footnote",
    "referenceItem",
    "groupItem",
    "list",
    "listHeading",
    "listItem",
    "listContent",
    "crossHeading",
    "figure",
    "img",
    "br",
    "explanationNote",
    "editionNote",
    "citationNote",
    "editorialContent",
    "property",
})
_DTD_BLOCKS = frozenset({
    *_DTD_CONTAINERS,
    "subsection",
    "paragraph",
    "subparagraph",
    "clause",
    "subclause",
    "item",
    "subitem",
    "enum",
    "header",
    "subheader",
    "text",
    "appropriations-para",
    "continuation-text",
    "after-quoted-block",
    "para",
    "proviso",
    "list",
    "list-item",
    "toc-entry",
    "toc-quoted-entry",
    "footnote",
    "editorial",
    "explanatory-note",
    "legis-comment",
    "legis-type",
    "official-title",
    "whereas",
    "linebreak",
    "table",
    "tgroup",
    "thead",
    "tbody",
    "tfoot",
    "row",
    "entry",
    "colspec",
    "ttitle",
    "tdesc",
})

_TABLE_CONTAINERS = frozenset({
    f"{_DTD_PREFIX}table",
    f"{_XHTML_PREFIX}table",
})
_TABLE_ROWS = frozenset({
    f"{_DTD_PREFIX}row",
    f"{_XHTML_PREFIX}tr",
})
_TABLE_CELLS = frozenset({
    f"{_DTD_PREFIX}entry",
    f"{_XHTML_PREFIX}td",
    f"{_XHTML_PREFIX}th",
})
_XHTML_KNOWN = frozenset({
    "table",
    "thead",
    "tbody",
    "tfoot",
    "tr",
    "td",
    "th",
    "caption",
    "colgroup",
    "col",
    "br",
    "p",
    "b",
    "i",
    "sup",
    "sub",
    "span",
})

HIERARCHY_STRUCT = pa.struct([
    ("element", pa.string()),
    ("publisher_id", pa.string()),
    ("publisher_identifier", pa.string()),
    ("number", pa.string()),
    ("heading", pa.string()),
])

COMPILATIONS_SCHEMA = pa.schema([
    ("compilation_id", pa.string()),
    ("file_id", pa.int64()),
    ("title", pa.string()),
    ("short_title", pa.string()),
    ("contains_short_titles", pa.list_(pa.string())),
    ("document_type", pa.string()),
    ("congress", pa.string()),
    ("doc_number", pa.string()),
    ("enacted_law_number", pa.string()),
    ("enacted_law_id", pa.string()),
    ("statutes_at_large_cite", pa.string()),
    ("citable_as", pa.list_(pa.string())),
    ("approved_date_raw", pa.string()),
    ("approved_date", pa.date32()),
    ("current_through_public_laws", pa.list_(pa.string())),
    ("current_through_law_number", pa.string()),
    ("current_through_law_id", pa.string()),
    ("current_through_date_raw", pa.string()),
    ("current_through_date", pa.date32()),
    ("edition_note", pa.string()),
    ("preface_text", pa.string()),
    ("processed_by", pa.string()),
    ("processed_date_raw", pa.string()),
    ("processed_date", pa.date32()),
    ("schema_location", pa.string()),
    ("body_present", pa.bool_()),
    ("text_outcome", pa.string()),
    ("section_count", pa.int64()),
    ("body_remainder", pa.string()),
    ("text_issues", pa.list_(pa.string())),
    ("member_name", pa.string()),
    ("member_bytes", pa.int64()),
    ("member_sha256", pa.string()),
    ("archive_sha256", pa.string()),
    ("source_url", pa.string()),
    ("reader_version", pa.string()),
    ("observed_at", pa.string()),
])

SECTIONS_SCHEMA = pa.schema([
    ("compilation_id", pa.string()),
    ("file_id", pa.int64()),
    ("seq", pa.int64()),
    ("section_namespace", pa.string()),
    ("publisher_id", pa.string()),
    ("publisher_identifier", pa.string()),
    ("section_number", pa.string()),
    ("section_number_value", pa.string()),
    ("heading", pa.string()),
    ("parent_seq", pa.int64()),
    ("hierarchy", pa.list_(HIERARCHY_STRUCT)),
    ("native_path", pa.string()),
    ("body", pa.string()),
    ("is_quoted", pa.bool_()),
    ("issues", pa.list_(pa.string())),
    ("source_sha256", pa.string()),
    ("reader_version", pa.string()),
    ("observed_at", pa.string()),
])

SCHEMAS = {
    COMPILATIONS: COMPILATIONS_SCHEMA,
    SECTIONS: SECTIONS_SCHEMA,
}

IDENTITY_COLUMNS = {
    COMPILATIONS: ("compilation_id",),
    SECTIONS: ("compilation_id", "seq"),
}


def _split_tag(tag: str) -> tuple[str, str]:
    if tag.startswith("{"):
        ns, _, local = tag[1:].partition("}")
        return ns, local
    return "", tag


def _xpath_step(tag: str, position: int) -> str:
    ns, local = _split_tag(tag)
    return f"*[local-name()='{local}' and namespace-uri()='{ns}'][{position}]"


def _parse_iso_date(raw: str | None) -> date | None:
    if not raw:
        return None
    match = _ISO_DATE_RE.fullmatch(raw.strip())
    if match is None:
        return None
    try:
        return date(int(match[1]), int(match[2]), int(match[3]))
    except ValueError:
        return None


def _parse_public_law_pair(raw: str | None) -> tuple[int, int] | None:
    """Parse a valid ``(congress, number)`` pair from a Public Law citation string; reject out-of-range typos."""
    if not raw:
        return None
    match = _PUBLIC_LAW_RE.search(raw.strip())
    if match is None:
        return None
    congress = int(match.group(1) or match.group(3))
    number = int(match.group(2) or match.group(4))
    if not (1 <= congress <= MAX_LAW_CONGRESS and 1 <= number <= MAX_LAW_NUMBER):
        return None
    return congress, number


def _enacted_public_law(congress: str | None, doc_number: str | None, citable_as: tuple[str, ...]) -> tuple[str | None, str | None]:
    """Derive ``(enacted_law_number, enacted_law_id)`` when native metadata states a valid Public Law."""
    if any(_PRIVATE_LAW_RE.search(citation) for citation in citable_as):
        return None, None
    if congress and congress.isdigit() and doc_number and doc_number.isdigit():
        cong, num = int(congress), int(doc_number)
        if 1 <= cong <= MAX_LAW_CONGRESS and 1 <= num <= MAX_LAW_NUMBER:
            return f"{cong}-{num}", f"{cong}-public-{num}"
    for citation in citable_as:
        pair = _parse_public_law_pair(citation)
        if pair is not None:
            cong, num = pair
            return f"{cong}-{num}", f"{cong}-public-{num}"
    return None, None


def _current_through_public_law(values: tuple[str, ...]) -> tuple[str | None, str | None]:
    """Derive ``(current_through_law_number, current_through_law_id)`` from the highest valid stated PL."""
    parsed = [pair for value in values if (pair := _parse_public_law_pair(value)) is not None]
    if not parsed:
        return None, None
    cong, num = max(parsed)
    return f"{cong}-{num}", f"{cong}-public-{num}"


def _statutes_at_large_cite(citable_as: tuple[str, ...]) -> str | None:
    """Extract canonical ``NNN Stat. NNN`` from literal ``citableAs`` values (e.g. ``60 Stat. 719, as amended``)."""
    for citation in citable_as:
        match = _STAT_CITE_RE.search(citation.strip())
        if match is not None:
            return f"{match['volume'].upper()} Stat. {match['page']}"
    return None


def _literal_text(elem: ET.Element) -> str:
    return "".join(elem.itertext())


def _is_section(elem: ET.Element) -> bool:
    ns, local = _split_tag(elem.tag)
    return local == "section" and ns in (USLM_NAMESPACE, COMPS_DTD_NAMESPACE)


def _is_container(elem: ET.Element) -> bool:
    ns, local = _split_tag(elem.tag)
    return (ns == USLM_NAMESPACE and local in _USLM_CONTAINERS) or (
        ns == COMPS_DTD_NAMESPACE and local in _DTD_CONTAINERS
    )


def _direct_field(elem: ET.Element, uslm_name: str, dtd_name: str) -> tuple[str | None, str | None, int]:
    """Collect direct number or heading child elements for either USLM or COMPS DTD sections/containers."""
    targets = (f"{_USLM_PREFIX}{uslm_name}", f"{_DTD_PREFIX}{dtd_name}")
    children = [child for child in elem if child.tag in targets]
    if not children:
        return None, None, 0
    values = [_literal_text(child).strip() for child in children]
    joined = "\n".join(v for v in values if v) or None
    val_attr = children[0].attrib.get("value") if len(children) == 1 else None
    return joined, val_attr, len(children)


def _ancestor_entry(elem: ET.Element) -> dict[str, str | None]:
    _, local = _split_tag(elem.tag)
    number, _, _ = _direct_field(elem, "num", "enum")
    heading, _, _ = _direct_field(elem, "heading", "header")
    return {
        "element": local,
        "publisher_id": elem.attrib.get("id"),
        "publisher_identifier": elem.attrib.get("identifier"),
        "number": number,
        "heading": heading,
    }


def _extract_body(root_elem: ET.Element, *, exclude_direct_labels: bool) -> tuple[str, tuple[str, ...]]:
    """Extract clean readable text from a section, main remainder, or preface."""
    pieces: list[str] = []
    issues: set[str] = set()
    skip_tags = (
        f"{_USLM_PREFIX}num",
        f"{_USLM_PREFIX}heading",
        f"{_DTD_PREFIX}enum",
        f"{_DTD_PREFIX}header",
    )

    def render_table_row(row_elem: ET.Element) -> None:
        cells: list[str] = []
        for child in row_elem:
            if child.tag in _TABLE_CELLS:
                cell_text, cell_issues = _extract_body(child, exclude_direct_labels=False)
                issues.update(cell_issues)
                cells.append(" ".join(cell_text.split()))
            else:
                _, non_cell_issues = _extract_body(child, exclude_direct_labels=False)
                issues.update(non_cell_issues)
        if cells:
            pieces.append("\n" + " | ".join(cells) + "\n")

    def visit(elem: ET.Element) -> None:
        ns, local = _split_tag(elem.tag)
        if elem is not root_elem and _is_section(elem):
            pieces.append("\n")
            issues.add("nested_section_text_excluded")
            return
        if (ns == USLM_NAMESPACE and local in _USLM_FURNITURE) or (
            ns == COMPS_DTD_NAMESPACE and local in _DTD_FURNITURE
        ):
            issues.add(f"print_furniture_excluded:{local}")
            return
        if elem.tag in _TABLE_CONTAINERS:
            issues.add("table_structure_rendered_as_text")
        if elem.tag in _TABLE_ROWS:
            issues.add("table_structure_rendered_as_text")
            if ns == COMPS_DTD_NAMESPACE:
                issues.add("contains_comps_dtd_markup")
            render_table_row(elem)
            return
        if elem.tag in (f"{_USLM_PREFIX}quotedContent", f"{_DTD_PREFIX}quoted-block"):
            issues.add("contains_quoted_content")
        if ns == COMPS_DTD_NAMESPACE:
            issues.add("contains_comps_dtd_markup")

        # Classify inline vs block vs unknown element.
        if ns == USLM_NAMESPACE:
            if local in _USLM_INLINE:
                is_block = False
            elif local in _USLM_BLOCKS:
                is_block = True
            else:
                issues.add(f"unknown_element:{local}")
                is_block = True
        elif ns == COMPS_DTD_NAMESPACE:
            if local in _DTD_INLINE:
                is_block = False
            elif local in _DTD_BLOCKS:
                is_block = True
            else:
                issues.add(f"unknown_element:comps-dtd:{local}")
                is_block = True
        elif ns == XHTML_NAMESPACE:
            if local not in _XHTML_KNOWN:
                issues.add(f"unknown_element:xhtml:{local}")
                is_block = True
            else:
                is_block = local in {"table", "thead", "tbody", "tfoot", "tr", "td", "th", "caption", "p", "br"}
        else:
            issues.add(f"unknown_element:{local}")
            is_block = True

        block = elem is not root_elem and is_block
        if block:
            pieces.append("\n")
        if elem.text:
            pieces.append(elem.text)
        for child in elem:
            if elem is root_elem and exclude_direct_labels and child.tag in skip_tags:
                if child.tail:
                    pieces.append(child.tail)
                continue
            visit(child)
            if child.tail:
                pieces.append(child.tail)
        if block:
            pieces.append("\n")

    visit(root_elem)
    text = "\n".join(line.strip() for line in "".join(pieces).split("\n") if line.strip())
    return text, tuple(sorted(issues))


def parse_compilation_xml(
    xml_bytes: bytes,
    *,
    selection: StatuteCompilationSelection,
    member_name: str,
    member_sha256: str,
    archive_sha256: str,
    source_url: str,
    observed_at: str,
    max_entry_bytes: int = DEFAULT_MAX_BYTES,
) -> tuple[dict, list[dict]]:
    """Validate one COMPS XML member and extract its compilation row + native section rows."""
    metadata = validate_statute_compilation_xml(
        xml_bytes,
        selection=selection,
        final_url=statute_compilation_xml_locator(selection),
        max_bytes=max_entry_bytes,
    )
    root = parse_xml(
        xml_bytes,
        max_bytes=max_entry_bytes,
        error_type=UslmSourceError,
        label="USLM statute compilation XML",
    )
    root_path = "/" + _xpath_step(root.tag, 1)

    # Extract extra <meta> fields not carried on UslmMetadata (containsShortTitle).
    meta_el = root.find(f"{_USLM_PREFIX}meta")
    contains_short_titles: list[str] = []
    if meta_el is not None:
        for child in meta_el.findall(f"{_USLM_PREFIX}containsShortTitle"):
            val = _literal_text(child).strip()
            if val:
                contains_short_titles.append(val)

    # Extract <preface> text, editionNote, amendment currency date, and fallback currency PL.
    preface_el = root.find(f"{_USLM_PREFIX}preface")
    edition_note: str | None = None
    current_through_date_raw: str | None = None
    preface_text: str | None = None
    preface_current_through: list[str] = []
    if preface_el is not None:
        ed_el = preface_el.find(f"{_USLM_PREFIX}editionNote")
        if ed_el is not None:
            ed_txt = " ".join(_literal_text(ed_el).split())
            edition_note = ed_txt or None
            date_el = ed_el.find(f"{_USLM_PREFIX}date")
            if date_el is not None:
                raw_date = (date_el.attrib.get("date") or "").strip()
                current_through_date_raw = raw_date or None
        for cur_el in preface_el.iter(f"{_USLM_PREFIX}currentThroughPublicLaw"):
            cur_txt = " ".join(_literal_text(cur_el).split())
            if cur_txt:
                preface_current_through.append(cur_txt)
        pref_txt, _ = _extract_body(preface_el, exclude_direct_labels=False)
        preface_text = pref_txt or None

    # Locate <main> with its XPath index among root's children.
    main_el: ET.Element | None = None
    main_path = ""
    root_child_counts: Counter[str] = Counter()
    for child in root:
        root_child_counts[child.tag] += 1
        if child.tag == f"{_USLM_PREFIX}main":
            main_el = child
            main_path = f"{root_path}/{_xpath_step(child.tag, root_child_counts[child.tag])}"
            break

    compilation_id = f"COMPS-{selection.file_id}"
    sections: list[dict] = []
    doc_issues: set[str] = set()
    body_remainder = ""

    if not metadata.body_present or main_el is None:
        text_outcome = "stub"
        doc_issues.add("empty_main_stub")
    else:
        def walk(
            elem: ET.Element,
            path: str,
            ancestry: tuple[ET.Element, ...],
            parent_seq: int | None,
            quoted: bool,
        ) -> None:
            is_q = quoted or elem.tag in (f"{_USLM_PREFIX}quotedContent", f"{_DTD_PREFIX}quoted-block")
            next_parent = parent_seq
            if _is_section(elem):
                ns, _ = _split_tag(elem.tag)
                section_ns = "uslm" if ns == USLM_NAMESPACE else "comps-dtd"
                number, num_val, num_count = _direct_field(elem, "num", "enum")
                heading, _, heading_count = _direct_field(elem, "heading", "header")
                body_text, obs = _extract_body(elem, exclude_direct_labels=True)
                sec_issues = list(obs)
                pub_id = elem.attrib.get("id")
                pub_ident = elem.attrib.get("identifier")
                if not pub_id:
                    sec_issues.append("missing_id")
                if not pub_ident:
                    sec_issues.append("missing_identifier")
                if not number:
                    sec_issues.append("missing_number")
                if not heading:
                    sec_issues.append("missing_heading")
                if num_count > 1:
                    sec_issues.append("multiple_number_elements")
                if heading_count > 1:
                    sec_issues.append("multiple_heading_elements")
                if not body_text:
                    sec_issues.append("empty_body")
                seq = len(sections)
                sections.append({
                    "compilation_id": compilation_id,
                    "file_id": selection.file_id,
                    "seq": seq,
                    "section_namespace": section_ns,
                    "publisher_id": pub_id,
                    "publisher_identifier": pub_ident,
                    "section_number": number,
                    "section_number_value": num_val,
                    "heading": heading,
                    "parent_seq": parent_seq,
                    "hierarchy": [_ancestor_entry(anc) for anc in ancestry],
                    "native_path": path,
                    "body": body_text,
                    "is_quoted": is_q,
                    "issues": sorted(set(sec_issues)),
                    "source_sha256": member_sha256,
                    "reader_version": READER_VERSION,
                    "observed_at": observed_at,
                })
                next_parent = seq
            next_ancestry = (*ancestry, elem) if (elem is not main_el and _is_container(elem)) else ancestry
            child_counts: Counter[str] = Counter()
            for child in elem:
                child_counts[child.tag] += 1
                walk(
                    child,
                    f"{path}/{_xpath_step(child.tag, child_counts[child.tag])}",
                    next_ancestry,
                    next_parent,
                    is_q,
                )

        walk(main_el, main_path, (), None, False)
        body_remainder, rem_issues = _extract_body(main_el, exclude_direct_labels=False)
        doc_issues.update(rem_issues)
        if sections:
            text_outcome = "parsed"
            doc_issues.add("native_sections_with_main_remainder")
            duplicates = {
                field: Counter(row[field] for row in sections if row[field])
                for field in ("publisher_id", "publisher_identifier", "section_number")
            }
            for row in sections:
                extra = [
                    f"duplicate_{label}"
                    for field, label in (
                        ("publisher_id", "id"),
                        ("publisher_identifier", "identifier"),
                        ("section_number", "number"),
                    )
                    if row[field] and duplicates[field][row[field]] > 1
                ]
                if extra:
                    row["issues"] = sorted(set((*row["issues"], *extra)))
        else:
            text_outcome = "unsectioned"
            doc_issues.add("no_native_section_elements")

    congress_val = metadata.congress if metadata.congress else None
    enacted_law_number, enacted_law_id = _enacted_public_law(congress_val, metadata.doc_number, metadata.citable_as)
    cur_law_number, cur_law_id = _current_through_public_law(metadata.current_through_public_law)
    if cur_law_number is None and preface_current_through:
        cur_law_number, cur_law_id = _current_through_public_law(tuple(preface_current_through))
    approved_raw = metadata.approved_date or None
    processed_raw = metadata.processed_date or None

    compilation_row = {
        "compilation_id": compilation_id,
        "file_id": selection.file_id,
        "title": metadata.title,
        "short_title": metadata.short_title,
        "contains_short_titles": contains_short_titles,
        "document_type": metadata.document_type,
        "congress": congress_val,
        "doc_number": metadata.doc_number,
        "enacted_law_number": enacted_law_number,
        "enacted_law_id": enacted_law_id,
        "statutes_at_large_cite": _statutes_at_large_cite(metadata.citable_as),
        "citable_as": list(metadata.citable_as),
        "approved_date_raw": approved_raw,
        "approved_date": _parse_iso_date(approved_raw),
        "current_through_public_laws": list(metadata.current_through_public_law),
        "current_through_law_number": cur_law_number,
        "current_through_law_id": cur_law_id,
        "current_through_date_raw": current_through_date_raw,
        "current_through_date": _parse_iso_date(current_through_date_raw),
        "edition_note": edition_note,
        "preface_text": preface_text,
        "processed_by": metadata.processed_by,
        "processed_date_raw": processed_raw,
        "processed_date": _parse_iso_date(processed_raw),
        "schema_location": metadata.schema_location,
        "body_present": metadata.body_present,
        "text_outcome": text_outcome,
        "section_count": len(sections),
        "body_remainder": body_remainder,
        "text_issues": sorted(doc_issues),
        "member_name": member_name,
        "member_bytes": len(xml_bytes),
        "member_sha256": member_sha256,
        "archive_sha256": archive_sha256,
        "source_url": source_url,
        "reader_version": READER_VERSION,
        "observed_at": observed_at,
    }
    return compilation_row, sections


def _open_zip(
    archive: Path | bytes | BinaryIO,
    *,
    max_bytes: int,
    max_entries: int,
    max_entry_bytes: int,
) -> tuple[zipfile.ZipFile, str]:
    """Open ``COMPS.zip`` safely under spicy-docs archive bounds and return ``(ZipFile, archive_sha256)``."""
    if isinstance(archive, Path):
        data = archive.read_bytes()
    elif isinstance(archive, bytes):
        data = archive
    else:
        data = archive.read()
    digest = "sha256:" + hashlib.sha256(data).hexdigest()
    zf = open_archive(
        data,
        max_bytes=max_bytes,
        max_entries=max_entries,
        max_entry_bytes=max_entry_bytes,
        error_type=UslmSourceError,
        label="USLM COMPS archive",
    )
    return zf, digest


def build_statute_compilations(
    archive: Path | bytes | BinaryIO,
    output_dir: Path,
    *,
    source_url: str,
    observed_at: str,
    archive_sha256: str | None = None,
    max_bytes: int = MAX_USLM_BYTES,
    max_entry_bytes: int = DEFAULT_MAX_BYTES,
    max_entries: int = DEFAULT_MAX_ARCHIVE_ENTRIES,
) -> tuple[Path, Path, dict[str, int]]:
    """Stream ``COMPS.zip`` into ``statute_compilations.parquet`` and ``statute_compilation_sections.parquet``.

    Returns ``(compilations_path, sections_path, stats)``. Both Parquet outputs are
    written atomically with ZSTD compression as single files (zero over-partitioning).
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    compilations_out = output_dir / f"{COMPILATIONS}.parquet"
    sections_out = output_dir / f"{SECTIONS}.parquet"
    compilations_tmp = output_dir / f".{COMPILATIONS}.tmp.parquet"
    sections_tmp = output_dir / f".{SECTIONS}.tmp.parquet"

    zf, computed_sha256 = _open_zip(
        archive,
        max_bytes=max_bytes,
        max_entries=max_entries,
        max_entry_bytes=max_entry_bytes,
    )
    if archive_sha256 is not None and archive_sha256 != computed_sha256:
        zf.close()
        raise UslmSourceError(
            f"COMPS archive digest {computed_sha256} differs from expected {archive_sha256}"
        )
    effective_archive_sha = archive_sha256 or computed_sha256

    compilation_rows: list[dict] = []
    section_buffer: list[dict] = []
    seen_file_ids: set[int] = set()
    outcome_counts: Counter[str] = Counter()
    total_sections = 0

    try:
        with zf:
            infos = list(
                archive_members(
                    zf,
                    max_entries=max_entries,
                    error_type=UslmSourceError,
                    label="USLM COMPS archive",
                )
            )
            # Parse selections first and sort by file_id for deterministic Parquet row order.
            selected_infos: list[tuple[StatuteCompilationSelection, zipfile.ZipInfo]] = []
            for info in infos:
                selection = StatuteCompilationSelection.from_file_name(info.filename.rsplit("/", 1)[-1])
                if selection.file_id in seen_file_ids:
                    raise UslmSourceError(f"Duplicate COMPS fileId {selection.file_id} in archive")
                seen_file_ids.add(selection.file_id)
                selected_infos.append((selection, info))
            selected_infos.sort(key=lambda item: item[0].file_id)

            with ParquetWriter(
                sections_tmp,
                SECTIONS_SCHEMA,
                compression="zstd",
                use_dictionary=True,
            ) as section_writer:
                for selection, info in selected_infos:
                    xml_bytes = read_member(
                        zf,
                        info,
                        max_bytes=max_entry_bytes,
                        error_type=UslmSourceError,
                        label="USLM COMPS archive",
                    )
                    member_sha = "sha256:" + hashlib.sha256(xml_bytes).hexdigest()
                    comp_row, sec_rows = parse_compilation_xml(
                        xml_bytes,
                        selection=selection,
                        member_name=info.filename,
                        member_sha256=member_sha,
                        archive_sha256=effective_archive_sha,
                        source_url=source_url,
                        observed_at=observed_at,
                        max_entry_bytes=max_entry_bytes,
                    )
                    compilation_rows.append(comp_row)
                    outcome_counts[comp_row["text_outcome"]] += 1
                    total_sections += len(sec_rows)
                    section_buffer.extend(sec_rows)
                    if len(section_buffer) >= _SECTION_BATCH_SIZE:
                        section_writer.write_table(
                            pa.Table.from_pylist(section_buffer, schema=SECTIONS_SCHEMA),
                            row_group_size=_ROW_GROUP_SIZE,
                        )
                        section_buffer.clear()
                if section_buffer:
                    section_writer.write_table(
                        pa.Table.from_pylist(section_buffer, schema=SECTIONS_SCHEMA),
                        row_group_size=_ROW_GROUP_SIZE,
                    )
                    section_buffer.clear()

        write_table(
            pa.Table.from_pylist(compilation_rows, schema=COMPILATIONS_SCHEMA),
            compilations_tmp,
            compression="zstd",
            row_group_size=_ROW_GROUP_SIZE,
        )
        compilations_tmp.replace(compilations_out)
        sections_tmp.replace(sections_out)
    except BaseException:
        compilations_tmp.unlink(missing_ok=True)
        sections_tmp.unlink(missing_ok=True)
        raise

    stats = {
        "compilations": len(compilation_rows),
        "sections": total_sections,
        "parsed": outcome_counts["parsed"],
        "unsectioned": outcome_counts["unsectioned"],
        "stub": outcome_counts["stub"],
    }
    return compilations_out, sections_out, stats
