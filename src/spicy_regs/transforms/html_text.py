"""Plain text from a Regulations.gov comment body, which the publisher serves as an HTML fragment.

The publisher escapes every ``&`` (none bare in FDA's 1,809,176 or FTC's 228,956 bodies, 2026-10-03), writes
apostrophes as ``&#39;`` and breaks lines with ``<br/>``, so ``comments.comment`` is HTML and a ``LIKE '%I''m%'``
misses ``I&#39;m``. :func:`html_text` is what a reader sees: one decode of every character reference
(``html.parser`` with ``convert_charrefs``), ``<br>`` and the end of each block element as a newline, a no-break space
as a space, tags dropped. One decode only: a double-escaped ``&amp;#39;`` (2,176 FDA bodies) stays ``&#39;``, as the
publisher's own page shows it, and an escaped tag (``&lt;br&gt;``, 213 FDA bodies) stays the text ``<br>``. Links lose
their targets and lists their bullets. Standard library only: the export registers it as a DuckDB function.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
import html
from html.parser import HTMLParser
import re

import pyarrow as pa

#: Void elements that break a line where they stand.
LINE_BREAKS = frozenset({"br", "hr"})
#: Elements whose end starts a new line: the block elements a comment body can hold.
BLOCK_ELEMENTS = frozenset({
    "address", "article", "blockquote", "dd", "div", "dl", "dt", "footer", "h1", "h2", "h3", "h4", "h5", "h6",
    "header", "li", "ol", "p", "pre", "section", "table", "tr", "ul",
})
#: Block-like XML elements used in Harvard Caselaw / CourtListener cluster fields.
XML_BLOCK_ELEMENTS = frozenset({
    "attorneys", "author", "casebody", "court", "decisiondate", "disposition", "docketnumber", "footnote",
    "headnotes", "history", "judges", "opinion", "otherdate", "parties", "posture", "summary", "syllabus",
})
#: Hidden elements dropped by ``html_text(..., visible_only=True)``.
HIDDEN_ELEMENTS = frozenset({"script", "style", "template"})
#: Hidden elements dropped by :func:`strip_html_xml` (adds ``<head>`` for full HTML documents).
STRIP_HIDDEN_ELEMENTS = frozenset({"head", "script", "style", "template"})

#: The name the export calls :func:`html_text` by in SQL.
SQL_NAME = "html_text"
#: The name :func:`register_strip_html_xml` registers :func:`strip_html_xml` under in SQL.
STRIP_HTML_XML_SQL_NAME = "strip_html_xml"

_CHARREF_RE = re.compile(r"&(?:#\d+|#[xX][0-9a-fA-F]+|[A-Za-z][A-Za-z0-9]+);")
_EXCESS_BLANK_LINES_RE = re.compile(r"\n(?:[ \t]*\n){2,}")


class _TextCollector(HTMLParser):
    def __init__(
        self,
        *,
        visible_only: bool,
        hidden_elements: frozenset[str] = HIDDEN_ELEMENTS,
        block_elements: frozenset[str] = BLOCK_ELEMENTS,
    ) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.visible_only = visible_only
        self.hidden_elements = hidden_elements
        self.block_elements = block_elements
        self.hidden: list[str] = []

    def handle_starttag(self, tag: str, attrs: list) -> None:
        if self.visible_only and tag == "body" and "head" in self.hidden:
            while self.hidden:
                if self.hidden.pop() == "head":
                    break
        if self.visible_only and tag in self.hidden_elements:
            self.hidden.append(tag)
        if not self.hidden and tag in LINE_BREAKS:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if self.hidden:
            if self.hidden[-1] == tag:
                self.hidden.pop()
            elif tag in self.hidden:
                while self.hidden and self.hidden[-1] != tag:
                    self.hidden.pop()
                if self.hidden:
                    self.hidden.pop()
        if not self.hidden and tag in self.block_elements:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self.hidden:
            self.parts.append(data)


def html_text(value: str | None, *, visible_only: bool = False) -> str | None:
    """The fragment's text: references decoded once, line-breaking markup as newlines, other tags dropped.

    ``None`` stays ``None``. A value with no ``<`` or ``&`` has nothing to parse and is only trimmed, like every other.
    """
    if value is None:
        return None
    if "<" in value or "&" in value:
        collector = _TextCollector(visible_only=visible_only)
        collector.feed(value)
        collector.close()
        value = "".join(collector.parts)
    return value.replace("\xa0", " ").strip()


def _decode_charrefs_once(value: str) -> str:
    """Decode HTML character references in a single pass so double-escaped entities stay single-decoded."""
    if "&" not in value:
        return value
    return _CHARREF_RE.sub(lambda match: html.unescape(match.group(0)), value)


def strip_html_xml(value: str | None, *, unescape_literal_newlines: bool = False) -> str | None:
    """Normalize HTML/XML fragments, full HTML documents, or entity-encoded Markdown into clean searchable text.

    - ``None`` stays ``None``.
    - Default mode (``unescape_literal_newlines=False``): strips ``<!DOCTYPE ...>``, comments, processing
      instructions, hidden blocks (``<head>``, ``<script>``, ``<style>``, ``<template>``), HTML tags, and
      Harvard Caselaw / CourtListener XML tags while decoding HTML character references once.
    - Markdown entity mode (``unescape_literal_newlines=True``): decodes HTML character references once
      (e.g. ``&#32;``, ``&#160;``, ``&apos;``) and converts literal two-character ``\\n`` sequences into
      newlines without stripping Markdown syntax.
    - Both modes normalize ``\\r\\n``/``\\r`` to ``\\n``, convert ``\\xa0`` to ``' '``, collapse 3+ consecutive
      newlines into ``\\n\\n``, and trim leading/trailing whitespace.
    """
    if value is None:
        return None
    if unescape_literal_newlines:
        text = _decode_charrefs_once(value)
        if "\\n" in text or "\\r" in text:
            text = text.replace("\\r\\n", "\n").replace("\\n", "\n")
    else:
        text = value
        if "<" in text or "&" in text:
            collector = _TextCollector(
                visible_only=True,
                hidden_elements=STRIP_HIDDEN_ELEMENTS,
                block_elements=BLOCK_ELEMENTS | XML_BLOCK_ELEMENTS,
            )
            collector.feed(text)
            collector.close()
            text = "".join(collector.parts)
    text = text.replace("\r\n", "\n").replace("\r", "\n").replace("\xa0", " ")
    text = _EXCESS_BLANK_LINES_RE.sub("\n\n", text)
    return text.strip()


_MARKER = re.compile(r"\ue000(\d+)([se])\ue001")


def contiguous_html_quote_ranges(
    original: str,
    rendered: str,
    spans: Iterable[tuple[int, int]],
    *,
    render: Callable[[str], str | None] | None = None,
) -> dict[tuple[int, int], tuple[int, int]]:
    """Prove which rendered quotes also occupy a single exact visible raw range.

    One marked replay of the ordinary renderer establishes the character
    mapping. Hidden matches cannot contribute markers. Ambiguous occurrences
    and overlapping raw ranges retain the rendered passage without a raw link.
    """
    if any(marker in value for value in (original, rendered) for marker in ("\ue000", "\ue001")):
        return {}
    candidates = []
    for start, end in sorted(set(spans)):
        quote = rendered[start:end]
        if not quote:
            continue
        raw_start = original.find(quote)
        if raw_start < 0 or original.find(quote, raw_start + 1) >= 0:
            continue
        candidates.append((raw_start, raw_start + len(quote), start, end))
    if not candidates:
        return {}
    ranges = []
    pieces = []
    previous = 0
    for raw_start, raw_end, start, end in sorted(candidates):
        if raw_start < previous:
            continue
        marker = len(ranges)
        ranges.append(((start, end), (raw_start, raw_end)))
        pieces.extend((
            original[previous:raw_start], f"\ue000{marker}s\ue001",
            original[raw_start:raw_end], f"\ue000{marker}e\ue001",
        ))
        previous = raw_end
    pieces.append(original[previous:])
    joined = "".join(pieces)
    marked = (render(joined) if render is not None else html_text(joined, visible_only=True)) or ""
    if _MARKER.sub("", marked) != rendered:
        return {}

    positions: dict[tuple[int, str], int] = {}
    marker_chars = 0
    for match in _MARKER.finditer(marked):
        positions[(int(match[1]), match[2])] = match.start() - marker_chars
        marker_chars += len(match[0])
    return {
        displayed: original_range
        for marker, (displayed, original_range) in enumerate(ranges)
        if (positions.get((marker, "s")), positions.get((marker, "e"))) == displayed
    }


def _arrow_html_text(values: pa.Array | pa.ChunkedArray) -> pa.Array:
    return pa.array([html_text(value) for value in values.to_pylist()], type=pa.string())


def _arrow_strip_html_xml(values: pa.Array | pa.ChunkedArray) -> pa.Array:
    return pa.array([strip_html_xml(value) for value in values.to_pylist()], type=pa.string())


def register_html_text(con) -> None:
    """Make :func:`html_text` callable as ``html_text(VARCHAR)`` on a DuckDB connection, NULL passed through."""
    con.create_function(SQL_NAME, _arrow_html_text, ["VARCHAR"], "VARCHAR", type="arrow", null_handling="special",
                        side_effects=False)


def register_strip_html_xml(con) -> None:
    """Make :func:`strip_html_xml` callable as ``strip_html_xml(VARCHAR)`` on a DuckDB connection, NULL passed through."""
    con.create_function(
        STRIP_HTML_XML_SQL_NAME,
        _arrow_strip_html_xml,
        ["VARCHAR"],
        "VARCHAR",
        type="arrow",
        null_handling="special",
        side_effects=False,
    )
