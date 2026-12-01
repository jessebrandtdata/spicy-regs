"""Browser view of the same historical section lookup served by the MCP tool."""

from datetime import date
from functools import lru_cache
from html import escape
from pathlib import Path
from string import Template
from urllib.parse import quote, urlencode

from spicy_docs_citations.authority import USC_SPAN_STATED, find_usc_citations

from spicy_regs.citation_resolution import resolve_usc_disposition


class _InvalidCitation(ValueError):
    """The submitted form cannot identify one historical section."""


@lru_cache(maxsize=1)
def _template() -> Template:
    return Template(Path(__file__).with_name("static").joinpath("usc-history.html").read_text(encoding="utf-8"))


def _text(value: object) -> str:
    return escape(str(value))


def _lookup(citation: str, edition: str) -> str:
    if (
        len(edition) != 4
        or not edition.isascii()
        or not edition.isdigit()
        or not 1925 <= int(edition) <= date.today().year
    ):
        raise _InvalidCitation("Enter the four-digit year printed on the edition.")
    if not citation.strip() or len(citation) > 256:
        raise _InvalidCitation("Enter one U.S. Code section, including its title number.")
    source = citation.strip()
    mentions = find_usc_citations(source)
    if len(mentions) != 1:
        raise _InvalidCitation("Enter one U.S. Code section at a time.")
    mention = mentions[0]
    ref = mention.citation
    # A separately printed edition follows the citation span. An attached
    # numeric subsection is part of the span and stays with the section.
    suffix = source[mention.end:].strip().casefold()
    if suffix and suffix not in {f"({edition})", f"({edition} ed.)"}:
        raise _InvalidCitation("Enter the section by itself, or use the same edition year in both fields.")
    if (
        mention.start != 0
        or mention.refusal
        or ref.usc_title is None
        or ref.usc_section is None
        or ref.usc_note
        or (
            ref.usc_section_end is not None
            and (ref.usc_section_span_rule != USC_SPAN_STATED or mention.pinpoint or mention.range_end_pinpoint)
        )
        or mention.subchapter
        or mention.subchapter_end
        or ref.usc_section_after_statute
    ):
        raise _InvalidCitation(
            "Enter a section, subsection or range with both section numbers written out. Include any appendix."
        )

    pin = "".join(f"({label})" for label in mention.pinpoint)
    detail = resolve_usc_disposition(
        ref.usc_title, ref.usc_section, pin, section_end=ref.usc_section_end, appendix=ref.usc_appendix
    )
    params = {"year": edition, "link-type": "pdf"}
    if ref.usc_appendix:
        params["type"] = "uscappendix"
    parts = [f"<h2>{_text(citation)} <small>({_text(edition)} edition)</small></h2>"]
    # GovInfo's USCODE collection starts in 1994. Earlier citations can still have a table entry.
    if int(edition) < 1994:
        parts.append(
            '<p>The requested edition predates <a href="https://www.govinfo.gov/help/uscode">'
            "GovInfo’s online U.S. Code collection</a>, which starts in 1994. "
            '<a href="https://guides.loc.gov/federal-statutes/united-states-code">'
            "Find earlier editions in the Library of Congress guide</a>.</p>"
        )
    else:
        sections = [ref.usc_section]
        if ref.usc_section_end:
            sections.append(ref.usc_section_end)
        for section in sections:
            link = f"https://www.govinfo.gov/link/uscode/{ref.usc_title}/{quote(section, safe='')}?{urlencode(params)}"
            parts.append(
                f'<p><a href="{_text(link)}">Look for section {_text(section)} in the {_text(edition)} edition on GovInfo</a></p>'
            )
        parts.append("<p>Availability depends on the title and edition.</p>")
    parts.append("<h3>What the historical tables record</h3>")
    if ref.usc_section_end and detail["covers"]:
        covered = ", ".join(detail["covers"])
        parts.append(f"<p>Within the requested range, the tables have entries for {_text(covered)}.</p>")
    verdict = detail["verdict"]
    if verdict == "exists-as-recodified":
        if detail["subsection_resolved"] is False:
            parts.append("<p>The tables cover the whole section. They do not resolve this particular subsection.</p>")
        parts.append("<ul>")
        for successor in detail["successors"]:
            label = f"{successor['title']} U.S.C. § {successor['section']}{successor['subsection'] or ''}"
            desc = " (restated as a note)" if successor["status"] == "restated-as-note" else ""
            parts.append(f"<li>{_text(label)}{desc}</li>")
        parts.append("</ul>")
    else:
        messages = {
            "no-table-for-title": "This collection has no disposition table for that title or appendix.",
            "not-in-table": "This section has no entry in the available tables. The tables can omit sections repealed before a reclassification.",
            "repealed-no-successor": "The table records repeal and lists no successor.",
            "eliminated-no-successor": "The table records elimination and lists no successor.",
            "stated-without-successor": "The table contains an entry but gives no specific successor.",
        }
        parts.append(f"<p>{messages[verdict]}</p>")
    sources = detail["provenance"]["recodifications"]
    if sources:
        parts.append("<h3>Official evidence</h3>")
        for record in sources:
            action = (
                "Editorial reclassification" if record["is_editorial_reclassification"] else "Statutory recodification"
            )
            parts.append(
                f"<p><strong>{action}</strong> · {_text(record['enacted_by'])}<br>"
                f'<a href="{_text(record["source_url"])}">Open the official table (PDF)</a></p>'
            )
    if detail["rows"]:
        parts.append(
            "<table><caption>Printed entries for the former section</caption>"
            "<thead><tr><th>Former text</th><th>Table entry</th><th>Location</th></tr></thead><tbody>"
        )
        # The resolver expands a printed range into individual searchable subsections.
        # Preserve the publisher's row once, in its original order, in the evidence table.
        printed_rows = dict.fromkeys(
            (row["former_text"], row["new_text"], row["page"], row["column"]) for row in detail["rows"]
        )
        for former, new, page, column in printed_rows:
            location = f"Page {page}, {column}" if column else f"Page {page}"
            loc = _text(location)
            if len(sources) == 1:
                loc = f'<a href="{_text(sources[0]["source_url"])}#page={int(page)}">{loc}</a>'
            parts.append(f"<tr><td>{_text(former)}</td><td>{_text(new)}</td><td>{loc}</td></tr>")
        parts.append("</tbody></table>")
    caveats = [c for c in detail["caveats"] if c != "repealed_before_the_recodification_not_listed"]
    if caveats:
        parts.append("<p>Recorded source qualifications</p><ul>")
        parts.extend(f"<li>{_text(c.replace('_', ' '))}</li>" for c in caveats)
        parts.append("</ul>")
    if sources and int(edition) >= 1994:
        parts.append(
            "<p>The table follows the former section number. Check the original edition above to establish which text your document cited.</p>"
        )
    return "\n".join(parts)


def render_history(citation: str, edition: str, *, submitted: bool) -> tuple[str, int]:
    body, status = "", 200
    if submitted:
        try:
            body = _lookup(citation, edition)
        except _InvalidCitation as error:
            body, status = f'<p role="alert">{_text(error)}</p>', 422
    return _template().substitute(citation=_text(citation), edition=_text(edition), result=body), status
