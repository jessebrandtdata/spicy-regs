"""Published identifier readers shared by lightweight serving and source transforms."""

from __future__ import annotations

import re

from spicy_docs_citations.identifier_shapes import FEDERAL_REGISTER_DOCUMENT_NUMBER, PUBLISHED_RIN, published_rin
from spicy_docs_citations.keys import DASH_SPELLINGS as USC_DASH_SPELLINGS

#: ASCII digits, spelled so Python ``re`` and DuckDB's RE2 read the one pattern identically.
RIN_PATTERN = PUBLISHED_RIN.replace(r"\d", "[0-9]")


def normalize_rin(value: object) -> str | None:
    """Return the canonical RIN a value states, or ``None`` when it states none."""
    text = str(value or "").strip()
    if not text.isascii():
        return None
    return published_rin(text)


#: X-pattern codes (``0648-XC39``, ``0660-XC00``): agencies spell a non-regulatory action's
#: identifier exactly like a RIN. On the 2026-09-26 parents NOAA held 2,195 distinct
#: (0648-X…) and 215 others, nearly all Commerce bureaus (NTIA, BIS, ITA, Census, BEA,
#: NIST) or mistyped NOAA prefixes, on 537 Register rows; none of the 2,410 is on the
#: Unified Agenda. They name no rulemaking of their own (owner decision 61, extended from
#: NOAA's to every agency's).
_X_CODE = re.compile(r"^\d{4}-X[A-Z]\d{2}$")


def action_evidence_rin(value: object) -> str | None:
    """The RIN a value states when a RIN decides action evidence, or ``None``.

    Every RIN :func:`normalize_rin` admits stays a recorded value — on its row, in a
    proceeding's rins, in rule_targets edges; an X-pattern code (:data:`_X_CODE`) alone
    never makes a Register row, a Regulations.gov document or a docket action evidence,
    nor a RIN one proceeding holds specific (owner decision 61).
    """
    rin = normalize_rin(value)
    return None if rin is None or _X_CODE.fullmatch(rin) else rin


def usc_section_key_sql(expression: str) -> str:
    """SQL for spicy-docs ``usc_section_key`` over a trusted ``expression``: trimmed, lower-cased, dashes as hyphens."""
    return f"lower(translate(trim({expression}), '{USC_DASH_SPELLINGS}', '{'-' * len(USC_DASH_SPELLINGS)}'))"


#: A U.S. Code section's parts in Code order: integer stem, letters, the number after a dash, then any remainder
#: (1857f-5a).
_SECTION_PARTS = r"^([0-9]+)([a-z]*)(?:-([0-9]+))?(.*)$"


def section_order_sql(section: str) -> str:
    """SQL for a folded section's place in Code order: stem, letters length, letters, dash number, rest.

    Each number compares as a number and the letters by length first: 34c < 34d < 35, 698v < 698v-4 < 698v-10, and
    2689r < 2689z < 2689aa. RefSpec ``_section_key`` compares the part after the stem as text, which misorders the
    last two; the release point holds range stubs of both shapes (``698v...698v-10``, ``2689r...2689aa``).
    """
    stem, letters, number, rest = (f"regexp_extract({section}, '{_SECTION_PARTS}', {group})" for group in range(1, 5))
    return (
        f"struct_pack(stem := TRY_CAST({stem} AS BIGINT), letters_length := length({letters}), "
        f"letters := {letters}, number := coalesce(TRY_CAST({number} AS BIGINT), -1), rest := {rest})"
    )


# Full-string readers for the explanation tool. These identify citation
# components, not whether a record or provision exists.
FR_DOC_NUMBER_PATTERN = re.compile(rf"(?:FR\s*Doc\.?\s*)?({FEDERAL_REGISTER_DOCUMENT_NUMBER})", re.IGNORECASE)


def explain_regulatory_identifier(value: str) -> dict[str, str | int | bool | None] | None:
    """Explain the structure of one CFR, U.S. Code, RIN or Federal Register identifier."""
    rin = normalize_rin(re.sub(r"^RIN\s+", "", value, flags=re.IGNORECASE | re.ASCII))
    if rin:
        return {
            "kind": "rin",
            "subject": rin,
            "statement": "A Regulation Identifier Number (RIN) consists of a four-digit agency code "
            "and a four-character suffix. An X-pattern code alone is not action evidence.",
            "agency_code": rin[:4],
            "suffix": rin[5:],
            "action_evidence_eligible": action_evidence_rin(rin) is not None,
        }

    folded = value.translate(str.maketrans(dict.fromkeys(USC_DASH_SPELLINGS, "-")))
    if not folded.replace("§", "").isascii():
        return None

    from spicy_docs_citations import authority

    cfr_hits = authority.find_cfr_citations(folded, expand_qualifiers=False)
    if len(cfr_hits) == 1:
        occ = cfr_hits[0]
        if (
            occ.start == 0
            and occ.end == len(folded)
            and occ.refusal is None
            and not isinstance(occ.citation, authority.CfrCitationRange)
        ):
            cite = occ.citation
            if cite.cfr_part and not (
                ("§" in folded and cite.cfr_section is None)
                or (cite.cfr_section is not None and re.search(r"\bpart\b", folded, re.IGNORECASE))
                or (occ.pinpoint and cite.cfr_section is None)
            ):
                subsections = "".join(f"({p})" for p in occ.pinpoint)
                section_number = f"{cite.cfr_part}.{cite.cfr_section.lower()}" if cite.cfr_section else None
                subject = f"{cite.cfr_title} CFR {section_number or cite.cfr_part}{subsections}"
                statement = f"This cites Title {cite.cfr_title}, Part {cite.cfr_part} of the Code of Federal Regulations."
                if section_number:
                    statement = (
                        f"This cites section {section_number}{subsections} of Title {cite.cfr_title} "
                        "of the Code of Federal Regulations."
                    )
                return {
                    "kind": "cfr",
                    "subject": subject,
                    "statement": statement,
                    "title": cite.cfr_title,
                    "part": cite.cfr_part,
                    "section": section_number,
                    "subsections": subsections or None,
                }

    usc_hits = authority.find_usc_citations(folded)
    if len(usc_hits) == 1:
        occ = usc_hits[0]
        cite = occ.citation
        if (
            occ.start == 0
            and occ.end == len(folded)
            and occ.refusal is None
            and cite.usc_title is not None
            and cite.usc_section is not None
            and not cite.usc_appendix
        ):
            subsections = "".join(f"({p})" for p in occ.pinpoint)
            section = (
                f"{cite.usc_section.lower()}-{cite.usc_section_end.lower()}"
                if cite.usc_section_end
                else cite.usc_section.lower()
            )
            return {
                "kind": "usc",
                "subject": f"{cite.usc_title} U.S.C. {section}{subsections}",
                "statement": f"This cites section {section}{subsections} of Title {cite.usc_title} of the United States Code.",
                "title": cite.usc_title,
                "section": section,
                "subsections": subsections or None,
            }

    if (match := FR_DOC_NUMBER_PATTERN.fullmatch(folded)) and match[1].isascii():
        number = match[1]
        return {
            "kind": "federal_register_document",
            "subject": number,
            "statement": f"A Federal Register document number with year {number[:4]} and sequence {number[5:]}.",
            "year": int(number[:4]),
            "sequence": number[5:],
        }

    fr_hits = authority.find_federal_register_citations(folded)
    if len(fr_hits) == 1:
        occ = fr_hits[0]
        if occ.start == 0 and occ.end == len(folded):
            cite = occ.citation
            return {
                "kind": "federal_register_citation",
                "subject": f"{cite.volume} FR {cite.page}",
                "statement": f"This cites page {cite.page} of Federal Register volume {cite.volume}.",
                "volume": cite.volume,
                "page": cite.page,
            }
    return None
