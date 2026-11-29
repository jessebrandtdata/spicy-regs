"""Published identifier readers shared by lightweight serving and source transforms."""

from __future__ import annotations

import re


#: A Regulation Identifier Number: a four-digit agency code, then a two-letter
#: sub-agency code and a two-digit sequence. The one definition of the published key —
#: every reader of a RIN column goes through :func:`normalize_rin`. SpicyDocs' wider
#: shapes (``0648-A110``, ``2060-XXXX``) are for detection only; as a key they admit
#: only damage and placeholders (parsing survey 2026-09-23, section 5).
#: ASCII digits, spelled so Python ``re`` and DuckDB's RE2 read the one pattern identically.
RIN_PATTERN = "[0-9]{4}-[A-Z]{2}[0-9]{2}"
_RIN = re.compile(RIN_PATTERN, re.IGNORECASE | re.ASCII)


def normalize_rin(value: object) -> str | None:
    """Return the canonical RIN a value states, or ``None`` when it states none."""
    text = str(value or "").strip()
    return text.upper() if _RIN.fullmatch(text) else None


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


#: Every dash a U.S. Code section is printed with: spicy-docs ``schemas.tables.DASH_SPELLINGS`` (hyphen, non-breaking
#: hyphen, figure dash, en and em dash, horizontal bar, minus, and the Windows-1252 en/em bytes), restated because the
#: serving modules cannot import spicy-docs; ``tests/test_citation_parity.py`` holds the copy equal to its owner.
USC_DASH_SPELLINGS = "‐‑‒–—―−\x96\x97"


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
    return (f"struct_pack(stem := TRY_CAST({stem} AS BIGINT), letters_length := length({letters}), "
            f"letters := {letters}, number := coalesce(TRY_CAST({number} AS BIGINT), -1), rest := {rest})")


# Full-string readers for the explanation tool. These identify citation
# components, not whether a record or provision exists.
FR_DOC_NUMBER_PATTERN = re.compile(r"(?:FR\s*Doc\.?\s*)?(\d{4}-\d{4,6})", re.IGNORECASE)
_FR_PAGE = re.compile(r"([1-9][0-9]*)\s+F\.?R\.?\s+([1-9][0-9]*)", re.IGNORECASE | re.ASCII)
_SUBSECTIONS = r"((?:\([a-z0-9]+\))*)"
_CFR_CITE = re.compile(
    rf"([1-9][0-9]*)\s+C\.?F\.?R\.?\s+(?:(§|part)\s*)?([0-9]+[a-z]?)"
    rf"(?:\.([0-9]+[a-z]{{0,3}}(?:-[0-9a-z]+)*))?{_SUBSECTIONS}",
    re.IGNORECASE | re.ASCII,
)
_USC_CITE = re.compile(
    rf"([1-9][0-9]*)\s+U\.?S\.?C\.?\s+(?:§\s*)?([0-9]+[a-z]*(?:-[0-9]+[a-z]*)?){_SUBSECTIONS}",
    re.IGNORECASE | re.ASCII,
)


def explain_regulatory_identifier(value: str) -> dict[str, str | int | bool | None] | None:
    """Explain the structure of one CFR, U.S. Code, RIN or Federal Register identifier."""
    rin = normalize_rin(re.sub(r"^RIN\s+", "", value, flags=re.IGNORECASE | re.ASCII))
    if rin:
        return {
            "kind": "rin", "subject": rin,
            "statement": "A Regulation Identifier Number (RIN) consists of a four-digit agency code "
                         "and a four-character suffix. An X-pattern code alone is not action evidence.",
            "agency_code": rin[:4], "suffix": rin[5:], "action_evidence_eligible": action_evidence_rin(rin) is not None,
        }

    folded = value.translate(str.maketrans(dict.fromkeys(USC_DASH_SPELLINGS, "-")))
    if match := _CFR_CITE.fullmatch(folded):
        title, marker, part, section, subsections = match.groups()
        if (marker == "§" and not section) or (marker and marker.lower() == "part" and section) or (
            subsections and not section
        ):
            return None
        part = part.lower()
        section_number = f"{part}.{section.lower()}" if section else None
        subject = f"{title} CFR {section_number or part}{subsections}"
        statement = f"This cites Title {title}, Part {part} of the Code of Federal Regulations."
        if section_number:
            statement = f"This cites section {section_number}{subsections} of Title {title} of the Code of Federal Regulations."
        return {
            "kind": "cfr", "subject": subject, "statement": statement, "title": int(title),
            "part": part, "section": section_number, "subsections": subsections or None,
        }

    if match := _USC_CITE.fullmatch(folded):
        title, section, subsections = match.groups()
        section = section.lower()
        return {
            "kind": "usc", "subject": f"{title} U.S.C. {section}{subsections}",
            "statement": f"This cites section {section}{subsections} of Title {title} of the United States Code.",
            "title": int(title), "section": section, "subsections": subsections or None,
        }

    if (match := FR_DOC_NUMBER_PATTERN.fullmatch(folded)) and match[1].isascii():
        number = match[1]
        return {
            "kind": "federal_register_document", "subject": number,
            "statement": f"A Federal Register document number with year {number[:4]} and sequence {number[5:]}.",
            "year": int(number[:4]), "sequence": number[5:],
        }

    if match := _FR_PAGE.fullmatch(folded):
        volume, page = match.groups()
        return {
            "kind": "federal_register_citation", "subject": f"{volume} FR {page}",
            "statement": f"This cites page {page} of Federal Register volume {volume}.",
            "volume": int(volume), "page": int(page),
        }
    return None
