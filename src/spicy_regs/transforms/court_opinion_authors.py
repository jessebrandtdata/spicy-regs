"""Federal-only ``court_opinions`` closed-roster judicial author attribution & prose mentions.

Resolves federal CourtListener opinion authors against a closed, dated federal judge
roster ``R(court_id, date_filed)`` built from ``court_people.parquet`` (excluding
alias rows) and ``court_people_positions.parquet`` (strictly judicial position types,
never reading ``appointer_id``) bridged onto public SpicyEntities
``entity_identifiers.parquet`` (``source_system = 'courtlistener_person'``).

Design invariants:
1. **Strict federal-only pre-filter:** Joins ``court_opinions`` to
   ``court_opinion_clusters`` strictly with ``WHERE court_is_federal = TRUE``. Zero
   state-court opinions are ever read into attribution or emitted.
2. **Lossless raw preservation:** Raw ``author_id`` and ``author_str`` are never
   overwritten; they are retained verbatim as ``author_id_raw`` and ``author_str_raw``.
3. **Closed-roster precision over recall:** Bare-surname ``author_str`` values on
   non-``per_curiam`` opinions without ``author_id`` resolve ONLY when a unique
   (``count == 1``) compatible judge is active on ``(court_id, date_filed)`` (or
   uniquely within the post-termination grace window when zero active judges match
   and no incoming relative with the same surname starts within that window). Ties
   (e.g. Learned Hand and Augustus Noble Hand on ``ca2`` in 1940) abstain explicitly
   as ``'ambiguous'``; unmatched/visiting/non-person authors abstain as ``'nil'``.
4. **Daniel Anderl Judicial Security Wall:** Only official judicial identity and
   service columns are projected from ``court_people`` and ``court_people_positions``.
   ``appointer_id`` and personal location/religion/financial columns are never read.
5. **Strict structured vs. prose schema separation:** Structured opinion attribution
   (``author_person_id``, ``author_resolution_status``, ...) is strictly separate
   from prose mention extraction (:func:`extract_opinion_person_mentions`, returning
   ``mentioned_person``, ``person_occurrences``, and ``source_digest`` aligned with
   ``build_engine_citations.py``).
"""

from __future__ import annotations

import argparse
import calendar
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any
import unicodedata

import duckdb
import pyarrow as pa

from spicy_regs.parquet_layout import write_query

#: Rule version stamped in summaries and CLI receipts.
RULE_VERSION = "court-opinion-authors/1"

#: Explicit User-Agent sent on HTTPS range reads against ``data.spicygov.ai``.
USER_AGENT = "spicy-regs-court-opinion-authors/1.0"

#: Default post-termination grace window (days) used ONLY when zero active judges match.
DEFAULT_POST_TERMINATION_GRACE_DAYS = 60

#: Default score margin delta for prose mention resolution.
DEFAULT_PROSE_MARGIN_DELTA = 0.15

#: Opaque SpicyEntities person identifier grammar (``person:<16 lowercase hex>``).
PERSON_ID_RE = re.compile(r"^person:[0-9a-f]{16}$")

#: Pinned live upstream Parquets (Wave 4 / seed-v32 public baseline).
PINNED_COURT_OPINIONS_URL = (
    "https://data.spicygov.ai/generations/court-opinions/"
    "56f98c03a8b6fc02f94419a1eadd9a08f482be2a00571faf84399dc552a612c3/court_opinions.parquet"
)
PINNED_COURT_OPINIONS_SHA256 = "sha256:b82a8f15b76dfd0ccf20d6d534a8d10e4ef3f7551960bd1beb5abdbca96b265f"

PINNED_COURT_OPINION_CLUSTERS_URL = (
    "https://data.spicygov.ai/generations/court-opinion-clusters/"
    "f7844121e2b3d0c67a5e18b97a0cc4ac52410e1e9e401d007e00c3ccebbc7ead/court_opinion_clusters.parquet"
)
PINNED_COURT_OPINION_CLUSTERS_SHA256 = "sha256:c6a054d4708e09249220da92b5d126de688b0ce31e51abe5655968a7d4408cdb"

PINNED_COURT_PEOPLE_URL = (
    "https://data.spicygov.ai/generations/courtlistener-reference/"
    "783c90b9f02f9a6ed68fa78e967921f9b730ff1af8956456ca74001181e9083d/court_people.parquet"
)
PINNED_COURT_PEOPLE_SHA256 = "sha256:87f47d54753ffc5b94e7ccfe7f057ae6c69f655b1dc85c287e23f0d7f06b3071"

PINNED_COURT_PEOPLE_POSITIONS_URL = (
    "https://data.spicygov.ai/generations/courtlistener-reference/"
    "783c90b9f02f9a6ed68fa78e967921f9b730ff1af8956456ca74001181e9083d/court_people_positions.parquet"
)
PINNED_COURT_PEOPLE_POSITIONS_SHA256 = "sha256:93733156033cd82c0ddc842f8b1bdf659b358c87502cc3aa13f6d8b32bf21c30"

PINNED_ENTITY_IDENTIFIERS_URL = (
    "https://data.spicygov.ai/spicyentities/releases/seed-v32-53713e214451/entity_identifiers.parquet"
)
PINNED_ENTITY_IDENTIFIERS_SHA256 = "sha256:1e7ebabb905259cf8d518a520441fa73452373d6d1f8f1b20a5e57d32bb627e7"

#: Strict column allowlists (NEVER reads ``appointer_id`` or personal/residential PII columns).
COURT_PEOPLE_SAFE_COLUMNS: tuple[str, ...] = (
    "person_id",
    "name_first",
    "name_middle",
    "name_last",
    "name_suffix",
    "date_dob",
    "date_dod",
    "is_alias_of_id",
)
COURT_POSITIONS_SAFE_COLUMNS: tuple[str, ...] = (
    "person_id",
    "court_id",
    "position_type",
    "date_start",
    "date_granularity_start",
    "date_termination",
    "date_granularity_termination",
    "date_retirement",
)
ENTITY_IDENTIFIERS_SAFE_COLUMNS: tuple[str, ...] = (
    "source_system",
    "source_identifier",
    "person_id",
)
COURT_OPINIONS_SAFE_COLUMNS: tuple[str, ...] = (
    "opinion_id",
    "cluster_id",
    "author_id",
    "author_str",
    "per_curiam",
)
COURT_CLUSTERS_SAFE_COLUMNS: tuple[str, ...] = (
    "cluster_id",
    "court_id",
    "court_is_federal",
    "date_filed",
)

#: Strict allowlist of judicial ``position_type`` codes in CourtListener ``court_people_positions``.
#: Excludes ``NULL`` (law clerks, interns, AUSAs, staff attorneys) and all non-judicial roles.
JUDICIAL_POSITION_TYPES: frozenset[str] = frozenset(
    {
        "jud",
        "c-jud",
        "ret-senior-jud",
        "act-jud",
        "ass-jud",
        "pres-jud",
        "asst-pres-jud",
        "sup-jud",
        "trial-jud",
        "jud-pt",
        "mag",
        "c-mag",
        "jus",
        "c-jus",
        "ass-jus",
        "act-jus",
        "pres-jus",
        "ad-pres-jus",
        "ret-jus",
        "ret-act-jus",
        "jus-pt",
        "spec-tr-jud",
        "c-spec-tr-jud",
        "ad-law-jud",
    }
)

#: Documented non-judicial ``position_type`` codes strictly excluded from the judge roster.
NON_JUDICIAL_POSITION_TYPES: frozenset[str] = frozenset(
    {
        "clerk",
        "prac",
        "ada",
        "da",
        "legis",
        "prof",
        "pres",
        "com",
        "ref-off",
    }
)

#: Subset of judicial ``position_type`` codes representing Justices (in addition to ``court_id == 'scotus'``).
JUSTICE_POSITION_TYPES: frozenset[str] = frozenset(
    {
        "jus",
        "c-jus",
        "ass-jus",
        "act-jus",
        "pres-jus",
        "ad-pres-jus",
        "ret-jus",
        "ret-act-jus",
        "jus-pt",
    }
)

#: Subset of judicial ``position_type`` codes representing Magistrate Judges.
MAGISTRATE_POSITION_TYPES: frozenset[str] = frozenset({"mag", "c-mag"})

#: Canonical structured attribution status vocabulary.
RESOLUTION_STATUSES: frozenset[str] = frozenset({"structured", "resolved", "ambiguous", "nil"})

#: Exact Arrow schema for structured federal opinion author attribution output.
ATTRIBUTION_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("opinion_id", pa.string(), nullable=False),
        pa.field("cluster_id", pa.string(), nullable=False),
        pa.field("court_id", pa.string(), nullable=True),
        pa.field("date_filed", pa.string(), nullable=True),
        pa.field("author_id_raw", pa.string(), nullable=True),
        pa.field("author_str_raw", pa.string(), nullable=True),
        pa.field("author_person_id", pa.string(), nullable=True),
        pa.field("author_courtlistener_person_id", pa.string(), nullable=True),
        pa.field("author_resolution_status", pa.string(), nullable=False),
        pa.field("author_resolution_method", pa.string(), nullable=False),
        pa.field("author_candidate_count", pa.int64(), nullable=False),
    ]
)

#: Exact Arrow field definitions for the strictly separate prose mention columns.
PROSE_MENTION_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("mentioned_person", pa.list_(pa.string()), nullable=False),
        pa.field("person_occurrences", pa.string(), nullable=False),
        pa.field("source_digest", pa.string(), nullable=True),
    ]
)

#: Canonical generational suffix normalization (matches ``spicy_docs_persons.SUFFIX_ALIASES``).
SUFFIX_ALIASES: Mapping[str, str] = {
    "jr": "jr",
    "junior": "jr",
    "jnr": "jr",
    "sr": "sr",
    "senior": "sr",
    "snr": "sr",
    "ii": "ii",
    "2nd": "ii",
    "2d": "ii",
    "2": "ii",
    "iii": "iii",
    "3rd": "iii",
    "3d": "iii",
    "3": "iii",
    "iv": "iv",
    "4th": "iv",
    "4": "iv",
    "v": "v",
    "5th": "v",
    "5": "v",
    "vi": "vi",
    "6th": "vi",
    "6": "vi",
    "vii": "vii",
    "7th": "vii",
    "7": "vii",
    "viii": "viii",
    "8th": "viii",
    "8": "viii",
}

#: Institutional / non-person phrases rejected after diacritic folding.
#: Deliberately omits bare ``"justice"`` and ``"judge"`` so real judicial surnames
#: (e.g. Judge William Wayne Justice on ``txed``) resolve only when on that court's roster.
NON_PERSON_PHRASES: frozenset[str] = frozenset(
    {
        "per curiam",
        "curiam",
        "by the board",
        "by the court",
        "the court",
        "court",
        "chief justice",
        "chief judge",
        "associate justice",
        "senior judge",
        "circuit judge",
        "district judge",
        "bankruptcy judge",
        "magistrate judge",
        "circuit",
        "district",
        "bankruptcy",
        "magistrate",
        "hon",
        "honorable",
        "opinion",
        "memorandum",
        "order",
        "panel",
        "clerk",
        "commission",
        "board",
        "unsigned",
        "unknown",
        "majority",
        "dissent",
        "en banc",
        "full court",
    }
)

_LEADING_TITLE_WORDS: frozenset[str] = frozenset(
    {
        "chief",
        "associate",
        "senior",
        "circuit",
        "district",
        "bankruptcy",
        "magistrate",
        "presiding",
        "acting",
        "retired",
        "hon",
        "honorable",
        "mr",
        "mrs",
        "ms",
        "dr",
        "judge",
        "justice",
        "judges",
        "justices",
    }
)

_TRAILING_TITLE_WORDS: frozenset[str] = frozenset(
    {
        "judge",
        "justice",
        "chief",
        "circuit",
        "district",
        "bankruptcy",
        "magistrate",
        "senior",
        "j",
        "cj",
        "c",
    }
)

_SURNAME_PARTICLES: frozenset[str] = frozenset(
    {
        "van",
        "von",
        "de",
        "del",
        "della",
        "der",
        "den",
        "la",
        "le",
        "da",
        "di",
        "du",
        "st",
        "saint",
        "mc",
        "mac",
    }
)

#: Conservative directional formal -> nickname table for judicial given-name matching.
_FORMAL_TO_NICKNAMES: Mapping[str, frozenset[str]] = {
    "albert": frozenset({"al", "bert"}),
    "alexander": frozenset({"alex"}),
    "alfred": frozenset({"al", "fred"}),
    "andrew": frozenset({"andy", "drew"}),
    "anthony": frozenset({"tony"}),
    "antonin": frozenset({"nino", "tony"}),
    "arthur": frozenset({"art"}),
    "benjamin": frozenset({"ben"}),
    "catherine": frozenset({"cathy", "kate", "katie"}),
    "charles": frozenset({"charlie", "chuck"}),
    "christopher": frozenset({"chris"}),
    "daniel": frozenset({"dan", "danny"}),
    "david": frozenset({"dave"}),
    "donald": frozenset({"don"}),
    "douglas": frozenset({"doug"}),
    "edward": frozenset({"ed", "eddie", "ned", "ted"}),
    "elizabeth": frozenset({"beth", "betty", "liz"}),
    "eugene": frozenset({"gene"}),
    "francis": frozenset({"frank"}),
    "frederick": frozenset({"fred"}),
    "george": frozenset({"geo"}),
    "gerald": frozenset({"gerry", "jerry"}),
    "gregory": frozenset({"greg"}),
    "harold": frozenset({"hal", "harry"}),
    "henry": frozenset({"hal", "hank", "harry"}),
    "james": frozenset({"jim", "jimmy"}),
    "jeffrey": frozenset({"jeff"}),
    "jennifer": frozenset({"jen", "jenny"}),
    "john": frozenset({"jack", "johnny"}),
    "jonathan": frozenset({"jon"}),
    "joseph": frozenset({"joe"}),
    "katherine": frozenset({"kate", "kathy", "katie"}),
    "kenneth": frozenset({"ken"}),
    "lawrence": frozenset({"larry"}),
    "leonard": frozenset({"len", "lenny"}),
    "margaret": frozenset({"maggie", "meg", "peggy"}),
    "martin": frozenset({"marty"}),
    "matthew": frozenset({"matt"}),
    "michael": frozenset({"mike"}),
    "nicholas": frozenset({"nick"}),
    "patricia": frozenset({"pat", "patty", "trish"}),
    "patrick": frozenset({"pat"}),
    "peter": frozenset({"pete"}),
    "philip": frozenset({"phil"}),
    "phillip": frozenset({"phil"}),
    "raymond": frozenset({"ray"}),
    "richard": frozenset({"dick", "rich", "rick"}),
    "robert": frozenset({"bob", "bobby", "rob"}),
    "ronald": frozenset({"ron"}),
    "samuel": frozenset({"sam"}),
    "stanley": frozenset({"stan"}),
    "stephen": frozenset({"steve"}),
    "steven": frozenset({"steve"}),
    "theodore": frozenset({"ted", "theo"}),
    "thomas": frozenset({"tom", "tommy"}),
    "timothy": frozenset({"tim"}),
    "walter": frozenset({"walt"}),
    "william": frozenset({"bill", "billy", "will"}),
}

_NICKNAME_TO_FORMALS: dict[str, set[str]] = defaultdict(set)
for _formal, _nicks in _FORMAL_TO_NICKNAMES.items():
    for _nick in _nicks:
        _NICKNAME_TO_FORMALS[_nick].add(_formal)

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_APOSTROPHE_PREFIX_RE = re.compile(r"\b([od])['’]([a-z]{2,})")
_ISO_DATE_PREFIX_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_MIN_COMPACT_SURNAME_LEN = 5

# Conservative prose mention regexes: titled judicial mentions + capitalized full names.
# Supports Latin diacritics (e.g. Gelpí, Delgado-Hernández, Körner) and excludes trailing
# possessives ('s) while keeping internal apostrophe surnames (O'Connor, D'Agostino) intact.
# Never matches bare untitled surnames in prose.
_PROSE_LETTER = r"A-Za-z\u00C0-\u00D6\u00D8-\u00F6\u00F8-\u00FF"
_PROSE_UPPER = r"A-Z\u00C0-\u00D6\u00D8-\u00DE"
_PROSE_PARTICLE = r"(?:(?:Van|Von|De|Del|Della|Der|Den|La|Le|Da|Di|Du|St\.?|Saint|Mc|Mac)[ \t]+)?"
_PROSE_NAME_TOKEN = (
    rf"(?:[{_PROSE_UPPER}]\."
    rf"|[{_PROSE_UPPER}](?:[{_PROSE_LETTER}\-]|['’](?![sS](?![{_PROSE_LETTER}]))){{1,30}})"
)
_PROSE_SUFFIX_OPT = r"(?:,?[ \t]+(?:Jr\.?|Sr\.?|II|III|IV|V|VI))?"
_PROSE_TITLE_PHRASE = (
    r"(?:"
    r"Chief[ \t]+Justice|"
    r"Associate[ \t]+Justice|"
    r"Chief[ \t]+Judge|"
    r"Senior[ \t]+(?:Circuit[ \t]+|District[ \t]+)?Judge|"
    r"Circuit[ \t]+Judge|"
    r"District[ \t]+Judge|"
    r"Magistrate[ \t]+Judge|"
    r"Bankruptcy[ \t]+Judge|"
    r"Presiding[ \t]+Judge|"
    r"Justice|"
    r"Judge|"
    r"Hon\.?"
    r")"
)
_PROSE_TITLED_RE = re.compile(
    rf"(?<![{_PROSE_LETTER}0-9_])(?P<title>{_PROSE_TITLE_PHRASE})[ \t]+"
    rf"(?P<name>{_PROSE_PARTICLE}{_PROSE_NAME_TOKEN}"
    rf"(?:[ \t]+{_PROSE_PARTICLE}{_PROSE_NAME_TOKEN}){{0,3}}{_PROSE_SUFFIX_OPT})"
    rf"(?![{_PROSE_LETTER}0-9_])"
)
_PROSE_FULLNAME_RE = re.compile(
    rf"(?<![{_PROSE_LETTER}0-9_])(?P<name>{_PROSE_NAME_TOKEN}"
    rf"(?:[ \t]+{_PROSE_PARTICLE}{_PROSE_NAME_TOKEN}){{1,3}}{_PROSE_SUFFIX_OPT})"
    rf"(?![{_PROSE_LETTER}0-9_])"
)
_PROSE_STOP_FIRST_WORDS: frozenset[str] = frozenset(
    {
        "the",
        "in",
        "on",
        "at",
        "for",
        "of",
        "by",
        "to",
        "from",
        "with",
        "under",
        "see",
        "united",
        "states",
        "court",
        "district",
        "circuit",
        "federal",
        "supreme",
        "appeals",
        "appellant",
        "appellee",
        "plaintiff",
        "defendant",
        "petitioner",
        "respondent",
        "opinion",
        "order",
        "judgment",
        "section",
        "article",
        "amendment",
        "rule",
        "act",
        "code",
        "title",
        "judge",
        "justice",
        "chief",
        "senior",
        "associate",
        "magistrate",
        "bankruptcy",
        "hon",
        "mr",
        "mrs",
        "ms",
        "dr",
    }
)


def fold_text(value: str) -> str:
    """Fold Unicode diacritics and lowercase text deterministically."""
    nfkd = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch)).lower()


def sha256_text(text: str | None) -> str | None:
    """Return 64-hex SHA-256 of UTF-8 text, matching ``build_engine_citations._sha256_text``."""
    if text is None:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def normalize_surname(raw: str | None) -> tuple[str, str]:
    """Return ``(spaced_norm, compact_norm)`` for a surname after diacritic folding."""
    if not raw:
        return "", ""
    folded = _APOSTROPHE_PREFIX_RE.sub(r"\1\2", fold_text(raw))
    spaced = " ".join(_NON_ALNUM_RE.sub(" ", folded).split())
    compact = _NON_ALNUM_RE.sub("", folded)
    return spaced, compact


def normalize_suffix(raw: str | None) -> str | None:
    """Normalize a generational suffix (including CourtListener numeric suffixes like ``'2'``)."""
    if not raw:
        return None
    cleaned = _NON_ALNUM_RE.sub("", fold_text(raw))
    return SUFFIX_ALIASES.get(cleaned)


def parse_federal_date(raw: date | str | None) -> date | None:
    """Parse an ISO YYYY-MM-DD date within the valid U.S. federal judiciary era (1789..2050)."""
    if raw is None:
        return None
    if isinstance(raw, date):
        return raw if 1789 <= raw.year <= 2050 else None
    text = str(raw).strip()
    match = _ISO_DATE_PREFIX_RE.match(text)
    if not match:
        return None
    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    if not (1789 <= year <= 2050):
        return None
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _expand_start_date(parsed: date | None, granularity: str | None) -> date | None:
    if parsed is None:
        return None
    if granularity == "%Y":
        return date(parsed.year, 1, 1)
    if granularity == "%Y-%m":
        return date(parsed.year, parsed.month, 1)
    return parsed


def _expand_end_date(parsed: date | None, granularity: str | None) -> date | None:
    if parsed is None:
        return None
    if granularity == "%Y":
        return date(parsed.year, 12, 31)
    if granularity == "%Y-%m":
        last_day = calendar.monthrange(parsed.year, parsed.month)[1]
        return date(parsed.year, parsed.month, last_day)
    return parsed


def _normalize_entity_person_id(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if not PERSON_ID_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid opaque SpicyEntities person_id: {value!r}")
    return cleaned


def _given_tokens_compatible(query_first: str, judge_first: str, judge_middle: str) -> bool:
    first_toks = judge_first.split()
    mid_toks = judge_middle.split()
    if not first_toks:
        return False
    j_first = first_toks[0]

    # Single-letter initial query ("L. Hand", "A. Hand", "J. Skelly Wright").
    if len(query_first) == 1:
        if j_first[0] == query_first:
            return True
        return len(j_first) == 1 and bool(mid_toks) and mid_toks[0][0] == query_first

    # Exact first-name match, or judge first name stored as initial ("J. Murdock").
    if j_first == query_first:
        return True
    if len(j_first) == 1 and query_first.startswith(j_first):
        return True

    # Judge goes by middle name or first half of compound surname stored in name_middle
    # (e.g. "Choe-Groves" -> Jennifer Choe Groves; "Milano'keenan" -> Barbara Milano Keenan).
    if mid_toks and mid_toks[0] == query_first:
        return True

    # Conservative formal <-> nickname compatibility.
    if query_first in _FORMAL_TO_NICKNAMES.get(j_first, ()):
        return True
    if j_first in _FORMAL_TO_NICKNAMES.get(query_first, ()):
        return True
    if j_first in _NICKNAME_TO_FORMALS.get(query_first, ()):
        return True
    return False


def _middle_tokens_compatible(query_middle: str, judge_middle: str) -> bool:
    q_toks = query_middle.split()
    j_toks = judge_middle.split()
    if not q_toks or not j_toks:
        return True
    q0, j0 = q_toks[0], j_toks[0]
    if len(q0) == 1 or len(j0) == 1:
        return q0[0] == j0[0]
    return q0 == j0


def _clean_tokens(text: str) -> list[str]:
    contracted = _APOSTROPHE_PREFIX_RE.sub(r"\1\2", fold_text(text))
    return " ".join(_NON_ALNUM_RE.sub(" ", contracted).split()).split()


@dataclass(frozen=True, slots=True)
class ParsedAuthor:
    """Normalized representation of a raw ``author_str`` value."""

    surname_spaced: str
    surname_compact: str
    first: str | None
    middle: str | None
    suffix: str | None
    title_role: str | None
    is_non_person: bool
    kind: str


def parse_author_str(raw: str | None) -> ParsedAuthor:
    """Parse ``author_str`` into normalized surname, optional given/middle/suffix, and title role.

    Handles bare surnames, diacritics, compound particles (``Van Graafeiland``,
    ``De Ment``, ``O'Connor``, ``St.Eve``), generational suffixes (``Heyburn II``,
    ``Tice Jr.``), leading/trailing judicial titles (``Chief-Justice TANEY``,
    ``Judge Posner``, ``Hand, J.``), comma-inverted forms (``Hand, Learned``,
    ``Hand, L.``), and non-person institutional strings (``By the Board``, ``Cüriam``,
    ``The-Court``, ``Chief-Justice``).
    """
    if not raw or not raw.strip():
        return ParsedAuthor("", "", None, None, None, None, True, "non_person")

    folded_raw = _APOSTROPHE_PREFIX_RE.sub(r"\1\2", fold_text(raw).strip())
    whole_phrase = " ".join(_NON_ALNUM_RE.sub(" ", folded_raw).split())
    if not whole_phrase or whole_phrase in NON_PERSON_PHRASES:
        return ParsedAuthor("", "", None, None, None, None, True, "non_person")

    title_role: str | None = None
    had_title = False
    suffix: str | None = None

    # Comma-aware path ("Hand, Learned", "Hand, L.", "Hand, J.", "Warren, C.J.", "Tice, Jr.").
    if "," in folded_raw:
        parts = [p.strip() for p in folded_raw.split(",") if p.strip()]
        if not parts:
            return ParsedAuthor("", "", None, None, None, None, True, "non_person")
        lhs_toks = _clean_tokens(parts[0])
        rhs_groups = [_clean_tokens(p) for p in parts[1:]]

        # Strip leading titles from LHS if tokens remain.
        while len(lhs_toks) > 1 and lhs_toks[0] in _LEADING_TITLE_WORDS:
            tok = lhs_toks.pop(0)
            had_title = True
            if tok in ("justice", "justices"):
                title_role = "justice"
            elif tok == "magistrate" and title_role is None:
                title_role = "magistrate"
            elif tok in ("judge", "judges") and title_role is None:
                title_role = "judge"

        given_toks: list[str] = []
        for grp in rhs_groups:
            if not grp:
                continue
            grp_str = " ".join(grp)
            if len(grp) == 1 and grp[0] in SUFFIX_ALIASES and suffix is None:
                suffix = SUFFIX_ALIASES[grp[0]]
                continue
            if all(t in _TRAILING_TITLE_WORDS or t in _LEADING_TITLE_WORDS for t in grp):
                had_title = True
                if "justice" in grp:
                    title_role = "justice"
                elif "magistrate" in grp and title_role is None:
                    title_role = "magistrate"
                elif any(t in ("judge", "j", "cj") for t in grp) and title_role is None:
                    title_role = "judge"
                continue
            if grp_str in NON_PERSON_PHRASES:
                return ParsedAuthor("", "", None, None, suffix, title_role, True, "non_person")
            # Strip trailing suffix or title inside RHS given segment.
            while len(grp) > 1 and grp[-1] in _TRAILING_TITLE_WORDS:
                tok = grp.pop()
                had_title = True
                if tok == "justice":
                    title_role = "justice"
                elif tok == "magistrate" and title_role is None:
                    title_role = "magistrate"
                elif tok in ("judge", "j", "cj") and title_role is None:
                    title_role = "judge"
            if len(grp) >= 2 and grp[-1] in SUFFIX_ALIASES and suffix is None:
                suffix = SUFFIX_ALIASES[grp.pop()]
            given_toks.extend(grp)

        if not lhs_toks or " ".join(lhs_toks) in NON_PERSON_PHRASES:
            return ParsedAuthor("", "", None, None, suffix, title_role, True, "non_person")

        if given_toks:
            sur_spaced = " ".join(lhs_toks)
            sur_compact = "".join(lhs_toks)
            first = given_toks[0]
            middle = " ".join(given_toks[1:]) if len(given_toks) > 1 else None
            kind = "initial_surname" if len(first) == 1 and not middle else "full_name"
            return ParsedAuthor(sur_spaced, sur_compact, first, middle, suffix, title_role, False, kind)

        toks = lhs_toks
    else:
        toks = whole_phrase.split()

        # Strip leading title tokens ONLY while >= 1 token remains.
        while len(toks) > 1 and toks[0] in _LEADING_TITLE_WORDS:
            tok = toks.pop(0)
            had_title = True
            if tok in ("justice", "justices"):
                title_role = "justice"
            elif tok == "magistrate" and title_role is None:
                title_role = "magistrate"
            elif tok in ("judge", "judges") and title_role is None:
                title_role = "judge"

        # Strip trailing title tokens ONLY while >= 1 token remains.
        while len(toks) > 1 and toks[-1] in _TRAILING_TITLE_WORDS:
            tok = toks.pop()
            had_title = True
            if tok == "justice":
                title_role = "justice"
            elif tok == "magistrate" and title_role is None:
                title_role = "magistrate"
            elif tok in ("judge", "j", "cj") and title_role is None:
                title_role = "judge"

    if not toks or " ".join(toks) in NON_PERSON_PHRASES:
        return ParsedAuthor("", "", None, None, suffix, title_role, True, "non_person")

    # Extract trailing generational suffix ONLY when >= 2 tokens remain.
    if suffix is None and len(toks) >= 2 and toks[-1] in SUFFIX_ALIASES:
        suffix = SUFFIX_ALIASES[toks.pop()]

    if not toks or " ".join(toks) in NON_PERSON_PHRASES:
        return ParsedAuthor("", "", None, None, suffix, title_role, True, "non_person")

    # Single token -> bare surname.
    if len(toks) == 1:
        sur = toks[0]
        kind = "titled_surname" if had_title else ("surname_suffix" if suffix else "bare_surname")
        return ParsedAuthor(sur, sur, None, None, suffix, title_role, False, kind)

    # Particle + surname -> compound bare surname (e.g. "Van Graafeiland", "O'Connor", "St.Eve").
    if len(toks) == 2 and toks[0] in _SURNAME_PARTICLES:
        sur_spaced = " ".join(toks)
        sur_compact = "".join(toks)
        kind = "titled_surname" if had_title else ("surname_suffix" if suffix else "bare_surname")
        return ParsedAuthor(sur_spaced, sur_compact, None, None, suffix, title_role, False, kind)

    # Multi-token name: detect trailing particle+surname or final surname token.
    if len(toks) >= 3 and toks[-2] in _SURNAME_PARTICLES:
        sur_toks = toks[-2:]
        given_toks = toks[:-2]
    else:
        sur_toks = [toks[-1]]
        given_toks = toks[:-1]

    first = given_toks[0] if given_toks else None
    middle = " ".join(given_toks[1:]) if len(given_toks) > 1 else None
    sur_spaced = " ".join(sur_toks)
    sur_compact = "".join(sur_toks)
    kind = "initial_surname" if (first and len(first) == 1 and not middle) else "full_name"
    return ParsedAuthor(sur_spaced, sur_compact, first, middle, suffix, title_role, False, kind)


@dataclass(frozen=True, slots=True)
class JudgeTenure:
    """One dated active judicial service interval on a court in ``R(court_id, date_filed)``."""

    cl_person_id: str
    entity_person_id: str | None
    court_id: str
    first_norm: str
    middle_norm: str
    last_spaced: str
    last_compact: str
    suffix: str | None
    position_type: str
    effective_start: date
    effective_end: date | None
    display_name: str

    def is_active_on(self, day: date) -> bool:
        return self.effective_start <= day and (self.effective_end is None or day <= self.effective_end)


@dataclass(frozen=True, slots=True)
class AuthorResolution:
    """Structured attribution outcome for one federal opinion."""

    author_person_id: str | None
    author_courtlistener_person_id: str | None
    author_resolution_status: str
    author_resolution_method: str
    author_candidate_count: int


def _duckdb_connect(*, configure_http: bool = False) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(config={"custom_user_agent": USER_AGENT})
    if configure_http:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        ca_bundle = os.environ.get("SSL_CERT_FILE") or os.environ.get("CURL_CA_BUNDLE")
        if ca_bundle:
            con.execute("SET ca_cert_file = ?;", [ca_bundle])
    return con


def _is_remote_uri(path: str | Path) -> bool:
    text = str(path)
    return text.startswith(("http://", "https://", "s3://"))


def _quote_sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class FederalJudgeRoster:
    """Closed dated federal judge roster ``R(court_id, date_filed)``."""

    def __init__(
        self,
        tenures: Iterable[JudgeTenure],
        *,
        entity_map: Mapping[str, str] | None = None,
        canonical_people: Iterable[str] | None = None,
        alias_to_canonical: Mapping[str, str] | None = None,
    ) -> None:
        self._tenures: tuple[JudgeTenure, ...] = tuple(tenures)
        self._entity_map: dict[str, str] = {}
        for cl_id, ent_id in (entity_map or {}).items():
            norm_ent = _normalize_entity_person_id(ent_id)
            if cl_id and norm_ent:
                self._entity_map[str(cl_id).strip()] = norm_ent

        self._canonical_people: frozenset[str] = frozenset(
            str(pid).strip() for pid in (canonical_people or ()) if pid and str(pid).strip()
        ) | frozenset(t.cl_person_id for t in self._tenures)

        self._alias_to_canonical: dict[str, str] = {
            str(alias_id).strip(): str(canon_id).strip()
            for alias_id, canon_id in (alias_to_canonical or {}).items()
            if alias_id and canon_id and str(alias_id).strip() and str(canon_id).strip()
        }

        self._by_court_spaced: dict[tuple[str, str], list[JudgeTenure]] = defaultdict(list)
        self._by_court_compact: dict[tuple[str, str], list[JudgeTenure]] = defaultdict(list)
        self._by_surname_spaced: dict[str, list[JudgeTenure]] = defaultdict(list)
        self._by_surname_compact: dict[str, list[JudgeTenure]] = defaultdict(list)
        self._by_court: dict[str, list[JudgeTenure]] = defaultdict(list)

        for ten in self._tenures:
            self._by_court[ten.court_id].append(ten)
            self._by_court_spaced[(ten.court_id, ten.last_spaced)].append(ten)
            self._by_surname_spaced[ten.last_spaced].append(ten)
            if len(ten.last_compact) >= _MIN_COMPACT_SURNAME_LEN:
                self._by_court_compact[(ten.court_id, ten.last_compact)].append(ten)
                self._by_surname_compact[ten.last_compact].append(ten)

    @property
    def tenure_count(self) -> int:
        return len(self._tenures)

    @property
    def entity_mapping_count(self) -> int:
        return len(self._entity_map)

    @classmethod
    def from_rows(
        cls,
        people_rows: Iterable[Mapping[str, Any]],
        position_rows: Iterable[Mapping[str, Any]],
        entity_identifier_rows: Iterable[Mapping[str, Any]],
    ) -> FederalJudgeRoster:
        """Build a closed dated roster from in-memory dictionaries (ideal for unit tests)."""
        entity_map: dict[str, str] = {}
        for row in entity_identifier_rows:
            if row.get("source_system") != "courtlistener_person":
                continue
            src_id = str(row.get("source_identifier") or "").strip()
            pid = _normalize_entity_person_id(row.get("person_id"))
            if src_id and pid:
                entity_map[src_id] = pid

        people_by_id: dict[str, Mapping[str, Any]] = {}
        alias_to_canonical: dict[str, str] = {}
        for row in people_rows:
            pid = str(row.get("person_id") or "").strip()
            if not pid:
                continue
            alias_of = str(row.get("is_alias_of_id") or "").strip()
            if alias_of:
                alias_to_canonical[pid] = alias_of
                continue
            people_by_id[pid] = row

        tenures: list[JudgeTenure] = []
        for pos in position_rows:
            if "appointer_id" in pos:
                # Defensive guard: appointer_id is a position_id and must never be consumed.
                pass
            ptype = str(pos.get("position_type") or "").strip()
            if ptype not in JUDICIAL_POSITION_TYPES:
                continue
            cid = str(pos.get("court_id") or "").strip()
            pid = str(pos.get("person_id") or "").strip()
            if not cid or not pid or pid not in people_by_id:
                continue

            person = people_by_id[pid]
            ds_raw = parse_federal_date(pos.get("date_start"))
            if ds_raw is None:
                continue
            ds = _expand_start_date(ds_raw, pos.get("date_granularity_start"))
            if ds is None:
                continue

            dt_raw = parse_federal_date(pos.get("date_termination"))
            dt = _expand_end_date(dt_raw, pos.get("date_granularity_termination"))
            dr = parse_federal_date(pos.get("date_retirement"))
            dod = parse_federal_date(person.get("date_dod"))
            dob = parse_federal_date(person.get("date_dob"))

            if cid == "scotus":
                # Retired SCOTUS justices no longer author SCOTUS merits opinions.
                end_candidates = [d for d in (dr, dt, dod) if d is not None]
                de = min(end_candidates) if end_candidates else None
            else:
                # For Article III circuit/district judges, date_retirement is senior status;
                # senior judges actively author opinions until date_termination (or death).
                if dt is not None:
                    de = dt
                elif dod is not None:
                    de = dod
                elif dob is not None:
                    # Cap open-ended positions with missing termination/death at age 100.
                    de = date(dob.year + 100, 12, 31)
                else:
                    de = None

            if de is not None and de < ds:
                continue

            nf_raw = str(person.get("name_first") or "").strip()
            nm_raw = str(person.get("name_middle") or "").strip()
            nl_raw = str(person.get("name_last") or "").strip()
            nsuf_raw = str(person.get("name_suffix") or "").strip()

            last_spaced, last_compact = normalize_surname(nl_raw)
            if not last_spaced:
                continue
            first_norm = " ".join(_clean_tokens(nf_raw))
            middle_norm = " ".join(_clean_tokens(nm_raw))
            suffix = normalize_suffix(nsuf_raw)
            display_name = " ".join(part for part in (nf_raw, nm_raw, nl_raw, nsuf_raw) if part)

            tenures.append(
                JudgeTenure(
                    cl_person_id=pid,
                    entity_person_id=entity_map.get(pid),
                    court_id=cid,
                    first_norm=first_norm,
                    middle_norm=middle_norm,
                    last_spaced=last_spaced,
                    last_compact=last_compact,
                    suffix=suffix,
                    position_type=ptype,
                    effective_start=ds,
                    effective_end=de,
                    display_name=display_name,
                )
            )

        return cls(
            tenures,
            entity_map=entity_map,
            canonical_people=people_by_id.keys(),
            alias_to_canonical=alias_to_canonical,
        )

    @classmethod
    def from_parquet(
        cls,
        court_people_path: str | Path = PINNED_COURT_PEOPLE_URL,
        court_positions_path: str | Path = PINNED_COURT_PEOPLE_POSITIONS_URL,
        entity_identifiers_path: str | Path = PINNED_ENTITY_IDENTIFIERS_URL,
    ) -> FederalJudgeRoster:
        """Load the closed federal judge roster directly from local or HTTPS Parquet files.

        Projects ONLY allowlisted safe columns (never reading ``appointer_id`` or personal PII).
        """
        need_http = any(
            _is_remote_uri(p) for p in (court_people_path, court_positions_path, entity_identifiers_path)
        )
        con = _duckdb_connect(configure_http=need_http)
        try:
            ent_cols = ", ".join(ENTITY_IDENTIFIERS_SAFE_COLUMNS)
            ent_sql = (
                f"SELECT {ent_cols} FROM read_parquet({_quote_sql_literal(str(entity_identifiers_path))}) "
                "WHERE source_system = 'courtlistener_person'"
            )
            ent_rows = [
                dict(zip(ENTITY_IDENTIFIERS_SAFE_COLUMNS, row, strict=True))
                for row in con.execute(ent_sql).fetchall()
            ]

            people_cols = ", ".join(COURT_PEOPLE_SAFE_COLUMNS)
            people_sql = f"SELECT {people_cols} FROM read_parquet({_quote_sql_literal(str(court_people_path))})"
            people_rows = [
                dict(zip(COURT_PEOPLE_SAFE_COLUMNS, row, strict=True))
                for row in con.execute(people_sql).fetchall()
            ]

            pos_cols = ", ".join(COURT_POSITIONS_SAFE_COLUMNS)
            allowed_types = ", ".join(_quote_sql_literal(t) for t in sorted(JUDICIAL_POSITION_TYPES))
            pos_sql = (
                f"SELECT {pos_cols} FROM read_parquet({_quote_sql_literal(str(court_positions_path))}) "
                f"WHERE court_id IS NOT NULL AND trim(court_id) <> '' "
                f"AND position_type IN ({allowed_types})"
            )
            pos_rows = [
                dict(zip(COURT_POSITIONS_SAFE_COLUMNS, row, strict=True))
                for row in con.execute(pos_sql).fetchall()
            ]
        finally:
            con.close()

        return cls.from_rows(people_rows, pos_rows, ent_rows)

    def active_judges(self, court_id: str, date_filed: date | str) -> list[JudgeTenure]:
        """Return deduplicated (by ``cl_person_id``) active judges on ``(court_id, date_filed)``."""
        day = parse_federal_date(date_filed)
        if day is None or not court_id:
            return []
        seen: dict[str, JudgeTenure] = {}
        for ten in self._by_court.get(court_id.strip(), ()):
            if ten.is_active_on(day):
                seen.setdefault(ten.cl_person_id, ten)
        return list(seen.values())

    def resolve_structured_author(self, author_id: str | None) -> AuthorResolution:
        """Resolve an opinion carrying an explicit CourtListener ``author_id``."""
        raw_id = str(author_id or "").strip()
        if not raw_id:
            return AuthorResolution(None, None, "nil", "missing_author_id", 0)

        canonical_id = raw_id
        via_alias = False
        if raw_id in self._alias_to_canonical:
            canonical_id = self._alias_to_canonical[raw_id]
            via_alias = True

        entity_id = self._entity_map.get(canonical_id)
        if entity_id is not None:
            method = "structured_author_id_alias" if via_alias else "structured_author_id"
            return AuthorResolution(entity_id, canonical_id, "structured", method, 1)

        if canonical_id in self._canonical_people or not self._canonical_people:
            method = "structured_author_id_alias_cl_only" if via_alias else "structured_author_id_cl_only"
            return AuthorResolution(None, canonical_id, "structured", method, 1)

        return AuthorResolution(None, None, "nil", "unknown_author_id", 0)

    @staticmethod
    def _tenure_compatible(parsed: ParsedAuthor, ten: JudgeTenure) -> bool:
        if parsed.title_role == "justice":
            if ten.court_id != "scotus" and ten.position_type not in JUSTICE_POSITION_TYPES:
                return False
        if parsed.suffix and ten.suffix and parsed.suffix != ten.suffix:
            return False
        if parsed.first and not _given_tokens_compatible(parsed.first, ten.first_norm, ten.middle_norm):
            return False
        if parsed.middle and not _middle_tokens_compatible(parsed.middle, ten.middle_norm):
            return False
        return True

    def _candidate_pool(self, court_id: str, parsed: ParsedAuthor) -> tuple[Sequence[JudgeTenure], bool]:
        spaced_pool = self._by_court_spaced.get((court_id, parsed.surname_spaced), ())
        if spaced_pool:
            return spaced_pool, False
        if len(parsed.surname_compact) >= _MIN_COMPACT_SURNAME_LEN:
            compact_pool = self._by_court_compact.get((court_id, parsed.surname_compact), ())
            if compact_pool:
                return compact_pool, True
        return (), False

    def resolve_author_str(
        self,
        author_str: str | None,
        court_id: str | None,
        date_filed: date | str | None,
        *,
        per_curiam: bool = False,
        grace_days: int = DEFAULT_POST_TERMINATION_GRACE_DAYS,
    ) -> AuthorResolution:
        """Resolve a non-structured ``author_str`` against ``R(court_id, date_filed)``."""
        if grace_days < 0:
            raise ValueError("grace_days must be non-negative")
        if per_curiam:
            return AuthorResolution(None, None, "nil", "per_curiam", 0)
        if not author_str or not author_str.strip():
            return AuthorResolution(None, None, "nil", "missing_author_str", 0)

        parsed = parse_author_str(author_str)
        if parsed.is_non_person:
            return AuthorResolution(None, None, "nil", "non_person_author_str", 0)

        cid = str(court_id or "").strip()
        day = parse_federal_date(date_filed)
        if not cid or day is None:
            return AuthorResolution(None, None, "nil", "missing_court_or_date", 0)

        pool, used_compact = self._candidate_pool(cid, parsed)
        if not pool:
            return AuthorResolution(None, None, "nil", "roster_no_active_match", 0)

        # Tier 1: Exact active tenure window on (court_id, date_filed).
        active_by_pid: dict[str, JudgeTenure] = {}
        for ten in pool:
            if ten.is_active_on(day) and self._tenure_compatible(parsed, ten):
                active_by_pid.setdefault(ten.cl_person_id, ten)

        # If 2+ active judges match surname and query supplies an explicit suffix or magistrate
        # title, allow ONLY a strict unique narrow-down without guessing across ties.
        if len(active_by_pid) >= 2 and parsed.suffix:
            exact_suf = {pid: t for pid, t in active_by_pid.items() if t.suffix == parsed.suffix}
            if len(exact_suf) == 1:
                active_by_pid = exact_suf
        if len(active_by_pid) >= 2 and parsed.title_role == "magistrate":
            exact_mag = {
                pid: t for pid, t in active_by_pid.items() if t.position_type in MAGISTRATE_POSITION_TYPES
            }
            if len(exact_mag) == 1:
                active_by_pid = exact_mag

        if len(active_by_pid) == 1:
            ten = next(iter(active_by_pid.values()))
            method = f"roster_unique_active_{'compact' if used_compact else parsed.kind}"
            return AuthorResolution(ten.entity_person_id, ten.cl_person_id, "resolved", method, 1)

        if len(active_by_pid) >= 2:
            return AuthorResolution(None, None, "ambiguous", "roster_ambiguous_active", len(active_by_pid))

        # Tier 2: Post-termination grace window (ONLY when Tier 1 active count == 0!).
        if grace_days > 0:
            grace_by_pid: dict[str, JudgeTenure] = {}
            upcoming_pids: set[str] = set()
            for ten in pool:
                if not self._tenure_compatible(parsed, ten):
                    continue
                if ten.effective_end is not None:
                    delta_after = (day - ten.effective_end).days
                    if 0 < delta_after <= grace_days:
                        grace_by_pid.setdefault(ten.cl_person_id, ten)
                delta_before = (ten.effective_start - day).days
                if 0 < delta_before <= grace_days:
                    upcoming_pids.add(ten.cl_person_id)

            if len(grace_by_pid) == 1 and not (upcoming_pids - set(grace_by_pid)):
                ten = next(iter(grace_by_pid.values()))
                return AuthorResolution(
                    ten.entity_person_id,
                    ten.cl_person_id,
                    "resolved",
                    "roster_unique_post_termination_grace",
                    1,
                )
            if len(grace_by_pid) >= 2 or (len(grace_by_pid) == 1 and bool(upcoming_pids - set(grace_by_pid))):
                cand_count = len(set(grace_by_pid) | upcoming_pids)
                return AuthorResolution(
                    None,
                    None,
                    "ambiguous",
                    "roster_ambiguous_post_termination_grace",
                    cand_count,
                )

        return AuthorResolution(None, None, "nil", "roster_no_active_match", 0)

    def resolve_opinion(
        self,
        *,
        author_id: str | None,
        author_str: str | None,
        court_id: str | None,
        date_filed: date | str | None,
        per_curiam: bool = False,
        grace_days: int = DEFAULT_POST_TERMINATION_GRACE_DAYS,
    ) -> AuthorResolution:
        """Resolve one federal opinion across structured ``author_id`` and ``author_str`` paths."""
        if author_id is not None and str(author_id).strip():
            return self.resolve_structured_author(author_id)
        return self.resolve_author_str(
            author_str,
            court_id,
            date_filed,
            per_curiam=bool(per_curiam),
            grace_days=grace_days,
        )

    def _prose_candidates(
        self,
        parsed: ParsedAuthor,
        *,
        court_id: str | None,
        day: date | None,
        require_first: bool,
    ) -> list[JudgeTenure]:
        if parsed.is_non_person or not parsed.surname_spaced:
            return []
        if require_first and not parsed.first:
            return []

        if court_id:
            pool, _ = self._candidate_pool(court_id, parsed)
        else:
            pool = self._by_surname_spaced.get(parsed.surname_spaced, ())
            if not pool and len(parsed.surname_compact) >= _MIN_COMPACT_SURNAME_LEN:
                pool = self._by_surname_compact.get(parsed.surname_compact, ())

        matched: dict[str, JudgeTenure] = {}
        for ten in pool:
            if day is not None and not ten.is_active_on(day):
                continue
            if self._tenure_compatible(parsed, ten):
                matched.setdefault(ten.cl_person_id, ten)

        if len(matched) >= 2 and parsed.suffix:
            exact_suf = {pid: t for pid, t in matched.items() if t.suffix == parsed.suffix}
            if len(exact_suf) == 1:
                matched = exact_suf
        return list(matched.values())


def _normalize_digest_for_compare(digest: str) -> str:
    cleaned = digest.strip().lower()
    if cleaned.startswith("sha256:"):
        cleaned = cleaned[len("sha256:") :]
    return cleaned


def extract_opinion_person_mentions(
    text: str | None,
    roster: FederalJudgeRoster | Any,
    *,
    source_digest: str | None = None,
    court_id: str | None = None,
    date_filed: date | str | None = None,
    margin_delta: float = DEFAULT_PROSE_MARGIN_DELTA,
    include_abstentions: bool = True,
) -> dict[str, Any]:
    """Extract prose person mentions strictly separate from structured ``author_person_id``.

    Designed as a zero-rework plug-in for flat SpicyEngine document prep passes
    (aligned with ``build_engine_citations.py`` ``fields.source_digests``).

    Returns a dictionary containing ONLY prose mention fields:
      - ``mentioned_person``: sorted unique ``list[str]`` of opaque ``person:<16 hex>`` IDs
        from ``MATCHED`` mentions only (never ``AMBIGUOUS`` or ``NIL``).
      - ``person_occurrences``: compact JSON string encoding a list of 6-element span arrays
        ``[start, end, entity_id, surface, status, margin]``, where ``text[start:end] == surface``.
      - ``source_digest``: 64-hex SHA-256 of ``text`` (or ``None`` when ``text is None``).

    Raises ``ValueError`` if ``source_digest`` is supplied and does not match ``sha256_text(text)``.
    """
    if margin_delta < 0:
        raise ValueError("margin_delta must be non-negative")

    computed_digest = sha256_text(text)
    if source_digest is not None:
        if computed_digest is None or _normalize_digest_for_compare(source_digest) != computed_digest:
            raise ValueError(
                f"source_digest mismatch: expected={source_digest!r}, actual={computed_digest!r}"
            )

    if not text:
        return {
            "mentioned_person": [],
            "person_occurrences": "[]",
            "source_digest": computed_digest,
        }

    # Duck-typed interoperability with spicy_docs_persons.PersonMentionIndex when supplied.
    if not isinstance(roster, FederalJudgeRoster) and callable(getattr(roster, "scan", None)):
        raw_matches = roster.scan(text, as_of=date_filed)
        spans: list[list[Any]] = []
        mentioned_set: set[str] = set()
        for match in raw_matches:
            status = str(getattr(match, "status", "NIL"))
            margin = float(getattr(match, "margin", 0.0))
            start = int(match.start)
            end = int(match.end)
            surface = text[start:end]
            raw_eid = getattr(match, "entity_id", None)
            entity_id = raw_eid if (status == "MATCHED" and raw_eid and PERSON_ID_RE.fullmatch(str(raw_eid))) else None
            if status == "MATCHED" and entity_id is not None and margin >= margin_delta:
                mentioned_set.add(entity_id)
            elif status == "MATCHED" and margin < margin_delta:
                status = "AMBIGUOUS"
                entity_id = None
            if include_abstentions or status == "MATCHED":
                spans.append([start, end, entity_id, surface, status, round(margin, 4)])
        return {
            "mentioned_person": sorted(mentioned_set),
            "person_occurrences": json.dumps(spans, ensure_ascii=False, separators=(",", ":")),
            "source_digest": computed_digest,
        }

    if not isinstance(roster, FederalJudgeRoster):
        raise TypeError("roster must be a FederalJudgeRoster or provide a compatible .scan() method")

    day = parse_federal_date(date_filed)
    cid = str(court_id).strip() if court_id else None

    # Collect candidate spans from titled judicial mentions and full-name mentions.
    # Each entry: (start, end, priority, entity_id, surface, status, margin)
    raw_spans: list[tuple[int, int, int, str | None, str, str, float]] = []

    for match in _PROSE_TITLED_RE.finditer(text):
        surface = match.group(0)
        parsed = parse_author_str(surface)
        if parsed.is_non_person:
            continue
        cands = roster._prose_candidates(parsed, court_id=cid, day=day, require_first=False)
        if len(cands) == 1:
            eid = cands[0].entity_person_id
            if eid is not None:
                raw_spans.append((match.start(), match.end(), 3, eid, surface, "MATCHED", 1.0))
            else:
                raw_spans.append((match.start(), match.end(), 2, None, surface, "NIL", 0.0))
        elif len(cands) >= 2:
            raw_spans.append((match.start(), match.end(), 2, None, surface, "AMBIGUOUS", 0.0))
        else:
            raw_spans.append((match.start(), match.end(), 1, None, surface, "NIL", 0.0))

    for match in _PROSE_FULLNAME_RE.finditer(text):
        surface = match.group(0)
        first_word = surface.split()[0].rstrip(".").lower()
        if first_word in _PROSE_STOP_FIRST_WORDS:
            continue
        parsed = parse_author_str(surface)
        if parsed.is_non_person or not parsed.first or len(parsed.first) < 2:
            continue
        cands = roster._prose_candidates(parsed, court_id=cid, day=day, require_first=True)
        if len(cands) == 1:
            eid = cands[0].entity_person_id
            if eid is not None:
                raw_spans.append((match.start(), match.end(), 3, eid, surface, "MATCHED", 1.0))
        elif len(cands) >= 2:
            raw_spans.append((match.start(), match.end(), 2, None, surface, "AMBIGUOUS", 0.0))

    # Non-overlapping greedy selection: prefer higher status priority, then longer span, then earlier offset.
    raw_spans.sort(key=lambda item: (-item[2], -(item[1] - item[0]), item[0]))
    accepted: list[tuple[int, int, str | None, str, str, float]] = []
    for start, end, _prio, eid, surface, status, margin in raw_spans:
        if any(not (end <= a_start or start >= a_end) for a_start, a_end, *_ in accepted):
            continue
        if not include_abstentions and status != "MATCHED":
            continue
        accepted.append((start, end, eid, surface, status, margin))

    accepted.sort(key=lambda item: (item[0], item[1]))
    mentioned_set = {eid for _, _, eid, _, status, _ in accepted if status == "MATCHED" and eid is not None}
    json_spans = [[s, e, eid, surf, st, round(m, 4)] for s, e, eid, surf, st, m in accepted]

    return {
        "mentioned_person": sorted(mentioned_set),
        "person_occurrences": json.dumps(json_spans, ensure_ascii=False, separators=(",", ":")),
        "source_digest": computed_digest,
    }


@dataclass(frozen=True, slots=True)
class FederalAttributionSummary:
    """Exact aggregate counts across all federal opinions processed in a run."""

    rule_version: str
    total_federal_opinions: int
    total_non_federal_opinions_processed: int
    structured_total: int
    structured_in_spicyentities: int
    structured_cl_only: int
    per_curiam_no_author_id: int
    missing_author_str: int
    candidate_author_str_total: int
    resolved_total: int
    resolved_in_spicyentities: int
    resolved_cl_only: int
    ambiguous_total: int
    nil_candidate_total: int
    nil_total: int
    by_method: dict[str, int]
    grace_days: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "total_federal_opinions": self.total_federal_opinions,
            "total_non_federal_opinions_processed": self.total_non_federal_opinions_processed,
            "structured_total": self.structured_total,
            "structured_in_spicyentities": self.structured_in_spicyentities,
            "structured_cl_only": self.structured_cl_only,
            "per_curiam_no_author_id": self.per_curiam_no_author_id,
            "missing_author_str": self.missing_author_str,
            "candidate_author_str_total": self.candidate_author_str_total,
            "resolved_total": self.resolved_total,
            "resolved_in_spicyentities": self.resolved_in_spicyentities,
            "resolved_cl_only": self.resolved_cl_only,
            "ambiguous_total": self.ambiguous_total,
            "nil_candidate_total": self.nil_candidate_total,
            "nil_total": self.nil_total,
            "by_method": dict(self.by_method),
            "grace_days": self.grace_days,
        }


def resolve_federal_opinion_authors(
    *,
    opinions_path: str | Path = PINNED_COURT_OPINIONS_URL,
    clusters_path: str | Path = PINNED_COURT_OPINION_CLUSTERS_URL,
    court_people_path: str | Path = PINNED_COURT_PEOPLE_URL,
    court_positions_path: str | Path = PINNED_COURT_PEOPLE_POSITIONS_URL,
    entity_identifiers_path: str | Path = PINNED_ENTITY_IDENTIFIERS_URL,
    roster: FederalJudgeRoster | None = None,
    output_parquet: str | Path | None = None,
    grace_days: int = DEFAULT_POST_TERMINATION_GRACE_DAYS,
) -> FederalAttributionSummary:
    """Run federal-only closed-roster attribution across ``court_opinions`` JOIN ``court_opinion_clusters``.

    Strictly pre-filters ``WHERE court_is_federal = TRUE`` (0 state-court opinions ever
    processed), resolves each distinct ``(court_id, date_filed, author_str)`` candidate
    triple once in Python against :class:`FederalJudgeRoster`, joins back in DuckDB, and
    optionally streams the full output table to ``output_parquet`` via ``parquet_layout.write_query``.
    """
    if grace_days < 0:
        raise ValueError("grace_days must be non-negative")

    active_roster = roster or FederalJudgeRoster.from_parquet(
        court_people_path=court_people_path,
        court_positions_path=court_positions_path,
        entity_identifiers_path=entity_identifiers_path,
    )

    need_http = _is_remote_uri(opinions_path) or _is_remote_uri(clusters_path)
    con = _duckdb_connect(configure_http=need_http)
    try:
        op_lit = _quote_sql_literal(str(opinions_path))
        cl_lit = _quote_sql_literal(str(clusters_path))

        # Materialize strictly federal-only temp view in DuckDB (0 state-court rows ever read into attribution).
        con.execute(
            f"""
            CREATE TEMP TABLE _fed_opinions AS
            SELECT
                o.opinion_id,
                o.cluster_id,
                c.court_id,
                c.date_filed,
                o.author_id AS author_id_raw,
                o.author_str AS author_str_raw,
                COALESCE(o.per_curiam, FALSE) AS per_curiam
            FROM read_parquet({op_lit}) o
            INNER JOIN (
                SELECT cluster_id, court_id, date_filed
                FROM read_parquet({cl_lit})
                WHERE court_is_federal = TRUE
            ) c ON o.cluster_id = c.cluster_id
            """
        )

        # 1. Resolve all distinct structured author_id values once.
        distinct_author_ids = [
            row[0]
            for row in con.execute(
                """
                SELECT DISTINCT author_id_raw
                FROM _fed_opinions
                WHERE author_id_raw IS NOT NULL AND trim(author_id_raw) <> ''
                """
            ).fetchall()
        ]
        struct_records: list[dict[str, Any]] = []
        for aid in distinct_author_ids:
            res = active_roster.resolve_structured_author(aid)
            struct_records.append(
                {
                    "author_id_raw": aid,
                    "author_person_id": res.author_person_id,
                    "author_courtlistener_person_id": res.author_courtlistener_person_id,
                    "author_resolution_status": res.author_resolution_status,
                    "author_resolution_method": res.author_resolution_method,
                    "author_candidate_count": res.author_candidate_count,
                }
            )
        struct_schema = pa.schema(
            [
                ("author_id_raw", pa.string()),
                ("author_person_id", pa.string()),
                ("author_courtlistener_person_id", pa.string()),
                ("author_resolution_status", pa.string()),
                ("author_resolution_method", pa.string()),
                ("author_candidate_count", pa.int64()),
            ]
        )
        con.register(
            "_struct_res",
            pa.Table.from_pylist(struct_records, schema=struct_schema)
            if struct_records
            else pa.Table.from_pylist([], schema=struct_schema),
        )

        # 2. Resolve all distinct candidate (court_id, date_filed, author_str_raw) triples once.
        # Rows with NULL/blank court_id or date_filed resolve directly in SQL as missing_court_or_date,
        # keeping the DuckDB lookup join a pure 3-column equi hash join.
        candidate_triples = con.execute(
            """
            SELECT DISTINCT court_id, date_filed, author_str_raw
            FROM _fed_opinions
            WHERE (author_id_raw IS NULL OR trim(author_id_raw) = '')
              AND NOT per_curiam
              AND author_str_raw IS NOT NULL AND trim(author_str_raw) <> ''
              AND court_id IS NOT NULL AND trim(court_id) <> ''
              AND date_filed IS NOT NULL AND trim(date_filed) <> ''
            """
        ).fetchall()

        str_records: list[dict[str, Any]] = []
        for cid, df_s, raw_str in candidate_triples:
            res = active_roster.resolve_author_str(
                raw_str,
                cid,
                df_s,
                per_curiam=False,
                grace_days=grace_days,
            )
            str_records.append(
                {
                    "court_id": cid,
                    "date_filed": df_s,
                    "author_str_raw": raw_str,
                    "author_person_id": res.author_person_id,
                    "author_courtlistener_person_id": res.author_courtlistener_person_id,
                    "author_resolution_status": res.author_resolution_status,
                    "author_resolution_method": res.author_resolution_method,
                    "author_candidate_count": res.author_candidate_count,
                }
            )
        str_schema = pa.schema(
            [
                ("court_id", pa.string()),
                ("date_filed", pa.string()),
                ("author_str_raw", pa.string()),
                ("author_person_id", pa.string()),
                ("author_courtlistener_person_id", pa.string()),
                ("author_resolution_status", pa.string()),
                ("author_resolution_method", pa.string()),
                ("author_candidate_count", pa.int64()),
            ]
        )
        con.register(
            "_str_res",
            pa.Table.from_pylist(str_records, schema=str_schema)
            if str_records
            else pa.Table.from_pylist([], schema=str_schema),
        )

        # 3. Materialize final lossless projection once via pure equi hash joins.
        con.execute(
            """
            CREATE TEMP TABLE _final_attribution AS
            SELECT
                CAST(f.opinion_id AS VARCHAR) AS opinion_id,
                CAST(f.cluster_id AS VARCHAR) AS cluster_id,
                CAST(f.court_id AS VARCHAR) AS court_id,
                CAST(f.date_filed AS VARCHAR) AS date_filed,
                CAST(f.author_id_raw AS VARCHAR) AS author_id_raw,
                CAST(f.author_str_raw AS VARCHAR) AS author_str_raw,
                CAST(
                    CASE
                        WHEN f.author_id_raw IS NOT NULL AND trim(f.author_id_raw) <> '' THEN s.author_person_id
                        WHEN f.per_curiam THEN NULL
                        WHEN f.author_str_raw IS NOT NULL AND trim(f.author_str_raw) <> '' THEN r.author_person_id
                        ELSE NULL
                    END AS VARCHAR
                ) AS author_person_id,
                CAST(
                    CASE
                        WHEN f.author_id_raw IS NOT NULL AND trim(f.author_id_raw) <> '' THEN s.author_courtlistener_person_id
                        WHEN f.per_curiam THEN NULL
                        WHEN f.author_str_raw IS NOT NULL AND trim(f.author_str_raw) <> '' THEN r.author_courtlistener_person_id
                        ELSE NULL
                    END AS VARCHAR
                ) AS author_courtlistener_person_id,
                CAST(
                    CASE
                        WHEN f.author_id_raw IS NOT NULL AND trim(f.author_id_raw) <> '' THEN s.author_resolution_status
                        WHEN f.per_curiam THEN 'nil'
                        WHEN f.author_str_raw IS NULL OR trim(f.author_str_raw) = '' THEN 'nil'
                        WHEN f.court_id IS NULL OR trim(f.court_id) = '' OR f.date_filed IS NULL OR trim(f.date_filed) = '' THEN 'nil'
                        ELSE r.author_resolution_status
                    END AS VARCHAR
                ) AS author_resolution_status,
                CAST(
                    CASE
                        WHEN f.author_id_raw IS NOT NULL AND trim(f.author_id_raw) <> '' THEN s.author_resolution_method
                        WHEN f.per_curiam THEN 'per_curiam'
                        WHEN f.author_str_raw IS NULL OR trim(f.author_str_raw) = '' THEN 'missing_author_str'
                        WHEN f.court_id IS NULL OR trim(f.court_id) = '' OR f.date_filed IS NULL OR trim(f.date_filed) = '' THEN 'missing_court_or_date'
                        ELSE r.author_resolution_method
                    END AS VARCHAR
                ) AS author_resolution_method,
                CAST(
                    CASE
                        WHEN f.author_id_raw IS NOT NULL AND trim(f.author_id_raw) <> '' THEN s.author_candidate_count
                        WHEN f.per_curiam THEN 0
                        WHEN f.author_str_raw IS NULL OR trim(f.author_str_raw) = '' THEN 0
                        WHEN f.court_id IS NULL OR trim(f.court_id) = '' OR f.date_filed IS NULL OR trim(f.date_filed) = '' THEN 0
                        ELSE r.author_candidate_count
                    END AS BIGINT
                ) AS author_candidate_count
            FROM _fed_opinions f
            LEFT JOIN _struct_res s
                ON f.author_id_raw = s.author_id_raw
            LEFT JOIN _str_res r
                ON f.court_id = r.court_id
               AND f.date_filed = r.date_filed
               AND f.author_str_raw = r.author_str_raw
            """
        )

        if output_parquet is not None:
            out_path = Path(output_parquet)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            write_query(
                con.sql("SELECT * FROM _final_attribution ORDER BY opinion_id"),
                out_path,
                metadata={b"rule_version": RULE_VERSION.encode("utf-8")},
            )

        agg_rows = con.execute(
            """
            SELECT
                author_resolution_status,
                author_resolution_method,
                author_person_id IS NOT NULL AS has_entity_id,
                count(*) AS n
            FROM _final_attribution
            GROUP BY 1, 2, 3
            """
        ).fetchall()
    finally:
        con.close()

    total = 0
    structured_total = 0
    structured_in_ent = 0
    structured_cl_only = 0
    per_curiam_no_id = 0
    missing_str = 0
    resolved_total = 0
    resolved_in_ent = 0
    resolved_cl_only = 0
    ambiguous_total = 0
    nil_cand_total = 0
    nil_total = 0
    by_method: Counter[str] = Counter()

    for status, method, has_ent, n in agg_rows:
        n_int = int(n)
        total += n_int
        by_method[str(method)] += n_int
        if status == "structured":
            structured_total += n_int
            if has_ent:
                structured_in_ent += n_int
            else:
                structured_cl_only += n_int
        elif status == "resolved":
            resolved_total += n_int
            if has_ent:
                resolved_in_ent += n_int
            else:
                resolved_cl_only += n_int
        elif status == "ambiguous":
            ambiguous_total += n_int
        elif status == "nil":
            nil_total += n_int
            if method == "per_curiam":
                per_curiam_no_id += n_int
            elif method == "missing_author_str":
                missing_str += n_int
            else:
                nil_cand_total += n_int

    candidate_total = resolved_total + ambiguous_total + nil_cand_total
    return FederalAttributionSummary(
        rule_version=RULE_VERSION,
        total_federal_opinions=total,
        total_non_federal_opinions_processed=0,
        structured_total=structured_total,
        structured_in_spicyentities=structured_in_ent,
        structured_cl_only=structured_cl_only,
        per_curiam_no_author_id=per_curiam_no_id,
        missing_author_str=missing_str,
        candidate_author_str_total=candidate_total,
        resolved_total=resolved_total,
        resolved_in_spicyentities=resolved_in_ent,
        resolved_cl_only=resolved_cl_only,
        ambiguous_total=ambiguous_total,
        nil_candidate_total=nil_cand_total,
        nil_total=nil_total,
        by_method=dict(sorted(by_method.items())),
        grace_days=grace_days,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run federal-only court_opinions closed-roster author attribution."
    )
    parser.add_argument("--opinions", default=PINNED_COURT_OPINIONS_URL)
    parser.add_argument("--clusters", default=PINNED_COURT_OPINION_CLUSTERS_URL)
    parser.add_argument("--court-people", default=PINNED_COURT_PEOPLE_URL)
    parser.add_argument("--court-positions", default=PINNED_COURT_PEOPLE_POSITIONS_URL)
    parser.add_argument("--entity-identifiers", default=PINNED_ENTITY_IDENTIFIERS_URL)
    parser.add_argument("--output-parquet", default=None)
    parser.add_argument("--grace-days", type=int, default=DEFAULT_POST_TERMINATION_GRACE_DAYS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    summary = resolve_federal_opinion_authors(
        opinions_path=args.opinions,
        clusters_path=args.clusters,
        court_people_path=args.court_people,
        court_positions_path=args.court_positions,
        entity_identifiers_path=args.entity_identifiers,
        output_parquet=args.output_parquet,
        grace_days=args.grace_days,
    )
    print(json.dumps(summary.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
