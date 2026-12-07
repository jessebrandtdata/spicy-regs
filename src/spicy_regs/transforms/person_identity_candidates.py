"""Deterministic LDA lobbyist-to-CT-witness candidate generation and precision-read batching.

Implements the joint Congressional Archive / spicy-regs person-identity matching contract
(``person-identity-review/1``):

* **Name normalization** (``contract-review.md:21-26,113-123``; ``pc-contract-draft.md`` §2):
  NFKC + casefold + accent folding (``José`` == ``Jose``), parenthetical removal, apostrophe
  elision (``O'Reilly`` == ``OReilly``), explicit hyphen-to-space conversion *before* general
  punctuation-to-space (``Holtz-Eakin`` == ``Holtz Eakin``), surname-first reordering
  (``Williams, James A.``, ``Van Hollen, Chris``), compound surname preservation
  (``Chris Van Hollen``), and strict conflict blocking on differing stated generational
  suffixes (``Jr.`` / ``Sr.`` / ``II`` / ``III`` / ``IV``) and differing stated middle
  initials.
* **Organization normalization**: **never** cuts at the first comma (so ``OIG, DoD`` and
  ``OIG, HHS`` remain distinct, and ``University of California, Berkeley`` stays distinct
  from ``University of California, Los Angeles``); strips only trailing place names cleanly
  (e.g., ``, Washington, DC``, ``, Cambridge, Massachusetts``), drops leading ``the``, and
  refuses empty or bare-title/private-citizen organizations.
* **Date-overlap scoring & blind-review precision guardrails**: compares CT witness hearing dates
  against matching LDA filing periods (``first_quarter``..``fourth_quarter``, ``mid_year``,
  ``year_end``) and enforces three deterministic auto-publish guardrails (routing failing pairs to
  ``manual_review_quarantine``):
  1. Require ``len(normalized_first_name) >= 2`` on both CT witness and LDA lobbyist records.
  2. Cap auto-publish temporal gap at ``<= 5`` years (``max(0, lda_min_year - hearing_year,
     hearing_year - lda_max_year) <= 5``).
  3. Bound undated hearings via the parent hearing's 2-year Congress window when available and
     apply the same ``<= 5``-year gap cap; if completely unbounded, require corroboration via
     matching middle initial/name, matching generational suffix, or an eponymous registrant firm.
* **Privacy boundary**: emits only public hearing witness appearances matched to registered
  Senate LDA lobbyists (``lda_lobbyist:<id>``) and validates every emitted candidate through
  :func:`spicy_regs.identity_review.person_candidate_digest` (strictly excluding commenters,
  FEC donors under 52 U.S.C. 30111(a)(4), and third-party/LinkedIn profiles).
* **Archival status (``ss-kpea``, cutover 2026-12-06)**: ``person-identity-decisions`` is frozen at
  generation ``f6ca49bb`` (3,370 events) and ``urn:spicyentities:catalog`` holds the ongoing single
  cross-source person logbook (verbatim import in ``seed-v24``; cutover at ``seed-v28``). The
  unpublished 553-row ``quarantined`` partition output path is retired in ``spicy-regs`` (pinned in
  ``spicyentities`` as ``wit-quarantine``, sha256 prefix ``d70dbf4a``, and held exclusively in
  ``linked/review-queue`` of ``urn:spicyentities:catalog``). Pure normalization/matching helpers
  remain for historical replay and verification; generating new batches or quarantined partition
  JSON via the CLI refuses with :class:`spicy_regs.identity_review.FrozenLogbookError`
  (``--check`` stays active).
"""
from __future__ import annotations

import argparse
import json
import random
import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import httpx

from spicy_regs import archive_release
from spicy_regs.identity_review import (
    PERSON_LOGBOOK_FROZEN_MESSAGE,
    PERSON_RULE,
    FrozenLogbookError,
    person_candidate_digest,
    render_person_batch_sheet,
)
from spicy_regs.public_url import resolve_r2_base_url

#: Explicit hyphen policy executed BEFORE general punctuation-to-space normalization.
HYPHEN_POLICY = "space_before_punctuation"
#: Default User-Agent sent to Cloudflare-fronted spicygov endpoints and DuckDB httpfs.
DEFAULT_USER_AGENT = "spicy-regs-person-identity/1.0 (+https://spicygov.ai)"

#: Deterministic auto-publish precision guardrails (blind Neon audit on person-identity-review/1).
MIN_FIRST_NAME_LENGTH = 2
MAX_AUTO_PUBLISH_GAP_YEARS = 5

#: Auto-publish disposition values attached outside content-only ``candidate_digest``.
DISPOSITION_QUALIFIED = "qualified"
DISPOSITION_MANUAL_REVIEW_QUARANTINE = "manual_review_quarantine"

#: Machine-readable quarantine reason codes for pairs routed to manual review.
QUARANTINE_INITIAL_ONLY_FIRST_NAME = "initial_only_first_name"
QUARANTINE_TEMPORAL_GAP_EXCEEDS_5Y = "temporal_gap_exceeds_5y"
QUARANTINE_UNDATED_UNCORROBORATED = "undated_uncorroborated"
QUARANTINE_NO_LDA_DATES = "no_lda_dates"

#: Regex matching GovInfo Congressional Hearing package IDs (e.g. ``CHRG-107shrg87708``).
_CHRG_CONGRESS_RE = re.compile(r"^CHRG-(\d{1,3})[a-z]", re.IGNORECASE)

#: Generational suffixes extracted aside; differing stated suffixes block a merge.
SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv"})

#: Compound-surname particles preserved intact inside the surname.
SURNAME_PARTICLES = frozenset({
    "van", "von", "de", "del", "della", "la", "le", "di", "da", "du", "st", "mac", "mc", "dos", "das",
})

#: Unambiguous honorifics, abbreviations, and credentials stripped anywhere in a name
#: (synchronized with CT ``model/sql/appearance-people.sql:18-23`` and ``witness-person-facts.sql``).
HONORIFICS_AND_CREDENTIALS = frozenset({
    "mr", "mrs", "ms", "miss", "mx", "dr", "hon", "honorable", "the", "rev",
    "sen", "rep", "gen", "lt", "col", "maj", "adm", "vadm", "radm", "ltg", "mg", "bg", "brig",
    "capt", "sgt", "prof",
    "phd", "md", "mph", "jd", "rn", "mba", "dvm", "esq", "cpa", "edd", "dds", "mpa", "mpp", "msw",
    "ret", "retired", "usa", "usn", "usaf", "usmc", "uscg", "ussf",
})

#: Full-word ranks and titles stripped only when leading/non-final so real surnames such as
#: "John Major", "Mary Justice", or "Tom Judge" are preserved intact.
LEADING_TITLES = frozenset({
    "reverend", "senator", "representative", "general", "lieutenant", "colonel", "major",
    "admiral", "vice", "rear", "captain", "sergeant", "brigadier", "chief", "ambassador",
    "secretary", "judge", "justice", "governor", "mayor", "professor", "commissioner",
    "chairman", "chairwoman", "chair", "ranking", "member", "congressman", "congresswoman",
    "delegate",
})

#: Non-institutional / bare-title / private-citizen organizations that never merge.
NON_MERGEABLE_ORGS = frozenset({
    "", "self", "none", "na", "n a", "unknown", "tbd", "witness", "witnesses", "individual",
    "private citizen", "private individual", "citizen",
    "inc", "llc", "llp", "corp", "ltd", "pc", "plc", "pllc",
    "senator", "u s senator", "united states senator", "representative",
    "u s representative", "member of congress",
    "director", "president", "chairman", "chair", "member", "chief", "partner",
    "founder", "owner", "attorney", "consultant", "professor", "ceo", "executive director",
    "commissioner", "administrator", "secretary", "senior fellow", "vice president",
})

#: Non-person CT witness_type values excluded from candidate generation (matching CT witness-people.sql).
EXCLUDED_WITNESS_TYPES = frozenset({
    "statement_for_record", "member_statement", "record_material", "member_appearance",
})

#: US states, District of Columbia, and territories accepted as trailing place-name states.
US_STATE_ABBREVS = frozenset({
    "al", "ak", "az", "ar", "ca", "co", "ct", "de", "fl", "ga", "hi", "id", "il", "in", "ia",
    "ks", "ky", "la", "me", "md", "ma", "mi", "mn", "ms", "mo", "mt", "ne", "nv", "nh", "nj",
    "nm", "ny", "nc", "nd", "oh", "ok", "or", "pa", "ri", "sc", "sd", "tn", "tx", "ut", "vt",
    "va", "wa", "wv", "wi", "wy", "dc", "pr", "vi", "gu", "as", "mp",
})

US_STATE_NAMES = frozenset({
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
    "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
    "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada", "new hampshire",
    "new jersey", "new mexico", "new york", "north carolina", "north dakota", "ohio",
    "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina", "south dakota",
    "tennessee", "texas", "utah", "vermont", "virginia", "washington", "west virginia",
    "wisconsin", "wyoming", "district of columbia", "puerto rico", "virgin islands", "guam",
})

#: Words that signal an organizational unit rather than a city name before a trailing state.
_NON_CITY_WORDS = frozenset({
    "department", "dept", "office", "bureau", "agency", "administration", "commission",
    "institute", "university", "college", "school", "center", "centre", "association",
    "council", "committee", "board", "authority", "service", "services", "division",
    "corp", "corporation", "inc", "incorporated", "llc", "llp", "pllc", "ltd", "limited",
    "group", "partners", "foundation", "union", "federation", "society", "hospital",
    "bank", "trust", "fund", "coalition", "alliance", "network", "system", "systems",
    "national", "american", "united", "federal", "international", "general", "inspector",
    "ministry", "program", "project", "policy", "research", "law", "legal", "defense",
    "health", "human", "veterans", "affairs", "security", "homeland", "justice", "energy",
    "commerce", "interior", "agriculture", "treasury", "transportation", "education", "labor",
    "housing", "urban", "development", "environmental", "protection", "state", "senate",
    "house", "congress", "congressional", "oig", "dod", "hhs", "doj", "dhs", "epa", "ftc",
    "sec", "fcc", "fda", "cdc", "irs", "gao", "crs", "cbo",
})

#: Trailing prepositions/articles that cannot grammatically end a standalone organization name
#: (never institutional nouns like ``council``, ``association``, ``agency``, or ``commission``,
#: which routinely precede ``, Washington, DC``).
_ORG_FRAGMENT_TAILS = frozenset({"of", "for", "in", "at", "the"})

_EXTRA_TRANSLIT = str.maketrans({
    "ø": "o",
    "ł": "l",
    "đ": "d",
    "ð": "d",
    "þ": "th",
    "æ": "ae",
    "œ": "oe",
})
_APOSTROPHE_RE = re.compile(r"['’`\u02bc]")
_HYPHEN_RE = re.compile(r"[\-\u2010-\u2015]")
_NON_ALNUM_RE = re.compile(r"[^\w]+|_")
_PAREN_RE = re.compile(r"\([^)]*\)")
_DOTTED_CRED_RE = re.compile(
    r"\b(?:ph\.d|m\.d|j\.d|m\.p\.h|m\.b\.a|d\.v\.m|c\.p\.a|ed\.d|d\.d\.s|m\.p\.a|m\.p\.p|m\.s\.w|r\.n|"
    r"u\.s\.a\.f|u\.s\.m\.c|u\.s\.c\.g|u\.s\.s\.f|u\.s\.a|u\.s\.n)\.?",
    re.IGNORECASE,
)
_ZIP_TAIL_RE = re.compile(r"\s+\d{5}(?:-\d{4})?\s*$")

#: Major US city names recognized when an organization field is literally a bare ``City, ST`` place.
_KNOWN_BARE_CITIES = frozenset({
    "washington", "new york", "los angeles", "chicago", "houston", "phoenix", "philadelphia",
    "san antonio", "san diego", "dallas", "san jose", "austin", "jacksonville", "fort worth",
    "columbus", "charlotte", "san francisco", "indianapolis", "seattle", "denver", "boston",
    "nashville", "detroit", "portland", "las vegas", "memphis", "louisville", "baltimore",
    "milwaukee", "albuquerque", "tucson", "fresno", "sacramento", "atlanta", "miami",
    "oakland", "minneapolis", "cleveland", "new orleans", "tampa", "orlando", "pittsburgh",
    "cincinnati", "st louis", "saint louis", "kansas city", "raleigh", "richmond",
    "salt lake city", "alexandria", "arlington", "bethesda", "silver spring", "mclean",
    "reston", "fairfax", "cambridge", "new haven", "princeton", "palo alto", "berkeley",
})

#: Words that disqualify an organization from being treated as an eponymous firm
#: (universities, foundations, government agencies, trade associations, unions, etc.).
_NON_EPONYMOUS_INSTITUTION_TOKENS = frozenset({
    "university", "college", "school", "hospital", "foundation", "museum", "library",
    "department", "dept", "bureau", "agency", "administration", "commission", "committee",
    "authority", "ministry", "association", "federation", "union", "society", "council",
    "coalition", "alliance", "chamber", "board", "church", "diocese", "city", "county",
    "state", "district", "republic", "kingdom", "institute", "institution", "center", "centre",
})

#: Generic English / institutional words that never trigger an eponymous-firm match as a solo surname.
_NON_EPONYMOUS_SURNAME_TOKENS = _NON_CITY_WORDS | _NON_EPONYMOUS_INSTITUTION_TOKENS | frozenset({
    "company", "associates", "consulting", "advisors", "strategies", "solutions", "global",
    "capital", "public", "affairs", "government", "relations", "industries", "financial",
    "media", "communications", "management", "technologies", "technology", "resources",
    "medical", "first", "new", "north", "south", "east", "west", "central", "pacific",
    "atlantic", "midwest", "western", "eastern", "northern", "southern", "firm", "counsel",
    "office", "offices", "enterprise", "enterprises", "holding", "holdings", "ventures",
})

#: Exact calendar bounds for Senate LDA filing periods.
LDA_FILING_PERIOD_BOUNDS: dict[str, tuple[tuple[int, int], tuple[int, int]]] = {
    "first_quarter": ((1, 1), (3, 31)),
    "second_quarter": ((4, 1), (6, 30)),
    "third_quarter": ((7, 1), (9, 30)),
    "fourth_quarter": ((10, 1), (12, 31)),
    "mid_year": ((1, 1), (6, 30)),
    "year_end": ((7, 1), (12, 31)),
}


@dataclass(frozen=True)
class NormalizedName:
    """Normalized personal name components under ``person-identity-review/1``."""

    name_key: str | None
    middle_initial: str
    suffix: str
    surname_first: bool
    tokens: tuple[str, ...]
    given_tokens: tuple[str, ...] = ()
    family_tokens: tuple[str, ...] = ()

    @property
    def first_name(self) -> str:
        """Primary normalized given-name token (after honorific/period stripping)."""
        return self.tokens[0] if self.tokens else ""

    @property
    def surname_tokens(self) -> tuple[str, ...]:
        """Normalized family-name token sequence."""
        if self.family_tokens:
            return self.family_tokens
        if len(self.tokens) >= 3 and self.tokens[-2] in SURNAME_PARTICLES:
            return self.tokens[-2:]
        if len(self.tokens) >= 2:
            return (self.tokens[-1],)
        return ()


@dataclass(frozen=True)
class DateOverlap:
    """Temporal comparison between a witness hearing date and matching LDA filing periods."""

    status: str
    score: float
    min_abs_days_gap: int | None
    lda_min_date: str | None
    lda_max_date: str | None


@dataclass(frozen=True)
class GuardrailEvaluation:
    """Deterministic auto-publish guardrail verdict for one matched witness-lobbyist pair."""

    disposition: str
    quarantine_reasons: tuple[str, ...]
    first_name_guard: str
    hearing_congress: int | None
    hearing_year_window: tuple[int, int] | None
    temporal_bound_source: str
    temporal_gap_years: int | None
    undated_corroboration: tuple[str, ...]

    @property
    def qualified(self) -> bool:
        return self.disposition == DISPOSITION_QUALIFIED


@dataclass
class _LobbyistBucket:
    """Aggregated LDA filing evidence for one ``(name_key, org_key, lobbyist_id)``."""

    lobbyist_id: str
    name_key: str
    org_key: str
    first_tokens: set[str]
    surname_tokens: set[tuple[str, ...]]
    has_multi_token_given: bool
    middle_initials: set[str]
    suffixes: set[str]
    stated_names: Counter[str]
    matched_orgs: Counter[str]
    matched_roles: set[str]
    filing_periods: set[tuple[int, str | None]]
    filing_uuids: set[str]
    extra_filing_count: int
    covered_positions: Counter[str]


def fold_text(raw: str | None) -> str:
    """Apply NFKC normalization, casefolding, and Unicode accent folding (``José`` == ``Jose``)."""
    if not raw:
        return ""
    folded = unicodedata.normalize("NFKC", raw).casefold()
    folded = "".join(ch for ch in unicodedata.normalize("NFKD", folded) if unicodedata.category(ch) != "Mn")
    return folded.translate(_EXTRA_TRANSLIT)


def _collapse_dotted_credentials(text: str) -> str:
    return _DOTTED_CRED_RE.sub(lambda m: m.group(0).replace(".", ""), text)


def _tokenize_with_explicit_hyphens(text: str, *, collapse_credentials: bool = True) -> list[str]:
    """Elide apostrophes, convert hyphens to spaces BEFORE punctuation-to-space, and tokenize."""
    cleaned = _collapse_dotted_credentials(text) if collapse_credentials else text
    cleaned = _APOSTROPHE_RE.sub("", cleaned)
    # Explicit hyphen handling BEFORE general punctuation-to-space (contract-review.md:23,118).
    cleaned = _HYPHEN_RE.sub(" ", cleaned)
    cleaned = _NON_ALNUM_RE.sub(" ", cleaned)
    return [tok for tok in cleaned.split() if tok]


def _raw_hyphen_units(text: str) -> list[str]:
    """Split text on whitespace while keeping hyphenated surnames like ``holtz-eakin`` as one unit."""
    cleaned = _APOSTROPHE_RE.sub("", text)
    cleaned = re.sub(r"[^\w\-\u2010-\u2015]+|_", " ", cleaned)
    return [unit.strip("-\u2010\u2011\u2012\u2013\u2014\u2015") for unit in cleaned.split() if unit.strip("-\u2010\u2011\u2012\u2013\u2014\u2015")]


def normalize_person_name(raw: str | None) -> NormalizedName:
    """Normalize a personal name string into ``(name_key, middle_initial, suffix)``.

    Handles accent folding, parentheticals, apostrophes, explicit hyphen-to-space,
    surname-first (``Williams, James A.``, ``Van Hollen, Chris``, ``Holtz-Eakin, Douglas``),
    compound surnames (``Chris Van Hollen``), honorific/rank/credential stripping,
    generational suffix extraction, and middle-initial extraction.
    """
    folded = _PAREN_RE.sub(" ", fold_text(raw)).strip()
    if not folded:
        return NormalizedName(None, "", "", False, ())

    surname_first = False
    if "," in folded:
        before_c, after_c = folded.split(",", 1)
        extra_suffixes: list[str] = []
        after_main = after_c
        if "," in after_c:
            first_after, rest_after = after_c.split(",", 1)
            rest_toks = _tokenize_with_explicit_hyphens(rest_after)
            if rest_toks and all(tok in SUFFIXES | HONORIFICS_AND_CREDENTIALS for tok in rest_toks):
                extra_suffixes = [tok for tok in rest_toks if tok in SUFFIXES]
                after_main = first_after

        b_units = _raw_hyphen_units(before_c)
        b_toks = _tokenize_with_explicit_hyphens(before_c)
        a_toks = _tokenize_with_explicit_hyphens(after_main)
        looks_like_surname = (
            len(b_units) == 1
            or (len(b_toks) == 2 and b_toks[0] in SURNAME_PARTICLES)
        )
        blocked_after_head = SUFFIXES | HONORIFICS_AND_CREDENTIALS | LEADING_TITLES
        if (
            looks_like_surname
            and 1 <= len(a_toks) <= 3
            and a_toks[0] not in blocked_after_head
        ):
            working = f"{after_main} {before_c} {' '.join(extra_suffixes)}"
            surname_first = True
        else:
            all_after_toks = _tokenize_with_explicit_hyphens(after_c)
            kept_suffixes = [tok for tok in all_after_toks if tok in SUFFIXES]
            working = f"{before_c} {' '.join(kept_suffixes)}"
    else:
        working = folded

    tokens = [
        tok for tok in _tokenize_with_explicit_hyphens(working)
        if tok not in HONORIFICS_AND_CREDENTIALS and not tok.isdigit()
    ]
    found_suffixes = sorted({tok for tok in tokens if tok in SUFFIXES})
    suffix = " ".join(found_suffixes)
    tokens = [tok for tok in tokens if tok not in SUFFIXES]

    # Strip leading rank/title words (never the surname at the end of the name).
    while len(tokens) >= 2 and tokens[0] in LEADING_TITLES:
        tokens = tokens[1:]

    if len(tokens) < 2:
        return NormalizedName(None, "", suffix, surname_first, tuple(tokens))

    middle_initial = "".join(tok for tok in tokens[1:-1] if len(tok) == 1)
    core = [tokens[0], *(tok for tok in tokens[1:] if len(tok) > 1)]
    if len(core) < 2:
        return NormalizedName(None, middle_initial, suffix, surname_first, tuple(tokens))

    return NormalizedName(
        name_key=" ".join(core),
        middle_initial=middle_initial,
        suffix=suffix,
        surname_first=surname_first,
        tokens=tuple(core),
    )


def normalize_lda_lobbyist_name(
    *,
    first_name: str | None,
    middle_name: str | None,
    last_name: str | None,
    suffix: str | None = None,
    prefix: str | None = None,
) -> NormalizedName:
    """Normalize structured Senate LDA lobbyist name fields to the same representation."""
    first_toks = [
        tok for tok in _tokenize_with_explicit_hyphens(_PAREN_RE.sub(" ", fold_text(first_name)))
        if tok not in HONORIFICS_AND_CREDENTIALS and not tok.isdigit()
    ]
    mid_toks = [
        tok for tok in _tokenize_with_explicit_hyphens(_PAREN_RE.sub(" ", fold_text(middle_name)))
        if tok not in HONORIFICS_AND_CREDENTIALS and not tok.isdigit()
    ]
    last_raw = _PAREN_RE.sub(" ", fold_text(last_name))
    # Strip trailing credential clause after comma in last_name while keeping suffixes.
    if "," in last_raw:
        lb, la = last_raw.split(",", 1)
        la_sufs = [tok for tok in _tokenize_with_explicit_hyphens(la) if tok in SUFFIXES]
        last_raw = f"{lb} {' '.join(la_sufs)}"
    last_toks = [
        tok for tok in _tokenize_with_explicit_hyphens(last_raw)
        if tok not in HONORIFICS_AND_CREDENTIALS and not tok.isdigit()
    ]
    suf_toks = _tokenize_with_explicit_hyphens(fold_text(suffix))

    # Extract any generational suffix embedded in first/middle/last/suffix fields.
    all_suffixes = {
        tok for tok in (*first_toks, *mid_toks, *last_toks, *suf_toks)
        if tok in SUFFIXES
    }
    first_toks = [tok for tok in first_toks if tok not in SUFFIXES]
    mid_toks = [tok for tok in mid_toks if tok not in SUFFIXES]
    last_toks = [tok for tok in last_toks if tok not in SUFFIXES]

    while len(first_toks) >= 2 and first_toks[0] in LEADING_TITLES:
        first_toks = first_toks[1:]
    if len(first_toks) == 1 and first_toks[0] in LEADING_TITLES:
        first_toks = []

    if not first_toks or not last_toks:
        # Fall back to whole-string normalization when LDA puts full name into one field.
        combined = " ".join(part for part in (prefix, first_name, middle_name, last_name, suffix) if part)
        return normalize_person_name(combined)

    # LDA sometimes places a middle initial inside first_name (e.g. "JAMES A.").
    embedded_mid = [tok for tok in first_toks[1:] if len(tok) == 1]
    given_toks = [first_toks[0], *(tok for tok in first_toks[1:] if len(tok) > 1)]

    # Keep all multi-letter tokens in last_name (compound surnames like "Van Hollen", "Holtz-Eakin").
    family_toks = [tok for tok in last_toks if len(tok) > 1]
    if not family_toks:
        family_toks = last_toks

    mid_initial_chars: list[str] = list(embedded_mid)
    if mid_toks:
        mid_initial_chars.append(mid_toks[0][0])
    middle_initial = "".join(mid_initial_chars)

    core = [*given_toks, *family_toks]
    if len(core) < 2:
        return NormalizedName(None, middle_initial, " ".join(sorted(all_suffixes)), False, tuple(core))

    return NormalizedName(
        name_key=" ".join(core),
        middle_initial=middle_initial,
        suffix=" ".join(sorted(all_suffixes)),
        surname_first=False,
        tokens=tuple(core),
        given_tokens=tuple(given_toks),
        family_tokens=tuple(family_toks),
    )


def _is_us_state_token(segment: str) -> tuple[bool, bool, bool, bool]:
    """Return ``(is_state, is_dc, is_full_name, has_zip)`` for a comma-delimited trailing segment.

    Deliberately rejects dotted legal/professional abbreviations such as ``P.A.``, ``Co.``,
    and ``M.D.`` so only ``D.C.``/``D.C`` is accepted with dots as a 2-letter place code.
    """
    has_zip = bool(_ZIP_TAIL_RE.search(segment))
    cleaned = _ZIP_TAIL_RE.sub("", segment).strip()
    if not cleaned:
        return False, False, False, has_zip

    # Explicit D.C. / D.C / DC / District of Columbia check (safe even with dots).
    dc_compact = re.sub(r"[\s.]+", "", cleaned)
    if dc_compact == "dc" and len(cleaned) <= 5:
        return True, True, False, has_zip

    # Reject any other dotted abbreviation (e.g. "P.A.", "Co.", "M.D.", "N.A.") as a state code.
    if "." in cleaned:
        return False, False, False, has_zip

    spaced = re.sub(r"\s+", " ", re.sub(r"[^\w\s]+", " ", cleaned)).strip()
    if spaced == "district of columbia":
        return True, True, True, has_zip
    if spaced in US_STATE_NAMES:
        return True, False, True, has_zip
    if spaced in US_STATE_ABBREVS:
        return True, False, False, has_zip
    return False, False, False, has_zip


def _looks_like_city(segment: str) -> bool:
    """Return True when a comma-delimited segment looks like a city name (not an org unit)."""
    cleaned = re.sub(r"[^\w\s.\-]+", " ", segment).strip()
    if not cleaned or any(ch.isdigit() for ch in cleaned):
        return False
    tokens = _tokenize_with_explicit_hyphens(cleaned)
    if not 1 <= len(tokens) <= 3:
        return False
    return not any(tok in _NON_CITY_WORDS for tok in tokens)


def _strip_trailing_place_name(folded_org: str) -> str:
    """Strip ONLY trailing US place names, never cutting at the first comma or stripping org acronyms.

    * Strips 2-part ``, <City>, <State/DC>[ <ZIP>]`` suffixes cleanly (e.g.
      ``American Enterprise Institute, Washington, DC``, ``Harvard Law School, Cambridge, Massachusetts``).
    * Strips unambiguous bare DC or ZIP-qualified trailing places (``, D.C.``, ``, District of Columbia``,
      ``, VA 22201``), while NEVER stripping bare 2-letter acronyms after a single comma such as
      ``OIG, VA``, ``OIG, DoD``, ``Smith Law, P.A.``, ``Smith Law, PA``, or ``Acme, Co.``.
    * Treats bare place-only strings (``Washington, DC``, ``New York, NY``, ``Philadelphia, Pennsylvania``)
      as empty/unmergeable.
    """
    text = folded_org.strip().rstrip(":;").strip()
    if "," not in text:
        return text

    parts = [part.strip() for part in text.split(",")]
    if len(parts) < 2:
        return text

    is_state, is_dc, is_full_name, has_zip = _is_us_state_token(parts[-1])
    if not is_state:
        return text

    # Case 1: "<Org>, ..., <City>, <State/DC>" (3+ comma segments) or bare "<City>, <State/DC>".
    if len(parts) >= 3 and _looks_like_city(parts[-2]):
        prefix = ", ".join(parts[:-2]).strip()
        prefix_toks = _tokenize_with_explicit_hyphens(prefix)
        if prefix_toks and prefix_toks[-1] not in _ORG_FRAGMENT_TAILS:
            return prefix
        return text

    if len(parts) == 2 and _looks_like_city(parts[0]):
        city_norm = " ".join(_tokenize_with_explicit_hyphens(parts[0]))
        if is_full_name or is_dc or has_zip or city_norm in _KNOWN_BARE_CITIES:
            # Bare place name only (e.g. "Washington, DC", "New York, NY", "Philadelphia, Pennsylvania").
            return ""
        return text

    # Case 2 (guarded): single trailing comma followed by unambiguous DC/District of Columbia
    # or a ZIP-qualified state address (NEVER bare 2-letter acronyms like "OIG, VA" or "Smith Law, PA").
    if is_dc or has_zip:
        prefix = ", ".join(parts[:-1]).strip()
        prefix_toks = _tokenize_with_explicit_hyphens(prefix)
        if prefix_toks and prefix_toks[-1] not in _ORG_FRAGMENT_TAILS:
            return prefix

    return text


def normalize_organization(raw: str | None) -> str:
    """Normalize an organization string without cutting at the first comma.

    Strips only trailing place names cleanly, folds accents, elides apostrophes, converts
    hyphens and punctuation to spaces, collapses whitespace, drops a leading ``the``, and
    returns ``""`` for empty or bare-title/private-citizen organizations.
    """
    folded = fold_text(raw)
    if not folded.strip():
        return ""
    stripped = _strip_trailing_place_name(folded)
    if not stripped:
        return ""
    tokens = _tokenize_with_explicit_hyphens(stripped, collapse_credentials=False)
    norm = " ".join(tokens)
    if norm.startswith("the "):
        norm = norm[4:].strip()
    if norm in NON_MERGEABLE_ORGS:
        return ""
    return norm


def check_first_name_guard(
    witness_first_name: str,
    lda_first_names: str | Sequence[str] | set[str],
    *,
    min_length: int = MIN_FIRST_NAME_LENGTH,
) -> tuple[bool, str]:
    """Require ``len(normalized_first_name) >= min_length`` on both CT witness and LDA lobbyist."""
    w_tok = witness_first_name.strip()
    l_set = (
        {lda_first_names.strip()} if isinstance(lda_first_names, str) and lda_first_names.strip() else
        set() if isinstance(lda_first_names, str) else
        {tok.strip() for tok in lda_first_names if tok and tok.strip()}
    )
    w_short = len(w_tok) < min_length
    l_short = (not l_set) or any(len(tok) < min_length for tok in l_set)
    if w_short and l_short:
        return False, "quarantine_both_initial_only"
    if w_short:
        return False, "quarantine_witness_initial_only"
    if l_short:
        return False, "quarantine_lda_initial_only"
    return True, "both_full"


def congress_year_window(congress: int) -> tuple[int, int]:
    """Return the inclusive 2-year calendar window ``(start_year, end_year)`` for a US Congress."""
    if isinstance(congress, bool) or not isinstance(congress, int) or congress < 1:
        raise ValueError(f"Congress number must be a positive integer, got {congress!r}")
    start_year = 1787 + 2 * congress
    return start_year, start_year + 1


def extract_hearing_congress(witness: Mapping[str, Any]) -> int | None:
    """Extract an authoritative US Congress number from CT witness/hearing metadata when present."""
    for key in ("hearing_congress", "congress"):
        raw = witness.get(key)
        if isinstance(raw, bool) or raw is None:
            continue
        if isinstance(raw, int):
            if 1 <= raw <= 200:
                return raw
            continue
        if isinstance(raw, str) and raw.strip().isdigit():
            val = int(raw.strip())
            if 1 <= val <= 200:
                return val

    package_id = str(witness.get("package_id") or "").strip()
    if package_id:
        match = _CHRG_CONGRESS_RE.match(package_id)
        if match is not None:
            val = int(match.group(1))
            if 1 <= val <= 200:
                return val
    return None


def compute_temporal_gap_years(
    hearing_year_window: tuple[int, int] | None,
    filing_years: Sequence[int],
) -> int | None:
    """Compute minimum calendar-year gap between a hearing year/window and LDA filing years.

    For a single-year hearing window ``(y, y)``, reduces identically to
    ``max(0, min(filing_years) - y, y - max(filing_years))``.
    For a 2-year Congress window ``(s, e)``, computes
    ``max(0, min(filing_years) - e, s - max(filing_years))``.
    """
    if hearing_year_window is None or not filing_years:
        return None
    win_start, win_end = hearing_year_window
    lda_min = min(filing_years)
    lda_max = max(filing_years)
    return max(0, lda_min - win_end, win_start - lda_max)


def is_eponymous_firm_match(
    surname_tokens: Sequence[str],
    org_key: str,
    *,
    matched_roles: Sequence[str] | set[str] | frozenset[str] = ("registrant",),
) -> bool:
    """Return True when ``org_key`` is an eponymous registrant firm bearing the person's surname."""
    if "registrant" not in matched_roles:
        return False
    s_toks = tuple(tok.strip().casefold() for tok in surname_tokens if tok and tok.strip())
    if not s_toks or sum(len(tok) for tok in s_toks) < 3:
        return False
    if len(s_toks) == 1 and s_toks[0] in _NON_EPONYMOUS_SURNAME_TOKENS:
        return False
    org_toks = tuple(tok for tok in org_key.split() if tok)
    if not org_toks or (set(org_toks) & _NON_EPONYMOUS_INSTITUTION_TOKENS):
        return False
    span = len(s_toks)
    return any(org_toks[idx:idx + span] == s_toks for idx in range(len(org_toks) - span + 1))


def evaluate_auto_publish_guardrails(
    *,
    witness_name: NormalizedName,
    lda_first_tokens: Sequence[str] | set[str],
    lda_surname_tokens: Sequence[tuple[str, ...]] | set[tuple[str, ...]],
    lda_has_multi_token_given: bool,
    org_key: str,
    matched_roles: Sequence[str] | set[str] | frozenset[str],
    middle_guard: str,
    suffix_guard: str,
    hearing_date: date | None,
    hearing_congress: int | None,
    filing_years: Sequence[int],
    max_gap_years: int = MAX_AUTO_PUBLISH_GAP_YEARS,
    min_first_name_length: int = MIN_FIRST_NAME_LENGTH,
) -> GuardrailEvaluation:
    """Apply the three blind-review precision guardrails to one matched witness-lobbyist pair.

    1. Reject initial-only given names (``len(first_name) < 2``) on either CT witness or LDA record.
    2. Cap temporal gap at ``<= max_gap_years`` (5 years) between hearing date and LDA filing years.
    3. For undated hearings, fall back to the 2-year Congress window when available and apply the
       same ``<= max_gap_years`` check; when completely unbounded, require corroboration via
       matching middle initial/name, matching generational suffix, or an eponymous registrant firm.
    """
    reasons: list[str] = []

    first_ok, first_guard = check_first_name_guard(
        witness_name.first_name,
        lda_first_tokens,
        min_length=min_first_name_length,
    )
    if not first_ok:
        reasons.append(QUARANTINE_INITIAL_ONLY_FIRST_NAME)

    if hearing_date is not None:
        temporal_bound_source = "hearing_date"
        hearing_year_window: tuple[int, int] | None = (hearing_date.year, hearing_date.year)
    elif hearing_congress is not None:
        temporal_bound_source = "congress_window"
        hearing_year_window = congress_year_window(hearing_congress)
    else:
        temporal_bound_source = "unbounded"
        hearing_year_window = None

    temporal_gap_years = compute_temporal_gap_years(hearing_year_window, filing_years)
    corroboration: list[str] = []

    if not filing_years:
        reasons.append(QUARANTINE_NO_LDA_DATES)
    elif hearing_year_window is not None:
        assert temporal_gap_years is not None
        if temporal_gap_years > max_gap_years:
            reasons.append(QUARANTINE_TEMPORAL_GAP_EXCEEDS_5Y)
    else:
        # Completely unbounded undated hearing: require explicit secondary corroboration.
        if middle_guard == "both_match" or (lda_has_multi_token_given and len(witness_name.tokens) >= 3):
            corroboration.append("middle_match")
        if suffix_guard == "both_match":
            corroboration.append("suffix_match")
        surname_candidates: list[tuple[str, ...]] = [
            *sorted(lda_surname_tokens),
            *([] if not witness_name.surname_tokens else [witness_name.surname_tokens]),
        ]
        if any(
            is_eponymous_firm_match(stoks, org_key, matched_roles=matched_roles)
            for stoks in surname_candidates
        ):
            corroboration.append("eponymous_firm")
        if not corroboration:
            reasons.append(QUARANTINE_UNDATED_UNCORROBORATED)

    disposition = DISPOSITION_MANUAL_REVIEW_QUARANTINE if reasons else DISPOSITION_QUALIFIED
    return GuardrailEvaluation(
        disposition=disposition,
        quarantine_reasons=tuple(reasons),
        first_name_guard=first_guard,
        hearing_congress=hearing_congress,
        hearing_year_window=hearing_year_window,
        temporal_bound_source=temporal_bound_source,
        temporal_gap_years=temporal_gap_years,
        undated_corroboration=tuple(corroboration),
    )


def is_auto_publish_qualified(candidate: Mapping[str, Any]) -> bool:
    """Return True only when a candidate carries an explicit qualified auto-publish disposition."""
    return (
        candidate.get("auto_publish_disposition") == DISPOSITION_QUALIFIED
        and not candidate.get("quarantine_reasons")
        and not candidate.get("is_planted_control")
    )


def require_auto_publish_qualified(candidate: Mapping[str, Any]) -> None:
    """Refuse quarantined or non-qualified candidates from auto-publish pathways."""
    if is_auto_publish_qualified(candidate):
        return
    cid = candidate.get("candidate_id", "<unknown>")
    disposition = candidate.get("auto_publish_disposition", "unset")
    reasons = candidate.get("quarantine_reasons") or []
    raise ValueError(
        f"Candidate {cid!r} refused for auto-publish (disposition={disposition!r}, reasons={reasons!r}); "
        "route to manual review via identity_review.py"
    )


def check_middle_initial_guard(left_mid: str, right_mid: str | Sequence[str] | set[str]) -> tuple[bool, str]:
    """Block matches where stated middle initials conflict or compete across observed values."""
    right_set = (
        {right_mid[0]} if isinstance(right_mid, str) and right_mid else
        set() if isinstance(right_mid, str) else
        {m[0] for m in right_mid if m}
    )
    if not left_mid and not right_set:
        return True, "both_unstated"
    if len(right_set) > 1:
        # Competing stated middle initials on the external record never merge blindly
        # (even if the witness omits or shares only one of the competing initials).
        return False, f"blocked_competing_right:{','.join(sorted(right_set))}"
    single_right = next(iter(right_set), "")
    if not left_mid or not single_right:
        return True, "one_side_unstated"
    if left_mid[0] == single_right:
        return True, "both_match"
    return False, f"blocked_mismatch:{left_mid}!={single_right}"


def check_suffix_guard(left_suf: str, right_suf: str | Sequence[str] | set[str]) -> tuple[bool, str]:
    """Block matches where stated generational suffixes conflict or compete across observed values."""
    right_set = (
        {right_suf} if isinstance(right_suf, str) and right_suf else
        set() if isinstance(right_suf, str) else
        {s for s in right_suf if s}
    )
    if not left_suf and not right_set:
        return True, "both_unstated"
    if len(right_set) > 1:
        return False, f"blocked_competing_right:{','.join(sorted(right_set))}"
    single_right = next(iter(right_set), "")
    if not left_suf or not single_right:
        return True, "one_side_unstated"
    if left_suf == single_right:
        return True, "both_match"
    return False, f"blocked_mismatch:{left_suf}!={single_right}"


def lda_period_interval(filing_year: int, filing_period: str | None) -> tuple[date, date]:
    """Return inclusive ``(start_date, end_date)`` for a Senate LDA ``(filing_year, filing_period)``."""
    bounds = LDA_FILING_PERIOD_BOUNDS.get((filing_period or "").strip().lower())
    if bounds is None:
        return date(filing_year, 1, 1), date(filing_year, 12, 31)
    (sm, sd), (em, ed) = bounds
    return date(filing_year, sm, sd), date(filing_year, em, ed)


def compute_date_overlap(
    hearing_date: date | None,
    filing_periods: Sequence[tuple[int, str | None]],
) -> DateOverlap:
    """Score temporal overlap between a CT hearing date and a lobbyist's matching LDA filings."""
    intervals = [lda_period_interval(year, period) for year, period in filing_periods if year is not None]
    if not intervals:
        return DateOverlap("no_lda_dates", 0.0, None, None, None)
    min_date = min(start for start, _ in intervals)
    max_date = max(end for _, end in intervals)
    if hearing_date is None:
        return DateOverlap("undated", 0.0, None, min_date.isoformat(), max_date.isoformat())

    gaps: list[int] = []
    exact_hit = False
    years = {year for year, _ in filing_periods if year is not None}
    for start, end in intervals:
        if start <= hearing_date <= end:
            exact_hit = True
            gaps.append(0)
        elif hearing_date < start:
            gaps.append((start - hearing_date).days)
        else:
            gaps.append((hearing_date - end).days)
    min_gap = min(gaps)

    if exact_hit:
        status, score = "exact_period_overlap", 1.0
    elif hearing_date.year in years:
        status, score = "same_year_overlap", 0.9
    elif min_date <= hearing_date <= max_date:
        status, score = "span_overlap", 0.85
    elif min_gap <= 365:
        status, score = "adjacent_1y", 0.7
    elif min_gap <= 1095:
        status, score = "near_3y", 0.4
    else:
        status, score = "distant", 0.1

    return DateOverlap(
        status=status,
        score=score,
        min_abs_days_gap=min_gap,
        lda_min_date=min_date.isoformat(),
        lda_max_date=max_date.isoformat(),
    )


def _format_lda_name(record: Mapping[str, Any]) -> str:
    parts = [
        str(record.get(col) or "").strip()
        for col in ("prefix", "first_name", "middle_name", "last_name", "suffix")
    ]
    return " ".join(part for part in parts if part)


def _format_body_sha256(raw_sha: Any) -> str:
    if isinstance(raw_sha, bytes | bytearray | memoryview):
        hex_digest = bytes(raw_sha).hex()
    elif isinstance(raw_sha, str):
        stripped = raw_sha.strip()
        hex_digest = stripped.removeprefix("sha256:").lower()
    else:
        raise ValueError("Witness record_sha must be 32 raw bytes or a 64-hex string")
    if len(hex_digest) != 64 or not re.fullmatch(r"[0-9a-f]{64}", hex_digest):
        raise ValueError(f"Invalid SHA-256 record digest: {raw_sha!r}")
    return f"sha256:{hex_digest}"


def _coerce_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, date):
        return value
    if isinstance(value, str) and value.strip():
        return date.fromisoformat(value.strip()[:10])
    return None


def partition_lda_witness_candidates(
    witnesses: Iterable[Mapping[str, Any]],
    lda_rows: Iterable[Mapping[str, Any]],
    *,
    ct_release_id: str | None = None,
    lobbying_generation_digest: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, int]]:
    """Match CT witness appearances against LDA lobbyist filings and partition by precision guardrails.

    Joins on exact normalized name + full normalized organization (matching either the
    lobbyist's ``registrant_name`` or ``client_name``), blocking differing generational
    suffixes and differing middle initials, computes content-only ``candidate_digest``
    plus date-overlap scores, and partitions matched pairs into:

    1. ``qualified``: pairs clearing all three blind-review precision guardrails
       (``auto_publish_disposition == "qualified"``).
    2. ``quarantined``: pairs failing one or more precision guardrails, retained with
       explicit ``auto_publish_disposition == "manual_review_quarantine"`` and machine-readable
       ``quarantine_reasons`` for manual review via ``identity_review.py``.
    """
    stats: Counter[str] = Counter()

    # Index LDA lobbyist-org records by (name_key, org_key).
    # Structure: (name_key, org_key) -> lobbyist_id -> aggregated lobbyist evidence.
    lda_index: dict[tuple[str, str], dict[str, _LobbyistBucket]] = defaultdict(dict)
    for row in lda_rows:
        stats["lda_rows_scanned"] += 1
        lobbyist_id = str(row.get("lobbyist_id") or "").strip()
        if not lobbyist_id:
            stats["lda_skipped_no_id"] += 1
            continue
        norm_name = normalize_lda_lobbyist_name(
            first_name=row.get("first_name"),
            middle_name=row.get("middle_name"),
            last_name=row.get("last_name"),
            suffix=row.get("suffix"),
            prefix=row.get("prefix"),
        )
        if not norm_name.name_key:
            stats["lda_skipped_no_name"] += 1
            continue

        year_raw = row.get("filing_year")
        filing_year = int(year_raw) if year_raw is not None else None
        filing_period = str(row.get("filing_period") or "").strip() or None
        filing_uuid = str(row.get("filing_uuid") or "").strip()
        sample_uuids_raw = row.get("sample_filing_uuids")
        filing_count_raw = row.get("filing_count")
        stated_lda_name = _format_lda_name(row)
        covered_position = str(row.get("covered_position") or "").strip() or None

        org_roles: list[tuple[tuple[str, ...], str, str]] = []
        reg_raw = str(row.get("registrant_name") or "").strip()
        reg_key = normalize_organization(reg_raw)
        cli_raw = str(row.get("client_name") or "").strip()
        cli_key = normalize_organization(cli_raw)
        if reg_key and cli_key and reg_key == cli_key:
            org_roles.append((("client", "registrant"), reg_raw, reg_key))
        else:
            if reg_key:
                org_roles.append((("registrant",), reg_raw, reg_key))
            if cli_key:
                org_roles.append((("client",), cli_raw, cli_key))

        if not org_roles:
            stats["lda_skipped_no_org"] += 1
            continue

        for role_kinds, org_raw, org_key in org_roles:
            bucket = lda_index[(norm_name.name_key, org_key)].get(lobbyist_id)
            if bucket is None:
                bucket = _LobbyistBucket(
                    lobbyist_id=lobbyist_id,
                    name_key=norm_name.name_key,
                    org_key=org_key,
                    first_tokens=set(),
                    surname_tokens=set(),
                    has_multi_token_given=False,
                    middle_initials=set(),
                    suffixes=set(),
                    stated_names=Counter(),
                    matched_orgs=Counter(),
                    matched_roles=set(),
                    filing_periods=set(),
                    filing_uuids=set(),
                    extra_filing_count=0,
                    covered_positions=Counter(),
                )
                lda_index[(norm_name.name_key, org_key)][lobbyist_id] = bucket
            if norm_name.first_name:
                bucket.first_tokens.add(norm_name.first_name)
            if norm_name.surname_tokens:
                bucket.surname_tokens.add(norm_name.surname_tokens)
            if len(norm_name.given_tokens) >= 2:
                bucket.has_multi_token_given = True
            if norm_name.middle_initial:
                bucket.middle_initials.add(norm_name.middle_initial)
            if norm_name.suffix:
                bucket.suffixes.add(norm_name.suffix)
            if stated_lda_name:
                bucket.stated_names[stated_lda_name] += 1
            bucket.matched_orgs[org_raw] += 1
            bucket.matched_roles.update(role_kinds)
            if filing_year is not None:
                bucket.filing_periods.add((filing_year, filing_period))
            if filing_uuid:
                bucket.filing_uuids.add(filing_uuid)
            if isinstance(sample_uuids_raw, list | tuple):
                for u in sample_uuids_raw:
                    if isinstance(u, str) and u.strip():
                        bucket.filing_uuids.add(u.strip())
            if filing_count_raw is not None:
                bucket.extra_filing_count += int(filing_count_raw)
            if covered_position:
                bucket.covered_positions[covered_position] += 1

    qualified: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for w in witnesses:
        stats["witnesses_scanned"] += 1
        if w.get("superseded_by") is not None:
            stats["witnesses_skipped_superseded"] += 1
            continue
        if w.get("bioguide_id") or w.get("matched_bioguide_id"):
            stats["witnesses_skipped_member"] += 1
            continue
        witness_type = str(w.get("witness_type") or "").strip()
        if witness_type in EXCLUDED_WITNESS_TYPES:
            stats["witnesses_skipped_excluded_type"] += 1
            continue

        witness_key = str(w.get("witness_key") or "").strip()
        stated_name = str(w.get("name") or "").strip()
        stated_org = str(w.get("organization") or "").strip()
        if not witness_key or not stated_name or not stated_org:
            stats["witnesses_skipped_missing_fields"] += 1
            continue

        w_name = normalize_person_name(stated_name)
        w_org = normalize_organization(stated_org)
        if not w_name.name_key or not w_org:
            stats["witnesses_skipped_unmergeable"] += 1
            continue

        matches_by_lobbyist = lda_index.get((w_name.name_key, w_org))
        if not matches_by_lobbyist:
            continue

        body_sha256 = _format_body_sha256(w.get("record_sha") or w.get("body_sha256"))
        page_or_offset = str(w.get("source_locator") or w.get("page_or_offset") or "").strip()
        if not page_or_offset:
            stats["witnesses_skipped_missing_locator"] += 1
            continue
        hearing_date = _coerce_date(w.get("hearing_date") or w.get("meeting_date"))
        hearing_congress = extract_hearing_congress(w)

        for lobbyist_id in sorted(matches_by_lobbyist):
            lob = matches_by_lobbyist[lobbyist_id]
            # Compare against the full observed sets of middle initials and suffixes
            # (never collapsing multi-value conflicts into "").
            l_mids = sorted(lob.middle_initials)
            l_sufs = sorted(lob.suffixes)

            mid_ok, mid_guard = check_middle_initial_guard(w_name.middle_initial, l_mids)
            if not mid_ok:
                stats["blocked_middle_initial"] += 1
                continue
            suf_ok, suf_guard = check_suffix_guard(w_name.suffix, l_sufs)
            if not suf_ok:
                stats["blocked_suffix"] += 1
                continue

            l_mid = ",".join(l_mids)
            l_suf = ",".join(l_sufs)

            external_native_id = f"lda_lobbyist:{lobbyist_id}"
            candidate_id = f"lda_witness:{witness_key}:{external_native_id}"
            if candidate_id in seen_ids:
                continue
            seen_ids.add(candidate_id)

            lda_stated_name = lob.stated_names.most_common(1)[0][0]
            lda_matched_org = lob.matched_orgs.most_common(1)[0][0]
            lda_matched_role = "+".join(sorted(lob.matched_roles))
            filing_periods = sorted(lob.filing_periods, key=lambda item: (item[0], item[1] or ""))
            filing_years = sorted({y for y, _ in filing_periods})
            sample_uuids = sorted(lob.filing_uuids)[:5]
            filing_count = max(len(lob.filing_uuids), lob.extra_filing_count)
            covered_pos = lob.covered_positions.most_common(1)[0][0] if lob.covered_positions else None

            overlap = compute_date_overlap(hearing_date, filing_periods)
            guardrail = evaluate_auto_publish_guardrails(
                witness_name=w_name,
                lda_first_tokens=lob.first_tokens,
                lda_surname_tokens=lob.surname_tokens,
                lda_has_multi_token_given=lob.has_multi_token_given,
                org_key=w_org,
                matched_roles=lob.matched_roles,
                middle_guard=mid_guard,
                suffix_guard=suf_guard,
                hearing_date=hearing_date,
                hearing_congress=hearing_congress,
                filing_years=filing_years,
            )
            # Restrict quoted_span strictly to the immutable hearing-side quote anchored to
            # (body_sha256, page_or_offset); mutable LDA aggregates (filing_count, year_span,
            # most-common strings) and guardrail diagnostics stay strictly outside candidate_digest.
            quoted_span = f"CT witness '{stated_name}' ({stated_org}) at {page_or_offset}"

            candidate: dict[str, Any] = {
                "rule_version": PERSON_RULE,
                "candidate_id": candidate_id,
                "subject_kind": "ct_witness_appearance",
                "witness_key": witness_key,
                "relation": "same_person",
                "external_native_id": external_native_id,
                # Exact 7 content fields hashed into candidate_digest:
                "stated_name": stated_name,
                "stated_org": stated_org,
                "body_sha256": body_sha256,
                "page_or_offset": page_or_offset,
                "quoted_span": quoted_span,
                # Provenance & matching diagnostics (STRICTLY outside candidate_digest):
                "release_id": ct_release_id,
                "source_generation_digest": lobbying_generation_digest,
                "name_key": w_name.name_key,
                "org_key": w_org,
                "witness_middle_initial": w_name.middle_initial,
                "witness_suffix": w_name.suffix,
                "witness_position": str(w.get("position") or "").strip() or None,
                "source": str(w.get("source") or "").strip() or None,
                "event_id": int(w["event_id"]) if w.get("event_id") is not None else None,
                "package_id": str(w.get("package_id") or "").strip() or None,
                "hearing_date": hearing_date.isoformat() if hearing_date else None,
                "hearing_congress": guardrail.hearing_congress,
                "hearing_year_window": list(guardrail.hearing_year_window) if guardrail.hearing_year_window else None,
                "temporal_bound_source": guardrail.temporal_bound_source,
                "temporal_gap_years": guardrail.temporal_gap_years,
                "undated_corroboration": list(guardrail.undated_corroboration),
                "first_name_guard": guardrail.first_name_guard,
                "auto_publish_disposition": guardrail.disposition,
                "quarantine_reasons": list(guardrail.quarantine_reasons),
                "lda_stated_name": lda_stated_name,
                "lda_middle_initial": l_mid,
                "lda_suffix": l_suf,
                "lda_matched_org": lda_matched_org,
                "lda_matched_role": lda_matched_role,
                "lda_filing_years": filing_years,
                "lda_filing_count": filing_count,
                "sample_filing_uuids": sample_uuids,
                "lda_covered_position": covered_pos,
                "middle_guard": mid_guard,
                "suffix_guard": suf_guard,
                "date_overlap_status": overlap.status,
                "date_overlap_score": overlap.score,
                "min_abs_days_gap": overlap.min_abs_days_gap,
                "lda_min_date": overlap.lda_min_date,
                "lda_max_date": overlap.lda_max_date,
            }
            candidate["content_digest"] = person_candidate_digest(candidate)
            stats["matched_before_guardrails"] += 1
            if guardrail.qualified:
                qualified.append(candidate)
                stats["candidates_emitted"] += 1
                if guardrail.temporal_bound_source == "congress_window":
                    stats["qualified_undated_congress_bounded"] += 1
                elif guardrail.temporal_bound_source == "unbounded":
                    stats["qualified_undated_corroborated"] += 1
            else:
                quarantined.append(candidate)
                stats["quarantined_total"] += 1
                if len(guardrail.quarantine_reasons) > 1:
                    stats["quarantined_multiple_reasons"] += 1
                for reason in guardrail.quarantine_reasons:
                    stats[f"quarantined_{reason}"] += 1

    def _sort_key(c: Mapping[str, Any]) -> tuple[str, str, str, str]:
        return (c["name_key"], c["org_key"], c["witness_key"], c["external_native_id"])

    qualified.sort(key=_sort_key)
    quarantined.sort(key=_sort_key)
    return qualified, quarantined, dict(stats)


def match_lda_witness_candidates(
    witnesses: Iterable[Mapping[str, Any]],
    lda_rows: Iterable[Mapping[str, Any]],
    *,
    ct_release_id: str | None = None,
    lobbying_generation_digest: str | None = None,
    quarantined_out: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Deterministically match CT witness appearances against LDA lobbyist filings.

    Returns auto-publish-qualified candidates plus matching/quarantine statistics. Pairs
    failing the blind-review precision guardrails are excluded from the returned list and
    optionally written into ``quarantined_out`` with explicit ``manual_review_quarantine``
    disposition for manual adjudication via ``identity_review.py``.
    """
    qualified, quarantined, stats = partition_lda_witness_candidates(
        witnesses,
        lda_rows,
        ct_release_id=ct_release_id,
        lobbying_generation_digest=lobbying_generation_digest,
    )
    if quarantined_out is not None:
        quarantined_out.extend(quarantined)
    return qualified, stats


def build_planted_wrong_controls(
    candidates: Sequence[Mapping[str, Any]],
    *,
    seed: int = 20261127,
    count: int = 2,
) -> list[dict[str, Any]]:
    """Construct auditable planted-wrong negative-control pairs from real witness/LDA records.

    Guarantees at least one clearly tracked wrong pair (mismatched person/organization
    drawn from distinct real witnesses and real LDA lobbyists) so the owner can audit
    precision-read vigilance before approving the matching rule.
    """
    if count < 1 or len(candidates) < 2:
        return []
    rng = random.Random(seed ^ 0x5A5A5A5A)
    by_name: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for item in candidates:
        by_name[item["name_key"]].append(item)
    distinct_names = sorted(by_name)
    if len(distinct_names) < 2:
        return []

    picked_names = rng.sample(distinct_names, min(len(distinct_names), count * 2))
    controls: list[dict[str, Any]] = []
    for idx in range(count):
        left_name = picked_names[(idx * 2) % len(picked_names)]
        right_name = picked_names[(idx * 2 + 1) % len(picked_names)]
        if left_name == right_name:
            continue
        w_src = by_name[left_name][0]
        l_src = by_name[right_name][0]
        if w_src["org_key"] == l_src["org_key"]:
            continue

        control_id = f"planted_control_{idx + 1}:{w_src['witness_key']}:{l_src['external_native_id']}"
        quoted_span = (
            f"[PLANTED NEGATIVE CONTROL #{idx + 1}] "
            f"CT witness '{w_src['stated_name']}' ({w_src['stated_org']}) at {w_src['page_or_offset']}"
        )
        control: dict[str, Any] = {
            "rule_version": PERSON_RULE,
            "candidate_id": control_id,
            "subject_kind": "ct_witness_appearance",
            "witness_key": w_src["witness_key"],
            "relation": "same_person",
            "external_native_id": l_src["external_native_id"],
            "stated_name": w_src["stated_name"],
            "stated_org": w_src["stated_org"],
            "body_sha256": w_src["body_sha256"],
            "page_or_offset": w_src["page_or_offset"],
            "quoted_span": quoted_span,
            "release_id": w_src.get("release_id"),
            "source_generation_digest": w_src.get("source_generation_digest"),
            "name_key": w_src["name_key"],
            "org_key": w_src["org_key"],
            "witness_middle_initial": w_src.get("witness_middle_initial", ""),
            "witness_suffix": w_src.get("witness_suffix", ""),
            "witness_position": w_src.get("witness_position"),
            "source": w_src.get("source"),
            "event_id": w_src.get("event_id"),
            "package_id": w_src.get("package_id"),
            "hearing_date": w_src.get("hearing_date"),
            "hearing_congress": w_src.get("hearing_congress"),
            "hearing_year_window": w_src.get("hearing_year_window"),
            "temporal_bound_source": "planted_control",
            "temporal_gap_years": None,
            "undated_corroboration": [],
            "first_name_guard": "planted_control",
            "auto_publish_disposition": "planted_control",
            "quarantine_reasons": [],
            "lda_stated_name": l_src["lda_stated_name"],
            "lda_middle_initial": l_src.get("lda_middle_initial", ""),
            "lda_suffix": l_src.get("lda_suffix", ""),
            "lda_matched_org": l_src["lda_matched_org"],
            "lda_matched_role": l_src["lda_matched_role"],
            "lda_filing_years": l_src.get("lda_filing_years", []),
            "lda_filing_count": l_src.get("lda_filing_count", 0),
            "sample_filing_uuids": l_src.get("sample_filing_uuids", []),
            "lda_covered_position": l_src.get("lda_covered_position"),
            "middle_guard": "planted_control",
            "suffix_guard": "planted_control",
            "date_overlap_status": "planted_mismatch",
            "date_overlap_score": 0.0,
            "min_abs_days_gap": None,
            "lda_min_date": l_src.get("lda_min_date"),
            "lda_max_date": l_src.get("lda_max_date"),
            "is_planted_control": True,
            "planted_control_kind": "unrelated_person_and_org",
            "expected_owner_answer": "different_person",
        }
        control["content_digest"] = person_candidate_digest(control)
        controls.append(control)
    return controls


def build_precision_read_batch(
    candidates: Sequence[Mapping[str, Any]],
    *,
    seed: int = 20261127,
    total_pairs: int = 50,
    planted_wrong_count: int = 2,
    ct_release_id: str | None = None,
    lobbying_generation_digest: str | None = None,
    stats: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Build a reproducible seeded precision-read batch (default 50 pairs incl. planted controls).

    Samples at most one appearance per normalized person name so the 50-pair audit measures
    precision across independent individuals rather than repeat appearances of one lobbyist,
    and deterministically interleaves the clearly tracked planted negative control(s).
    """
    if planted_wrong_count < 1:
        raise ValueError("Precision-read batch requires at least 1 planted wrong negative control")
    if total_pairs <= planted_wrong_count:
        raise ValueError("total_pairs must exceed planted_wrong_count")

    rng = random.Random(seed)
    # Fail closed if any manual-review quarantined pair was passed into the auto-publish batch.
    for item in candidates:
        if item.get("auto_publish_disposition") == DISPOSITION_MANUAL_REVIEW_QUARANTINE:
            require_auto_publish_qualified(item)

    # Group real candidates by normalized name_key so each sampled real pair tests a distinct person.
    by_name: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in candidates:
        by_name[item["name_key"]].append({**dict(item), "is_planted_control": False})

    # Choose one deterministic representative appearance per person (preferring dated, then Congress-bounded).
    representatives: list[dict[str, Any]] = []
    for name_key in sorted(by_name):
        group = sorted(
            by_name[name_key],
            key=lambda c: (
                0 if c.get("hearing_date") else (1 if c.get("hearing_congress") is not None else 2),
                -float(c.get("date_overlap_score") or 0.0),
                c["witness_key"],
                c["external_native_id"],
            ),
        )
        representatives.append(group[0])

    real_target = min(total_pairs - planted_wrong_count, len(representatives))
    sampled_real = rng.sample(representatives, real_target)

    # Ensure planted controls do not collide with sampled_real witness_keys where possible.
    used_witnesses = {c["witness_key"] for c in sampled_real}
    pool_for_controls = [c for c in representatives if c["witness_key"] not in used_witnesses]
    if len(pool_for_controls) < planted_wrong_count * 2:
        pool_for_controls = representatives
    planted = build_planted_wrong_controls(pool_for_controls, seed=seed, count=planted_wrong_count)

    combined = [*sampled_real, *planted]
    rng.shuffle(combined)

    overlap_counts = Counter(c.get("date_overlap_status") or "unknown" for c in candidates)
    sample_overlap_counts = Counter(c.get("date_overlap_status") or "unknown" for c in sampled_real)
    stats_map = stats or {}
    summary = {
        "population_appearances": len(candidates),
        "population_distinct_names": len({c["name_key"] for c in candidates}),
        "population_distinct_witness_keys": len({c["witness_key"] for c in candidates}),
        "population_distinct_lobbyists": len({c["external_native_id"] for c in candidates}),
        "population_matched_before_guardrails": stats_map.get("matched_before_guardrails", len(candidates)),
        "population_blocked_middle_initial": stats_map.get("blocked_middle_initial", 0),
        "population_blocked_suffix": stats_map.get("blocked_suffix", 0),
        "population_quarantined_total": stats_map.get("quarantined_total", 0),
        "population_quarantined_initial_only_first_name": stats_map.get(
            f"quarantined_{QUARANTINE_INITIAL_ONLY_FIRST_NAME}", 0
        ),
        "population_quarantined_temporal_gap_exceeds_5y": stats_map.get(
            f"quarantined_{QUARANTINE_TEMPORAL_GAP_EXCEEDS_5Y}", 0
        ),
        "population_quarantined_undated_uncorroborated": stats_map.get(
            f"quarantined_{QUARANTINE_UNDATED_UNCORROBORATED}", 0
        ),
        "population_quarantined_no_lda_dates": stats_map.get(f"quarantined_{QUARANTINE_NO_LDA_DATES}", 0),
        "population_quarantined_multiple_reasons": stats_map.get("quarantined_multiple_reasons", 0),
        "population_qualified_undated_congress_bounded": stats_map.get("qualified_undated_congress_bounded", 0),
        "population_qualified_undated_corroborated": stats_map.get("qualified_undated_corroborated", 0),
        "sample_total_pairs": len(combined),
        "sample_real_pairs": len(sampled_real),
        "sample_planted_wrong_controls": len(planted),
        **{f"population_overlap_{k}": v for k, v in sorted(overlap_counts.items())},
        **{f"sample_overlap_{k}": v for k, v in sorted(sample_overlap_counts.items())},
    }

    return {
        "metadata": {
            "title": "ss-39zl: Seeded 50-Pair LDA Lobbyist <-> CT Witness Precision Read (Owner Approval Gate)",
            "rule_version": PERSON_RULE,
            "publication_status": "awaiting-owner-approval",
            "seed": seed,
            "ct_release_id": ct_release_id,
            "lobbying_generation_digest": lobbying_generation_digest,
            "population_appearances": summary["population_appearances"],
            "population_distinct_names": summary["population_distinct_names"],
            "population_distinct_lobbyists": summary["population_distinct_lobbyists"],
            "real_pair_count": len(sampled_real),
            "planted_control_count": len(planted),
            "summary": summary,
        },
        "items": combined,
    }


_SQL_SKIP_FIRST_TOKENS = ", ".join(
    f"'{tok}'" for tok in sorted(HONORIFICS_AND_CREDENTIALS | LEADING_TITLES | SUFFIXES)
)
_SQL_SKIP_LAST_TOKENS = ", ".join(
    f"'{tok}'" for tok in sorted(HONORIFICS_AND_CREDENTIALS | SUFFIXES)
)


def _sql_fold_name_expr(column: str) -> str:
    """SQL expression matching ``fold_text`` + parenthetical/dotted-credential/apostrophe handling."""
    return (
        f"regexp_replace("
        f"replace(replace(replace(replace(replace(replace(replace(replace("
        f"replace(replace(replace("
        f"strip_accents(lower(regexp_replace(coalesce({column}, ''), '\\([^)]*\\)', ' ', 'g'))),"
        f"'ß', 'ss'), 'æ', 'ae'), 'œ', 'oe'), 'þ', 'th'), 'ø', 'o'), 'ł', 'l'), 'đ', 'd'), 'ð', 'd'),"
        f"'''', ''), '’', ''), '`', ''),"
        f"'[^a-z0-9]+', ' ', 'g')"
    )


def _sql_collapse_dotted_creds(column: str) -> str:
    """Strip dots inside known credentials (``Ph.D.``, ``M.D.``, ``J.D.``, etc.) before tokenization."""
    return (
        f"regexp_replace(coalesce({column}, ''), "
        f"'(?i)\\b(ph\\.d|m\\.d|j\\.d|m\\.p\\.h|m\\.b\\.a|d\\.v\\.m|c\\.p\\.a|ed\\.d|d\\.d\\.s|"
        f"m\\.p\\.a|m\\.p\\.p|m\\.s\\.w|r\\.n|u\\.s\\.a\\.f|u\\.s\\.m\\.c|u\\.s\\.c\\.g|u\\.s\\.s\\.f|u\\.s\\.a|u\\.s\\.n)\\.?', "
        f"' ', 'g')"
    )


def query_prefiltered_lda_rows(
    con: duckdb.DuckDBPyConnection,
    *,
    lobbyists_source: str,
    filings_source: str,
    witness_name_pairs: Sequence[tuple[str, str]],
) -> list[dict[str, Any]]:
    """Pre-filter LDA lobbyist filings in DuckDB aligned with ``normalize_lda_lobbyist_name``.

    Handles parentheticals, honorifics/leading titles, dotted credentials, post-comma
    clauses in ``last_name``, apostrophes, hyphens, accents, and non-decomposing Latin
    transliterations (``ß``, ``ø``, ``ł``, ``æ``, ``œ``) so the SQL pre-filter never drops
    rows that Python normalization accepts.
    """
    con.execute("CREATE OR REPLACE TEMP TABLE witness_name_pairs(first_tok VARCHAR, last_tok VARCHAR)")
    if witness_name_pairs:
        con.executemany(
            "INSERT INTO witness_name_pairs VALUES (?, ?)",
            sorted(set(witness_name_pairs)),
        )

    first_folded = _sql_fold_name_expr(_sql_collapse_dotted_creds("l.first_name"))
    last_before_comma = f"split_part({_sql_collapse_dotted_creds('l.last_name')}, ',', 1)"
    last_folded = _sql_fold_name_expr(last_before_comma)

    rows = con.execute(
        f"""
        WITH filtered_lobbyists AS (
            SELECT
                l.filing_uuid,
                l.lobbyist_id,
                l.prefix,
                l.first_name,
                l.middle_name,
                l.last_name,
                l.suffix,
                l.covered_position
            FROM {lobbyists_source} l
            JOIN witness_name_pairs wp
              ON wp.first_tok = list_extract(
                  list_filter(
                      string_split(trim({first_folded}), ' '),
                      x -> x <> '' AND NOT regexp_full_match(x, '^[0-9]+$') AND x NOT IN ({_SQL_SKIP_FIRST_TOKENS})
                  ),
                  1
              )
             AND wp.last_tok = list_extract(
                  list_filter(
                      string_split(trim({last_folded}), ' '),
                      x -> x <> '' AND NOT regexp_full_match(x, '^[0-9]+$') AND x NOT IN ({_SQL_SKIP_LAST_TOKENS})
                  ),
                  -1
              )
            WHERE l.lobbyist_id IS NOT NULL
              AND l.first_name IS NOT NULL
              AND l.last_name IS NOT NULL
        )
        SELECT
            fl.lobbyist_id,
            fl.prefix,
            fl.first_name,
            fl.middle_name,
            fl.last_name,
            fl.suffix,
            any_value(fl.covered_position) AS covered_position,
            f.filing_year,
            f.filing_period,
            f.registrant_name,
            f.client_name,
            count(DISTINCT fl.filing_uuid) AS filing_count,
            list_slice(list(DISTINCT fl.filing_uuid ORDER BY fl.filing_uuid), 1, 5) AS sample_filing_uuids
        FROM filtered_lobbyists fl
        JOIN {filings_source} f
          ON f.filing_uuid = fl.filing_uuid
        GROUP BY
            fl.lobbyist_id,
            fl.prefix,
            fl.first_name,
            fl.middle_name,
            fl.last_name,
            fl.suffix,
            f.filing_year,
            f.filing_period,
            f.registrant_name,
            f.client_name
        """
    ).fetchall()

    lda_cols = (
        "lobbyist_id", "prefix", "first_name", "middle_name", "last_name",
        "suffix", "covered_position", "filing_year", "filing_period", "registrant_name",
        "client_name", "filing_count", "sample_filing_uuids",
    )
    return [dict(zip(lda_cols, row, strict=True)) for row in rows]


def load_live_lda_witness_candidates(
    *,
    r2_base_url: str | None = None,
    archive_origin: str = archive_release.ORIGIN,
    ct_release_id: str | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Query live/bound CT witnesses and live R2 lobbying tables via DuckDB httpfs projection pushdown.

    Performs zero full-file downloads: DuckDB reads only the required columns over HTTPS with
    an explicit ``User-Agent`` header. First extracts normalized witness names, then pushes a
    SQL pre-filter aligned with ``normalize_lda_lobbyist_name`` into the 10.4M-row LDA lobbyist
    Parquet so only matching lobbyist filings transfer over the wire.
    """
    base_url = resolve_r2_base_url(r2_base_url or "https://data.spicygov.ai")
    release_id = ct_release_id or archive_release.load_pins()["bound"]
    ct_base = f"{archive_origin.rstrip('/')}/releases/{release_id}"

    pub = httpx.get(
        f"{base_url}/publication.v2.json",
        headers={"User-Agent": user_agent},
        timeout=30,
    )
    pub.raise_for_status()
    pub_index = pub.json()
    lf = pub_index["families"]["lobbying-filings"]
    lda_base = f"{base_url}/{lf['prefix']}"
    lobbying_digest = lf["artifactDigest"]

    con = duckdb.connect(config={"custom_user_agent": user_agent})
    try:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        witness_rows = con.execute(
            f"""
            WITH pkg_meta AS (
                SELECT
                    d.package_id,
                    min(coalesce(d.document_date, l.document_date)) AS pkg_date,
                    CASE
                        WHEN min(coalesce(d.congress, l.congress)) = max(coalesce(d.congress, l.congress))
                        THEN min(coalesce(d.congress, l.congress))
                    END AS pkg_congress
                FROM read_parquet('{ct_base}/detail.parquet', file_row_number=true) d
                JOIN read_parquet('{ct_base}/list.parquet', file_row_number=true) l
                  ON l.file_row_number = d.file_row_number
                WHERE d.package_id IS NOT NULL
                GROUP BY 1
            ),
            witness_list_meta AS (
                SELECT
                    wk AS witness_key,
                    CASE
                        WHEN date_diff('day', min(document_date), max(document_date)) <= 180
                        THEN min(document_date)
                    END AS list_date,
                    CASE
                        WHEN min(congress) = max(congress)
                        THEN min(congress)
                    END AS list_congress
                FROM (
                    SELECT
                        unnest(l.witness_keys) AS wk,
                        l.document_date,
                        l.congress
                    FROM read_parquet('{ct_base}/list.parquet') l
                    WHERE l.witness_keys IS NOT NULL AND len(l.witness_keys) > 0
                )
                GROUP BY 1
            )
            SELECT
                w.witness_key,
                w.source,
                w.record_sha,
                w.source_locator,
                w.event_id,
                w.package_id,
                w.name,
                w.position,
                w.organization,
                w.witness_type,
                w.bioguide_id,
                w.matched_bioguide_id,
                w.superseded_by,
                coalesce(m.meeting_date, pm.pkg_date, wlm.list_date) AS hearing_date,
                coalesce(m.congress, pm.pkg_congress, wlm.list_congress) AS hearing_congress
            FROM read_parquet('{ct_base}/witnesses.parquet') w
            LEFT JOIN read_parquet('{ct_base}/meetings.parquet') m ON m.event_id = w.event_id
            LEFT JOIN pkg_meta pm ON pm.package_id = w.package_id
            LEFT JOIN witness_list_meta wlm ON wlm.witness_key = w.witness_key
            WHERE w.superseded_by IS NULL
              AND w.name IS NOT NULL
              AND w.organization IS NOT NULL
              AND trim(w.organization) <> ''
              AND w.bioguide_id IS NULL
              AND w.matched_bioguide_id IS NULL
              AND coalesce(w.witness_type, '') NOT IN (
                  'statement_for_record', 'member_statement', 'record_material', 'member_appearance'
              )
            """
        ).fetchall()

        witness_cols = (
            "witness_key", "source", "record_sha", "source_locator", "event_id", "package_id",
            "name", "position", "organization", "witness_type", "bioguide_id",
            "matched_bioguide_id", "superseded_by", "hearing_date", "hearing_congress",
        )
        witness_dicts = [dict(zip(witness_cols, row, strict=True)) for row in witness_rows]

        # Collect candidate (first_token, last_token) pairs to selectively pre-filter
        # the 10.4M LDA lobbyist rows in DuckDB and aggregate per filing period before Python.
        witness_name_pairs: set[tuple[str, str]] = set()
        for w in witness_dicts:
            norm_w = normalize_person_name(w["name"])
            norm_o = normalize_organization(w["organization"])
            if norm_w.name_key and norm_o and len(norm_w.tokens) >= 2:
                witness_name_pairs.add((norm_w.tokens[0], norm_w.tokens[-1]))

        lda_dicts = query_prefiltered_lda_rows(
            con,
            lobbyists_source=f"read_parquet('{lda_base}/lobbying_activity_lobbyists.parquet')",
            filings_source=f"read_parquet('{lda_base}/lobbying_filings.parquet')",
            witness_name_pairs=sorted(witness_name_pairs),
        )
    finally:
        con.close()

    candidates, quarantined, stats = partition_lda_witness_candidates(
        witness_dicts,
        lda_dicts,
        ct_release_id=release_id,
        lobbying_generation_digest=lobbying_digest,
    )
    meta = {
        "ct_release_id": release_id,
        "lobbying_generation_digest": lobbying_digest,
        "stats": stats,
        "quarantined_count": len(quarantined),
        "quarantined": quarantined,
    }
    return candidates, meta


def main(argv: Sequence[str] | None = None) -> int:
    """CLI to generate or ``--check`` the seeded 50-pair LDA-witness precision read sheet."""
    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("--seed", type=int, default=20261127, help="Deterministic RNG seed")
    parser.add_argument("--total-pairs", type=int, default=50, help="Total pairs in the precision read sheet")
    parser.add_argument("--planted-wrong", type=int, default=2, help="Number of clearly tracked planted wrong controls")
    parser.add_argument("--json-out", type=Path, required=True, help="Companion precision-read JSON path")
    parser.add_argument("--md-out", type=Path, required=True, help="Rendered Markdown precision-read sheet path")
    parser.add_argument(
        "--quarantine-json-out",
        type=Path,
        default=None,
        help="Retired (ss-kpea): the 553 quarantined pairs live in spicyentities linked/review-queue",
    )
    parser.add_argument("--check", action="store_true", help="Verify existing Markdown sheet matches JSON companion")
    parser.add_argument("--r2-base-url", default="https://data.spicygov.ai", help="Public R2 data base URL")
    args = parser.parse_args(argv)

    if args.check:
        batch = json.loads(args.json_out.read_text(encoding="utf-8"))
        rendered = render_person_batch_sheet(batch)
        existing = args.md_out.read_text(encoding="utf-8")
        if existing != rendered:
            raise SystemExit("Precision-read Markdown sheet disagrees with JSON companion")
        print(json.dumps({"status": "ok", "checked": str(args.md_out), "items": len(batch["items"])}))
        return 0

    raise FrozenLogbookError(PERSON_LOGBOOK_FROZEN_MESSAGE)


if __name__ == "__main__":
    raise SystemExit(main())
