"""Read-only downstream House financial disclosure filer index join (``5 U.S.C. 13107`` safe).

Resolves public House Clerk filing index header records (``house_disclosure_filings``)
against Congressional member terms (``members`` + ``member_terms``), FEC House candidate
history (strictly ``FEC_SAFE_COLUMNS`` — zero residential PII), and the public
``spicyentities`` release (``entity_identifiers`` + ``person_crosswalk``) to produce a
read-only ``pyarrow.Table`` (DuckDB-queryable) mapping filings to canonical civic identities.

Statutory isolation boundary (``5 U.S.C. 13107`` / ``guard:no-financial-disclosure-edges``):
- ZERO ``house_disclosure*`` rows or edges are ever ingested into ``spicyentities``.
- ZERO financial asset or transaction columns (``house_disclosure_transactions``,
  ``asset_raw``, ``amount_*``, ``tx_type``, ``owner_raw``, ``action_raw``, ``details_raw``)
  are ever projected, read, or emitted.
- Operates strictly on the public filing index header (``HOUSE_FILINGS_SAFE_COLUMNS``).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any
import unicodedata
from urllib.parse import unquote, urljoin, urlsplit

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

#: Strict public filing index header allowlist (ZERO financial asset/transaction fields).
HOUSE_FILINGS_SAFE_COLUMNS: tuple[str, ...] = (
    "filing_id",
    "doc_id",
    "filing_type",
    "prefix",
    "first",
    "last",
    "suffix",
    "state_district",
    "index_year",
    "filing_date",
)

#: Forbidden financial disclosure asset/transaction columns (5 U.S.C. 13107 guard).
FORBIDDEN_DISCLOSURE_COLUMNS: frozenset[str] = frozenset(
    {
        "asset_raw",
        "amount_raw",
        "amount_min",
        "amount_max",
        "amount_lower_usd",
        "amount_upper_usd",
        "amount_status",
        "tx_type",
        "action_raw",
        "owner_raw",
        "details_raw",
        "transaction_id",
        "native_transaction_id",
        "transaction_date",
        "transaction_date_raw",
        "notification_date",
        "notification_date_raw",
        "capital_gains_read_status",
        "filing_status_raw",
        "transaction_count",
    }
)

#: Forbidden financial disclosure table names that must never be opened by this module.
FORBIDDEN_DISCLOSURE_TABLES: frozenset[str] = frozenset(
    {
        "house_disclosure_transactions",
        "house_disclosure_reports",
        "house_disclosure_pages",
    }
)

#: Strict 11-column non-PII allowlist for FEC candidate history (excludes street/city/state/zip).
FEC_SAFE_COLUMNS: tuple[str, ...] = (
    "candidate_id",
    "cycle",
    "name",
    "party",
    "election_year",
    "office_state",
    "office",
    "office_district",
    "incumbent_challenger_status",
    "status",
    "principal_committee_id",
)

#: Forbidden FEC candidate residential PII columns (never projected or read).
FORBIDDEN_FEC_PII_COLUMNS: frozenset[str] = frozenset(
    {"street_1", "street_2", "city", "state", "zip"}
)

#: Valid match status values for the output contract.
VALID_MATCH_STATUSES: frozenset[str] = frozenset(
    {"resolved_bioguide", "resolved_fec_candidate", "ambiguous", "nil"}
)

#: Default public endpoints for read-only manifest discovery.
DEFAULT_SPICYENTITIES_MANIFEST_URL = "https://data.spicygov.ai/spicyentities/publication.v1.json"
DEFAULT_DATA_MANIFEST_URL = "https://data.spicygov.ai/publication.v2.json"
DEFAULT_USER_AGENT = "spicy-regs-house-disclosure-filer-index/1.0"

#: Output PyArrow schema for the read-only filer index join.
OUTPUT_SCHEMA: pa.Schema = pa.schema(
    [
        ("filing_id", pa.string()),
        ("doc_id", pa.string()),
        ("filing_type", pa.string()),
        ("index_year", pa.int64()),
        ("filing_date", pa.date32()),
        ("state_district_norm", pa.string()),
        ("matched_person_id", pa.string()),
        ("matched_bioguide_id", pa.string()),
        ("matched_fec_candidate_id", pa.string()),
        ("match_status", pa.string()),
        ("match_method", pa.string()),
        ("spicyentities_release_id", pa.string()),
        ("spicyentities_lock_sha256", pa.string()),
    ]
)

#: Always at-large U.S. states and territories where district ``00`` and ``01`` denote the single seat.
AT_LARGE_JURISDICTIONS: frozenset[str] = frozenset(
    {"AK", "AS", "DC", "DE", "GU", "MP", "ND", "PR", "SD", "VI", "VT", "WY"}
)

#: Valid 2-letter U.S. state, federal district, and territory postal codes.
VALID_US_JURISDICTIONS: frozenset[str] = frozenset(
    {
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID", "IL", "IN",
        "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV",
        "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN",
        "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "AS", "DC", "GU", "MP", "PR", "VI",
    }
)

#: Clerk FIPS-10-4 to USPS jurisdiction remap (e.g., ``AQ00`` -> ``AS00`` for American Samoa).
_CLERK_JURISDICTION_REMAP: dict[str, str] = {"AQ": "AS"}


class StatutoryGuardError(ValueError):
    """Raised when a forbidden financial disclosure or FEC PII table/column is accessed."""


def _is_forbidden_disclosure_column(col: str) -> bool:
    low = col.strip().lower()
    return low in FORBIDDEN_DISCLOSURE_COLUMNS or low.startswith("amount_")


def assert_no_financial_disclosure_leakage(
    columns: Iterable[str],
    *,
    source_name: str | None = None,
) -> None:
    """Fail closed if any forbidden financial disclosure table or column is referenced."""
    if source_name:
        low_src = source_name.lower()
        for forbidden_tbl in FORBIDDEN_DISCLOSURE_TABLES:
            if forbidden_tbl in low_src:
                raise StatutoryGuardError(
                    f"5 U.S.C. 13107 guard: forbidden disclosure table {forbidden_tbl!r} in {source_name!r}"
                )
    bad = sorted(col for col in columns if _is_forbidden_disclosure_column(col))
    if bad:
        raise StatutoryGuardError(
            f"5 U.S.C. 13107 guard: forbidden financial disclosure columns detected: {bad}"
        )


def assert_no_fec_pii_columns(columns: Iterable[str]) -> None:
    """Fail closed if any forbidden FEC residential PII column is projected."""
    bad = sorted(col for col in columns if col.strip().lower() in FORBIDDEN_FEC_PII_COLUMNS)
    if bad:
        raise StatutoryGuardError(f"FEC PII guard: forbidden columns projected: {bad}")


# ---------------------------------------------------------------------------
# Person name normalization: import spicy_docs_persons if installed, else pure-stdlib fallback
# matching spicy_docs_persons.normalize_structured_person_name / normalize_person_name.
# ---------------------------------------------------------------------------

try:
    from spicy_docs_persons import (  # ty: ignore[unresolved-import]
        CREDENTIALS as _SDP_CREDENTIALS,
        HONORIFICS as _SDP_HONORIFICS,
        NormalizedPersonName,
        fold_text,
        given_names_compatible,
        middle_names_conflict,
        normalize_person_name,
        normalize_structured_person_name,
        normalize_suffix,
        suffixes_conflict,
    )

    USING_SPICY_DOCS_PERSONS = True
    _TRAILING_HONORIFICS: frozenset[str] = _SDP_HONORIFICS | _SDP_CREDENTIALS | frozenset(
        {"honorable", "rep", "representative", "sen", "senator"}
    )
except ImportError:  # pragma: no cover - exercised when spicy_docs_persons is absent (default venv)
    USING_SPICY_DOCS_PERSONS = False

    _EXTRA_TRANSLIT = str.maketrans(
        {
            "ø": "o",
            "ł": "l",
            "đ": "d",
            "ð": "d",
            "þ": "th",
            "æ": "ae",
            "œ": "oe",
            "ı": "i",
            "ħ": "h",
            "ŧ": "t",
        }
    )

    def fold_text(raw: str | None) -> str:
        """Apply NFKC normalization, casefolding, and Unicode accent folding."""
        if not raw:
            return ""
        folded = unicodedata.normalize("NFKC", raw).casefold()
        folded = "".join(ch for ch in unicodedata.normalize("NFKD", folded) if unicodedata.category(ch) != "Mn")
        return folded.translate(_EXTRA_TRANSLIT)

    _SUFFIX_ALIASES: dict[str, str] = {
        "jr": "jr", "junior": "jr", "jnr": "jr",
        "sr": "sr", "senior": "sr", "snr": "sr",
        "ii": "ii", "2nd": "ii", "2d": "ii", "2": "ii",
        "iii": "iii", "3rd": "iii", "3d": "iii", "3": "iii",
        "iv": "iv", "4th": "iv", "4": "iv",
        "v": "v", "5th": "v", "5": "v",
        "vi": "vi", "6th": "vi", "6": "vi",
        "vii": "vii", "7th": "vii", "7": "vii",
        "viii": "viii", "8th": "viii", "8": "viii",
    }
    _UNAMBIGUOUS_SUFFIX_KEYS: frozenset[str] = frozenset(
        {"jr", "junior", "jnr", "sr", "senior", "snr", "ii", "2nd", "2d", "iii", "3rd", "3d", "iv", "4th", "vi", "6th"}
    )
    _SURNAME_PARTICLES: frozenset[str] = frozenset(
        {
            "van", "von", "de", "del", "della", "der", "den", "la", "le", "da", "di", "du",
            "st", "saint", "mc", "mac", "dos", "das", "los", "las", "vander",
        }
    )
    _HONORIFICS: frozenset[str] = frozenset(
        {
            "mr", "mrs", "ms", "miss", "mx", "dr", "hon", "honorable", "the", "rev", "sen",
            "sens", "rep", "reps", "gen", "lt", "col", "maj", "adm", "vadm", "radm", "ltg",
            "mg", "bg", "brig", "capt", "cpt", "cmdr", "cdr", "sgt", "prof", "gov", "amb",
            "sec", "ltcol", "bgen", "mgen", "lgen", "sgm", "csm", "sir", "madam", "dame",
        }
    )
    _LEADING_TITLES: frozenset[str] = frozenset(
        {
            "reverend", "senator", "senators", "representative", "representatives", "general",
            "lieutenant", "colonel", "major", "admiral", "vice", "rear", "captain", "sergeant",
            "brigadier", "commander", "chief", "ambassador", "secretary", "judge", "judges",
            "justice", "justices", "governor", "mayor", "professor", "commissioner", "chairman",
            "chairwoman", "chairperson", "chair", "ranking", "member", "congressman",
            "congressmen", "congresswoman", "congresswomen", "delegate", "director", "president",
            "attorney", "solicitor", "inspector", "counsel", "magistrate", "circuit", "district",
            "bankruptcy", "presiding", "associate", "assistant", "deputy", "under", "acting",
            "former", "senior", "junior", "master", "chancellor", "provost", "rabbi", "pastor",
            "bishop", "father", "speaker", "sheriff", "treasurer", "comptroller", "auditor",
            "superintendent",
        }
    )
    _CREDENTIALS: frozenset[str] = frozenset(
        {
            "phd", "md", "mph", "jd", "llm", "llb", "sjd", "rn", "mba", "dvm", "esq", "cpa",
            "cfa", "edd", "dds", "dmd", "psyd", "pharmd", "scd", "dsc", "drph", "mpa", "mpp",
            "msw", "mdiv", "ret", "retired", "usa", "usn", "usaf", "usmc", "uscg", "ussf",
            "usar", "usnr", "usmcr", "usphs",
        }
    )
    _DOTTED_OR_COMMA_CREDENTIALS: frozenset[str] = frozenset(
        {"do", "pe", "np", "ms", "ma", "ba", "bs", "med", "cj"}
    )
    _JURISDICTION_PREFIXES: frozenset[str] = frozenset(
        {"us", "united", "states", "federal", "state", "administrative", "immigration"}
    )
    _TRAILING_HONORIFICS = _HONORIFICS | _CREDENTIALS | frozenset(
        {"honorable", "rep", "representative", "sen", "senator"}
    )

    _APOSTROPHE_RE = re.compile(r"['’‘`\u02bc]")
    _HYPHEN_RE = re.compile(r"[\-\u2010-\u2015\u2212]")
    _NON_ALNUM_RE = re.compile(r"[^\w]+|_")
    _PAREN_RE = re.compile(r"\([^)]*\)")
    _DOTTED_CRED_RE = re.compile(
        r"\b(?:ph\.d|m\.d|j\.d|ll\.m|ll\.b|s\.j\.d|d\.o|m\.p\.h|m\.b\.a|d\.v\.m|c\.p\.a|c\.f\.a|"
        r"ed\.d|d\.d\.s|d\.m\.d|psy\.d|pharm\.d|sc\.d|d\.sc|dr\.p\.h|m\.p\.a|m\.p\.p|m\.s\.w|m\.div|"
        r"m\.ed|r\.n|n\.p|p\.e|u\.s\.a\.f|u\.s\.m\.c|u\.s\.c\.g|u\.s\.s\.f|u\.s\.a\.r|u\.s\.n\.r|"
        r"u\.s\.m\.c\.r|u\.s\.p\.h\.s|u\.s\.a|u\.s\.n)\.?",
        re.IGNORECASE,
    )
    _TWO_LETTER_DOTTED_INITIAL_RE = re.compile(r"^[a-z]\.[a-z]\.?$", re.IGNORECASE)
    _DOTTED_US_RE = re.compile(r"\bu\.s\.?(?=\s)", re.IGNORECASE)
    _LEADING_DOTTED_DEL_RE = re.compile(r"^del\.\s+", re.IGNORECASE)

    # Exact parity pairs from spicy_docs_persons/person_nicknames.csv.
    _PACKAGED_NICKNAME_PAIRS: tuple[tuple[str, str], ...] = (
        ("alex", "alexander"), ("andy", "andrew"), ("barb", "barbara"), ("becky", "rebecca"),
        ("ben", "benjamin"), ("bernie", "bernard"), ("beth", "elizabeth"), ("betsy", "elizabeth"),
        ("betty", "elizabeth"), ("bill", "william"), ("billy", "william"), ("bob", "robert"),
        ("bobby", "robert"), ("brad", "bradley"), ("cathy", "catherine"), ("charlie", "charles"),
        ("chris", "christina"), ("chris", "christine"), ("chris", "christopher"), ("chuck", "charles"),
        ("cindy", "cynthia"), ("dan", "daniel"), ("danny", "daniel"), ("dave", "david"),
        ("deb", "deborah"), ("debbie", "deborah"), ("denny", "dennis"), ("dick", "richard"),
        ("don", "donald"), ("doug", "douglas"), ("ed", "edward"), ("eddie", "edward"),
        ("fred", "frederick"), ("greg", "gregory"), ("hank", "henry"), ("harry", "harold"),
        ("harry", "henry"), ("jack", "john"), ("jeff", "jeffrey"), ("jen", "jennifer"),
        ("jenny", "jennifer"), ("jerry", "gerald"), ("jim", "james"), ("jimmy", "james"),
        ("joe", "joseph"), ("joey", "joseph"), ("jon", "jonathan"), ("josh", "joshua"),
        ("kate", "catherine"), ("kate", "katherine"), ("kathy", "catherine"), ("kathy", "katherine"),
        ("katie", "katherine"), ("ken", "kenneth"), ("kenny", "kenneth"), ("larry", "lawrence"),
        ("libby", "elizabeth"), ("liz", "elizabeth"), ("lizzy", "elizabeth"), ("lou", "louis"),
        ("lou", "luis"), ("maggie", "margaret"), ("matt", "matthew"), ("meg", "margaret"),
        ("mike", "michael"), ("mitch", "mitchell"), ("ned", "edward"), ("nick", "nicholas"),
        ("pat", "patricia"), ("pat", "patrick"), ("patty", "patricia"), ("peggy", "margaret"),
        ("pete", "peter"), ("phil", "philip"), ("phil", "phillip"), ("rich", "richard"),
        ("rick", "richard"), ("rob", "robert"), ("ron", "ronald"), ("sam", "samuel"),
        ("sandy", "sandra"), ("steve", "stephen"), ("steve", "steven"), ("sue", "susan"),
        ("suzie", "susan"), ("ted", "edward"), ("ted", "theodore"), ("tim", "timothy"),
        ("timmy", "timothy"), ("tom", "thomas"), ("tommy", "thomas"), ("tony", "anthony"),
        ("walt", "walter"), ("will", "william"), ("zach", "zachary"),
    )
    _NICK_TO_FORMAL: dict[str, frozenset[str]] = {}
    _tmp_n2f: dict[str, set[str]] = defaultdict(set)
    for _nk, _fm in _PACKAGED_NICKNAME_PAIRS:
        _tmp_n2f[_nk].add(_fm)
    _NICK_TO_FORMAL = {k: frozenset(v) for k, v in _tmp_n2f.items()}
    del _tmp_n2f

    @dataclass(frozen=True, slots=True)
    class NormalizedPersonName:
        """Pure-stdlib fallback matching ``spicy_docs_persons.NormalizedPersonName``."""

        raw: str
        name_key: str | None
        first_last_key: str | None
        first: str
        middle: str
        middle_initial: str
        last: str
        suffix: str
        effective_given: str
        is_initial_only_given: bool
        surname_first: bool
        tokens: tuple[str, ...]
        given_tokens: tuple[str, ...] = ()
        family_tokens: tuple[str, ...] = ()
        detected_titles: tuple[str, ...] = ()
        detected_credentials: tuple[str, ...] = ()
        is_non_person: bool = False
        non_person_reason: str | None = None

    def _collapse_dotted_credentials(text: str) -> str:
        return _DOTTED_CRED_RE.sub(lambda m: m.group(0).replace(".", ""), text)

    def _tokenize_with_explicit_hyphens(text: str, *, collapse_credentials: bool = True) -> list[str]:
        cleaned = _collapse_dotted_credentials(text) if collapse_credentials else text
        cleaned = _APOSTROPHE_RE.sub("", cleaned)
        cleaned = _HYPHEN_RE.sub(" ", cleaned)
        cleaned = _NON_ALNUM_RE.sub(" ", cleaned)
        return [tok for tok in cleaned.split() if tok]

    def _raw_hyphen_units(text: str) -> list[str]:
        cleaned = _APOSTROPHE_RE.sub("", text)
        cleaned = re.sub(r"[^\w\-\u2010-\u2015\u2212]+|_", " ", cleaned)
        strip_chars = "-\u2010\u2011\u2012\u2013\u2014\u2015\u2212"
        return [unit.strip(strip_chars) for unit in cleaned.split() if unit.strip(strip_chars)]

    def _fold_given(raw: str | None) -> str:
        if not raw:
            return ""
        folded = fold_text(raw)
        folded = _APOSTROPHE_RE.sub("", folded)
        folded = _HYPHEN_RE.sub(" ", folded)
        folded = _NON_ALNUM_RE.sub(" ", folded)
        return " ".join(tok for tok in folded.split() if tok)

    def given_names_compatible(
        a: str | None,
        b: str | None,
        *,
        allow_nicknames: bool = True,
        allow_prefix: bool = False,
        allow_initial: bool = False,
        min_prefix_len: int = 3,
    ) -> bool:
        na, nb = _fold_given(a), _fold_given(b)
        if not na or not nb:
            return False
        if na == nb:
            return True
        if allow_nicknames and " " not in na and " " not in nb:
            fa = _NICK_TO_FORMAL.get(na, frozenset())
            fb = _NICK_TO_FORMAL.get(nb, frozenset())
            if nb in fa or na in fb:
                return True
            if fa and fb and len(fa) == 1 and fa == fb:
                return True
        if allow_initial and (len(na) == 1 or len(nb) == 1) and na[0] == nb[0]:
            return True
        return (
            allow_prefix
            and " " not in na
            and " " not in nb
            and len(na) >= min_prefix_len
            and len(nb) >= min_prefix_len
            and (na.startswith(nb) or nb.startswith(na))
        )

    def normalize_suffix(raw: str | None) -> str:
        if not raw:
            return ""
        cleaned = _NON_ALNUM_RE.sub(" ", _APOSTROPHE_RE.sub("", fold_text(raw))).strip()
        for tok in cleaned.split():
            mapped = _SUFFIX_ALIASES.get(tok)
            if mapped:
                return mapped
        return ""

    def suffixes_conflict(a: str | None, b: str | None) -> bool:
        na, nb = normalize_suffix(a), normalize_suffix(b)
        return bool(na and nb and na != nb)

    def middle_names_conflict(a: str | None, b: str | None, *, allow_nicknames: bool = True) -> bool:
        toks_a = tuple(_tokenize_with_explicit_hyphens(fold_text(a), collapse_credentials=False)) if a else ()
        toks_b = tuple(_tokenize_with_explicit_hyphens(fold_text(b), collapse_credentials=False)) if b else ()
        if not toks_a or not toks_b:
            return False
        if len(toks_a) == 1 and len(toks_b) >= 2 and len(toks_a[0]) == len(toks_b):
            return toks_a[0] != "".join(tok[0] for tok in toks_b)
        if len(toks_b) == 1 and len(toks_a) >= 2 and len(toks_b[0]) == len(toks_a):
            return toks_b[0] != "".join(tok[0] for tok in toks_a)
        for ta, tb in zip(toks_a, toks_b):
            if ta == tb:
                continue
            if len(ta) == 1 or len(tb) == 1:
                if ta[0] != tb[0]:
                    return True
                continue
            if allow_nicknames and given_names_compatible(ta, tb, allow_nicknames=True):
                continue
            return True
        return False

    def _strip_leading_titles(tokens: list[str]) -> tuple[list[str], list[str]]:
        titles: list[str] = []
        idx, n = 0, len(tokens)
        while idx < n:
            tok = tokens[idx]
            if (
                tok == "united"
                and idx + 2 < n
                and tokens[idx + 1] == "states"
                and tokens[idx + 2] in _HONORIFICS | _LEADING_TITLES
            ):
                titles.extend(("united", "states"))
                idx += 2
                continue
            if tok == "u" and idx + 2 < n and tokens[idx + 1] == "s" and tokens[idx + 2] in _HONORIFICS | _LEADING_TITLES:
                titles.append("us")
                idx += 2
                continue
            if tok in _JURISDICTION_PREFIXES and idx + 1 < n and tokens[idx + 1] in _HONORIFICS | _LEADING_TITLES:
                titles.append(tok)
                idx += 1
                continue
            if tok in _HONORIFICS:
                titles.append(tok)
                idx += 1
                continue
            if tok in _LEADING_TITLES and idx + 1 < n:
                titles.append(tok)
                idx += 1
                continue
            break
        return tokens[idx:], titles

    def _strip_leading_raw_titles(raw_parts: list[str]) -> tuple[list[str], list[str]]:
        titles: list[str] = []
        idx, n = 0, len(raw_parts)

        def _clean(part: str) -> str:
            return _NON_ALNUM_RE.sub("", _APOSTROPHE_RE.sub("", part))

        while idx < n:
            raw_tok = raw_parts[idx]
            clean = _clean(raw_tok)
            if not clean:
                idx += 1
                continue
            if raw_tok == "del." and idx + 1 < n:
                titles.append("del")
                idx += 1
                continue
            if (
                clean == "united"
                and idx + 2 < n
                and _clean(raw_parts[idx + 1]) == "states"
                and _clean(raw_parts[idx + 2]) in _HONORIFICS | _LEADING_TITLES
            ):
                titles.extend(("united", "states"))
                idx += 2
                continue
            if clean == "us" and idx + 1 < n and _clean(raw_parts[idx + 1]) in _HONORIFICS | _LEADING_TITLES:
                titles.append("us")
                idx += 1
                continue
            if (
                clean in _JURISDICTION_PREFIXES
                and idx + 1 < n
                and _clean(raw_parts[idx + 1]) in _HONORIFICS | _LEADING_TITLES
            ):
                titles.append(clean)
                idx += 1
                continue
            if clean in _HONORIFICS and not _TWO_LETTER_DOTTED_INITIAL_RE.fullmatch(raw_tok):
                titles.append(clean)
                idx += 1
                continue
            if clean in _LEADING_TITLES and idx + 1 < n and not _TWO_LETTER_DOTTED_INITIAL_RE.fullmatch(raw_tok):
                titles.append(clean)
                idx += 1
                continue
            break
        return raw_parts[idx:], titles

    def _strip_trailing_credentials_and_suffixes(
        tokens: list[str],
        *,
        allow_short_creds: bool = False,
    ) -> tuple[list[str], list[str], list[str]]:
        creds: list[str] = []
        suffixes: list[str] = []
        cred_set = _CREDENTIALS | (_DOTTED_OR_COMMA_CREDENTIALS if allow_short_creds else frozenset())
        out = list(tokens)
        while len(out) >= 2:
            last = out[-1]
            if last in cred_set:
                creds.append(out.pop())
                continue
            mapped_suf = _SUFFIX_ALIASES.get(last)
            if mapped_suf is not None and (last in _UNAMBIGUOUS_SUFFIX_KEYS or len(out) >= 3):
                suffixes.append(mapped_suf)
                out.pop()
                continue
            break
        creds.reverse()
        suffixes.reverse()
        return out, creds, suffixes

    def _extract_comma_tail_meta(segment: str) -> tuple[bool, list[str], list[str]]:
        toks = _tokenize_with_explicit_hyphens(_collapse_dotted_credentials(segment), collapse_credentials=False)
        if not toks:
            return True, [], []
        all_cred = _CREDENTIALS | _DOTTED_OR_COMMA_CREDENTIALS
        creds: list[str] = []
        sufs: list[str] = []
        for tok in toks:
            if tok in all_cred:
                creds.append(tok)
            elif tok in _SUFFIX_ALIASES:
                sufs.append(_SUFFIX_ALIASES[tok])
            elif tok in _HONORIFICS:
                continue
            else:
                return False, [], []
        return True, creds, sufs

    def _looks_like_surname_clause(before_c: str) -> bool:
        b_units = _raw_hyphen_units(before_c)
        b_toks = _tokenize_with_explicit_hyphens(before_c, collapse_credentials=False)
        if not b_toks:
            return False
        if len(b_units) == 1:
            return True
        if 2 <= len(b_toks) <= 4 and all(tok in _SURNAME_PARTICLES for tok in b_toks[:-1]):
            return True
        return 2 <= len(b_units) <= 3 and all(unit in _SURNAME_PARTICLES for unit in b_units[:-1])

    def _finalize_name(
        raw: str,
        given_tokens: tuple[str, ...],
        family_tokens: tuple[str, ...],
        *,
        suffixes: list[str],
        titles: list[str],
        credentials: list[str],
        surname_first: bool,
        structured_middle: tuple[str, ...] | None = None,
    ) -> NormalizedPersonName:
        suffix = " ".join(sorted(set(suffixes)))
        det_titles = tuple(dict.fromkeys(titles))
        det_creds = tuple(dict.fromkeys(credentials))
        if not family_tokens and not given_tokens:
            return NormalizedPersonName(
                raw=raw, name_key=None, first_last_key=None, first="", middle="", middle_initial="",
                last="", suffix=suffix, effective_given="", is_initial_only_given=False,
                surname_first=surname_first, tokens=(), detected_titles=det_titles, detected_credentials=det_creds,
            )
        last = " ".join(family_tokens)
        if not given_tokens:
            return NormalizedPersonName(
                raw=raw, name_key=None, first_last_key=None, first="", middle="", middle_initial="",
                last=last, suffix=suffix, effective_given="", is_initial_only_given=False,
                surname_first=surname_first, tokens=family_tokens, family_tokens=family_tokens,
                detected_titles=det_titles, detected_credentials=det_creds,
            )
        first = given_tokens[0]
        mid_toks = (*given_tokens[1:], *structured_middle) if structured_middle is not None else given_tokens[1:]
        middle = " ".join(mid_toks)
        middle_initial = "".join(tok[0] for tok in mid_toks if tok)
        if len(first) >= 2:
            effective_given, is_initial_only_given = first, False
        else:
            full_mid = next((tok for tok in mid_toks if len(tok) >= 2), None)
            if full_mid is not None:
                effective_given, is_initial_only_given = full_mid, False
            else:
                effective_given, is_initial_only_given = first, True
        if structured_middle is not None:
            kept_given = [first, *(tok for tok in given_tokens[1:] if len(tok) > 1)]
            if len(first) == 1 and len(kept_given) == 1:
                kept_given.extend(tok for tok in structured_middle if len(tok) > 1)
            core = (*kept_given, *family_tokens)
        else:
            core = (first, *(tok for tok in mid_toks if len(tok) > 1), *family_tokens)
        name_key = " ".join(core) if len(core) >= 2 else None
        first_last_key = f"{effective_given} {last}".strip() if effective_given and last else None
        return NormalizedPersonName(
            raw=raw,
            name_key=name_key,
            first_last_key=first_last_key,
            first=first,
            middle=middle,
            middle_initial=middle_initial,
            last=last,
            suffix=suffix,
            effective_given=effective_given,
            is_initial_only_given=is_initial_only_given,
            surname_first=surname_first,
            tokens=core,
            given_tokens=given_tokens if structured_middle is None else (*given_tokens, *structured_middle),
            family_tokens=family_tokens,
            detected_titles=det_titles,
            detected_credentials=det_creds,
        )

    def normalize_person_name(raw: str | None, *, surname_first: bool | None = None) -> NormalizedPersonName:
        raw_str = "" if raw is None else str(raw)
        folded = _PAREN_RE.sub(" ", fold_text(raw_str)).strip()
        if not folded or not any(ch.isalpha() for ch in folded):
            return NormalizedPersonName(
                raw=raw_str, name_key=None, first_last_key=None, first="", middle="", middle_initial="",
                last="", suffix="", effective_given="", is_initial_only_given=False, surname_first=False,
                tokens=(), is_non_person=True, non_person_reason="empty_or_non_alpha",
            )
        folded = _DOTTED_US_RE.sub("us", folded)
        was_surname_first = False
        explicit_family_len: int | None = None
        extra_creds: list[str] = []
        extra_suffixes: list[str] = []
        if "," in folded:
            segments = [seg.strip() for seg in folded.split(",")]
            before_c, rest = segments[0], segments[1:]
            while len(rest) >= 2:
                ok, seg_creds, seg_sufs = _extract_comma_tail_meta(rest[-1])
                if ok:
                    extra_creds = [*seg_creds, *extra_creds]
                    extra_suffixes = [*seg_sufs, *extra_suffixes]
                    rest.pop()
                else:
                    break
            after_main = rest[0] if rest else ""
            before_sufs: list[str] = []
            before_raw_toks = _tokenize_with_explicit_hyphens(before_c, collapse_credentials=False)
            if len(before_raw_toks) >= 2 and before_raw_toks[-1] in _UNAMBIGUOUS_SUFFIX_KEYS:
                before_sufs.append(_SUFFIX_ALIASES[before_raw_toks[-1]])
                before_c = re.sub(rf"[\s.]+{re.escape(before_raw_toks[-1])}\.?\s*$", "", before_c).strip()
            is_single_or_particle = _looks_like_surname_clause(before_c)
            collapse_after = not (
                (is_single_or_particle or surname_first is True)
                and bool(_TWO_LETTER_DOTTED_INITIAL_RE.fullmatch(after_main.strip()))
            )
            after_toks_raw = _tokenize_with_explicit_hyphens(after_main, collapse_credentials=collapse_after)
            after_non_title = [tok for tok in after_toks_raw if tok not in _HONORIFICS]
            blocked_first = (
                not after_toks_raw
                or not after_non_title
                or after_toks_raw[0] in _SUFFIX_ALIASES
                or after_toks_raw[0] in _CREDENTIALS | _DOTTED_OR_COMMA_CREDENTIALS
                or after_toks_raw[0] in _LEADING_TITLES
            )
            if surname_first is True:
                invert = bool(after_toks_raw) and not blocked_first
            elif surname_first is False:
                invert = False
            else:
                invert = is_single_or_particle and 1 <= len(after_toks_raw) <= 5 and not blocked_first
            if invert:
                after_clean = list(after_toks_raw)
                after_sufs: list[str] = []
                after_creds: list[str] = []
                while len(after_clean) >= 2:
                    tail_tok = after_clean[-1]
                    if tail_tok in _CREDENTIALS:
                        after_creds.append(after_clean.pop())
                    elif tail_tok in _UNAMBIGUOUS_SUFFIX_KEYS or (tail_tok.isdigit() and tail_tok in _SUFFIX_ALIASES):
                        after_sufs.append(_SUFFIX_ALIASES[tail_tok])
                        after_clean.pop()
                    else:
                        break
                after_creds.reverse()
                after_sufs.reverse()
                extra_creds = [*after_creds, *extra_creds]
                extra_suffixes = [*before_sufs, *after_sufs, *extra_suffixes]
                was_surname_first = True
                explicit_family_len = len(_tokenize_with_explicit_hyphens(before_c, collapse_credentials=False))
                working = f"{' '.join(after_clean)} {before_c}"
            else:
                for seg in rest:
                    ok, seg_creds, seg_sufs = _extract_comma_tail_meta(seg)
                    if ok:
                        extra_creds.extend(seg_creds)
                        extra_suffixes.extend(seg_sufs)
                extra_suffixes = [*before_sufs, *extra_suffixes]
                working = before_c
        else:
            working = folded

        name_raw_parts, titles = _strip_leading_raw_titles(working.split())
        working_body = " ".join(name_raw_parts)
        hyphenated_tail_len: int | None = None
        if explicit_family_len is None and working_body:
            raw_units = _raw_hyphen_units(working_body)
            while len(raw_units) >= 2 and (raw_units[-1] in _CREDENTIALS or raw_units[-1] in _SUFFIX_ALIASES):
                raw_units.pop()
            if len(raw_units) >= 2 and _HYPHEN_RE.search(raw_units[-1]):
                tail_parts = _tokenize_with_explicit_hyphens(raw_units[-1], collapse_credentials=False)
                if len(tail_parts) >= 2:
                    hyphenated_tail_len = len(tail_parts)

        working_for_tok = (
            f"{name_raw_parts[0]} {_collapse_dotted_credentials(' '.join(name_raw_parts[1:]))}"
            if len(name_raw_parts) >= 2
            else working_body
        )
        tokens = _tokenize_with_explicit_hyphens(working_for_tok, collapse_credentials=False)
        tokens, extra_titles = _strip_leading_titles(tokens)
        titles.extend(extra_titles)
        tokens, trail_creds, trail_sufs = _strip_trailing_credentials_and_suffixes(tokens)
        tokens = [tok for tok in tokens if not tok.isdigit()]
        if not tokens:
            given_toks: tuple[str, ...] = ()
            family_toks: tuple[str, ...] = ()
        elif len(tokens) == 1:
            given_toks, family_toks = (), (tokens[0],)
        elif explicit_family_len is not None and 1 <= explicit_family_len < len(tokens):
            cut = len(tokens) - explicit_family_len
            given_toks, family_toks = tuple(tokens[:cut]), tuple(tokens[cut:])
        elif all(tok in _SURNAME_PARTICLES for tok in tokens[:-1]) and (len(tokens) >= 3 or bool(titles)):
            given_toks, family_toks = (), tuple(tokens)
        else:
            cut = (
                len(tokens) - hyphenated_tail_len
                if hyphenated_tail_len is not None and 2 <= hyphenated_tail_len < len(tokens)
                else len(tokens) - 1
            )
            while cut >= 2 and tokens[cut - 1] in _SURNAME_PARTICLES:
                cut -= 1
            given_toks, family_toks = tuple(tokens[:cut]), tuple(tokens[cut:])

        return _finalize_name(
            raw_str,
            given_toks,
            family_toks,
            suffixes=[*trail_sufs, *extra_suffixes],
            titles=titles,
            credentials=[*trail_creds, *extra_creds],
            surname_first=was_surname_first,
        )

    def normalize_structured_person_name(
        *,
        first_name: str | None = None,
        middle_name: str | None = None,
        last_name: str | None = None,
        suffix: str | None = None,
        prefix: str | None = None,
    ) -> NormalizedPersonName:
        """Pure-stdlib fallback matching ``spicy_docs_persons.normalize_structured_person_name``."""
        raw_display = " ".join(
            str(part).strip()
            for part in (prefix, first_name, middle_name, last_name, suffix)
            if part and str(part).strip()
        )
        if not raw_display or not any(ch.isalpha() for ch in raw_display):
            return NormalizedPersonName(
                raw=raw_display, name_key=None, first_last_key=None, first="", middle="", middle_initial="",
                last="", suffix="", effective_given="", is_initial_only_given=False, surname_first=False,
                tokens=(), is_non_person=True, non_person_reason="empty_or_non_alpha",
            )
        titles: list[str] = []
        creds: list[str] = []
        sufs: list[str] = []
        if prefix:
            prefix_clean = _PAREN_RE.sub(" ", fold_text(prefix)).strip()
            if _LEADING_DOTTED_DEL_RE.match(f"{prefix_clean} "):
                titles.append("del")
            prefix_toks = _tokenize_with_explicit_hyphens(prefix_clean)
            titles.extend(tok for tok in prefix_toks if tok in _HONORIFICS | _LEADING_TITLES)

        first_raw = _PAREN_RE.sub(" ", fold_text(first_name)).strip()
        first_raw_parts, first_raw_titles = _strip_leading_raw_titles(first_raw.split())
        titles.extend(first_raw_titles)
        first_toks = _tokenize_with_explicit_hyphens(" ".join(first_raw_parts), collapse_credentials=False)
        first_toks, first_titles = _strip_leading_titles(first_toks)
        titles.extend(first_titles)
        first_toks, first_creds, first_sufs = _strip_trailing_credentials_and_suffixes(first_toks)
        creds.extend(first_creds)
        sufs.extend(first_sufs)
        first_toks = [tok for tok in first_toks if not tok.isdigit()]

        mid_raw = _PAREN_RE.sub(" ", fold_text(middle_name)).strip()
        mid_toks = _tokenize_with_explicit_hyphens(mid_raw, collapse_credentials=False)
        mid_toks, mid_creds, mid_sufs = _strip_trailing_credentials_and_suffixes(mid_toks)
        creds.extend(mid_creds)
        sufs.extend(mid_sufs)
        mid_toks = [tok for tok in mid_toks if tok not in _HONORIFICS | _CREDENTIALS and not tok.isdigit()]

        last_raw = _PAREN_RE.sub(" ", fold_text(last_name)).strip()
        if "," in last_raw:
            last_segs = [seg.strip() for seg in last_raw.split(",")]
            last_main = last_segs[0]
            for seg in last_segs[1:]:
                ok, seg_creds, seg_sufs = _extract_comma_tail_meta(seg)
                if ok:
                    creds.extend(seg_creds)
                    sufs.extend(seg_sufs)
            last_raw = last_main
        last_toks = _tokenize_with_explicit_hyphens(last_raw, collapse_credentials=True)
        last_toks, last_creds, last_sufs = _strip_trailing_credentials_and_suffixes(last_toks)
        creds.extend(last_creds)
        sufs.extend(last_sufs)
        last_toks = [
            tok
            for tok in last_toks
            if (tok in _SURNAME_PARTICLES or tok not in _HONORIFICS | _CREDENTIALS) and not tok.isdigit()
        ]
        if suffix:
            norm_suf = normalize_suffix(suffix)
            if norm_suf:
                sufs.append(norm_suf)
        if not first_toks or not last_toks:
            return normalize_person_name(raw_display)
        return _finalize_name(
            raw_display,
            tuple(first_toks),
            tuple(last_toks),
            suffixes=sufs,
            titles=titles,
            credentials=creds,
            surname_first=False,
            structured_middle=tuple(mid_toks),
        )


#: Supplemental civic given-name nickname equivalents beyond the base 95-pair table.
_EXTRA_NICKNAMES: dict[str, frozenset[str]] = {
    "abe": frozenset({"abraham"}), "abraham": frozenset({"abe"}),
    "al": frozenset({"albert", "alan", "alfred", "alexander", "allan", "allen", "alvin"}),
    "alex": frozenset({"alexandra", "alexandria"}),
    "alexandra": frozenset({"alex"}), "alexandria": frozenset({"alex"}),
    "amanda": frozenset({"mandy"}), "mandy": frozenset({"amanda"}),
    "andrew": frozenset({"drew"}), "drew": frozenset({"andrew"}),
    "angela": frozenset({"angie"}), "angie": frozenset({"angela"}),
    "antonio": frozenset({"tony"}), "tony": frozenset({"antonio"}),
    "art": frozenset({"arthur"}), "arthur": frozenset({"art"}),
    "becca": frozenset({"rebecca"}), "rebecca": frozenset({"becca"}),
    "benjamin": frozenset({"bennie", "benny"}),
    "bennie": frozenset({"benjamin"}), "benny": frozenset({"benjamin"}),
    "beth": frozenset({"bethany"}), "bethany": frozenset({"beth"}),
    "beto": frozenset({"robert"}),
    "brad": frozenset({"bradford"}), "bradford": frozenset({"brad"}),
    "cam": frozenset({"cameron"}), "cameron": frozenset({"cam"}),
    "cathy": frozenset({"kathryn", "kathleen"}),
    "chris": frozenset({"christian"}), "christian": frozenset({"chris"}),
    "chuy": frozenset({"jesus"}), "jesus": frozenset({"chuy"}),
    "cliff": frozenset({"clifford"}), "clifford": frozenset({"cliff"}),
    "curt": frozenset({"curtis"}), "curtis": frozenset({"curt"}),
    "deb": frozenset({"debra"}), "debbie": frozenset({"debra"}),
    "debra": frozenset({"deb", "debbie"}),
    "ed": frozenset({"edwin", "edgar", "edmund"}),
    "eli": frozenset({"elijah", "elias"}), "elijah": frozenset({"eli"}),
    "elizabeth": frozenset({"lizzie"}), "lizzie": frozenset({"elizabeth"}),
    "eugene": frozenset({"gene"}), "gene": frozenset({"eugene"}),
    "fran": frozenset({"frances", "francis"}),
    "frank": frozenset({"francis", "franklin"}),
    "gabe": frozenset({"gabriel"}), "gabriel": frozenset({"gabe"}),
    "geoff": frozenset({"geoffrey"}), "geoffrey": frozenset({"geoff", "jeff"}),
    "gerald": frozenset({"gerry"}), "gerry": frozenset({"gerald", "gerard"}),
    "gil": frozenset({"gilbert"}), "gilbert": frozenset({"gil"}),
    "ginny": frozenset({"virginia"}), "virginia": frozenset({"ginny"}),
    "gordon": frozenset({"gordy"}), "gordy": frozenset({"gordon"}),
    "gwen": frozenset({"gwendolyn"}), "gwendolyn": frozenset({"gwen", "wendy"}),
    "hal": frozenset({"harold"}), "harold": frozenset({"hal"}),
    "herb": frozenset({"herbert"}), "herbert": frozenset({"herb"}),
    "howard": frozenset({"howie"}), "howie": frozenset({"howard"}),
    "ike": frozenset({"isaac"}),
    "jackie": frozenset({"jacqueline"}), "jacqueline": frozenset({"jackie"}),
    "jacob": frozenset({"jake"}), "jake": frozenset({"jacob"}),
    "james": frozenset({"jimmie"}), "jimmie": frozenset({"james"}),
    "jeff": frozenset({"geoffrey"}),
    "jerome": frozenset({"jerry"}), "jerry": frozenset({"jerome", "jeremy"}),
    "john": frozenset({"jon", "johnny"}), "johnny": frozenset({"john"}), "jon": frozenset({"john"}),
    "judith": frozenset({"judy"}), "judy": frozenset({"judith"}),
    "kate": frozenset({"kathryn", "kathleen"}),
    "kathleen": frozenset({"kathy", "kate", "katie"}),
    "kathryn": frozenset({"kathy", "cathy", "kate", "katie"}),
    "kathy": frozenset({"kathleen", "kathryn"}),
    "katie": frozenset({"kathryn", "kathleen"}),
    "kim": frozenset({"kimberly"}), "kimberly": frozenset({"kim"}),
    "larry": frozenset({"laurence"}), "laurence": frozenset({"larry"}),
    "lenny": frozenset({"leonard"}), "leonard": frozenset({"lenny"}),
    "lou": frozenset({"louise"}), "louise": frozenset({"lou"}),
    "lucia": frozenset({"lucy"}), "lucy": frozenset({"lucia"}),
    "marge": frozenset({"margaret", "marjorie"}), "marjorie": frozenset({"marge"}),
    "martin": frozenset({"marty"}), "marty": frozenset({"martin"}),
    "max": frozenset({"maxwell", "maxine"}), "maxwell": frozenset({"max"}),
    "mel": frozenset({"melvin", "melanie"}), "melvin": frozenset({"mel"}),
    "nate": frozenset({"nathan", "nathaniel"}),
    "nathan": frozenset({"nate"}), "nathaniel": frozenset({"nate"}),
    "nelida": frozenset({"nellie"}), "nellie": frozenset({"nelida"}),
    "nick": frozenset({"nicolas"}), "nicolas": frozenset({"nick"}),
    "norm": frozenset({"norman"}), "norman": frozenset({"norm"}),
    "pam": frozenset({"pamela"}), "pamela": frozenset({"pam"}),
    "patricia": frozenset({"trish", "tricia"}),
    "randall": frozenset({"randy"}), "randolph": frozenset({"randy"}),
    "randy": frozenset({"randall", "randolph"}),
    "ray": frozenset({"raymond"}), "raymond": frozenset({"ray"}),
    "ro": frozenset({"rohit"}), "rohit": frozenset({"ro"}),
    "robbie": frozenset({"robert"}), "robert": frozenset({"robbie"}),
    "rod": frozenset({"rodney", "roderick"}),
    "roderick": frozenset({"rod"}), "rodney": frozenset({"rod"}),
    "ronald": frozenset({"ronnie"}), "ronnie": frozenset({"ronald"}),
    "russ": frozenset({"russell"}), "russell": frozenset({"russ"}),
    "sal": frozenset({"salvatore", "salvador"}),
    "sammy": frozenset({"samuel"}), "samuel": frozenset({"sammy"}),
    "sander": frozenset({"sandy"}), "sandy": frozenset({"sander", "sandra", "alexander"}),
    "sid": frozenset({"sidney"}), "sidney": frozenset({"sid"}),
    "stan": frozenset({"stanley"}), "stanley": frozenset({"stan"}),
    "steph": frozenset({"stephanie"}), "stephanie": frozenset({"steph"}),
    "stu": frozenset({"stuart"}), "stuart": frozenset({"stu"}),
    "sue": frozenset({"suzanne", "suellen"}), "suellen": frozenset({"sue"}),
    "suzanne": frozenset({"sue"}),
    "terrence": frozenset({"terry"}), "terry": frozenset({"terrence", "teresa", "theresa"}),
    "theo": frozenset({"theodore"}), "theodore": frozenset({"theo"}),
    "trent": frozenset({"trenton"}), "trenton": frozenset({"trent"}),
    "tricia": frozenset({"patricia"}), "trish": frozenset({"patricia"}),
    "val": frozenset({"valerie"}), "valerie": frozenset({"val"}),
    "vern": frozenset({"vernon"}), "vernon": frozenset({"vern"}),
    "vic": frozenset({"victor"}), "victor": frozenset({"vic"}),
    "vicki": frozenset({"victoria"}), "vicky": frozenset({"victoria"}),
    "victoria": frozenset({"vicki", "vicky"}),
    "vince": frozenset({"vincent"}), "vincent": frozenset({"vince"}),
    "wallace": frozenset({"wally"}), "wally": frozenset({"walter", "wallace"}),
    "walter": frozenset({"wally"}),
    "wendy": frozenset({"gwendolyn"}),
    "wes": frozenset({"wesley"}), "wesley": frozenset({"wes"}),
    "william": frozenset({"willie"}), "willie": frozenset({"william"}),
    "zachary": frozenset({"zack"}), "zack": frozenset({"zachary", "zachariah"}),
}


# ---------------------------------------------------------------------------
# State/District & Filing Name Helpers
# ---------------------------------------------------------------------------


def normalize_state_district(raw: str | None) -> tuple[str | None, str | None, str | None]:
    """Parse House Clerk ``state_district`` into ``(state_district_norm, state, district)``.

    Handles:
    - Blank/NULL rows -> ``(None, None, None)``.
    - Malformed separators like ``'KS/01'`` -> ``('KS01', 'KS', '01')``.
    - FIPS-10-4 Clerk code ``'AQ00'`` -> ``('AS00', 'AS', '00')`` (American Samoa).
    - State-only values: at-large jurisdictions (``'ND'`` -> ``('ND00', 'ND', '00')``) vs
      multi-district states (``'IA'``, ``'ME'``, ``'MS'``, ``'OK'`` -> ``(state, state, None)``).
    - Non-district Congressional offices (e.g. ``'CE00'`` Office of Congressional Ethics) ->
      ``('CE00', None, None)`` so they never erroneously match a state district.
    """
    if raw is None:
        return None, None, None
    cleaned = raw.strip().upper().replace("/", "").replace("-", "").replace(" ", "")
    if not cleaned:
        return None, None, None
    match = re.fullmatch(r"([A-Z]{2})([0-9]{1,2})?", cleaned)
    if match is None:
        return None, None, None
    state_raw, dist_raw = match.group(1), match.group(2)
    state = _CLERK_JURISDICTION_REMAP.get(state_raw, state_raw)
    if state not in VALID_US_JURISDICTIONS:
        norm_code = f"{state}{dist_raw.zfill(2)}" if dist_raw is not None else state
        return norm_code, None, None
    if dist_raw is not None:
        dist = dist_raw.zfill(2)
        return f"{state}{dist}", state, dist
    if state in AT_LARGE_JURISDICTIONS:
        return f"{state}00", state, "00"
    return state, state, None


def _districts_compatible(state: str | None, d1: str | None, d2: str | None) -> bool:
    if d1 is None or d2 is None:
        return True
    if d1 == d2:
        return True
    return bool(state in AT_LARGE_JURISDICTIONS and {d1, d2} <= {"00", "01"})


def _normalize_okina(text: str | None) -> str | None:
    """Replace Hawaiian okina (``\\u02bb``) with ASCII apostrophe so it elides identically."""
    if text is None:
        return None
    return text.replace("\u02bb", "'")


def _clean_filing_first(first: str | None) -> str:
    """Strip parenthetical/quoted nicknames and trim trailing leaked honorifics."""
    if not first:
        return ""
    text = _normalize_okina(first) or ""
    text = re.sub(r"\([^)]*\)", " ", text)
    text = re.sub(r'"[^"]*"', " ", text)
    text = re.sub(r"(?<!\w)'[^']*'(?!\w)", " ", text).strip()
    toks = text.split()
    while len(toks) >= 2:
        tail = re.sub(r"[^a-zA-Z]", "", toks[-1]).lower()
        if tail in _TRAILING_HONORIFICS:
            toks.pop()
            continue
        break
    return " ".join(toks)


def _extract_alt_nicknames(first: str | None) -> tuple[str, ...]:
    """Extract single-word parenthetical or quoted nicknames (e.g. ``(Doug)``, ``'Becca'``, ``\"Beto\"``)."""
    if not first:
        return ()
    out: list[str] = []
    for pat in (r"\(([^)]+)\)", r'"([^"]+)"', r"(?<!\w)'([^']+)'(?!\w)"):
        for match in re.finditer(pat, first):
            folded = fold_text(match.group(1)).strip()
            cleaned = re.sub(r"[^a-z ]", " ", folded).strip()
            toks = cleaned.split()
            if len(toks) == 1 and len(toks[0]) >= 2 and toks[0] not in _TRAILING_HONORIFICS:
                out.append(toks[0])
    return tuple(dict.fromkeys(out))


#: Pure metadata tokens eligible to relocate out of middle comma segments in FEC names.
#: Deliberately excludes bare ``"v"`` and digits so middle initials like ``"SMITH, JOHN V., JR."``
#: are never misclassified as generational suffixes.
_FEC_UNAMBIGUOUS_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "jr", "junior", "jnr", "sr", "senior", "snr",
        "ii", "2nd", "2d", "iii", "3rd", "3d", "iv", "4th", "vi", "6th",
    }
)
_FEC_CREDENTIAL_TOKENS: frozenset[str] = frozenset(
    {
        "phd", "md", "mph", "jd", "llm", "llb", "sjd", "rn", "mba", "dvm", "esq", "cpa", "cfa",
        "edd", "dds", "dmd", "psyd", "pharmd", "scd", "dsc", "drph", "mpa", "mpp", "msw", "mdiv",
        "ret", "retired", "usa", "usn", "usaf", "usmc", "uscg", "ussf", "usar", "usnr", "usmcr",
        "usphs", "do", "pe", "np", "ms", "ma", "ba", "bs", "med", "cj",
    }
)
_FEC_HONORIFIC_TOKENS: frozenset[str] = frozenset(
    {
        "mr", "mrs", "ms", "miss", "mx", "dr", "hon", "honorable", "rev", "prof", "capt", "cpt",
        "col", "gen", "lt", "maj", "sgt", "cmdr", "cdr", "adm", "radm", "vadm", "ltcol", "brig",
        "ltg", "mg", "bg", "sir", "madam", "dame",
    }
)
_FEC_COMMA_META_TOKENS: frozenset[str] = (
    _FEC_UNAMBIGUOUS_SUFFIX_TOKENS | _FEC_CREDENTIAL_TOKENS | _FEC_HONORIFIC_TOKENS
)
_FEC_DOTTED_CRED_RE = re.compile(
    r"\b(?:ph\.d|m\.d|j\.d|ll\.m|ll\.b|s\.j\.d|d\.o|m\.p\.h|m\.b\.a|d\.v\.m|c\.p\.a|c\.f\.a|"
    r"ed\.d|d\.d\.s|d\.m\.d|psy\.d|pharm\.d|sc\.d|d\.sc|dr\.p\.h|m\.p\.a|m\.p\.p|m\.s\.w|m\.div|"
    r"m\.ed|r\.n|n\.p|p\.e|u\.s\.a\.f|u\.s\.m\.c|u\.s\.c\.g|u\.s\.s\.f|u\.s\.a\.r|u\.s\.n\.r|"
    r"u\.s\.m\.c\.r|u\.s\.p\.h\.s|u\.s\.a|u\.s\.n)\.?",
    re.IGNORECASE,
)


def _is_pure_comma_metadata(segment: str) -> bool:
    """Return True iff every token in ``segment`` is an unambiguous suffix, credential, or honorific."""
    folded = fold_text(segment).strip()
    if not folded:
        return False
    collapsed = _FEC_DOTTED_CRED_RE.sub(lambda m: m.group(0).replace(".", ""), folded)
    cleaned = re.sub(r"[^a-z0-9]+", " ", collapsed).strip()
    toks = [tok for tok in cleaned.split() if tok]
    return bool(toks) and all(tok in _FEC_COMMA_META_TOKENS for tok in toks)


def _strip_trailing_fec_honorifics(segment: str) -> str:
    """Remove trailing FEC honorific markers (e.g. ``'RAUL DR.'`` -> ``'RAUL'``) from given clauses."""
    toks = segment.split()
    while len(toks) >= 2:
        tail = re.sub(r"[^a-zA-Z]", "", toks[-1]).lower()
        if tail in _FEC_HONORIFIC_TOKENS:
            toks.pop()
            continue
        break
    return " ".join(toks)


def _clean_fec_name(raw: str | None) -> str:
    """Sanitize embedded PII tokens and 2-comma ``LAST, META, FIRST`` formats before normalization."""
    if not raw:
        return ""
    text = raw.strip()
    text = re.sub(r"\S+@\S+", " ", text)
    text = re.sub(r"\b\d{7,}\b", " ", text)
    text = re.sub(r",\s*,+", ",", text)
    parts = [p.strip() for p in text.split(",") if p.strip()]
    if len(parts) == 2:
        given_clean = _strip_trailing_fec_honorifics(parts[1])
        return f"{parts[0]}, {given_clean}".strip()
    if len(parts) >= 3:
        surname = parts[0]
        rest = parts[1:]
        meta_tail: list[str] = []
        # Relocate middle metadata-only comma segments (e.g. "BIDEN, JR., JOSEPH R.",
        # "RAZACK, MD JD, NIZAM", "POLSKY,ESQ., LARRY MARK MR") strictly to the tail.
        while len(rest) >= 2 and _is_pure_comma_metadata(rest[0]):
            meta_tail.append(rest.pop(0))
        # Preserve trailing metadata-only comma segments (e.g. "SMITH, JOHN V., JR.", "SMITH, JOHN JR., MD").
        trailing_meta: list[str] = []
        while len(rest) >= 2 and _is_pure_comma_metadata(rest[-1]):
            trailing_meta.append(rest.pop())
        trailing_meta.reverse()
        all_meta = [*trailing_meta, *meta_tail]
        given_clause = _strip_trailing_fec_honorifics(" ".join(rest))
        if all_meta:
            return f"{surname}, {given_clause}, {' '.join(all_meta)}".strip()
        return f"{surname}, {given_clause}".strip()
    return text


def _first_compatible(a: str, b: str, *, allow_initial: bool = True) -> bool:
    if not a or not b:
        return False
    if given_names_compatible(a, b, allow_nicknames=True, allow_initial=allow_initial):
        return True
    return b in _EXTRA_NICKNAMES.get(a, ()) or a in _EXTRA_NICKNAMES.get(b, ())


def _coerce_date(val: Any) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    text = str(val).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _valid_filing_date(val: date | None) -> date | None:
    """Return ``val`` only if it falls in a plausible filing year range (filters typos like ``3013``)."""
    if val is None:
        return None
    return val if 1990 <= val.year <= 2030 else None


def _compute_stint_ends(terms: Sequence[tuple[date, date, str, str | None]]) -> tuple[date, ...]:
    """Return end dates of contiguous House service stints (gaps > 30 days start a new stint)."""
    ordered = sorted(terms, key=lambda t: t[0])
    ends: list[date] = []
    for idx, term in enumerate(ordered):
        if idx + 1 < len(ordered) and (ordered[idx + 1][0] - term[1]).days <= 30:
            continue
        ends.append(term[1])
    return tuple(ends)


# ---------------------------------------------------------------------------
# Reference Indexes & Public SpicyEntities Snapshot
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SpicyEntitiesSnapshot:
    """Read-only public ``spicyentities`` crosswalk maps plus release provenance."""

    release_id: str | None
    lock_sha256: str | None
    bioguide_to_person_id: Mapping[str, str]
    fec_candidate_to_person_id: Mapping[str, str]


@dataclass(frozen=True)
class _MemberRecord:
    bioguide_id: str
    norm: NormalizedPersonName
    firsts: frozenset[str]
    surnames: frozenset[str]
    terms: tuple[tuple[date, date, str, str | None], ...]
    stint_ends: tuple[date, ...]
    min_start: date
    max_end: date
    fec_ids: frozenset[str] = frozenset()


@dataclass(frozen=True)
class _FecCandidateRecord:
    candidate_id: str
    norms: tuple[NormalizedPersonName, ...]
    surnames: frozenset[str]
    cycles: frozenset[int]
    election_years: frozenset[int]
    states: frozenset[str]
    state_districts: frozenset[tuple[str, str | None]]
    incumbent_challenger_statuses: frozenset[str] = frozenset()


class HouseDisclosureFilerResolver:
    """Read-only deterministic resolver from public House filing headers to civic identities."""

    def __init__(
        self,
        *,
        members_rows: Iterable[Mapping[str, Any]],
        member_terms_rows: Iterable[Mapping[str, Any]],
        fec_candidate_rows: Iterable[Mapping[str, Any]],
        spicyentities: SpicyEntitiesSnapshot,
        min_member_end_year: int = 2000,
    ) -> None:
        self._spicyentities = spicyentities
        self._member_by_bioguide: dict[str, _MemberRecord] = {}
        self._member_by_last_state: dict[tuple[str, str], list[_MemberRecord]] = defaultdict(list)
        self._member_by_last_tok_state: dict[tuple[str, str], list[_MemberRecord]] = defaultdict(list)
        self._fec_by_last_state: dict[tuple[str, str], list[_FecCandidateRecord]] = defaultdict(list)
        self._fec_by_last_tok_state: dict[tuple[str, str], list[_FecCandidateRecord]] = defaultdict(list)
        self._build_member_index(members_rows, member_terms_rows, min_member_end_year=min_member_end_year)
        self._build_fec_index(fec_candidate_rows)

    def _build_member_index(
        self,
        members_rows: Iterable[Mapping[str, Any]],
        member_terms_rows: Iterable[Mapping[str, Any]],
        *,
        min_member_end_year: int,
    ) -> None:
        rep_terms: dict[str, list[tuple[date, date, str, str | None]]] = defaultdict(list)
        for term in member_terms_rows:
            if (term.get("term_type") or "").strip().lower() != "rep":
                continue
            bg = (term.get("bioguide_id") or "").strip()
            ts = _coerce_date(term.get("term_start"))
            te = _coerce_date(term.get("term_end"))
            st = (term.get("term_state") or "").strip().upper()
            if not bg or ts is None or te is None or not st:
                continue
            dist_raw = term.get("term_district")
            dist_str = str(dist_raw).strip() if dist_raw is not None else ""
            dist_norm = dist_str.zfill(2) if dist_str.isdigit() else None
            rep_terms[bg].append((ts, te, st, dist_norm))

        for member in members_rows:
            bg = (member.get("bioguide_id") or "").strip()
            terms = rep_terms.get(bg)
            if not bg or not terms:
                continue
            min_start = min(t[0] for t in terms)
            max_end = max(t[1] for t in terms)
            if max_end.year < min_member_end_year:
                continue
            nf = _normalize_okina(member.get("name_first"))
            nm = _normalize_okina(member.get("name_middle"))
            nl = _normalize_okina(member.get("name_last"))
            nsuf = member.get("name_suffix")
            nnick = _normalize_okina(member.get("name_nickname"))
            nfull = _normalize_okina(member.get("name_official_full"))
            norm = normalize_structured_person_name(first_name=nf, middle_name=nm, last_name=nl, suffix=nsuf)
            surnames: set[str] = {norm.last} if norm.last else set()
            firsts: set[str] = {norm.first, norm.effective_given, *_extract_alt_nicknames(nf)} - {""}
            if nnick:
                nick_norm = normalize_structured_person_name(first_name=str(nnick), last_name="x")
                if nick_norm.first:
                    firsts.add(nick_norm.first)
            if nfull:
                full_norm = normalize_person_name(str(nfull))
                if full_norm.first:
                    firsts.add(full_norm.first)
                if full_norm.effective_given:
                    firsts.add(full_norm.effective_given)
            other_raw = member.get("other_names_json")
            if isinstance(other_raw, str) and other_raw.strip():
                try:
                    patches = json.loads(other_raw)
                except json.JSONDecodeError:
                    patches = ()
                if isinstance(patches, list):
                    for patch in patches:
                        if not isinstance(patch, dict):
                            continue
                        if patch.get("last"):
                            on = normalize_structured_person_name(
                                first_name=patch.get("first") or nf,
                                last_name=patch["last"],
                            )
                            if on.last:
                                surnames.add(on.last)
                        if patch.get("first"):
                            of = normalize_structured_person_name(first_name=patch["first"], last_name="x")
                            if of.first:
                                firsts.add(of.first)
            if not surnames:
                continue
            raw_fec_ids = member.get("fec_ids")
            fec_ids = frozenset(
                str(fid).strip().upper()
                for fid in (raw_fec_ids or ())
                if fid is not None and str(fid).strip()
            )
            rec = _MemberRecord(
                bioguide_id=bg,
                norm=norm,
                firsts=frozenset(firsts),
                surnames=frozenset(surnames),
                terms=tuple(sorted(terms, key=lambda t: t[0])),
                stint_ends=_compute_stint_ends(terms),
                min_start=min_start,
                max_end=max_end,
                fec_ids=fec_ids,
            )
            self._member_by_bioguide[bg] = rec
            for st in {t[2] for t in terms}:
                for sur in surnames:
                    self._member_by_last_state[(sur, st)].append(rec)
                    for tok in sur.split():
                        if len(tok) >= 2:
                            self._member_by_last_tok_state[(tok, st)].append(rec)

        for bucket in (self._member_by_last_state, self._member_by_last_tok_state):
            for key, items in bucket.items():
                bucket[key] = list({item.bioguide_id: item for item in items}.values())

    def _build_fec_index(self, fec_candidate_rows: Iterable[Mapping[str, Any]]) -> None:
        agg: dict[str, dict[str, Any]] = {}
        for row in fec_candidate_rows:
            assert_no_fec_pii_columns(row.keys())
            if (row.get("office") or "").strip().upper() != "H":
                continue
            cid = (row.get("candidate_id") or "").strip()
            if not cid:
                continue
            rec = agg.get(cid)
            if rec is None:
                rec = {
                    "names": set(),
                    "cycles": set(),
                    "election_years": set(),
                    "states": set(),
                    "state_districts": set(),
                    "ics": set(),
                }
                agg[cid] = rec
            nm = row.get("name")
            if nm and str(nm).strip():
                rec["names"].add(str(nm).strip())
            cyc = row.get("cycle")
            if cyc is not None:
                rec["cycles"].add(int(cyc))
            eyear = row.get("election_year")
            if eyear is not None:
                rec["election_years"].add(int(eyear))
            ics_raw = row.get("incumbent_challenger_status")
            if ics_raw and str(ics_raw).strip():
                rec["ics"].add(str(ics_raw).strip().upper())
            st = (row.get("office_state") or "").strip().upper()
            if st:
                rec["states"].add(st)
                dist_raw = row.get("office_district")
                dist_str = str(dist_raw).strip() if dist_raw is not None else ""
                dist_norm = dist_str.zfill(2) if dist_str.isdigit() else None
                rec["state_districts"].add((st, dist_norm))

        for cid, rec in agg.items():
            norms: list[NormalizedPersonName] = []
            surnames: set[str] = set()
            for nm in sorted(rec["names"]):
                cleaned = _clean_fec_name(nm)
                pn = normalize_person_name(cleaned, surname_first=True if "," in cleaned else None)
                if pn.last and not pn.is_non_person:
                    norms.append(pn)
                    surnames.add(pn.last)
            if not norms:
                continue
            fec_rec = _FecCandidateRecord(
                candidate_id=cid,
                norms=tuple(norms),
                surnames=frozenset(surnames),
                cycles=frozenset(rec["cycles"]),
                election_years=frozenset(rec["election_years"]),
                states=frozenset(rec["states"]),
                state_districts=frozenset(rec["state_districts"]),
                incumbent_challenger_statuses=frozenset(rec["ics"]),
            )
            for st in fec_rec.states:
                for sur in fec_rec.surnames:
                    self._fec_by_last_state[(sur, st)].append(fec_rec)
                    for tok in sur.split():
                        if len(tok) >= 2:
                            self._fec_by_last_tok_state[(tok, st)].append(fec_rec)

        for bucket in (self._fec_by_last_state, self._fec_by_last_tok_state):
            for key, items in bucket.items():
                bucket[key] = list({item.candidate_id: item for item in items}.values())

    def _match_member(
        self,
        fn: NormalizedPersonName,
        alt_nicks: tuple[str, ...],
        state: str,
        district: str | None,
        filing_type: str,
        index_year: int | None,
        valid_date: date | None,
        *,
        has_prefix: bool,
    ) -> tuple[str | None, str, str]:
        ref_year = index_year if index_year is not None else (valid_date.year if valid_date is not None else None)
        if not fn.last or ref_year is None:
            return None, "nil", "nil_missing_name_or_year"
        target_year: int = ref_year
        is_candidate_like = (not has_prefix) and (filing_type in ("C", "D", "W", "X"))

        exact_cands = self._member_by_last_state.get((fn.last, state), [])
        seen_bg = {c.bioguide_id for c in exact_cands}
        tok_cands: list[_MemberRecord] = []
        for tok in fn.last.split():
            for cand in self._member_by_last_tok_state.get((tok, state), []):
                if cand.bioguide_id not in seen_bg:
                    seen_bg.add(cand.bioguide_id)
                    tok_cands.append(cand)

        f_given_set = {fn.first, fn.effective_given, *alt_nicks} - {""}

        def evaluate(
            cand: _MemberRecord,
            *,
            is_exact_sur: bool,
            allow_mid_as_first: bool,
            allow_mid_initial: bool,
        ) -> dict[str, Any] | None:
            state_terms = [t for t in cand.terms if t[2] == state]
            if not state_terms:
                return None
            min_s = min(t[0] for t in state_terms)
            max_e = max(t[1] for t in state_terms)

            # Never auto-link a post-departure candidate >2y after leaving office on bare name
            # (blocks father->son and deceased-member false positives; comeback campaigns resolve via FEC).
            if target_year > max_e.year + 2 or target_year < min_s.year - 10:
                return None

            sur_mode = "exact"
            eff_f_mid = fn.middle
            if not is_exact_sur:
                f_mid_toks = tuple(fn.middle.split())
                f_last_toks = tuple(fn.last.split())
                m_last_toks = tuple(cand.norm.last.split())
                m_mid_toks = tuple(cand.norm.middle.split())
                if f_mid_toks and " ".join((*f_mid_toks, *f_last_toks)) in cand.surnames:
                    sur_mode = "boundary_shift"
                    eff_f_mid = ""
                elif f_mid_toks and " ".join((f_mid_toks[-1], *f_last_toks)) in cand.surnames:
                    sur_mode = "boundary_shift"
                    eff_f_mid = " ".join(f_mid_toks[:-1])
                elif (
                    len(f_last_toks) >= 2
                    and " ".join(f_last_toks[1:]) in cand.surnames
                    and (not m_mid_toks or f_last_toks[0] == m_mid_toks[-1])
                ):
                    sur_mode = "middle_in_last"
                elif len(f_last_toks) >= 2 and f_last_toks[0] in cand.surnames:
                    sur_mode = "compound_last_prefix"
                elif len(m_last_toks) >= 2 and fn.last in m_last_toks:
                    sur_mode = "member_compound_part"
                else:
                    return None

            if suffixes_conflict(fn.suffix, cand.norm.suffix):
                return None
            # Post-term asymmetric suffix guard (e.g. "William J. Hughes Jr." vs father without suffix).
            if fn.suffix and not cand.norm.suffix and target_year > max_e.year:
                return None

            same_district = any(_districts_compatible(state, t[3], district) for t in state_terms)
            # For non-member-prefixed candidate filings (C/D/W/X), do not hijack onto an incumbent
            # actively seated in a DIFFERENT district (routes cleanly to FEC, e.g. Michael Doyle PA12,
            # Andrew Ferguson GA10).
            if (
                is_candidate_like
                and district is not None
                and not same_district
                and (
                    any(ts <= valid_date <= te for ts, te, _, _ in state_terms)
                    if valid_date is not None
                    else (min_s.year <= target_year <= max_e.year)
                )
            ):
                return None
            if target_year < min_s.year - 2:
                if sur_mode not in ("exact", "boundary_shift", "middle_in_last"):
                    return None
                if (
                    district is not None
                    and not same_district
                    and not any(f1 == f2 and len(f1) >= 3 for f1 in f_given_set for f2 in cand.firsts)
                ):
                    return None

            f_mid_full = [tok for tok in eff_f_mid.split() if len(tok) >= 2]
            if any(_first_compatible(f1, f2, allow_initial=True) for f1 in f_given_set for f2 in cand.firsts):
                if eff_f_mid and cand.norm.middle and middle_names_conflict(eff_f_mid, cand.norm.middle):
                    return None
                first_mode = "first"
            elif (
                allow_mid_as_first
                and (min_s.year - 4 <= target_year <= max_e.year + 2)
                and same_district
                and any(_first_compatible(fm, f2, allow_initial=False) for fm in f_mid_full for f2 in cand.firsts)
            ):
                first_mode = "middle_as_first"
            elif (
                allow_mid_initial
                and fn.middle_initial
                and district is not None
                and any(
                    _districts_compatible(state, t[3], district) and (t[0].year <= target_year <= t[1].year + 1)
                    for t in state_terms
                )
                and any(len(f2) >= 2 and f2[0] == fn.middle_initial[0] for f2 in cand.firsts)
            ):
                first_mode = "middle_initial_seated_district"
            else:
                return None

            if sur_mode not in ("exact", "boundary_shift", "middle_in_last") and not (
                min_s.year - 2 <= target_year <= max_e.year + 2 and same_district
            ):
                return None

            in_term_exact = False
            in_term_district = False
            in_index_year = False
            for ts, te, _, tdist in state_terms:
                if valid_date is not None and ts <= valid_date <= te:
                    in_term_exact = True
                    if _districts_compatible(state, tdist, district):
                        in_term_district = True
                if ts.year <= target_year <= te.year:
                    in_index_year = True

            is_outgoing_term = False
            if filing_type == "T" and valid_date is not None:
                for stint_end in cand.stint_ends:
                    delta = (valid_date - stint_end).days
                    if -45 <= delta <= 365:
                        is_outgoing_term = True
                        break

            yr_dist = 0 if in_index_year else min(abs(target_year - min_s.year), abs(target_year - max_e.year))
            return {
                "cand": cand,
                "sur_mode": sur_mode,
                "first_mode": first_mode,
                "in_term_exact": in_term_exact,
                "in_term_district": in_term_district,
                "in_index_year": in_index_year,
                "is_outgoing_term": is_outgoing_term,
                "yr_dist": yr_dist,
                "same_district": same_district,
                "exact_suffix_match": bool(fn.suffix and cand.norm.suffix and fn.suffix == cand.norm.suffix),
            }

        # Tiered evaluation so strong exact-first matches never compete with middle-initial fallbacks.
        scored = [s for c in exact_cands if (s := evaluate(c, is_exact_sur=True, allow_mid_as_first=False, allow_mid_initial=False)) is not None]
        if not scored:
            scored = [s for c in tok_cands if (s := evaluate(c, is_exact_sur=False, allow_mid_as_first=False, allow_mid_initial=False)) is not None]
        if not scored:
            scored = [s for c in exact_cands if (s := evaluate(c, is_exact_sur=True, allow_mid_as_first=True, allow_mid_initial=False)) is not None]
        if not scored:
            scored = [s for c in exact_cands if (s := evaluate(c, is_exact_sur=True, allow_mid_as_first=False, allow_mid_initial=True)) is not None]

        if not scored:
            return None, "nil", "nil_no_member_match"
        if len(scored) == 1:
            winner = scored[0]
            return (
                winner["cand"].bioguide_id,
                "resolved_bioguide",
                f"bioguide_{winner['sur_mode']}_{winner['first_mode']}",
            )

        # Multi-member disambiguation (e.g., father-son pairs Duncan Hunter CA52, Donald M. Payne NJ10).
        # 1. Explicit suffix stated on filing matching exactly one member (unless contradicted by active term).
        if fn.suffix:
            suf_exact = [s for s in scored if s["exact_suffix_match"]]
            if len(suf_exact) == 1:
                winner = suf_exact[0]
                if (
                    filing_type not in ("T", "C", "D", "W", "X")
                    and valid_date is not None
                    and not winner["in_term_exact"]
                    and any(s["in_term_exact"] for s in scored if s is not winner)
                ):
                    return None, "ambiguous", "bioguide_ambiguous_suffix_date_conflict"
                return winner["cand"].bioguide_id, "resolved_bioguide", "bioguide_disambig_suffix"
            if suf_exact:
                scored = suf_exact

        # 2. Termination report ('T') -> outgoing member whose service stint ended near filing_date.
        if filing_type == "T":
            if valid_date is None:
                return None, "ambiguous", "bioguide_ambiguous_missing_date"
            outgoing = [s for s in scored if s["is_outgoing_term"]]
            if len(outgoing) == 1:
                return outgoing[0]["cand"].bioguide_id, "resolved_bioguide", "bioguide_disambig_termination_date"
            return None, "ambiguous", "bioguide_ambiguous_termination"

        # 3. Exact filing_date inside [term_start, term_end].
        if valid_date is not None:
            in_term = [s for s in scored if s["in_term_exact"]]
            if len(in_term) == 1:
                winner = in_term[0]
                if (
                    filing_type == "A"
                    and not winner["in_index_year"]
                    and any(s["in_index_year"] for s in scored if s is not winner)
                ):
                    return None, "ambiguous", "bioguide_ambiguous_amendment_window_conflict"
                return winner["cand"].bioguide_id, "resolved_bioguide", "bioguide_disambig_filing_date"
            if len(in_term) > 1:
                in_td = [s for s in in_term if s["in_term_district"]]
                if len(in_td) == 1:
                    return in_td[0]["cand"].bioguide_id, "resolved_bioguide", "bioguide_disambig_filing_date_district"
                return None, "ambiguous", "bioguide_ambiguous_overlapping_terms"

        # 4. Non-in-term disambiguation (pre-term candidate filing): require clear temporal separation.
        near = [s for s in scored if s["yr_dist"] <= 2 and s["same_district"]]
        if len(near) == 1 and all(s["yr_dist"] >= 5 for s in scored if s is not near[0]):
            return near[0]["cand"].bioguide_id, "resolved_bioguide", "bioguide_disambig_district_window"

        return None, "ambiguous", "bioguide_ambiguous_multi_member"

    def _find_matching_fec_candidates(
        self,
        fn: NormalizedPersonName,
        alt_nicks: tuple[str, ...],
        state: str,
        district: str | None,
        index_year: int | None,
        valid_date: date | None,
    ) -> list[tuple[_FecCandidateRecord, bool, bool, int]]:
        if not fn.last:
            return []
        ref_year = index_year if index_year is not None else (valid_date.year if valid_date is not None else None)
        target_cycle = (ref_year + 1 if ref_year % 2 == 1 else ref_year) if ref_year is not None else None

        cands = self._fec_by_last_state.get((fn.last, state), [])
        exact_sur = True
        if not cands:
            exact_sur = False
            seen: set[str] = set()
            cands = []
            for tok in fn.last.split():
                for cand in self._fec_by_last_tok_state.get((tok, state), []):
                    if cand.candidate_id not in seen:
                        seen.add(cand.candidate_id)
                        cands.append(cand)
        if not cands:
            return []

        f_given_set = {fn.first, fn.effective_given, *alt_nicks} - {""}
        f_mid_full = [tok for tok in fn.middle.split() if len(tok) >= 2]
        matched: list[tuple[_FecCandidateRecord, bool, bool, int]] = []

        for cand in cands:
            # Candidate-wide middle-name & suffix compatibility guards: an un-middled cycle row
            # must never bypass a conflicting full middle name (or suffix) recorded on another cycle.
            if fn.middle:
                cand_middles = [cn.middle for cn in cand.norms if cn.middle]
                if cand_middles and all(middle_names_conflict(fn.middle, cm) for cm in cand_middles):
                    continue
            if fn.suffix:
                cand_suffixes = [cn.suffix for cn in cand.norms if cn.suffix]
                if cand_suffixes and all(suffixes_conflict(fn.suffix, cs) for cs in cand_suffixes):
                    continue

            best_score: tuple[bool, bool, int] | None = None
            for cn in cand.norms:
                if exact_sur:
                    if cn.last != fn.last:
                        continue
                else:
                    f_mid_toks = tuple(fn.middle.split())
                    f_last_toks = tuple(fn.last.split())
                    c_last_toks = tuple(cn.last.split())
                    ok_sur = (
                        (bool(f_mid_toks) and " ".join((*f_mid_toks, *f_last_toks)) == cn.last)
                        or (bool(f_mid_toks) and " ".join((f_mid_toks[-1], *f_last_toks)) == cn.last)
                        or (len(f_last_toks) >= 2 and (f_last_toks[0] == cn.last or f_last_toks[-1] == cn.last))
                        or (len(c_last_toks) >= 2 and fn.last in c_last_toks)
                    )
                    if not ok_sur:
                        continue
                if suffixes_conflict(fn.suffix, cn.suffix):
                    continue
                if fn.middle and cn.middle and middle_names_conflict(fn.middle, cn.middle):
                    continue
                c_given_set = {cn.first, cn.effective_given} - {""}
                c_mid_full = [tok for tok in cn.middle.split() if len(tok) >= 2]
                first_ok = any(_first_compatible(f1, f2, allow_initial=True) for f1 in f_given_set for f2 in c_given_set)
                if not first_ok:
                    first_ok = any(
                        _first_compatible(fm, f2, allow_initial=False) for fm in f_mid_full for f2 in c_given_set
                    ) or any(
                        _first_compatible(f1, cm, allow_initial=False) for f1 in f_given_set for cm in c_mid_full
                    )
                if not first_ok:
                    continue
                dist_match = any(
                    sd_st == state and _districts_compatible(state, sd_d, district)
                    for sd_st, sd_d in cand.state_districts
                )
                all_years = cand.cycles | cand.election_years
                if target_cycle is not None and all_years:
                    exact_cyc = target_cycle in all_years
                    cyc_dist = min(abs(target_cycle - y) for y in all_years)
                else:
                    exact_cyc = False
                    cyc_dist = 999
                score = (dist_match, exact_cyc, cyc_dist)
                if best_score is None or (score[0], score[1], -score[2]) > (
                    best_score[0],
                    best_score[1],
                    -best_score[2],
                ):
                    best_score = score
            if best_score is not None and best_score[2] <= 6:
                matched.append((cand, best_score[0], best_score[1], best_score[2]))
        return matched

    def _has_competing_unlinked_fec_challenger(
        self,
        bioguide_id: str,
        fn: NormalizedPersonName,
        alt_nicks: tuple[str, ...],
        state: str,
        district: str | None,
        index_year: int | None,
        valid_date: date | None,
    ) -> bool:
        """Return True if an unlinked non-incumbent FEC candidate matches the same district & cycle."""
        if district is None:
            return False
        member = self._member_by_bioguide.get(bioguide_id)
        member_fec_ids = member.fec_ids if member is not None else frozenset()
        member_pid = self._spicyentities.bioguide_to_person_id.get(bioguide_id)
        # Only triggers when the member is an active incumbent in this district during this cycle,
        # so a future member's own pre-election candidate filing is never misread as a rival challenger.
        ref_year = index_year if index_year is not None else (valid_date.year if valid_date is not None else None)
        if member is None or ref_year is None:
            return False
        seated_in_district = any(
            tst == state
            and _districts_compatible(state, tdist, district)
            and (
                (valid_date is not None and ts <= valid_date <= te)
                or (valid_date is None and ts.year <= ref_year <= te.year)
            )
            for ts, te, tst, tdist in member.terms
        )
        if not seated_in_district:
            return False

        fec_matches = self._find_matching_fec_candidates(fn, alt_nicks, state, district, index_year, valid_date)
        for cand, dist_match, exact_cyc, _cyc_dist in fec_matches:
            if not (dist_match and exact_cyc):
                continue
            if cand.candidate_id in member_fec_ids:
                continue
            cand_pid = self._spicyentities.fec_candidate_to_person_id.get(cand.candidate_id)
            if member_pid is not None and cand_pid == member_pid:
                continue
            if "I" in cand.incumbent_challenger_statuses:
                continue
            return True
        return False

    def _match_fec_candidate(
        self,
        fn: NormalizedPersonName,
        alt_nicks: tuple[str, ...],
        state: str,
        district: str | None,
        index_year: int | None,
        valid_date: date | None,
    ) -> tuple[str | None, str, str]:
        if not fn.last:
            return None, "nil", "nil_missing_surname"
        matched = self._find_matching_fec_candidates(fn, alt_nicks, state, district, index_year, valid_date)
        if not matched:
            return None, "nil", "nil_no_match"
        if len(matched) == 1:
            return matched[0][0].candidate_id, "resolved_fec_candidate", "fec_unique"

        dist_matched = [m for m in matched if m[1]]
        if len(dist_matched) == 1:
            return dist_matched[0][0].candidate_id, "resolved_fec_candidate", "fec_disambig_district"
        pool = dist_matched if dist_matched else matched

        exact_cyc_pool = [m for m in pool if m[2]]
        if len(exact_cyc_pool) == 1:
            return exact_cyc_pool[0][0].candidate_id, "resolved_fec_candidate", "fec_disambig_cycle"
        if exact_cyc_pool:
            pool = exact_cyc_pool

        min_dist = min(m[3] for m in pool)
        closest = [m for m in pool if m[3] == min_dist]
        if len(closest) == 1:
            return closest[0][0].candidate_id, "resolved_fec_candidate", "fec_disambig_cycle"

        # If all tied FEC candidate_ids resolve to the SAME canonical person in spicyentities
        # (automatic upgrade in seed-v34+), anchor deterministically on the smallest candidate_id.
        pids = {self._spicyentities.fec_candidate_to_person_id.get(m[0].candidate_id) for m in closest}
        if len(pids) == 1 and None not in pids:
            best_cid = min(m[0].candidate_id for m in closest)
            return best_cid, "resolved_fec_candidate", "fec_same_person_multi_id"

        return None, "ambiguous", "fec_ambiguous_multi_candidate"

    def resolve_filing(self, row: Mapping[str, Any]) -> dict[str, Any]:
        """Resolve a single public ``house_disclosure_filings`` header row."""
        assert_no_financial_disclosure_leakage(row.keys())
        filing_id = row.get("filing_id")
        doc_id = row.get("doc_id")
        filing_type = (row.get("filing_type") or "").strip().upper()
        index_year_raw = row.get("index_year")
        index_year = int(index_year_raw) if index_year_raw is not None else None
        raw_date = _coerce_date(row.get("filing_date"))
        valid_date = _valid_filing_date(raw_date)
        sd_norm, state, district = normalize_state_district(row.get("state_district"))

        matched_bioguide_id: str | None = None
        matched_fec_candidate_id: str | None = None
        matched_person_id: str | None = None

        if state is None:
            status = "nil"
            method = "nil_blank_state_district" if sd_norm is None else "nil_non_district_jurisdiction"
        else:
            has_prefix = bool((row.get("prefix") or "").strip())
            clean_first = _clean_filing_first(row.get("first"))
            alt_nicks = _extract_alt_nicknames(row.get("first"))
            fn = normalize_structured_person_name(
                prefix=row.get("prefix"),
                first_name=clean_first,
                last_name=row.get("last"),
                suffix=row.get("suffix"),
            )
            bg_id, st_m, meth_m = self._match_member(
                fn,
                alt_nicks,
                state,
                district,
                filing_type,
                index_year,
                valid_date,
                has_prefix=has_prefix,
            )
            if st_m == "resolved_bioguide":
                if (
                    not has_prefix
                    and filing_type in ("C", "D", "W", "X")
                    and bg_id is not None
                    and self._has_competing_unlinked_fec_challenger(
                        bg_id, fn, alt_nicks, state, district, index_year, valid_date
                    )
                ):
                    status, method = "ambiguous", "bioguide_ambiguous_challenger_collision"
                else:
                    matched_bioguide_id = bg_id
                    matched_person_id = self._spicyentities.bioguide_to_person_id.get(bg_id or "")
                    status, method = st_m, meth_m
            elif st_m == "ambiguous":
                status, method = st_m, meth_m
            else:
                fec_id, st_f, meth_f = self._match_fec_candidate(
                    fn, alt_nicks, state, district, index_year, valid_date
                )
                status, method = st_f, meth_f
                if st_f == "resolved_fec_candidate":
                    matched_fec_candidate_id = fec_id
                    matched_person_id = self._spicyentities.fec_candidate_to_person_id.get(fec_id or "")

        assert status in VALID_MATCH_STATUSES
        if status in ("ambiguous", "nil"):
            matched_person_id = None
            matched_bioguide_id = None
            matched_fec_candidate_id = None

        return {
            "filing_id": str(filing_id) if filing_id is not None else None,
            "doc_id": str(doc_id) if doc_id is not None else None,
            "filing_type": filing_type or None,
            "index_year": index_year,
            "filing_date": raw_date,
            "state_district_norm": sd_norm,
            "matched_person_id": matched_person_id,
            "matched_bioguide_id": matched_bioguide_id,
            "matched_fec_candidate_id": matched_fec_candidate_id,
            "match_status": status,
            "match_method": method,
            "spicyentities_release_id": self._spicyentities.release_id,
            "spicyentities_lock_sha256": self._spicyentities.lock_sha256,
        }

    def resolve_table(self, filings_table: pa.Table) -> pa.Table:
        """Resolve a PyArrow table of public filing headers and return a validated ``pa.Table``."""
        assert_no_financial_disclosure_leakage(filings_table.column_names)
        missing = [col for col in HOUSE_FILINGS_SAFE_COLUMNS if col not in filings_table.column_names]
        if missing:
            raise ValueError(f"house_disclosure_filings missing required header columns: {missing}")
        projected = filings_table.select(list(HOUSE_FILINGS_SAFE_COLUMNS))
        assert_no_financial_disclosure_leakage(projected.column_names)

        out_rows = [self.resolve_filing(row) for row in projected.to_pylist()]
        out_rows.sort(
            key=lambda r: (
                r["index_year"] is None,
                r["index_year"] if r["index_year"] is not None else 0,
                r["doc_id"] or "",
                r["filing_id"] or "",
            )
        )
        result = pa.Table.from_pylist(out_rows, schema=OUTPUT_SCHEMA)
        assert_no_financial_disclosure_leakage(result.column_names)
        assert_no_fec_pii_columns(result.column_names)
        return result


# ---------------------------------------------------------------------------
# Read-Only Table Loaders (Local Parquet / Local Catalog / Live HTTPS Manifests)
# ---------------------------------------------------------------------------


def _fetch_json(url: str, *, client: httpx.Client | None = None, timeout: float = 30.0) -> dict[str, Any]:
    if client is not None:
        resp = client.get(url)
        resp.raise_for_status()
        return resp.json()
    with httpx.Client(headers={"User-Agent": DEFAULT_USER_AGENT}, timeout=timeout, follow_redirects=True) as own:
        resp = own.get(url)
        resp.raise_for_status()
        return resp.json()


def _download_or_open(
    source: str | Path,
    *,
    cache_dir: Path | None = None,
    client: httpx.Client | None = None,
    timeout: float = 60.0,
) -> Path:
    text = str(source)
    if not text.startswith(("http://", "https://")):
        return Path(text)
    assert_no_financial_disclosure_leakage((), source_name=text)
    if cache_dir is None:
        raise ValueError(f"cache_dir is required to download remote Parquet URL {text!r}")
    cache_dir.mkdir(parents=True, exist_ok=True)
    digest = sha256(text.encode("utf-8")).hexdigest()[:16]
    leaf = Path(urlsplit(text).path).name or "data.parquet"
    dest = cache_dir / f"{digest}-{leaf}"
    if dest.is_file():
        return dest
    if client is not None:
        resp = client.get(text)
        resp.raise_for_status()
        payload = resp.content
    else:
        with httpx.Client(headers={"User-Agent": DEFAULT_USER_AGENT}, timeout=timeout, follow_redirects=True) as own:
            resp = own.get(text)
            resp.raise_for_status()
            payload = resp.content
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=cache_dir,
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


def read_safe_house_filings(source: str | Path | pa.Table, *, cache_dir: Path | None = None) -> pa.Table:
    """Read ONLY ``HOUSE_FILINGS_SAFE_COLUMNS`` from ``house_disclosure_filings.parquet``.

    Raises :class:`StatutoryGuardError` if the path or schema touches financial asset/transaction data,
    and :class:`ValueError` if any required safe header column is missing.
    """
    if isinstance(source, pa.Table):
        assert_no_financial_disclosure_leakage(source.column_names)
        missing = [col for col in HOUSE_FILINGS_SAFE_COLUMNS if col not in source.column_names]
        if missing:
            raise ValueError(f"house_disclosure_filings missing required header columns: {missing}")
        return source.select(list(HOUSE_FILINGS_SAFE_COLUMNS))
    assert_no_financial_disclosure_leakage((), source_name=str(source))
    local_path = _download_or_open(source, cache_dir=cache_dir)
    schema = pq.read_schema(local_path)
    assert_no_financial_disclosure_leakage(schema.names, source_name=str(local_path))
    missing = [col for col in HOUSE_FILINGS_SAFE_COLUMNS if col not in schema.names]
    if missing:
        raise ValueError(f"house_disclosure_filings ({local_path}) missing required header columns: {missing}")
    table = pq.read_table(local_path, columns=list(HOUSE_FILINGS_SAFE_COLUMNS))
    assert_no_financial_disclosure_leakage(table.column_names, source_name=str(local_path))
    return table


def read_safe_fec_candidates(source: str | Path | pa.Table, *, cache_dir: Path | None = None) -> pa.Table:
    """Read ONLY ``FEC_SAFE_COLUMNS`` from ``fec_candidate_history.parquet`` (zero residential PII)."""
    if isinstance(source, pa.Table):
        missing = [col for col in FEC_SAFE_COLUMNS if col not in source.column_names]
        if missing:
            raise ValueError(f"fec_candidate_history missing required safe columns: {missing}")
        table = source.select(list(FEC_SAFE_COLUMNS))
        assert_no_fec_pii_columns(table.column_names)
        return table
    local_path = _download_or_open(source, cache_dir=cache_dir)
    schema = pq.read_schema(local_path)
    missing = [col for col in FEC_SAFE_COLUMNS if col not in schema.names]
    if missing:
        raise ValueError(f"fec_candidate_history ({local_path}) missing required safe columns: {missing}")
    table = pq.read_table(local_path, columns=list(FEC_SAFE_COLUMNS))
    assert_no_fec_pii_columns(table.column_names)
    return table


def _file_uri_to_path(uri: str) -> Path:
    if uri.startswith("file://"):
        return Path(unquote(urlsplit(uri).path))
    return Path(uri)


def load_spicyentities_snapshot_from_tables(
    *,
    entity_identifiers: pa.Table | None = None,
    person_crosswalk: pa.Table | None = None,
    release_id: str | None = None,
    lock_sha256: str | None = None,
) -> SpicyEntitiesSnapshot:
    """Build a strictly ``publishable``-only ``SpicyEntitiesSnapshot`` from PyArrow tables.

    Fails closed (raises :class:`ValueError`) if ``entity_identifiers`` is provided without
    ``person_crosswalk`` or if ``person_crosswalk`` omits the required ``'audience'`` column.
    """
    if entity_identifiers is not None and person_crosswalk is None:
        raise ValueError(
            "person_crosswalk (with required 'audience' column) must be provided alongside "
            "entity_identifiers to enforce publishable-only visibility fail-closed"
        )
    bg_to_pid: dict[str, str] = {}
    fec_to_pid: dict[str, str] = {}
    publishable_pids: set[str] | None = None

    if person_crosswalk is not None:
        if "audience" not in person_crosswalk.column_names:
            raise ValueError(
                "person_crosswalk table is missing required 'audience' column for publishable-only enforcement"
            )
        publishable_pids = set()
        for row in person_crosswalk.to_pylist():
            if row.get("audience") != "publishable":
                continue
            pid = (row.get("person_id") or "").strip()
            if not pid.startswith("person:"):
                continue
            publishable_pids.add(pid)
            bg = (row.get("bioguide_id") or "").strip()
            if bg:
                bg_to_pid[bg] = pid
            fec = (row.get("fec_candidate_id") or "").strip()
            if fec:
                fec_to_pid[fec] = pid

    if entity_identifiers is not None:
        assert publishable_pids is not None
        needed_cols = [
            c
            for c in ("entity_kind", "source_system", "source_identifier", "person_id")
            if c in entity_identifiers.column_names
        ]
        for row in entity_identifiers.select(needed_cols).to_pylist():
            if (row.get("entity_kind") or "").strip() != "person":
                continue
            sys_name = (row.get("source_system") or "").strip()
            if sys_name not in ("bioguide", "bioguide_previous", "fec_candidate"):
                continue
            ident = (row.get("source_identifier") or "").strip()
            pid = (row.get("person_id") or "").strip()
            if not ident or not pid.startswith("person:"):
                continue
            if pid not in publishable_pids:
                continue
            if sys_name in ("bioguide", "bioguide_previous"):
                bg_to_pid[ident] = pid
            elif sys_name == "fec_candidate":
                fec_to_pid[ident] = pid

    return SpicyEntitiesSnapshot(
        release_id=release_id,
        lock_sha256=lock_sha256,
        bioguide_to_person_id=bg_to_pid,
        fec_candidate_to_person_id=fec_to_pid,
    )


def load_spicyentities_snapshot(
    *,
    manifest_url: str = DEFAULT_SPICYENTITIES_MANIFEST_URL,
    catalog_dir: str | Path | None = None,
    entity_identifiers_path: str | Path | None = None,
    person_crosswalk_path: str | Path | None = None,
    release_id: str | None = None,
    lock_sha256: str | None = None,
    cache_dir: Path | None = None,
) -> SpicyEntitiesSnapshot:
    """Load public ``spicyentities`` crosswalk maps dynamically (works across seed-v32/v33/v34)."""
    ei_path: Path | None = None
    pc_path: Path | None = None
    needs_remote = (
        (entity_identifiers_path is None and person_crosswalk_path is None and catalog_dir is None)
        or (isinstance(entity_identifiers_path, str) and entity_identifiers_path.startswith(("http://", "https://")))
        or (isinstance(person_crosswalk_path, str) and person_crosswalk_path.startswith(("http://", "https://")))
    )
    tmp_ctx = (
        tempfile.TemporaryDirectory(prefix="spicy-regs-spicyentities-")
        if (cache_dir is None and needs_remote)
        else nullcontext(None)
    )
    with tmp_ctx as tmp_dir:
        effective_cache = cache_dir if cache_dir is not None else (Path(tmp_dir) if tmp_dir is not None else None)
        if entity_identifiers_path is not None or person_crosswalk_path is not None:
            if entity_identifiers_path is not None and person_crosswalk_path is None:
                raise ValueError(
                    "person_crosswalk_path (with required 'audience' column) must be provided alongside "
                    "entity_identifiers_path to enforce publishable-only visibility fail-closed"
                )
            ei_path = (
                _download_or_open(entity_identifiers_path, cache_dir=effective_cache)
                if entity_identifiers_path
                else None
            )
            pc_path = (
                _download_or_open(person_crosswalk_path, cache_dir=effective_cache)
                if person_crosswalk_path
                else None
            )
        elif catalog_dir is not None:
            root = Path(catalog_dir).expanduser().resolve(strict=True)
            lock_file = root / "catalog.lock.json"
            if lock_file.is_file():
                lock_sha256 = lock_sha256 or sha256(lock_file.read_bytes()).hexdigest()
            ddk_file = root / "catalog.ddk.json"
            if ddk_file.is_file():
                catalog = json.loads(ddk_file.read_bytes())
                release_id = release_id or catalog.get("releaseId") or catalog.get("id")
                reps_by_ver = {r["version"]: r for r in catalog.get("representations", ())}
                vers_by_ds = {v["dataset"]: v for v in catalog.get("versions", ())}
                for alias, target in (("linked/entity-identifiers", "ei"), ("answers/person-crosswalk", "pc")):
                    ver = vers_by_ds.get(alias)
                    rep = reps_by_ver.get(ver["id"]) if ver else None
                    loc = rep.get("location") if isinstance(rep, dict) else None
                    if isinstance(loc, str) and loc.endswith(".parquet"):
                        cand = _file_uri_to_path(loc)
                        if cand.is_file():
                            if target == "ei":
                                ei_path = cand
                            else:
                                pc_path = cand
            if ei_path is None and (root / "entity_identifiers.parquet").is_file():
                ei_path = root / "entity_identifiers.parquet"
            if pc_path is None and (root / "person_crosswalk.parquet").is_file():
                pc_path = root / "person_crosswalk.parquet"
            if ei_path is None and pc_path is None:
                raise FileNotFoundError(f"No entity_identifiers.parquet or person_crosswalk.parquet found in {root}")
            if ei_path is not None and pc_path is None:
                raise ValueError(
                    f"Catalog {root} provides entity_identifiers.parquet without person_crosswalk.parquet "
                    "(required for publishable-only audience enforcement)"
                )
        else:
            with httpx.Client(headers={"User-Agent": DEFAULT_USER_AGENT}, timeout=60.0, follow_redirects=True) as client:
                manifest = _fetch_json(manifest_url, client=client)
                release_id = release_id or manifest.get("releaseId")
                lock_sha256 = lock_sha256 or manifest.get("lockSha256")
                tables = manifest.get("tables") or {}
                base_url = manifest.get("baseUrl") or manifest_url.rsplit("/", 1)[0]
                if "entity_identifiers" in tables:
                    url = tables["entity_identifiers"].get("url") or urljoin(
                        f"{base_url.rstrip('/')}/", tables["entity_identifiers"]["path"]
                    )
                    ei_path = _download_or_open(url, cache_dir=effective_cache, client=client)
                if "person_crosswalk" in tables:
                    url = tables["person_crosswalk"].get("url") or urljoin(
                        f"{base_url.rstrip('/')}/", tables["person_crosswalk"]["path"]
                    )
                    pc_path = _download_or_open(url, cache_dir=effective_cache, client=client)
            if ei_path is not None and pc_path is None:
                raise ValueError(
                    "SpicyEntities manifest provides entity_identifiers without person_crosswalk "
                    "(required for publishable-only audience enforcement)"
                )

        ei_table = (
            pq.read_table(ei_path, columns=["entity_kind", "source_system", "source_identifier", "person_id"])
            if ei_path is not None
            else None
        )
        pc_table: pa.Table | None = None
        if pc_path is not None:
            pc_schema = pq.read_schema(pc_path)
            if "audience" not in pc_schema.names:
                raise ValueError(
                    f"person_crosswalk ({pc_path}) is missing required 'audience' column for publishable-only enforcement"
                )
            pc_cols = [c for c in ("person_id", "bioguide_id", "fec_candidate_id", "audience") if c in pc_schema.names]
            pc_table = pq.read_table(pc_path, columns=pc_cols)

        return load_spicyentities_snapshot_from_tables(
            entity_identifiers=ei_table,
            person_crosswalk=pc_table,
            release_id=release_id,
            lock_sha256=lock_sha256,
        )


def _resolve_publication_v2_table_url(manifest: Mapping[str, Any], family: str, table_filename: str, base_url: str) -> str:
    fam = (manifest.get("families") or {}).get(family)
    if not isinstance(fam, Mapping):
        raise KeyError(f"Family {family!r} missing from publication.v2.json")
    prefix = str(fam["prefix"]).strip("/")
    return f"{base_url.rstrip('/')}/{prefix}/{table_filename}"


def build_house_disclosure_filer_index(
    *,
    filings: str | Path | pa.Table | None = None,
    members: str | Path | pa.Table | None = None,
    member_terms: str | Path | pa.Table | None = None,
    fec_candidates: str | Path | pa.Table | None = None,
    spicyentities: SpicyEntitiesSnapshot | None = None,
    spicyentities_manifest_url: str = DEFAULT_SPICYENTITIES_MANIFEST_URL,
    spicyentities_catalog_dir: str | Path | None = None,
    data_manifest_url: str = DEFAULT_DATA_MANIFEST_URL,
    cache_dir: Path | None = None,
) -> pa.Table:
    """Execute the read-only House PTR/disclosure filer index join and return a ``pa.Table``.

    Any omitted source (``filings``, ``members``, ``member_terms``, ``fec_candidates``) is
    resolved dynamically from ``publication.v2.json``; ``spicyentities`` is resolved
    dynamically from ``publication.v1.json`` (or ``spicyentities_catalog_dir``). When
    ``cache_dir`` is omitted and remote downloads are needed, a scoped temporary directory
    is created and cleaned up automatically.
    """
    tmp_ctx = tempfile.TemporaryDirectory(prefix="spicy-regs-house-filer-index-") if cache_dir is None else nullcontext(None)
    with tmp_ctx as tmp_dir:
        effective_cache = cache_dir if cache_dir is not None else (Path(tmp_dir) if tmp_dir is not None else None)
        manifest_v2: dict[str, Any] | None = None
        v2_base = data_manifest_url.rsplit("/", 1)[0]

        def _v2_url(family: str, filename: str) -> str:
            nonlocal manifest_v2
            if manifest_v2 is None:
                manifest_v2 = _fetch_json(data_manifest_url)
            return _resolve_publication_v2_table_url(manifest_v2, family, filename, v2_base)

        filings_src = filings if filings is not None else _v2_url("house-disclosures", "house_disclosure_filings.parquet")
        members_src = members if members is not None else _v2_url("members", "members.parquet")
        terms_src = member_terms if member_terms is not None else _v2_url("members", "member_terms.parquet")
        fec_src = fec_candidates if fec_candidates is not None else _v2_url("fec-candidate-history", "fec_candidate_history.parquet")

        filings_table = read_safe_house_filings(filings_src, cache_dir=effective_cache)
        fec_table = read_safe_fec_candidates(fec_src, cache_dir=effective_cache)

        if isinstance(members_src, pa.Table):
            members_table = members_src
        else:
            m_path = _download_or_open(members_src, cache_dir=effective_cache)
            m_schema = pq.read_schema(m_path)
            m_cols = [
                c
                for c in (
                    "bioguide_id",
                    "name_first",
                    "name_middle",
                    "name_last",
                    "name_suffix",
                    "name_nickname",
                    "name_official_full",
                    "other_names_json",
                    "fec_ids",
                )
                if c in m_schema.names
            ]
            members_table = pq.read_table(m_path, columns=m_cols)

        if isinstance(terms_src, pa.Table):
            terms_table = terms_src
        else:
            t_path = _download_or_open(terms_src, cache_dir=effective_cache)
            terms_table = pq.read_table(
                t_path,
                columns=["bioguide_id", "term_type", "term_start", "term_end", "term_state", "term_district"],
            )

        snapshot = (
            spicyentities
            if spicyentities is not None
            else load_spicyentities_snapshot(
                manifest_url=spicyentities_manifest_url,
                catalog_dir=spicyentities_catalog_dir,
                cache_dir=effective_cache,
            )
        )

        resolver = HouseDisclosureFilerResolver(
            members_rows=members_table.to_pylist(),
            member_terms_rows=terms_table.to_pylist(),
            fec_candidate_rows=fec_table.to_pylist(),
            spicyentities=snapshot,
        )
        return resolver.resolve_table(filings_table)


def register_filer_index_view(
    con: duckdb.DuckDBPyConnection,
    table: pa.Table,
    *,
    view_name: str = "house_disclosure_filer_index",
) -> str:
    """Register the read-only filer index ``pa.Table`` in a DuckDB connection for SQL querying."""
    assert_no_financial_disclosure_leakage(table.column_names)
    assert_no_fec_pii_columns(table.column_names)
    con.register(view_name, table)
    return view_name


__all__ = [
    "AT_LARGE_JURISDICTIONS",
    "DEFAULT_DATA_MANIFEST_URL",
    "DEFAULT_SPICYENTITIES_MANIFEST_URL",
    "FEC_SAFE_COLUMNS",
    "FORBIDDEN_DISCLOSURE_COLUMNS",
    "FORBIDDEN_DISCLOSURE_TABLES",
    "FORBIDDEN_FEC_PII_COLUMNS",
    "HOUSE_FILINGS_SAFE_COLUMNS",
    "OUTPUT_SCHEMA",
    "USING_SPICY_DOCS_PERSONS",
    "VALID_MATCH_STATUSES",
    "VALID_US_JURISDICTIONS",
    "HouseDisclosureFilerResolver",
    "SpicyEntitiesSnapshot",
    "StatutoryGuardError",
    "assert_no_fec_pii_columns",
    "assert_no_financial_disclosure_leakage",
    "build_house_disclosure_filer_index",
    "load_spicyentities_snapshot",
    "load_spicyentities_snapshot_from_tables",
    "normalize_state_district",
    "read_safe_fec_candidates",
    "read_safe_house_filings",
    "register_filer_index_view",
]
