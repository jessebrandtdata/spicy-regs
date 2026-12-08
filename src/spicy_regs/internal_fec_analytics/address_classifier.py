"""Address parsing, USPS canonicalization, and 6-way residential/commercial classifier.

Uses MIT-licensed ``usaddress`` (``python-crfsuite`` / ``probableparsing``) plus
anchored structural cues, building-level unit & employer concentration, optional
FEC committee street cross-check, and read-only ``SpicyEntitiesCatalog``
organization cross-check to classify EVERY electronic Schedule A address into
exactly one of:
- ``PO_BOX``
- ``COMMERCIAL_HQ``
- ``MULTI_UNIT_RESIDENTIAL``
- ``SAME_SURNAME_HOUSEHOLD``
- ``SINGLE_FAMILY_RESIDENTIAL``
- ``UNPARSED_OR_MISSING``

Strictly removes ``PO_BOX``, ``COMMERCIAL_HQ``, and ``UNPARSED_OR_MISSING`` BEFORE
Splink blocking and residential anomaly scoring, without false-positiving on
residential street names (``710 COLLEGE AVE``, ``45 BOX ELDER RD``, ``ONE OAK LN``)
or auto-erasing small residential employer-reimbursed straw-donor rings.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import duckdb
from probableparsing import RepeatedLabelError
import pyarrow as pa
import usaddress

from spicy_regs.spicyentities_client import SpicyEntitiesCatalog

#: Canonical 6-way address classification labels.
ADDR_CLASS_PO_BOX = "PO_BOX"
ADDR_CLASS_COMMERCIAL_HQ = "COMMERCIAL_HQ"
ADDR_CLASS_MULTI_UNIT_RESIDENTIAL = "MULTI_UNIT_RESIDENTIAL"
ADDR_CLASS_SAME_SURNAME_HOUSEHOLD = "SAME_SURNAME_HOUSEHOLD"
ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL = "SINGLE_FAMILY_RESIDENTIAL"
ADDR_CLASS_UNPARSED_OR_MISSING = "UNPARSED_OR_MISSING"

ALL_ADDRESS_CLASSES: tuple[str, ...] = (
    ADDR_CLASS_PO_BOX,
    ADDR_CLASS_COMMERCIAL_HQ,
    ADDR_CLASS_MULTI_UNIT_RESIDENTIAL,
    ADDR_CLASS_SAME_SURNAME_HOUSEHOLD,
    ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    ADDR_CLASS_UNPARSED_OR_MISSING,
)

#: USPS street post-type canonicalization map.
_STREET_SUFFIX_MAP: dict[str, str] = {
    "ALLEY": "ALY",
    "AVENUE": "AVE",
    "AV": "AVE",
    "BOULEVARD": "BLVD",
    "BUILDING": "BLDG",
    "BYPASS": "BYP",
    "CAUSEWAY": "CSWY",
    "CENTER": "CTR",
    "CENTRE": "CTR",
    "CIRCLE": "CIR",
    "COURT": "CT",
    "COVE": "CV",
    "CREEK": "CRK",
    "CROSSING": "XING",
    "DRIVE": "DR",
    "ESTATE": "EST",
    "EXPRESSWAY": "EXPY",
    "EXTENSION": "EXT",
    "FREEWAY": "FWY",
    "GARDEN": "GDN",
    "GARDENS": "GDNS",
    "GATEWAY": "GTWY",
    "GLEN": "GLN",
    "GREEN": "GRN",
    "GROVE": "GRV",
    "HARBOR": "HBR",
    "HEIGHTS": "HTS",
    "HIGHWAY": "HWY",
    "HILL": "HL",
    "HILLS": "HLS",
    "HOLLOW": "HOLW",
    "JUNCTION": "JCT",
    "KNOLL": "KNL",
    "LAKE": "LK",
    "LANDING": "LNDG",
    "LANE": "LN",
    "LOOP": "LOOP",
    "MANOR": "MNR",
    "MEADOW": "MDW",
    "MEADOWS": "MDWS",
    "MOUNT": "MT",
    "MOUNTAIN": "MTN",
    "PARK": "PARK",
    "PARKWAY": "PKWY",
    "PASS": "PASS",
    "PATH": "PATH",
    "PIKE": "PIKE",
    "PLACE": "PL",
    "PLAZA": "PLZ",
    "POINT": "PT",
    "PORT": "PRT",
    "RIDGE": "RDG",
    "ROAD": "RD",
    "ROUTE": "RTE",
    "ROW": "ROW",
    "RUN": "RUN",
    "SHORE": "SHR",
    "SPRING": "SPG",
    "SPRINGS": "SPGS",
    "SQUARE": "SQ",
    "STATION": "STA",
    "STREET": "ST",
    "STR": "ST",
    "SUMMIT": "SMT",
    "TERRACE": "TER",
    "TERR": "TER",
    "TRACE": "TRCE",
    "TRACK": "TRAK",
    "TRAIL": "TRL",
    "TURNPIKE": "TPKE",
    "VALLEY": "VLY",
    "VIEW": "VW",
    "VILLAGE": "VLG",
    "VISTA": "VIS",
    "WALK": "WALK",
    "WAY": "WAY",
}

#: USPS directional canonicalization map.
_DIRECTIONAL_MAP: dict[str, str] = {
    "NORTH": "N",
    "SOUTH": "S",
    "EAST": "E",
    "WEST": "W",
    "NORTHEAST": "NE",
    "NORTHWEST": "NW",
    "SOUTHEAST": "SE",
    "SOUTHWEST": "SW",
}

#: Occupancy-type canonicalization map.
_OCCUPANCY_MAP: dict[str, str] = {
    "SUITE": "STE",
    "SUITES": "STE",
    "STE": "STE",
    "FLOOR": "FL",
    "FLR": "FL",
    "FL": "FL",
    "OFFICE": "OFC",
    "OFC": "OFC",
    "ROOM": "RM",
    "RM": "RM",
    "DEPARTMENT": "DEPT",
    "DEPT": "DEPT",
    "BUILDING": "BLDG",
    "BLDG": "BLDG",
    "APARTMENT": "APT",
    "APT": "APT",
    "UNIT": "UNIT",
    "CONDO": "CONDO",
    "CONDOMINIUM": "CONDO",
    "PENTHOUSE": "PH",
    "PH": "PH",
    "LOT": "LOT",
    "TRAILER": "TRLR",
    "TRLR": "TRLR",
    "SPACE": "SPC",
    "SPC": "SPC",
    "NUMBER": "#",
    "NO": "#",
    "#": "#",
}

#: Commercial occupancy types (always commercial/office cues).
_COMMERCIAL_OCCUPANCY_TYPES: frozenset[str] = frozenset(
    {
        "STE",
        "FL",
        "OFC",
        "RM",
        "DEPT",
        "BLDG",
        "TOWER",
        "HANGAR",
        "PIER",
        "DOCK",
        "MS",
        "MAILSTOP",
        "STOP",
    }
)

#: Multi-unit residential occupancy types.
_MULTI_UNIT_OCCUPANCY_TYPES: frozenset[str] = frozenset(
    {
        "APT",
        "UNIT",
        "CONDO",
        "PH",
        "LOT",
        "TRLR",
        "SPC",
        "SLIP",
        "BSMT",
        "LOFT",
        "VILLA",
        "RES",
        "#",
    }
)

#: Anchored PO Box / Maildrop pattern: does NOT match residential street names like "45 BOX ELDER RD".
_PO_BOX_RE = re.compile(
    r"(?:^|\b)(?:P\.?\s*O\.?\s*BOX|PO\s*BOX|POST\s+OFFICE\s+BOX|P\.?\s*O\.?\s*B\.?\s+\d|"
    r"PMB\b|PRIVATE\s+MAIL\s*BOX|LOCK\s*BOX|DRAWER\s+#?[A-Z0-9]|MAIL\s*STOP\s+#?[A-Z0-9]|"
    r"PSC\s+\d+|APO\b|FPO\b|DPO\b|GENERAL\s+DELIVERY)(?:\b|$)|^\s*BOX\s+#?[0-9][A-Z0-9-]*\b",
    re.IGNORECASE,
)

_PLACEHOLDER_RE = re.compile(
    r"^(?:INFO(?:RMATION)?\s+REQUESTED|BEST\s+EFFORTS?|UNKNOWN|UNAVAILABLE|NOT\s+PROVIDED|"
    r"NONE|N/?A|REFUSED|REDACTED|ON\s+FILE|WITHHELD|NO\s+ADDRESS|ADDRESS\s+UNKNOWN|"
    r"PRIVATE|MISSING|TBD|XXX+|0+|[-./\s]+)$",
    re.IGNORECASE,
)

#: Anchored commercial building/suite/care-of cues: NEVER matches "710 COLLEGE AVE", "123 UNIVERSITY BLVD", "500 PLAZA DR".
_COMMERCIAL_TEXT_RE = re.compile(
    r"(?:^|\b)(?:STE\.?\s*#?[A-Z0-9]|SUITES?\b|FLR?\.?\s*#?[0-9]|FLOOR\s+#?[0-9A-Z]|"
    r"\d+(?:ST|ND|RD|TH)\s+FL(?:OOR|\.)?|"
    r"OFC\.?\s*#?[A-Z0-9]|OFFICE\s+(?:OF\b|#?[0-9A-Z])|"
    r"C/O\b|CARE\s+OF\b|ATTN:?|MAIL\s*STOP\b|DEPT\.?\s*[A-Z0-9]|BLDG\.?\s*[A-Z0-9]|"
    r"CORPORATE\s+(?:BLVD|DR|PKWY|CTR|CENTER|PARK|WAY|PLAZA)|"
    r"COMMERCE\s+(?:CTR|CENTER|BLVD|PKWY|DR|PARK)|"
    r"BUSINESS\s+PARK|INDUSTRIAL\s+(?:PARK|BLVD|DR|WAY|PKWY)|"
    r"HEADQUARTERS\b|\bHQ\b|EXCHANGE\s+PL(?:AZA)?\b|FINANCIAL\s+(?:CTR|CENTER|PLAZA)\b|"
    r"LAW\s+OFFICES?\b|\bLLP\b|\bPLLC\b|\bLLC\b|\bINC\.?\b|\bCORP\.?\b|\bCORPORATION\b|"
    r"CHAMBER\s+OF\s+COMMERCE)(?:\b|$)",
    re.IGNORECASE,
)

#: Anchored multi-unit residential / senior-living cues.
_MULTI_UNIT_TEXT_RE = re.compile(
    r"(?:^|\b)(?:APT\.?|APARTMENT|UNIT\s+#?[A-Z0-9]|CONDO(?:MINIUM)?|PENTHOUSE|\bPH\s*[A-Z0-9]|"
    r"LOT\s+#?[A-Z0-9]|TRLR|TRAILER|APARTMENTS|RESIDENCE\s+HALL|DORM(?:ITORY)?|"
    r"RETIREMENT|SENIOR\s+LIVING|ASSISTED\s+LIVING|CONVALESCENT|NURSING\s+HOME|"
    r"MANOR\s+HOUSE|GARDENS\s+APT)(?:\b|$)|#\s*[A-Z0-9]",
    re.IGNORECASE,
)

_STREET2_COMMERCIAL_RE = re.compile(
    r"(?:^|\b)(?:STE\.?|SUITE|FLR?\.?|FLOOR|\d+(?:ST|ND|RD|TH)\s+FL|OFC|OFFICE|DEPT|BLDG|RM|ROOM|"
    r"C/O|ATTN|MS\s+\d|MAIL\s*STOP|TOWER|PLAZA|LLP|LLC|INC|CORP|PARTNERS|LAW)(?:\b|$)",
    re.IGNORECASE,
)

_STREET2_MULTI_UNIT_RE = re.compile(
    r"(?:^|\b)(?:APT\.?|APARTMENT|UNIT|CONDO|PH\b|PENTHOUSE|LOT|TRLR|SPC|SPACE|RESIDENCE|"
    r"BLDG\s+[A-Z0-9]\s+APT)(?:\b|$)|^#\s*[A-Z0-9]|^[0-9]{1,5}[A-Z]?$",
    re.IGNORECASE,
)

#: Landmark spelled-number corporate towers ONLY (does NOT match "ONE OAK LN" or "TWO RIVERS RD").
_LEADING_SPELLED_TOWER_RE = re.compile(
    r"^(?:ONE|TWO|THREE|FOUR|FIVE)\s+[A-Z0-9\s-]+\b"
    r"(?:PLAZA|TOWER|TOWERS|CENTER|CENTRE|SQUARE|EXCHANGE|FINANCIAL|LIBERTY|WORLD\s+TRADE|"
    r"CORPORATE|COMMERCE|MICROSOFT\s+WAY|APPLE\s+PARK\s+WAY)\b|"
    r"^(?:ONE|TWO|THREE)\s+[A-Z]+\s+[A-Z]+\s+(?:PLACE|PL)\b",
    re.IGNORECASE,
)

#: Generic / non-employer / public-sector strings excluded from commercial HQ concentration.
GENERIC_NON_EMPLOYERS: frozenset[str] = frozenset(
    {
        "",
        "RETIRED",
        "NOT EMPLOYED",
        "UNEMPLOYED",
        "NONE",
        "SELF",
        "SELF EMPLOYED",
        "SELFEMPLOYED",
        "HOMEMAKER",
        "HOUSEWIFE",
        "STUDENT",
        "INFORMATION REQUESTED",
        "INFO REQUESTED",
        "INFORMATION REQUESTED PER BEST EFFORTS",
        "BEST EFFORTS",
        "NA",
        "N A",
        "REFUSED",
        "DISABLED",
        "VOLUNTEER",
        "UNKNOWN",
        "NOT APPLICABLE",
        "PRIVATE",
        "RETIREE",
        "OWNER",
        "INVESTOR",
        "CONSULTANT",
        "ENTREPRENEUR",
        "BUSINESS OWNER",
        "FREELANCE",
        "ATTORNEY",
        "LAWYER",
        "PHYSICIAN",
        "DOCTOR",
        "ENGINEER",
        "EXECUTIVE",
        "PRESIDENT",
        "CEO",
        "PARTNER",
        "DIRECTOR",
        "MANAGER",
        "PROFESSOR",
        "TEACHER",
        "WRITER",
        "ARTIST",
        "NURSE",
        "CPA",
        "ACCOUNTANT",
        "REALTOR",
        "BROKER",
        "FARMER",
        "RANCHER",
        "CLERGY",
        "MINISTER",
        # Broad public-sector / federal employers that co-occur naturally in residential areas
        "US GOVERNMENT",
        "U S GOVERNMENT",
        "UNITED STATES GOVERNMENT",
        "FEDERAL GOVERNMENT",
        "US ARMY",
        "U S ARMY",
        "UNITED STATES ARMY",
        "US NAVY",
        "U S NAVY",
        "UNITED STATES NAVY",
        "US AIR FORCE",
        "U S AIR FORCE",
        "UNITED STATES AIR FORCE",
        "US MARINE CORPS",
        "U S MARINE CORPS",
        "USMC",
        "USPS",
        "US POSTAL SERVICE",
        "U S POSTAL SERVICE",
        "UNITED STATES POSTAL SERVICE",
        "US CONGRESS",
        "U S CONGRESS",
        "US SENATE",
        "U S SENATE",
        "US HOUSE OF REPRESENTATIVES",
        "U S HOUSE OF REPRESENTATIVES",
        "DEPARTMENT OF DEFENSE",
        "DOD",
    }
)

#: Legal/entity suffixes stripped to form canonical employer roots (without truncating business names!).
_EMPLOYER_LEGAL_SUFFIXES: frozenset[str] = frozenset(
    {
        "LLC",
        "LLP",
        "PLLC",
        "LP",
        "INC",
        "INCORPORATED",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PC",
        "PA",
        "SC",
        "PLC",
        "NA",
        "FSB",
        "USA",
        "US",
        "THE",
        "USA_INC",
        "USA_LLC",
    }
)

#: Explicit corporate / law / institutional employer tokens justifying 3-surname HQ concentration.
_CORPORATE_EMPLOYER_CUE_TOKENS: frozenset[str] = frozenset(
    {
        "LLC",
        "LLP",
        "PLLC",
        "LP",
        "INC",
        "INCORPORATED",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PC",
        "PA",
        "PLC",
        "PARTNERS",
        "PARTNERSHIP",
        "PRODUCTIONS",
        "STUDIOS",
        "HOLDINGS",
        "GROUP",
        "FINANCIAL",
        "INSURANCE",
        "BANK",
        "CAPITAL",
        "ADVISORY",
        "INVESTMENTS",
        "LAW",
        "LEGAL",
        "ASSOCIATES",
        "CONSULTING",
        "MANUFACTURING",
        "INDUSTRIES",
        "COMMUNICATIONS",
        "BROADCASTING",
        "PHARMACEUTICALS",
        "ANIMATION",
        "PICTURES",
        "PROPERTIES",
        "LOGISTICS",
        "AIRLINES",
        "BIOHEALTH",
        "HEALTHCARE",
        "SYSTEMS",
        "TECHNOLOGIES",
        "SOLUTIONS",
        "UNIVERSITY",
        "HOSPITAL",
        "FOUNDATION",
        "INSTITUTE",
        "ASSOCIATION",
        "AGENCY",
        "DENTAL",
        "FIRM",
        "ENTERPRISES",
        "VENTURES",
        "PLANTING",
        "SKG",
    }
)

#: Professional office occupations (law/VC/finance/executive) used only alongside >=60% same-employer concentration.
_OFFICE_OCCUPATION_RE = (
    r"(?i)\b(attorney|lawyer|partner|counsel|lobbyist|managing\s+director|venture\s+capital|"
    r"investor|principal|executive|president|ceo|cfo|coo|chairman|vice\s+president|vp|"
    r"banker|broker|advisor|agent|accountant|cpa|director)\b"
)


@dataclass(frozen=True)
class ParsedAddress:
    """Canonicalized street address and structural cues derived via ``usaddress``."""

    canonical_street: str
    canonical_building_street: str
    unit_id: str
    has_pobox_cue: bool
    has_commercial_cue: bool
    has_multi_unit_cue: bool
    is_unparsed: bool
    usaddress_type: str


@dataclass(frozen=True)
class AddressClassificationStats:
    """Aggregated non-PII address-class distribution across an electronic slice."""

    total_rows: int
    total_distinct_addresses: int
    row_counts_by_class: dict[str, int]
    address_counts_by_class: dict[str, int]
    fec_committee_address_matches: int
    spicyentities_org_matches: int


def _clean_text(raw: str | None) -> str:
    if raw is None:
        return ""
    s = raw.strip()
    while len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        s = s[1:-1].strip()
    return "" if s == '"' else s


def _norm_token(tok: str) -> str:
    return re.sub(r"[^A-Z0-9#/-]", "", tok.upper())


def normalize_employer_root(employer: str | None) -> str:
    """Normalize an employer string to a full canonical organization root (NO prefix truncation!).

    Strips legal suffixes (``LLC``, ``LLP``, ``INC``, ``CORP``, etc.) while preserving
    the full distinguishing organization tokens so distinct businesses never collide.
    Returns ``""`` for generic/non-employer/broad-government responses.
    """
    cleaned = _clean_text(employer)
    if not cleaned:
        return ""
    # Strip parenthetical subsidiary tags like "(USA_INC)" / "(USA_LLC)"
    cleaned = re.sub(r"\([^)]*(?:INC|LLC|CORP|USA|LTD)[^)]*\)", " ", cleaned, flags=re.IGNORECASE)
    norm = re.sub(r"[^A-Z0-9 ]", " ", cleaned.upper())
    norm = re.sub(r"\s+", " ", norm).strip()
    if not norm or norm in GENERIC_NON_EMPLOYERS:
        return ""
    if "INFO" in norm and "REQUEST" in norm:
        return ""
    if norm.startswith(("SELF ", "RETIRED ", "STATE OF ", "CITY OF ", "COUNTY OF ", "COMMONWEALTH OF ")):
        return ""

    # Strip leading "THE" and trailing legal suffixes while keeping ALL core distinguishing tokens
    tokens = norm.split()
    while tokens and tokens[0] == "THE":
        tokens.pop(0)
    while tokens and tokens[-1] in _EMPLOYER_LEGAL_SUFFIXES:
        tokens.pop()
    if not tokens:
        return ""
    root = " ".join(tokens)
    if root in GENERIC_NON_EMPLOYERS or len(root) < 3:
        return ""
    return root


def has_corporate_employer_suffix(employer: str | None) -> bool:
    """Return True when ``employer`` carries an explicit corporate/law/institutional suffix or token."""
    cleaned = _clean_text(employer)
    if not cleaned:
        return False
    norm = re.sub(r"[^A-Z0-9 ]", " ", cleaned.upper())
    tokens = set(norm.split())
    return bool(tokens & _CORPORATE_EMPLOYER_CUE_TOKENS)


def _extract_usaddress_parts(combined: str) -> tuple[dict[str, str], str]:
    """Parse ``combined`` via ``usaddress.tag``, falling back cleanly on ``RepeatedLabelError``."""
    try:
        tagged, addr_type = usaddress.tag(combined)
        return dict(tagged), str(addr_type)
    except RepeatedLabelError:
        parts: dict[str, str] = {}
        for tok, label in usaddress.parse(combined):
            if label in parts:
                parts[label] = f"{parts[label]} {tok}"
            else:
                parts[label] = tok
        return parts, "Ambiguous"
    except Exception:
        return {}, "Unparsed"


def parse_and_canonicalize_address(
    street1: str | None,
    street2: str | None = None,
) -> ParsedAddress:
    """Parse ``street1`` + ``street2`` using ``usaddress`` and deterministic USPS rules."""
    s1 = _clean_text(street1)
    s2 = _clean_text(street2)
    if not s1 or _PLACEHOLDER_RE.fullmatch(s1):
        return ParsedAddress(
            canonical_street="",
            canonical_building_street="",
            unit_id="",
            has_pobox_cue=False,
            has_commercial_cue=False,
            has_multi_unit_cue=False,
            is_unparsed=True,
            usaddress_type="Missing",
        )

    s2_clean = s2 if s2 and not _PLACEHOLDER_RE.fullmatch(s2) else ""
    combined = f"{s1} {s2_clean}".strip() if s2_clean else s1
    upper_combined = re.sub(r"\s+", " ", combined.upper()).strip()

    # 1. PO Box / PMB / Lockbox / Drawer check (anchored — never matches "45 BOX ELDER RD"!)
    pobox_match = _PO_BOX_RE.search(upper_combined)
    tagged, addr_type = _extract_usaddress_parts(upper_combined)
    usps_box_type = tagged.get("USPSBoxType", "").strip()
    usps_box_id = tagged.get("USPSBoxID", "").strip()
    is_pobox = bool(pobox_match or usps_box_type or usps_box_id or addr_type == "PO Box")
    if is_pobox:
        box_num = _norm_token(usps_box_id)
        if not box_num:
            m_num = re.search(r"(?:BOX|PMB|DRAWER|LOCKBOX|PSC)\s*#?\s*([A-Z0-9-]+)", upper_combined)
            box_num = m_num.group(1) if m_num else re.sub(r"[^A-Z0-9]+", " ", upper_combined).strip()
        canon_box = f"PO BOX {box_num}".strip()
        return ParsedAddress(
            canonical_street=canon_box,
            canonical_building_street=canon_box,
            unit_id="",
            has_pobox_cue=True,
            has_commercial_cue=False,
            has_multi_unit_cue=False,
            is_unparsed=False,
            usaddress_type=addr_type if addr_type else "PO Box",
        )

    # 2. Extract building street components from usaddress
    addr_num = _norm_token(tagged.get("AddressNumber", ""))
    pre_dir_tok = _norm_token(tagged.get("StreetNamePreDirectional", ""))
    pre_dir = _DIRECTIONAL_MAP.get(pre_dir_tok, pre_dir_tok)
    pre_type_tok = _norm_token(tagged.get("StreetNamePreType", ""))
    pre_type = _STREET_SUFFIX_MAP.get(pre_type_tok, pre_type_tok)
    raw_street_name = re.sub(r"[^A-Z0-9 ]", " ", tagged.get("StreetName", "").upper())
    raw_street_name = re.sub(r"\s+", " ", raw_street_name).strip()
    post_type_tok = _norm_token(tagged.get("StreetNamePostType", ""))
    post_type = _STREET_SUFFIX_MAP.get(post_type_tok, post_type_tok)
    post_dir_tok = _norm_token(tagged.get("StreetNamePostDirectional", ""))
    post_dir = _DIRECTIONAL_MAP.get(post_dir_tok, post_dir_tok)

    occ_type_raw = _norm_token(tagged.get("OccupancyType", ""))
    occ_type = _OCCUPANCY_MAP.get(occ_type_raw, occ_type_raw)
    occ_id = re.sub(r"[^A-Z0-9-]", "", tagged.get("OccupancyIdentifier", "").upper())
    subaddr_type = _OCCUPANCY_MAP.get(
        _norm_token(tagged.get("SubaddressType", "")), _norm_token(tagged.get("SubaddressType", ""))
    )
    subaddr_id = re.sub(r"[^A-Z0-9-]", "", tagged.get("SubaddressIdentifier", "").upper())
    bldg_name = re.sub(r"[^A-Z0-9 ]", " ", tagged.get("BuildingName", "").upper()).strip()

    # Determine effective unit_id (from usaddress occupancy or non-empty street2)
    unit_parts = [p for p in (occ_type, occ_id) if p]
    if not unit_parts and (subaddr_type or subaddr_id):
        unit_parts = [p for p in (subaddr_type, subaddr_id) if p]
    unit_id = " ".join(unit_parts).strip()
    if not unit_id and s2_clean:
        unit_id = re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9# -]", " ", s2_clean.upper())).strip()

    building_tokens = [t for t in (addr_num, pre_dir, pre_type, raw_street_name, post_type, post_dir) if t]
    canonical_building = " ".join(building_tokens).strip()
    if not canonical_building:
        fallback = re.sub(r"[^A-Z0-9 ]", " ", s1.upper())
        fallback = re.sub(r"\s+", " ", fallback).strip()
        if not fallback or not re.search(r"[A-Z]", fallback):
            return ParsedAddress(
                canonical_street="",
                canonical_building_street="",
                unit_id="",
                has_pobox_cue=False,
                has_commercial_cue=False,
                has_multi_unit_cue=False,
                is_unparsed=True,
                usaddress_type="Unparsed",
            )
        canonical_building = fallback

    # Require either a numeric address number, landmark spelled tower ("ONE MERIDIAN PLAZA"), or parsed street name with digit
    has_street_anchor = bool(
        re.search(r"\d", addr_num)
        or re.match(r"^\d+", canonical_building)
        or _LEADING_SPELLED_TOWER_RE.match(canonical_building)
        or (addr_num in ("ONE", "TWO", "THREE", "FOUR", "FIVE") and bool(raw_street_name))
    )
    if not has_street_anchor and not bldg_name:
        return ParsedAddress(
            canonical_street="",
            canonical_building_street="",
            unit_id="",
            has_pobox_cue=False,
            has_commercial_cue=False,
            has_multi_unit_cue=False,
            is_unparsed=True,
            usaddress_type="Unparsed",
        )

    canonical_full = f"{canonical_building} {unit_id}".strip() if unit_id else canonical_building

    # 3. Anchored structural cue flags (NO residential street-name false positives!)
    has_commercial_cue = bool(
        occ_type in _COMMERCIAL_OCCUPANCY_TYPES
        or subaddr_type in _COMMERCIAL_OCCUPANCY_TYPES
        or _COMMERCIAL_TEXT_RE.search(upper_combined)
        or (s2_clean and _STREET2_COMMERCIAL_RE.search(s2_clean))
        or _LEADING_SPELLED_TOWER_RE.match(s1.upper())
        or bool(bldg_name and _COMMERCIAL_TEXT_RE.search(bldg_name))
    )

    has_multi_unit_cue = bool(
        not has_commercial_cue
        and (
            occ_type in _MULTI_UNIT_OCCUPANCY_TYPES
            or subaddr_type in _MULTI_UNIT_OCCUPANCY_TYPES
            or _MULTI_UNIT_TEXT_RE.search(upper_combined)
            or (s2_clean and _STREET2_MULTI_UNIT_RE.search(s2_clean))
        )
    )

    return ParsedAddress(
        canonical_street=canonical_full,
        canonical_building_street=canonical_building,
        unit_id=unit_id,
        has_pobox_cue=False,
        has_commercial_cue=has_commercial_cue,
        has_multi_unit_cue=has_multi_unit_cue,
        is_unparsed=False,
        usaddress_type=addr_type,
    )


def _load_fec_committee_building_keys(
    fec_committee_addresses_parquet: str | Path | None,
) -> pa.Table:
    """Extract normalized ``(canonical_building_street, zip5)`` keys from FEC committee registrations."""
    empty = pa.table(
        {"canonical_building_street": pa.array([], type=pa.string()), "zip5": pa.array([], type=pa.string())}
    )
    if fec_committee_addresses_parquet is None:
        return empty
    p = Path(fec_committee_addresses_parquet)
    if not p.is_file():
        return empty

    tmp_con = duckdb.connect(":memory:")
    try:
        escaped = str(p).replace("'", "''")
        cols = {str(r[0]) for r in tmp_con.execute(f"DESCRIBE SELECT * FROM read_parquet('{escaped}')").fetchall()}
        st1_col = next((c for c in ("committee_street_1", "street_1", "contributor_street1") if c in cols), None)
        st2_col = next((c for c in ("committee_street_2", "street_2", "contributor_street2") if c in cols), None)
        zip_col = next((c for c in ("committee_zip", "zip", "contributor_zip") if c in cols), None)
        if not st1_col or not zip_col:
            return empty
        st2_sql = f'"{st2_col}"' if st2_col else "NULL::VARCHAR"
        rows = tmp_con.execute(
            f"""
            SELECT DISTINCT
                trim(both '"' from trim(coalesce(CAST("{st1_col}" AS VARCHAR), ''))) AS st1,
                trim(both '"' from trim(coalesce(CAST({st2_sql} AS VARCHAR), ''))) AS st2,
                left(regexp_replace(coalesce(CAST("{zip_col}" AS VARCHAR), ''), '[^0-9]', '', 'g'), 5) AS z5
            FROM read_parquet('{escaped}')
            WHERE "{st1_col}" IS NOT NULL AND trim(CAST("{st1_col}" AS VARCHAR)) != ''
            """
        ).fetchall()
    finally:
        tmp_con.close()

    keys: set[tuple[str, str]] = set()
    for st1, st2, z5 in rows:
        if not z5 or len(z5) < 5:
            continue
        parsed = parse_and_canonicalize_address(st1, st2)
        if not parsed.is_unparsed and not parsed.has_pobox_cue and parsed.canonical_building_street:
            keys.add((parsed.canonical_building_street, z5))

    if not keys:
        return empty
    sorted_keys = sorted(keys)
    return pa.table(
        {
            "canonical_building_street": [k[0] for k in sorted_keys],
            "zip5": [k[1] for k in sorted_keys],
        }
    )


def _load_spicyentities_org_roots(
    con: duckdb.DuckDBPyConnection,
    *,
    spicyentities_catalog_dir: str | Path | None = None,
    spicyentities_catalog: SpicyEntitiesCatalog | None = None,
    extra_org_names: list[str] | None = None,
) -> pa.Table:
    """Read-only load of canonical ``spicyentities`` organization roots via ``register_duckdb_views``."""
    roots: set[str] = set()
    cat = spicyentities_catalog
    if cat is None and spicyentities_catalog_dir is not None:
        p = Path(spicyentities_catalog_dir)
        if (p / "catalog.lock.json").is_file():
            cat = SpicyEntitiesCatalog.open(p)

    if cat is not None:
        views = cat.register_duckdb_views(con, prefix="_se_addr_", audience="publishable")
        if "_se_addr_organizations" in views:
            org_rows = con.execute(
                """
                SELECT DISTINCT canonical_name
                FROM _se_addr_organizations
                WHERE canonical_name IS NOT NULL AND length(trim(canonical_name)) >= 4
                """
            ).fetchall()
            for (name,) in org_rows:
                root = normalize_employer_root(name)
                if root and (" " in root or len(root) >= 7):
                    roots.add(root)
        for v in views:
            con.execute(f"DROP VIEW IF EXISTS {v}")

    if extra_org_names:
        for name in extra_org_names:
            root = normalize_employer_root(name)
            if root:
                roots.add(root)

    if not roots:
        return pa.table({"org_root": pa.array([], type=pa.string())})
    return pa.table({"org_root": sorted(roots)})


def classify_electronic_addresses(
    con: duckdb.DuckDBPyConnection,
    input_table: str,
    *,
    output_table: str = "fec_classified_addresses",
    fec_committee_addresses_parquet: str | Path | None = None,
    spicyentities_catalog_dir: str | Path | None = None,
    spicyentities_catalog: SpicyEntitiesCatalog | None = None,
    extra_commercial_org_names: list[str] | None = None,
    preloaded_fec_committee_keys: pa.Table | None = None,
    preloaded_se_org_roots: pa.Table | None = None,
) -> AddressClassificationStats:
    """Parse and classify all addresses in ``input_table`` using ``usaddress`` + cohort signals."""
    # 1. Deduplicated address parsing
    distinct_streets = con.execute(
        f"""
        SELECT DISTINCT
            coalesce(street1_raw, '') AS street1_raw,
            coalesce(street2_raw, '') AS street2_raw
        FROM {input_table}
        """
    ).fetchall()

    st1_col: list[str] = []
    st2_col: list[str] = []
    canon_full_col: list[str] = []
    canon_bldg_col: list[str] = []
    unit_col: list[str] = []
    pobox_col: list[bool] = []
    comm_col: list[bool] = []
    multi_col: list[bool] = []
    unparsed_col: list[bool] = []
    utype_col: list[str] = []

    for s1, s2 in distinct_streets:
        parsed = parse_and_canonicalize_address(s1, s2)
        st1_col.append(s1)
        st2_col.append(s2)
        canon_full_col.append(parsed.canonical_street)
        canon_bldg_col.append(parsed.canonical_building_street)
        unit_col.append(parsed.unit_id)
        pobox_col.append(parsed.has_pobox_cue)
        comm_col.append(parsed.has_commercial_cue)
        multi_col.append(parsed.has_multi_unit_cue)
        unparsed_col.append(parsed.is_unparsed)
        utype_col.append(parsed.usaddress_type)

    parsed_tbl = pa.table(
        {
            "street1_raw": pa.array(st1_col, type=pa.string()),
            "street2_raw": pa.array(st2_col, type=pa.string()),
            "canonical_street": pa.array(canon_full_col, type=pa.string()),
            "canonical_building_street": pa.array(canon_bldg_col, type=pa.string()),
            "unit_id": pa.array(unit_col, type=pa.string()),
            "has_pobox_cue": pa.array(pobox_col, type=pa.bool_()),
            "has_commercial_cue": pa.array(comm_col, type=pa.bool_()),
            "has_multi_unit_cue": pa.array(multi_col, type=pa.bool_()),
            "is_unparsed": pa.array(unparsed_col, type=pa.bool_()),
            "usaddress_type": pa.array(utype_col, type=pa.string()),
        }
    )
    con.register("_addr_parsed_lookup", parsed_tbl)

    # 2. Deduplicated full employer root + corporate-suffix cue lookup
    distinct_emps = con.execute(
        f"SELECT DISTINCT coalesce(employer_raw, '') AS employer_raw FROM {input_table}"
    ).fetchall()
    emp_tbl = pa.table(
        {
            "employer_raw": pa.array([r[0] for r in distinct_emps], type=pa.string()),
            "employer_root": pa.array([normalize_employer_root(r[0]) for r in distinct_emps], type=pa.string()),
            "employer_has_corp_cue": pa.array(
                [has_corporate_employer_suffix(r[0]) for r in distinct_emps], type=pa.bool_()
            ),
        }
    )
    con.register("_addr_emp_lookup", emp_tbl)

    # 3. External FEC committee addresses & read-only SpicyEntities org roots
    cmte_tbl = (
        preloaded_fec_committee_keys
        if preloaded_fec_committee_keys is not None
        else _load_fec_committee_building_keys(fec_committee_addresses_parquet)
    )
    con.register("_addr_fec_cmte_keys", cmte_tbl)

    if preloaded_se_org_roots is not None:
        if extra_commercial_org_names:
            merged_roots = {str(x) for x in preloaded_se_org_roots["org_root"].to_pylist() if x}
            for name in extra_commercial_org_names:
                root = normalize_employer_root(name)
                if root:
                    merged_roots.add(root)
            se_org_tbl = pa.table({"org_root": pa.array(sorted(merged_roots), type=pa.string())})
        else:
            se_org_tbl = preloaded_se_org_roots
    else:
        se_org_tbl = _load_spicyentities_org_roots(
            con,
            spicyentities_catalog_dir=spicyentities_catalog_dir,
            spicyentities_catalog=spicyentities_catalog,
            extra_org_names=extra_commercial_org_names,
        )
    con.register("_addr_se_org_roots", se_org_tbl)

    # 4. Building-level cohort classification in DuckDB
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {output_table} AS
        WITH enriched AS (
            SELECT
                t.*,
                p.canonical_street,
                p.canonical_building_street,
                p.unit_id,
                p.has_pobox_cue,
                p.has_commercial_cue,
                p.has_multi_unit_cue,
                p.is_unparsed,
                p.usaddress_type,
                e.employer_root,
                e.employer_has_corp_cue,
                (
                    coalesce(t.employer_raw, '') IN ('RETIRED', 'RETIREE')
                    OR coalesce(t.occupation_raw, '') IN ('RETIRED', 'RETIREE')
                ) AS _is_retired,
                regexp_matches(coalesce(t.occupation_raw, ''), '{_OFFICE_OCCUPATION_RE}') AS _is_office_occ
            FROM {input_table} t
            JOIN _addr_parsed_lookup p
              ON coalesce(t.street1_raw, '') = p.street1_raw
             AND coalesce(t.street2_raw, '') = p.street2_raw
            JOIN _addr_emp_lookup e
              ON coalesce(t.employer_raw, '') = e.employer_raw
        ),
        bldg_stats AS (
            SELECT
                canonical_building_street,
                zip5,
                count(DISTINCT NULLIF(norm_last, '')) AS b_n_surnames,
                count(DISTINCT (coalesce(norm_last, '') || '|' || coalesce(norm_first, ''))) AS b_n_donors,
                count(DISTINCT NULLIF(unit_id, '')) AS b_n_distinct_units,
                bool_or(has_commercial_cue) AS b_any_commercial_cue,
                bool_or(has_multi_unit_cue) AS b_any_multi_unit_cue,
                count(DISTINCT CASE WHEN _is_retired THEN NULLIF(norm_last, '') END) AS b_retired_surnames,
                count(DISTINCT CASE WHEN _is_office_occ THEN NULLIF(norm_last, '') END) AS b_office_occ_surnames
            FROM enriched
            WHERE NOT is_unparsed AND NOT has_pobox_cue AND canonical_building_street != ''
            GROUP BY 1, 2
        ),
        bldg_emp_counts AS (
            SELECT
                canonical_building_street,
                zip5,
                employer_root,
                count(DISTINCT NULLIF(norm_last, '')) AS emp_surnames,
                bool_or(employer_has_corp_cue) AS emp_has_corp_cue
            FROM enriched
            WHERE NOT is_unparsed AND NOT has_pobox_cue AND canonical_building_street != ''
              AND employer_root != ''
            GROUP BY 1, 2, 3
        ),
        -- Also group by shared first-token brand prefix when >= 5 surnames share a corporate prefix (e.g. BWP-GULF/BWP-TEXAS, DREAMWORKS SKG/PICTURES)
        bldg_brand_counts AS (
            SELECT
                canonical_building_street,
                zip5,
                split_part(employer_root, ' ', 1) AS brand_prefix,
                count(DISTINCT NULLIF(norm_last, '')) AS brand_surnames,
                bool_or(employer_has_corp_cue) AS brand_has_corp_cue
            FROM enriched
            WHERE NOT is_unparsed AND NOT has_pobox_cue AND canonical_building_street != ''
              AND employer_root != ''
              AND length(split_part(employer_root, ' ', 1)) >= 3
              AND split_part(employer_root, ' ', 1) NOT IN (
                  'NEW', 'NORTH', 'SOUTH', 'EAST', 'WEST', 'FIRST', 'NATIONAL', 'UNITED',
                  'AMERICAN', 'LOCAL', 'CITY', 'STATE', 'COUNTY', 'GREEN', 'OAK', 'MAPLE',
                  'HARBOR', 'SUNRISE', 'SAINT', 'ROYAL', 'GENERAL', 'CENTRAL', 'PACIFIC',
                  'ATLANTIC', 'WESTERN', 'EASTERN', 'SOUTHERN', 'NORTHERN', 'METRO', 'GLOBAL'
              )
            GROUP BY 1, 2, 3
        ),
        bldg_top_emp AS (
            SELECT
                canonical_building_street,
                zip5,
                employer_root AS top_employer_root,
                emp_surnames AS top_employer_surnames,
                emp_has_corp_cue AS top_employer_has_corp_cue,
                row_number() OVER (
                    PARTITION BY canonical_building_street, zip5
                    ORDER BY emp_surnames DESC, emp_has_corp_cue DESC, employer_root ASC
                ) AS rn
            FROM bldg_emp_counts
        ),
        bldg_top_brand AS (
            SELECT
                canonical_building_street,
                zip5,
                brand_surnames AS top_brand_surnames,
                brand_has_corp_cue AS top_brand_has_corp_cue,
                row_number() OVER (
                    PARTITION BY canonical_building_street, zip5
                    ORDER BY brand_surnames DESC, brand_has_corp_cue DESC, brand_prefix ASC
                ) AS rn
            FROM bldg_brand_counts
        ),
        bldg_classified AS (
            SELECT
                b.canonical_building_street,
                b.zip5,
                b.b_n_surnames,
                b.b_n_donors,
                b.b_n_distinct_units,
                b.b_any_commercial_cue,
                b.b_any_multi_unit_cue,
                CASE WHEN b.b_n_surnames > 0 THEN CAST(b.b_retired_surnames AS DOUBLE) / b.b_n_surnames ELSE 0.0 END AS b_retired_share,
                CASE WHEN b.b_n_surnames > 0 THEN CAST(b.b_office_occ_surnames AS DOUBLE) / b.b_n_surnames ELSE 0.0 END AS b_office_occ_share,
                coalesce(te.top_employer_root, '') AS b_top_employer_root,
                coalesce(te.top_employer_surnames, 0) AS b_top_employer_surnames,
                coalesce(te.top_employer_has_corp_cue, FALSE) AS b_top_employer_has_corp_cue,
                CASE WHEN b.b_n_surnames > 0 THEN CAST(coalesce(te.top_employer_surnames, 0) AS DOUBLE) / b.b_n_surnames ELSE 0.0 END AS b_top_employer_share,
                coalesce(tb.top_brand_surnames, 0) AS b_top_brand_surnames,
                CASE WHEN b.b_n_surnames > 0 THEN CAST(coalesce(tb.top_brand_surnames, 0) AS DOUBLE) / b.b_n_surnames ELSE 0.0 END AS b_top_brand_share,
                (cm.canonical_building_street IS NOT NULL) AS is_fec_committee_address,
                (
                    se.org_root IS NOT NULL
                    AND (
                        coalesce(te.top_employer_surnames, 0) >= 5
                        OR (
                            coalesce(te.top_employer_surnames, 0) >= 3
                            AND b.b_n_surnames > 0
                            AND CAST(coalesce(te.top_employer_surnames, 0) AS DOUBLE) / b.b_n_surnames >= 0.50
                        )
                    )
                ) AS is_spicyentities_org_match
            FROM bldg_stats b
            LEFT JOIN bldg_top_emp te
              ON b.canonical_building_street = te.canonical_building_street
             AND b.zip5 = te.zip5
             AND te.rn = 1
            LEFT JOIN bldg_top_brand tb
              ON b.canonical_building_street = tb.canonical_building_street
             AND b.zip5 = tb.zip5
             AND tb.rn = 1
            LEFT JOIN (SELECT DISTINCT canonical_building_street, zip5 FROM _addr_fec_cmte_keys) cm
              ON b.canonical_building_street = cm.canonical_building_street
             AND b.zip5 = cm.zip5
            LEFT JOIN (SELECT DISTINCT org_root FROM _addr_se_org_roots) se
              ON te.top_employer_root = se.org_root
        )
        SELECT
            e.* EXCLUDE (_is_retired, _is_office_occ),
            coalesce(bc.b_n_surnames, 0) AS building_distinct_surnames,
            coalesce(bc.b_n_donors, 0) AS building_distinct_donors,
            coalesce(bc.b_n_distinct_units, 0) AS building_distinct_units,
            coalesce(bc.b_top_employer_root, '') AS building_top_employer_root,
            coalesce(bc.b_top_employer_surnames, 0) AS building_top_employer_surnames,
            coalesce(bc.b_top_employer_share, 0.0) AS building_top_employer_share,
            coalesce(bc.b_retired_share, 0.0) AS building_retired_share,
            coalesce(bc.is_fec_committee_address, FALSE) AS is_fec_committee_address,
            coalesce(bc.is_spicyentities_org_match, FALSE) AS is_spicyentities_org_match,
            CASE
                WHEN e.is_unparsed OR e.canonical_street = '' THEN '{ADDR_CLASS_UNPARSED_OR_MISSING}'
                WHEN e.has_pobox_cue THEN '{ADDR_CLASS_PO_BOX}'
                WHEN coalesce(bc.is_fec_committee_address, FALSE)
                     OR e.has_commercial_cue
                     OR (coalesce(bc.b_any_commercial_cue, FALSE) AND coalesce(bc.b_n_surnames, 0) >= 2)
                     OR (
                         coalesce(bc.b_top_employer_root, '') != ''
                         AND (
                             coalesce(bc.b_top_employer_surnames, 0) >= 5
                             OR (
                                 coalesce(bc.b_top_employer_has_corp_cue, FALSE)
                                 AND (
                                     (coalesce(bc.b_top_employer_surnames, 0) >= 3 AND coalesce(bc.b_top_employer_share, 0.0) >= 0.50)
                                     OR (coalesce(bc.b_top_employer_surnames, 0) >= 2 AND coalesce(bc.b_top_employer_share, 0.0) >= 0.60)
                                 )
                             )
                             OR (
                                 (
                                     (
                                         coalesce(bc.b_top_employer_surnames, 0) >= 3
                                         AND coalesce(bc.b_top_employer_share, 0.0) >= 0.60
                                     )
                                     OR (
                                         coalesce(bc.b_top_brand_surnames, 0) >= 3
                                         AND coalesce(bc.b_top_brand_share, 0.0) >= 0.60
                                     )
                                 )
                                 AND coalesce(bc.b_office_occ_share, 0.0) >= 0.50
                             )
                         )
                     )
                     OR (coalesce(bc.b_top_brand_surnames, 0) >= 5 AND coalesce(bc.b_top_brand_share, 0.0) >= 0.50)
                     OR coalesce(bc.is_spicyentities_org_match, FALSE)
                    THEN '{ADDR_CLASS_COMMERCIAL_HQ}'
                WHEN e.has_multi_unit_cue
                     OR coalesce(bc.b_n_distinct_units, 0) >= 2
                     OR (coalesce(bc.b_any_multi_unit_cue, FALSE) AND coalesce(bc.b_n_surnames, 0) >= 2)
                     OR (coalesce(bc.b_n_surnames, 0) >= 10 AND coalesce(bc.b_retired_share, 0.0) >= 0.70)
                     OR coalesce(bc.b_n_surnames, 0) >= 12
                    THEN '{ADDR_CLASS_MULTI_UNIT_RESIDENTIAL}'
                WHEN coalesce(bc.b_n_surnames, 0) = 1 AND coalesce(bc.b_n_donors, 0) >= 2
                    THEN '{ADDR_CLASS_SAME_SURNAME_HOUSEHOLD}'
                ELSE '{ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL}'
            END AS address_class
        FROM enriched e
        LEFT JOIN bldg_classified bc
          ON e.canonical_building_street = bc.canonical_building_street
         AND e.zip5 = bc.zip5
        """
    )

    for tmp_name in ("_addr_parsed_lookup", "_addr_emp_lookup", "_addr_fec_cmte_keys", "_addr_se_org_roots"):
        con.unregister(tmp_name)

    row_counts = {c: 0 for c in ALL_ADDRESS_CLASSES}
    addr_counts = {c: 0 for c in ALL_ADDRESS_CLASSES}
    for cls, n_rows, n_addrs in con.execute(
        f"""
        SELECT
            address_class,
            count(*) AS n_rows,
            count(DISTINCT (canonical_street || '|' || zip5)) AS n_addrs
        FROM {output_table}
        GROUP BY 1
        """
    ).fetchall():
        row_counts[str(cls)] = int(n_rows)
        addr_counts[str(cls)] = int(n_addrs)

    ext_row = con.execute(
        f"""
        SELECT
            count(*),
            count(DISTINCT (canonical_street || '|' || zip5)),
            count(DISTINCT CASE WHEN is_fec_committee_address THEN canonical_building_street || '|' || zip5 END),
            count(DISTINCT CASE WHEN is_spicyentities_org_match THEN canonical_building_street || '|' || zip5 END)
        FROM {output_table}
        """
    ).fetchone()
    assert ext_row is not None

    return AddressClassificationStats(
        total_rows=int(ext_row[0]),
        total_distinct_addresses=int(ext_row[1]),
        row_counts_by_class=row_counts,
        address_counts_by_class=addr_counts,
        fec_committee_address_matches=int(ext_row[2]),
        spicyentities_org_matches=int(ext_row[3]),
    )


def summarize_address_classes(stats: AddressClassificationStats) -> dict[str, Any]:
    """Return a strictly privacy-safe, aggregated dictionary of address-class counts."""
    return {
        "total_rows": stats.total_rows,
        "total_distinct_addresses": stats.total_distinct_addresses,
        "row_counts_by_class": dict(stats.row_counts_by_class),
        "address_counts_by_class": dict(stats.address_counts_by_class),
        "fec_committee_address_matches": stats.fec_committee_address_matches,
        "spicyentities_org_matches": stats.spicyentities_org_matches,
    }
