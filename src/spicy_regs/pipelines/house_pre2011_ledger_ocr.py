"""Deterministic local-OCR ledger consumer and verifier for pre-2011 House disbursements.

Consumes retained local ``fast-ocr`` HTML/GFM captures for historical House
Statement of Disbursements volumes (e.g. 2008 Q1 Parts 1–3, 2008 Q2 Part 1)
and replays every page deterministically through
``spicy_docs.reading.disbursement_ocr_tables``,
``spicy_docs.reading.disbursement_ocr_qa``, and
``spicy_docs.reading.house_disbursements_pdf``.

Enforces fail-closed invariants:
- Zero unverified or degraded rows leak into ``house_disbursement_pdf_rows``:
  pages failing any QA gate (confidence, row alignment, subtotal balance,
  duplicate tables, detached monetary overflow, non-``stop`` finish reason,
  missing or non-finite confidence metadata, any non-House or ``unknown``
  table, detached non-table monetary lines, prose shifted into date columns,
  or malformed amount shapes) emit ``records=[]`` with
  ``status="quarantined_local_ocr_house_ledger"`` and explicit issue codes.
- Strict threshold safety bounds (reusing
  :func:`spicy_regs.pipelines.senate_pre2011_ledger_ocr.thresholds_from_mapping`):
  refuses ``NaN``/``Inf``/``bool`` values, unknown threshold keys, non-zero
  balance tolerances, disabled duplicate/overflow guards, or relaxed
  confidence/RapidOCR thresholds.
- Exact non-financial separation: verified ``NAME | PAGE`` employee index
  pages emit ``records=[]`` with ``status="local_ocr_non_financial_index"``;
  front/back/blank pagination roles emit ``records=[]`` with
  ``status="non_financial_front_back_or_blank"``; un-OCR'd pages emit
  ``records=[]`` with ``status="pending_local_ocr_house_ledger"``.
- Verbatim raw preservation & audited normalizations: every emitted row retains
  the exact 9-key ``raw_fields`` from ``house_disbursements_observations``,
  uses ``normalize_house_fields`` + ``expand_house_ditto_payee`` with explicit
  intra-page predecessor witnesses (expanding printed ``DO`` / OCR ``D0`` only
  within the same office/program/cost-category transaction scope and failing
  closed with ``ditto_payee_unresolved_in_observation`` otherwise), and splits
  merged subtotal/next-category cells and merged ``data_source + document``
  cells only with explicit normalization audit records.
- Tamper-evident office-context carry: optional ``carried_context`` is accepted
  ONLY when backed by a SHA-256-pinned earlier qualified local-OCR origin
  witness re-parsed on replay, verified strictly adjacent (``+1`` printed
  Arabic page and ``+1`` physical page, or verified continuously through
  ``page_map``), AND verified continuously across the full page stream so carry
  can never cross a quarantined, pending, non-financial, index, or new-office
  page.
- Verified disjoint multi-part period coverage
  (``disbursement-house-multipart-coverage/1``) restricted exclusively to
  ``("house", "ledger")`` ``kind="part"`` volumes, verifying distinct
  ``part_number``s, distinct ``source_sha256``s, exact ``page_map`` coupling,
  and zero overlapping canonical Arabic printed pages across parts.

Makes zero network, API, GPU/MLX, or R2 calls.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from spicy_docs.reading.disbursement_ocr_qa import (
    PageQaResult,
    QaThresholds,
    evaluate_disbursement_ocr_page,
)
from spicy_docs.reading.disbursement_ocr_tables import (
    HOUSE_COST_CATEGORIES,
    ParsedDisbursementPage,
    ParsedDisbursementTable,
)
from spicy_docs.reading.house_disbursements_observations import CONTEXT_FIELDS, RAW_FIELDS, ROW_KINDS
from spicy_docs.reading.house_disbursements_pdf import expand_house_ditto_payee, normalize_house_fields
from spicy_regs.pipelines.congressional_disbursement_pages import pin, verify_pin
from spicy_regs.pipelines.retained_flex_ledger_ocr import (
    ALLOWED_CAPTURE_KINDS,
    CAPTURE_KIND_LOCAL_FAST_OCR,
    CAPTURE_KIND_RETAINED_FLEX,
    MAX_FLEX_ARTIFACT_BYTES,
    flex_bundle_digest,
    flex_capture_digest_summary,
    load_flex_capture_bytes,
    project_house_flex_outcome_to_html,
    validate_flex_audit_mapping,
    verify_and_decode_retained_flex_bundle,
    verify_bounded_pin,
    verify_flex_capture_pins,
)
from spicy_regs.pipelines.senate_pre2011_ledger_ocr import (
    _canonical_json_bytes,
    _collapse,
    _fmt_decimal,
    _loads_strict_json,
    _normalize_sha256,
    _parse_exact_two_decimal,
    _parse_iso_date,
    _require_bool,
    _require_finite_number,
    _sha256_bytes,
    thresholds_from_mapping,
)

RULE = "house-local-ocr-disbursement-ledger/1"
READING_METHOD = "qualified_local_ocr_house_ledger"
QUALIFICATION_SCHEMA = "source-qualified-local-ocr-house-ledger/1"
HOUSE_PAGE_MAP_SCHEMA = "house-pre2011-page-map/1"
HOUSE_MULTIPART_COVERAGE_SCHEMA = "disbursement-house-multipart-coverage/1"
PROOF_MANIFEST_SCHEMA = "house-pre2011-ledger-ocr-proof/1"

STATUS_LEDGER_READ = "local_ocr_house_ledger_read"
STATUS_NON_FINANCIAL_INDEX = "local_ocr_non_financial_index"
STATUS_QUARANTINED = "quarantined_local_ocr_house_ledger"
STATUS_FRONT_BACK_OR_BLANK = "non_financial_front_back_or_blank"
STATUS_PENDING_LOCAL_OCR = "pending_local_ocr_house_ledger"

ALLOWED_PAGE_STATUSES: frozenset[str] = frozenset(
    {
        STATUS_LEDGER_READ,
        STATUS_NON_FINANCIAL_INDEX,
        STATUS_QUARANTINED,
        STATUS_FRONT_BACK_OR_BLANK,
        STATUS_PENDING_LOCAL_OCR,
    }
)
ZERO_RECORD_STATUSES: frozenset[str] = ALLOWED_PAGE_STATUSES - {STATUS_LEDGER_READ}

QUALIFICATION_STATUS_ACCEPTED = "accepted_local_ocr"
QUALIFICATION_STATUS_NON_FINANCIAL_INDEX = "non_financial_index_local_ocr"
QUALIFICATION_STATUS_QUARANTINED = "quarantined_local_ocr"
QUALIFICATION_STATUS_EXCLUDED_ROLE = "excluded_pagination_role"
QUALIFICATION_STATUS_PENDING = "pending_local_ocr"

ALLOWED_QUALIFICATION_STATUSES: frozenset[str] = frozenset(
    {
        QUALIFICATION_STATUS_ACCEPTED,
        QUALIFICATION_STATUS_NON_FINANCIAL_INDEX,
        QUALIFICATION_STATUS_QUARANTINED,
        QUALIFICATION_STATUS_EXCLUDED_ROLE,
        QUALIFICATION_STATUS_PENDING,
    }
)
QUALIFICATION_STATUS_TO_PAGE_STATUSES: dict[str, frozenset[str]] = {
    QUALIFICATION_STATUS_ACCEPTED: frozenset({STATUS_LEDGER_READ}),
    QUALIFICATION_STATUS_NON_FINANCIAL_INDEX: frozenset({STATUS_NON_FINANCIAL_INDEX}),
    QUALIFICATION_STATUS_QUARANTINED: frozenset({STATUS_QUARANTINED}),
    QUALIFICATION_STATUS_EXCLUDED_ROLE: frozenset({STATUS_FRONT_BACK_OR_BLANK}),
    QUALIFICATION_STATUS_PENDING: frozenset({STATUS_PENDING_LOCAL_OCR}),
}

ALLOWED_HOUSE_FINANCIAL_TABLE_KINDS: frozenset[str] = frozenset({"house_ledger", "house_summary"})
ALLOWED_HEADER_BASES: frozenset[str | None] = frozenset(
    {"printed_on_page", "contiguous_local_ocr_section", "unresolved", None}
)

#: Exact retained Archive.org URLs for the 2008 Q1–Q2 House Statement of
#: Disbursements volumes verified from historical acquisition receipts.
RETAINED_PRE2011_HOUSE_URLS: dict[str, str] = {
    "house-2008-01-01-pdf-part-1": "https://archive.org/download/statementofdisbu20081unit/statementofdisbu20081unit.pdf",
    "house-2008-01-01-pdf-part-2": "https://archive.org/download/statementofdisbu20082unit/statementofdisbu20082unit.pdf",
    "house-2008-01-01-pdf-part-3": "https://archive.org/download/statementofdisbu20083unit/statementofdisbu20083unit.pdf",
    "house-2008-04-01-pdf-part-1": "https://archive.org/download/statementofdisb20081unit/statementofdisb20081unit.pdf",
}

_MONETARY_TOKEN_RE = re.compile(
    r"(?<![\d.])(?:"
    r"(?:-?\$?|\$-?)(?:\d{1,3}(?:,\d{3})+|\d{1,3}(?:\.\d{3})+|\d+)\.\d{2}"
    r"|\(\$?(?:\d{1,3}(?:,\d{3})+|\d{1,3}(?:\.\d{3})+|\d+)\.\d{2}\)"
    r")(?![\d.])"
)
_SPACED_MONEY_RE = re.compile(r"^-?\d{1,3}(?:[,\s]\d{3})*\s+\d{2}$")
_DETACHED_TOTAL_WITH_DIGITS_RE = re.compile(r"\bTOTALS\s*[:.]?\s*[-$]?\d", re.IGNORECASE)
_DETACHED_SLASH_DATE_RE = re.compile(r"\b\d{2}/\d{2}/\d{2,4}\b")
_ALPHA_RE = re.compile(r"[A-Za-z]")
_ALPHA3_RE = re.compile(r"[A-Za-z]{3,}")
_SPACE_POSTED_DATE_RE = re.compile(r"^(\d{2})\s+(\d{2})$")
_MERGED_SOURCE_DOC_RE = re.compile(r"^([A-Z][A-Z0-9])\s+([A-Z0-9][A-Z0-9\-]{4,})$")
_DITTO_TOKEN_RE = re.compile(r"^D([O0])(?:\s*\.+)?$")
_ARABIC_PAGE_RE = re.compile(r"^\(?([1-9]\d{0,4})\)?$")
_RUNNING_HEADER_RE = re.compile(
    r"^(?:STATEMENT\s+OF\s+DISBURSEMENTS(?:\s+OF\s+THE\s+HOUSE)?|ALPHABETICAL\s+INDEX\b.*)$",
    re.IGNORECASE,
)
_OFFICE_HEADING_RE = re.compile(r"^(?:(FISCAL\s+YEAR)\s+)?((?:19|20)\d{2})\s+(.+)$")
_DASH_CON_SUFFIX_RE = re.compile(r"\s*[—–\-]+\s*Con[.:]?\s*$")
_BARE_CON_SUFFIX_RE = re.compile(r"\s+Con[.:]?\s*$")
_TRAILING_DASH_RE = re.compile(r"\s*[—–]+\s*$")
_SPACED_DASH_SEP_RE = re.compile(r"\s+[—–]\s+(?!Con\b)")
_TRAILING_TOTALS_RE = re.compile(r"\bTOTALS\s*[:.]?\s*$", re.IGNORECASE)
_CLEAN_PUNCT_RE = re.compile(r"[^A-Z0-9]+")

# Canonical House organizational groups (top-level GPO indentation level 0).
_CANONICAL_ORG_GROUPS: dict[str, str] = {
    "HOUSE LEADERSHIP": "HOUSE LEADERSHIP",
    "HOUSE LEADERSHIP OFFICES": "HOUSE LEADERSHIP OFFICES",
    "MEMBERS REPRESENTATION ALLOW": "MEMBERS REPRESENTATION ALLOW",
    "MEMBERS REPRESENTATIONAL ALLOW": "MEMBERS REPRESENTATIONAL ALLOW",
    "MEMBERS REPRESENTATIONAL ALLOWANCE": "MEMBERS REPRESENTATIONAL ALLOWANCE",
    "SALARIES OFFICERS EMPLOYEES": "SALARIES, OFFICERS & EMPLOYEES",
    "SALARIES OFFICERS & EMPLOYEES": "SALARIES, OFFICERS & EMPLOYEES",
    "ALLOWANCES EXPENSES": "ALLOWANCES & EXPENSES",
    "ALLOWANCES & EXPENSES": "ALLOWANCES & EXPENSES",
    "STANDING COMMITTEES SPECIAL AND SELECT": "STANDING COMMITTEES, SPECIAL AND SELECT",
    "COMMITTEE ON APPROPRIATIONS": "COMMITTEE ON APPROPRIATIONS",
    "JOINT ITEMS": "JOINT ITEMS",
    "OTHER AUTHORIZED EMPLOYEES": "OTHER AUTHORIZED EMPLOYEES",
    "GOVERNMENT CONTRIBUTIONS": "GOVERNMENT CONTRIBUTIONS",
    "MISCELLANEOUS ITEMS": "MISCELLANEOUS ITEMS",
}

# Canonical House cost categories normalized across OCR comma/period variance.
_CANONICAL_COST_CATEGORIES: dict[str, str] = {
    _CLEAN_PUNCT_RE.sub(" ", cat.upper()).strip(): (
        "RENT, COMMUNICATION, UTILITIES" if "COMMUNICATION" in cat.upper() else cat.upper()
    )
    for cat in HOUSE_COST_CATEGORIES
}

_KNOWN_HOUSE_PROGRAMS: tuple[str, ...] = (
    "OFFICIAL EXPENSES OF MEMBERS",
    "LEADERSHIP LUMP SUM NONPERS.",
    "LEADERSHIP LUMP SUM PERSONNEL",
    "FURNITURE AND FURNISHINGS",
    "MAIL AND PACKAGE DELIVERY",
    "SENATE MAIL OPERATIONS",
    "LIBRARY OF CONGRESS",
    "ADMINISTRATION",
    "AUDIO VISUAL",
    "PERSONNEL",
    "GRAPHICS",
    "SUPPLIES",
)

# Content-addressed cache for verified immutable HouseVolumePageMap objects.
# Every caller still runs verify_pin(page_map_pin) on disk before cache lookup.
_VERIFIED_HOUSE_PAGE_MAP_CACHE: dict[tuple[str, int, str, int, str | None], HouseVolumePageMap] = {}


def _norm_key(text: str) -> str:
    return _CLEAN_PUNCT_RE.sub(" ", text.upper()).strip()


def _canonical_cost_category(text: str) -> str | None:
    return _CANONICAL_COST_CATEGORIES.get(_norm_key(text))


def _canonical_org_group(text: str) -> str | None:
    cleaned = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", text)).strip()
    # Allow bare trailing "Con" ONLY when immediately following a known org group.
    cleaned_bare = _BARE_CON_SUFFIX_RE.sub("", cleaned).strip()
    return _CANONICAL_ORG_GROUPS.get(_norm_key(cleaned)) or _CANONICAL_ORG_GROUPS.get(_norm_key(cleaned_bare))


def _validate_century(value: Any) -> int:
    if type(value) is not int or value % 100 != 0 or not 1900 <= value <= 9900:
        raise ValueError(f"House two_digit_year_century must be an explicit whole century, got {value!r}")
    return value


def _is_arabic_page_next(prev_label: str | None, curr_label: str | None) -> bool:
    if not prev_label or not curr_label:
        return False
    m_prev = _ARABIC_PAGE_RE.fullmatch(prev_label.strip())
    m_curr = _ARABIC_PAGE_RE.fullmatch(curr_label.strip())
    if m_prev is None or m_curr is None:
        return False
    return int(m_curr.group(1)) == int(m_prev.group(1)) + 1


def _parse_arabic_page_int(label: str | None) -> int | None:
    if not label:
        return None
    m = _ARABIC_PAGE_RE.fullmatch(label.strip())
    return int(m.group(1)) if m is not None else None


@dataclass(frozen=True)
class HousePageMapEntry:
    """One verified physical-page record in a pre-2011 House volume page map."""

    physical_page: int
    printed_page: str | None
    section_role: str
    is_front_or_back_matter: bool = False
    is_non_financial_index: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "physical_page": self.physical_page,
            "printed_page": self.printed_page,
            "section_role": self.section_role,
            "is_front_or_back_matter": self.is_front_or_back_matter,
            "is_non_financial_index": self.is_non_financial_index,
        }


@dataclass(frozen=True)
class HouseVolumePageMap:
    """Complete, tamper-evident physical-to-printed page map for one House PDF part."""

    source_id: str
    source_sha256: str
    source_byte_size: int
    physical_page_count: int
    part_number: int
    period_start: str
    period_end: str
    entries: tuple[HousePageMapEntry, ...]

    def by_physical_page(self) -> dict[int, HousePageMapEntry]:
        return {entry.physical_page: entry for entry in self.entries}

    def canonical_arabic_printed_pages(self) -> set[int]:
        pages: set[int] = set()
        for entry in self.entries:
            if entry.is_front_or_back_matter:
                continue
            num = _parse_arabic_page_int(entry.printed_page)
            if num is not None:
                pages.add(num)
        return pages

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": HOUSE_PAGE_MAP_SCHEMA,
            "source_id": self.source_id,
            "source_sha256": self.source_sha256,
            "source_byte_size": self.source_byte_size,
            "physical_page_count": self.physical_page_count,
            "part_number": self.part_number,
            "period_start": self.period_start,
            "period_end": self.period_end,
            "entries": [entry.to_dict() for entry in self.entries],
        }


def load_and_verify_house_page_map(
    page_map_pin: Mapping[str, Any],
    *,
    expected_source_sha256: str,
    expected_physical_page_count: int,
    expected_source_id: str | None = None,
    expected_part_number: int | None = None,
) -> HouseVolumePageMap:
    """Verify pin and internal integrity of a ``house-pre2011-page-map/1`` file."""
    if type(expected_physical_page_count) is not int or expected_physical_page_count < 1:
        raise ValueError(
            f"expected_physical_page_count must be a positive integer, got {expected_physical_page_count!r}"
        )
    if expected_part_number is not None and (type(expected_part_number) is not int or expected_part_number < 1):
        raise ValueError(f"expected_part_number must be a positive integer, got {expected_part_number!r}")
    if expected_source_id is not None and (not isinstance(expected_source_id, str) or not expected_source_id.strip()):
        raise ValueError(f"expected_source_id must be a non-empty string, got {expected_source_id!r}")

    path = verify_pin(dict(page_map_pin))
    norm_sha = _normalize_sha256(expected_source_sha256, field_name="expected_source_sha256")
    cache_key = (
        str(page_map_pin["sha256"]),
        int(page_map_pin["bytes"]),
        norm_sha,
        expected_physical_page_count,
        expected_source_id,
    )
    cached = _VERIFIED_HOUSE_PAGE_MAP_CACHE.get(cache_key)
    if cached is not None:
        if expected_part_number is not None and cached.part_number != expected_part_number:
            raise ValueError(
                f"House page_map part_number {cached.part_number} differs from expected {expected_part_number}"
            )
        return cached

    raw = _loads_strict_json(path.read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping) or raw.get("schema") != HOUSE_PAGE_MAP_SCHEMA:
        raise ValueError(f"Expected House page_map schema {HOUSE_PAGE_MAP_SCHEMA!r}")

    pm_sha = _normalize_sha256(raw.get("source_sha256"), field_name="page_map.source_sha256")
    if pm_sha != norm_sha:
        raise ValueError("House page_map source_sha256 differs from selected original")
    pm_bytes = raw.get("source_byte_size")
    if type(pm_bytes) is not int or pm_bytes < 1:
        raise ValueError("House page_map source_byte_size must be a positive integer")
    pm_phys = raw.get("physical_page_count")
    if type(pm_phys) is not int or pm_phys != expected_physical_page_count:
        raise ValueError(
            f"House page_map physical_page_count {pm_phys!r} differs from expected {expected_physical_page_count}"
        )
    pm_part = raw.get("part_number")
    if type(pm_part) is not int or pm_part < 1:
        raise ValueError(f"House page_map part_number must be a positive integer, got {pm_part!r}")
    if expected_part_number is not None and pm_part != expected_part_number:
        raise ValueError(f"House page_map part_number {pm_part} differs from expected {expected_part_number}")
    pm_sid = raw.get("source_id")
    if not isinstance(pm_sid, str) or not pm_sid.strip():
        raise ValueError("House page_map source_id must be a non-empty string")
    if expected_source_id is not None and pm_sid != expected_source_id:
        raise ValueError(f"House page_map source_id {pm_sid!r} differs from expected {expected_source_id!r}")
    p_start = _parse_iso_date(str(raw.get("period_start") or ""), field_name="page_map.period_start")
    p_end = _parse_iso_date(str(raw.get("period_end") or ""), field_name="page_map.period_end")
    if p_end < p_start:
        raise ValueError("House page_map period_end precedes period_start")

    raw_entries: Any = raw.get("entries")
    if not isinstance(raw_entries, list) or len(raw_entries) != expected_physical_page_count:
        raise ValueError(
            f"House page_map must contain exactly {expected_physical_page_count} entries covering pages 1..N"
        )

    entries: list[HousePageMapEntry] = []
    seen_arabic: set[int] = set()
    for expected_idx, raw_item in enumerate(raw_entries, 1):
        if not isinstance(raw_item, Mapping):
            raise ValueError(f"House page_map entry {expected_idx} must be a mapping")
        item: dict[str, Any] = {str(k): v for k, v in raw_item.items()}
        phys = item.get("physical_page")
        if type(phys) is not int or phys != expected_idx:
            raise ValueError(
                f"House page_map entry {expected_idx} physical_page must equal {expected_idx}, got {phys!r}"
            )
        printed = item.get("printed_page")
        if printed is not None and (not isinstance(printed, str) or not printed.strip()):
            raise ValueError(f"House page_map entry {expected_idx} printed_page must be non-empty str or None")
        role = item.get("section_role")
        if not isinstance(role, str) or not role.strip():
            raise ValueError(f"House page_map entry {expected_idx} section_role must be non-empty str")
        is_fb = _require_bool(
            item.get("is_front_or_back_matter", False),
            field_name=f"page_map[{expected_idx}].is_front_or_back_matter",
        )
        is_idx = _require_bool(
            item.get("is_non_financial_index", False),
            field_name=f"page_map[{expected_idx}].is_non_financial_index",
        )
        if is_fb and is_idx:
            raise ValueError(
                f"House page_map entry {expected_idx} cannot be both front/back matter and non-financial index"
            )
        if not is_fb:
            arabic = _parse_arabic_page_int(printed)
            if arabic is None:
                raise ValueError(
                    f"House page_map non-front/back entry {expected_idx} requires a positive Arabic printed_page, "
                    f"got {printed!r}"
                )
            if arabic in seen_arabic:
                raise ValueError(f"House page_map duplicates canonical printed Arabic page {arabic}")
            seen_arabic.add(arabic)
        entries.append(
            HousePageMapEntry(
                physical_page=phys,
                printed_page=printed.strip() if isinstance(printed, str) else None,
                section_role=role.strip(),
                is_front_or_back_matter=is_fb,
                is_non_financial_index=is_idx,
            )
        )

    verified = HouseVolumePageMap(
        source_id=pm_sid,
        source_sha256=pm_sha,
        source_byte_size=pm_bytes,
        physical_page_count=pm_phys,
        part_number=pm_part,
        period_start=p_start.isoformat(),
        period_end=p_end.isoformat(),
        entries=tuple(entries),
    )
    _VERIFIED_HOUSE_PAGE_MAP_CACHE[cache_key] = verified
    return verified


def verify_house_source_part_coverage(source: Mapping[str, Any]) -> tuple[HouseVolumePageMap, dict[str, Any]]:
    """Verify a single House ``kind='part'`` source's ``part_coverage`` pin & observation coupling."""
    if source.get("chamber") != "house":
        raise ValueError("House part_coverage is restricted to chamber='house'")
    if source.get("kind") != "part":
        raise ValueError("House part_coverage requires source kind='part'")
    cov = source.get("part_coverage")
    if not isinstance(cov, Mapping) or cov.get("schema") != HOUSE_MULTIPART_COVERAGE_SCHEMA:
        raise ValueError(f"Expected part_coverage schema {HOUSE_MULTIPART_COVERAGE_SCHEMA!r}")
    part_no = cov.get("part_number")
    if type(part_no) is not int or part_no < 1:
        raise ValueError(f"House part_coverage part_number must be a positive integer, got {part_no!r}")
    source_part_no = source.get("part_number")
    if source_part_no is not None and (type(source_part_no) is not int or source_part_no != part_no):
        raise ValueError(f"Source part_number {source_part_no!r} differs from part_coverage {part_no!r}")
    phys = source.get("physical_page_count")
    if type(phys) is not int or phys < 1:
        raise ValueError("House part_coverage requires positive integer physical_page_count on source")
    source_byte_size = source.get("source_byte_size")
    if type(source_byte_size) is not int or source_byte_size < 1:
        raise ValueError("House part_coverage requires positive integer source_byte_size on source")
    pm_pin_raw = cov.get("page_map")
    if not isinstance(pm_pin_raw, Mapping):
        raise ValueError("House part_coverage requires pinned page_map")
    pm_pin = dict(pm_pin_raw)

    pm = load_and_verify_house_page_map(
        pm_pin,
        expected_source_sha256=str(source["source_sha256"]),
        expected_physical_page_count=phys,
        expected_source_id=str(source["id"]),
        expected_part_number=part_no,
    )
    if pm.source_byte_size != source_byte_size:
        raise ValueError("House part_coverage page_map source_byte_size differs from source")
    if pm.period_start != source.get("period_start") or pm.period_end != source.get("period_end"):
        raise ValueError("House part_coverage page_map report period differs from source")

    declared_pages = pm.canonical_arabic_printed_pages()
    if not declared_pages:
        raise ValueError("House part_coverage page_map declares zero canonical Arabic printed pages")
    p_start_cov = cov.get("printed_page_start")
    p_end_cov = cov.get("printed_page_end")
    if (
        type(p_start_cov) is not int
        or type(p_end_cov) is not int
        or p_start_cov != min(declared_pages)
        or p_end_cov != max(declared_pages)
    ):
        raise ValueError("House part_coverage printed_page_start/end differs from verified page_map")

    # Couple structured_observations strictly to this exact page_map and prohibit native fallback
    # on front/back matter or index pages.
    selected_obs = source.get("structured_observations") or []
    selected_by_page = {item["page"]: item for item in selected_obs}
    for item in selected_obs:
        if item.get("page_map") != pm_pin:
            raise ValueError(
                f"House structured_observation page {item.get('page')} page_map pin differs from source part_coverage"
            )
    reading_pages = source.get("reading_pages") or list(range(1, phys + 1))
    by_phys = pm.by_physical_page()
    for pno in reading_pages:
        if pno not in selected_by_page:
            entry = by_phys[pno]
            if entry.is_front_or_back_matter or entry.is_non_financial_index:
                raise ValueError(
                    f"House part_coverage prohibits native fallback on non-ledger page {pno} ({entry.section_role})"
                )

    return pm, pm_pin


def verify_house_multipart_disjoint_coverage(group: Sequence[Mapping[str, Any]]) -> None:
    """Verify that multiple House ``kind='part'`` volumes sharing a report period are strictly disjoint."""
    if len(group) < 2:
        return
    periods = {(src.get("period_start"), src.get("period_end")) for src in group}
    if len(periods) != 1:
        raise ValueError("Multi-part House sources sharing a partition must share exact (period_start, period_end)")

    seen_ids: set[str] = set()
    seen_parts: set[int] = set()
    seen_shas: set[str] = set()
    seen_printed: dict[int, str] = {}

    for src in group:
        pm, _ = verify_house_source_part_coverage(src)
        if pm.source_id in seen_ids:
            raise ValueError(f"Duplicate House source_id {pm.source_id!r} in multi-part report period")
        seen_ids.add(pm.source_id)
        if pm.part_number in seen_parts:
            raise ValueError(f"Duplicate House part_number {pm.part_number} in multi-part report period")
        seen_parts.add(pm.part_number)
        if pm.source_sha256 in seen_shas:
            raise ValueError(f"Duplicate House source_sha256 {pm.source_sha256} in multi-part report period")
        seen_shas.add(pm.source_sha256)

        for arabic in sorted(pm.canonical_arabic_printed_pages()):
            prior = seen_printed.get(arabic)
            if prior is not None:
                raise ValueError(
                    f"House multi-part overlap on printed page {arabic} between {prior!r} and {pm.source_id!r}"
                )
            seen_printed[arabic] = pm.source_id


def _extract_capture_confidence(capture: Mapping[str, Any]) -> tuple[dict[str, float] | None, list[str]]:
    """Extract and strictly validate 3-field finite ``logprob_confidence`` from a House capture."""
    meta = capture.get("metadata")
    meta_lp = meta.get("logprob_confidence") if isinstance(meta, Mapping) else None
    top_lp = capture.get("logprob_confidence")
    source_lp = meta_lp if isinstance(meta_lp, Mapping) else top_lp if isinstance(top_lp, Mapping) else None
    if source_lp is None:
        return None, ["local_ocr_missing_confidence_metadata"]

    out: dict[str, float] = {}
    for key in ("p05_logprob", "min_window_logprob", "low_conf_frac"):
        if key not in source_lp or source_lp[key] is None:
            return None, ["local_ocr_missing_confidence_metadata"]
        try:
            out[key] = _require_finite_number(source_lp[key], field_name=f"logprob_confidence.{key}")
        except ValueError:
            return None, ["local_ocr_invalid_confidence_metadata"]

    if out["p05_logprob"] > 0.0 or out["min_window_logprob"] > 0.0 or not 0.0 <= out["low_conf_frac"] <= 1.0:
        return None, ["local_ocr_invalid_confidence_metadata"]

    # If top-level p05_logprob is also present, verify it is finite and consistent.
    if "p05_logprob" in capture and capture["p05_logprob"] is not None:
        try:
            top_p05 = _require_finite_number(capture["p05_logprob"], field_name="capture.p05_logprob")
        except ValueError:
            return None, ["local_ocr_invalid_confidence_metadata"]
        if abs(top_p05 - out["p05_logprob"]) > 1e-4:
            return None, ["local_ocr_inconsistent_confidence_metadata"]

    return out, []


def _extract_table_gap_lines(raw_text: str, tables: Sequence[ParsedDisbursementTable]) -> list[list[str]]:
    """Return cleaned non-table lines immediately preceding each parsed table (pre-table & inter-table).

    ``gap_lines[0]`` holds lines strictly BEFORE ``tables[0]``; ``gap_lines[i]`` for
    ``i >= 1`` holds lines strictly BETWEEN ``tables[i - 1]`` and ``tables[i]``.
    Trailing text after the last table is intentionally excluded from heading assignment.
    """
    if not tables:
        return []
    result: list[list[str]] = []
    prev_end = 0
    for table in tables:
        start = max(prev_end, int(table.raw_table.start_offset))
        segment = raw_text[prev_end:start]
        lines: list[str] = []
        for raw_line in segment.splitlines():
            stripped = _collapse(raw_line)
            if not stripped:
                continue
            if stripped.startswith("|") and stripped.endswith("|"):
                continue
            lines.append(stripped)
        result.append(lines)
        prev_end = max(start, int(table.raw_table.end_offset))
    return result


def _has_detached_financial_line(non_table_lines: Sequence[str]) -> bool:
    """Return True if any non-table line holds detached monetary, subtotal, or dated voucher content."""
    for raw_line in non_table_lines:
        line = _collapse(raw_line)
        if not line or _RUNNING_HEADER_RE.match(line) or _ARABIC_PAGE_RE.fullmatch(line):
            continue
        if (
            _MONETARY_TOKEN_RE.search(line)
            or _SPACED_MONEY_RE.fullmatch(line)
            or _DETACHED_TOTAL_WITH_DIGITS_RE.search(line)
            or _DETACHED_SLASH_DATE_RE.search(line)
        ):
            return True
    return False


_SPLIT_HEADING_NORMALIZATION_RULES: frozenset[str] = frozenset(
    {
        "split-merged-house-total-and-heading",
        "house-inline-summary-program-heading",
    }
)


def _heading_row_has_financial_content(
    raw_cells: Sequence[str],
    raw_heading: str,
    normalizations: Sequence[Any] = (),
) -> bool:
    """Return True if a heading row contains a misclassified subtotal or monetary literal.

    Synthetic heading rows split out of a valid merged heading+financial row by
    ``spicy_docs`` retain the parent row's ``raw_cells`` for provenance while
    putting only the pure heading text in ``raw_fields``; for those split rows,
    validate ``raw_heading`` directly so valid split headings are preserved.
    """
    if (
        _DETACHED_TOTAL_WITH_DIGITS_RE.search(raw_heading)
        or _MONETARY_TOKEN_RE.search(raw_heading)
        or _SPACED_MONEY_RE.fullmatch(_collapse(raw_heading))
        or _TRAILING_TOTALS_RE.search(raw_heading)
    ):
        return True
    is_split_heading = any(
        (norm.get("rule") if isinstance(norm, Mapping) else norm) in _SPLIT_HEADING_NORMALIZATION_RULES
        for norm in normalizations
    )
    if is_split_heading:
        return False
    for cell in raw_cells:
        c = _collapse(cell)
        if not c:
            continue
        if _MONETARY_TOKEN_RE.search(c) or _SPACED_MONEY_RE.fullmatch(c) or _TRAILING_TOTALS_RE.search(c):
            return True
    return False


def _extract_printed_page_from_non_table(non_table_lines: Sequence[str]) -> str | None:
    """Extract a standalone Arabic printed page number from non-table header/footer lines."""
    candidates: list[str] = []
    for raw_line in non_table_lines:
        cleaned = _collapse(raw_line)
        if not cleaned or _RUNNING_HEADER_RE.match(cleaned):
            continue
        match = _ARABIC_PAGE_RE.fullmatch(cleaned)
        if match is not None:
            candidates.append(match.group(1))
    unique = list(dict.fromkeys(candidates))
    return unique[0] if len(unique) == 1 else None


def _split_house_heading_segments(raw_heading: str) -> list[str]:
    """Split a House heading cell/line into clean atomic hierarchy lines."""
    segments: list[str] = []
    for chunk in raw_heading.replace("\\n", "\n").splitlines():
        for raw_sub in _SPACED_DASH_SEP_RE.split(chunk):
            line = _TRAILING_DASH_RE.sub("", _collapse(raw_sub)).strip()
            if not line or _RUNNING_HEADER_RE.match(line) or _ARABIC_PAGE_RE.fullmatch(line):
                continue
            # Handle merged "<GROUP>[—Con.] <YEAR OFFICE>" on one line, e.g.
            # "MEMBERS REPRESENTATION ALLOW—Con. 2008 HON. RODNEY ALEXANDER—Con."
            year_match = re.search(r"\b(?:FISCAL\s+YEAR\s+)?(?:19|20)\d{2}\s+[A-Z]", line)
            if year_match is not None and year_match.start() > 0:
                prefix = _TRAILING_DASH_RE.sub("", line[: year_match.start()]).strip()
                suffix = _TRAILING_DASH_RE.sub("", line[year_match.start() :]).strip()
                if _canonical_org_group(prefix) is not None:
                    segments.append(prefix)
                    line = suffix
            # Handle merged "<YEAR OFFICE> OFFICIAL EXPENSES OF MEMBERS"
            m_oem = re.search(r"\s+(OFFICIAL\s+EXPENSES\s+OF\s+MEMBERS)$", line)
            if m_oem is not None and m_oem.start() > 0:
                left_oem = _TRAILING_DASH_RE.sub("", line[: m_oem.start()]).strip()
                if left_oem:
                    segments.append(left_oem)
                segments.append(m_oem.group(1))
                continue
            # Handle merged "<PROGRAM> <CANONICAL_COST_CATEGORY>" (e.g.
            # "FURNITURE AND FURNISHINGS TRANSPORTATION OF THINGS" or "GRAPHICS EQUIPMENT")
            split_done = False
            if _canonical_cost_category(line) is None and _canonical_org_group(line) is None:
                for known_cat_norm, canon_cat in sorted(
                    _CANONICAL_COST_CATEGORIES.items(), key=lambda kv: len(kv[0]), reverse=True
                ):
                    cat_words = known_cat_norm.split()
                    pattern = re.compile(
                        r"\s+" + r"[\s,\.]+".join(re.escape(w) for w in cat_words) + r"$", re.IGNORECASE
                    )
                    m_cat = pattern.search(line)
                    if m_cat is not None and m_cat.start() > 0:
                        left = _TRAILING_DASH_RE.sub("", line[: m_cat.start()]).strip()
                        if left:
                            segments.append(left)
                            segments.append(canon_cat)
                            split_done = True
                            break
            if not split_done:
                segments.append(line)
    return segments


def _apply_house_heading_line(
    line: str,
    state: dict[str, Any],
    *,
    origin: dict[str, Any],
) -> bool:
    """Apply one atomic House heading line to hierarchy ``state``; return True if office/group declared."""
    raw = _collapse(line)
    if not raw or _RUNNING_HEADER_RE.match(raw) or _ARABIC_PAGE_RE.fullmatch(raw):
        return False

    stripped_con = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", raw)).strip()
    continued = bool(_DASH_CON_SUFFIX_RE.search(raw))
    if not continued and _BARE_CON_SUFFIX_RE.search(stripped_con):
        stripped_con = _TRAILING_DASH_RE.sub("", _BARE_CON_SUFFIX_RE.sub("", stripped_con)).strip()
        continued = True

    # 1. Canonical cost category (level 3)
    canon_cat = _canonical_cost_category(stripped_con)
    if canon_cat is not None:
        state["cost_category"] = canon_cat
        state["last_payee"] = None
        return False

    # 2. Canonical organizational group (level 0)
    canon_group = _canonical_org_group(raw)
    if canon_group is not None:
        group_continued = bool(continued or _BARE_CON_SUFFIX_RE.search(raw))
        if not group_continued or state["organizational_group"] != canon_group:
            state.update(
                organization=None,
                fiscal_or_legislative_year=None,
                program=None,
                cost_category=None,
                office_origin=None,
                last_payee=None,
            )
        state["organizational_group"] = canon_group
        state["group_printed_on_page"] = True
        return True

    # 3. Office / Organization + Year (level 1): "[FISCAL YEAR ]YYYY <ORG>[—Con.]"
    office_match = _OFFICE_HEADING_RE.fullmatch(stripped_con)
    if office_match is not None:
        fy_prefix, year_str, org_name = office_match.groups()
        year_label = ("FISCAL YEAR " if fy_prefix else "") + year_str
        org_clean = _TRAILING_DASH_RE.sub("", _collapse(org_name)).strip()
        # Check for trailing known program fused onto an office line (e.g.
        # "FISCAL YEAR 2006 COMMUNICATIONS ADMINISTRATION")
        trailing_prog: str | None = None
        for prog in _KNOWN_HOUSE_PROGRAMS:
            if org_clean.upper().endswith(" " + prog) and len(org_clean) > len(prog) + 1:
                org_clean = _TRAILING_DASH_RE.sub("", org_clean[: -(len(prog) + 1)]).strip()
                trailing_prog = prog
                break
        if not continued or (state["organization"], state["fiscal_or_legislative_year"]) != (org_clean, year_label):
            state.update(program=None, cost_category=None, last_payee=None)
        office_origin_dict = {**deepcopy(origin), "group_printed_on_page": bool(state.get("group_printed_on_page"))}
        state.update(
            organization=org_clean,
            fiscal_or_legislative_year=year_label,
            office_origin=office_origin_dict,
        )
        if trailing_prog is not None:
            state["program"] = trailing_prog
            state["cost_category"] = None
        return True

    # 4. Program heading (level 2): known program OR plausible alphabetic heading when an office
    # is active (never fabricate organization, and refuse numeric/TOTALS noise as a program!).
    upper = stripped_con.upper()
    if (
        _ALPHA3_RE.search(stripped_con) is not None
        and "TOTALS" not in upper
        and _MONETARY_TOKEN_RE.search(stripped_con) is None
        and (upper in _KNOWN_HOUSE_PROGRAMS or state["organization"] is not None)
    ):
        if not continued or state["program"] != stripped_con:
            state["cost_category"] = None
            state["last_payee"] = None
        state["program"] = stripped_con
        return False

    return False


def _detect_merged_subtotal_next_category(raw_cells: Sequence[str]) -> tuple[str | None, str | None]:
    """Detect ``('', '', 'EQUIPMENT', ..., 'SUPPLIES AND MATERIALS TOTALS:', '14,078.55')``.

    Returns ``(next_cost_category, cleaned_subtotal_label)`` if and only if an
    earlier non-empty cell is an exact canonical House cost category and a later
    non-empty cell ends with ``TOTALS``.
    """
    non_empty = [(idx, _collapse(cell)) for idx, cell in enumerate(raw_cells) if _collapse(cell)]
    if len(non_empty) < 3:
        return None, None
    # Find the rightmost TOTALS cell before monetary cells.
    totals_pos = None
    for pos, (_, text) in enumerate(non_empty):
        if _TRAILING_TOTALS_RE.search(text):
            totals_pos = pos
    if totals_pos is None or totals_pos == 0:
        return None, None
    earlier_texts = [text for _, text in non_empty[:totals_pos]]
    if len(earlier_texts) != 1:
        return None, None
    next_cat = _canonical_cost_category(earlier_texts[0])
    if next_cat is None:
        return None, None
    return next_cat, non_empty[totals_pos][1]


def _parse_money_cell_optional(cell_text: str | None, *, field_name: str) -> str | None:
    if cell_text is None or cell_text == "":
        return None
    dec = _parse_exact_two_decimal(cell_text, field_name=field_name)
    return _fmt_decimal(dec)


def _extract_house_page_initial_headings(
    parsed: ParsedDisbursementPage,
    *,
    gap_lines_by_table: Sequence[Sequence[str]],
) -> tuple[dict[str, Any], bool]:
    """Scan pre-table / inter-table lines and leading in-table headings before the first data row.

    Returns ``(context_dict, declared_own_office_or_group)``.
    """
    state: dict[str, Any] = {
        **dict.fromkeys(CONTEXT_FIELDS),
        "office_origin": None,
        "group_printed_on_page": False,
        "last_payee": None,
    }
    declared = False
    for table_pos, t in enumerate(parsed.tables):
        gap_lines = gap_lines_by_table[table_pos] if table_pos < len(gap_lines_by_table) else ()
        for idx, raw_line in enumerate(gap_lines):
            for seg in _split_house_heading_segments(raw_line):
                if _apply_house_heading_line(seg, state, origin={"table_gap": table_pos, "line": idx}):
                    declared = True
        for row in t.rows:
            if row.row_kind in {"header", "blank"}:
                continue
            if row.row_kind == "heading":
                raw_h = row.raw_fields.get("heading") or row.raw_fields.get("description") or ""
                for seg in _split_house_heading_segments(raw_h):
                    if _apply_house_heading_line(
                        seg,
                        state,
                        origin={"table": t.table_index, "row": row.row_index},
                    ):
                        declared = True
                continue
            # Stop at the first financial row.
            return state, declared
    return state, declared


def _map_house_tables(
    tables: Sequence[ParsedDisbursementTable],
    *,
    gap_lines_by_table: Sequence[Sequence[str]],
    source_sha256: str,
    source_page: int,
    report_period_start: date,
    report_period_end: date,
    two_digit_year_century: int,
    initial_context: Mapping[str, Any] | None = None,
    initial_office_origin: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[str], bool, dict[str, Any] | None]:
    """Map verified ``house_ledger`` / ``house_summary`` tables into exact House PDF rows.

    Returns ``(records, quarantine_reasons, hard_quarantine, ending_context)`` where
    ``ending_context`` reflects the exact re-parsable office context active at the
    bottom of this page (or ``None`` if closed by detail ``OFFICE TOTALS:`` or unresolved).
    """
    period = (report_period_start, report_period_end)
    state: dict[str, Any] = {
        **{k: (initial_context.get(k) if initial_context else None) for k in CONTEXT_FIELDS},
        "office_origin": deepcopy(dict(initial_office_origin)) if initial_office_origin else None,
        "group_printed_on_page": False,
        "last_payee": None,
    }

    records: list[dict[str, Any]] = []
    quarantine_reasons: list[str] = []
    visual_row = 0

    for table_pos, table in enumerate(tables):
        gap_lines = gap_lines_by_table[table_pos] if table_pos < len(gap_lines_by_table) else ()
        for idx, raw_line in enumerate(gap_lines):
            for seg in _split_house_heading_segments(raw_line):
                _apply_house_heading_line(
                    seg,
                    state,
                    origin={"source_page": source_page, "table_gap": table_pos, "line": idx},
                )
        for row in table.rows:
            if row.row_kind in {"header", "blank"}:
                continue
            if row.row_kind == "heading":
                raw_h = row.raw_fields.get("heading") or row.raw_fields.get("description") or ""
                if _heading_row_has_financial_content(row.raw_cells, raw_h, row.normalizations):
                    quarantine_reasons.append("local_ocr_monetary_heading_row")
                    return [], list(dict.fromkeys(quarantine_reasons)), True, None
                for seg in _split_house_heading_segments(raw_h):
                    _apply_house_heading_line(
                        seg,
                        state,
                        origin={"source_page": source_page, "table": table.table_index, "row": row.row_index},
                    )
                continue

            if row.row_kind == "transaction":
                kind = "transaction"
            elif row.row_kind == "summary":
                kind = "summary"
            elif row.row_kind == "subtotal":
                kind = "subtotal"
            elif row.row_kind == "office_total":
                kind = "organization_total"
            else:
                quarantine_reasons.append(f"local_ocr_unsupported_house_row_kind:{row.row_kind}")
                return [], list(dict.fromkeys(quarantine_reasons)), True, None

            if kind not in ROW_KINDS:
                quarantine_reasons.append(f"local_ocr_unsupported_house_row_kind:{kind}")
                return [], list(dict.fromkeys(quarantine_reasons)), True, None

            # Preserve exact 9-key raw_fields verbatim.
            raw = {field: str(row.raw_fields.get(field) or "") for field in RAW_FIELDS}
            normalizations: list[dict[str, Any]] = []
            for norm in row.normalizations:
                if isinstance(norm, Mapping):
                    normalizations.append(deepcopy(dict(norm)))
                elif isinstance(norm, str):
                    normalizations.append({"rule": norm})

            # Fail closed if alphabetic prose shifted into a date column on a transaction row.
            if kind == "transaction":
                for date_col in ("transaction_date", "service_start_date", "service_end_date"):
                    if raw[date_col] and _ALPHA_RE.search(raw[date_col]):
                        quarantine_reasons.append("local_ocr_shifted_date_column_prose")
                        return [], list(dict.fromkeys(quarantine_reasons)), True, None

            # Validate exact monetary cells & row-kind amount invariants.
            try:
                ytd = _parse_money_cell_optional(row.values.get("ytd_amount"), field_name="ytd_amount")
                qtd = _parse_money_cell_optional(row.values.get("qtd_amount"), field_name="qtd_amount")
            except ValueError:
                quarantine_reasons.append("local_ocr_invalid_row_amount_shape")
                return [], list(dict.fromkeys(quarantine_reasons)), True, None

            if ytd is None and qtd is None:
                quarantine_reasons.append("local_ocr_invalid_row_amount_shape")
                return [], list(dict.fromkeys(quarantine_reasons)), True, None
            if kind == "transaction" and (qtd is None or ytd is not None):
                quarantine_reasons.append("local_ocr_invalid_row_amount_shape")
                return [], list(dict.fromkeys(quarantine_reasons)), True, None

            # Prepare normalization input copy without mutating verbatim raw_fields.
            norm_input = dict(raw)
            if kind == "transaction":
                m_space = _SPACE_POSTED_DATE_RE.fullmatch(norm_input["transaction_date"].strip())
                if m_space is not None:
                    fixed_tx_date = f"{m_space.group(1)}-{m_space.group(2)}"
                    norm_input["transaction_date"] = fixed_tx_date
                    if not any(n.get("rule") == "house-posted-date-space-separator" for n in normalizations):
                        normalizations.append(
                            {
                                "rule": "house-posted-date-space-separator",
                                "raw_before": raw["transaction_date"],
                                "normalized_after": fixed_tx_date,
                            }
                        )
                if not norm_input["document"].strip() and norm_input["data_source"].strip():
                    m_sd = _MERGED_SOURCE_DOC_RE.fullmatch(norm_input["data_source"].strip())
                    if m_sd is not None:
                        ds_val, doc_val = m_sd.group(1), m_sd.group(2)
                        norm_input["data_source"] = ds_val
                        norm_input["document"] = doc_val
                        normalizations.append(
                            {
                                "rule": "house-split-merged-source-and-document",
                                "raw_before": raw["data_source"],
                                "normalized_after": {"data_source": ds_val, "document": doc_val},
                            }
                        )

            next_cost_category: str | None = None
            if kind == "subtotal":
                next_cost_category, cleaned_sub_label = _detect_merged_subtotal_next_category(row.raw_cells)
                if next_cost_category is not None and cleaned_sub_label is not None:
                    norm_input["description"] = cleaned_sub_label
                    normalizations.append(
                        {
                            "rule": "house-split-merged-subtotal-next-category",
                            "raw_before": raw["description"],
                            "normalized_after": cleaned_sub_label,
                            "next_cost_category": next_cost_category,
                        }
                    )

            values, field_issues = normalize_house_fields(
                norm_input,
                row_kind=kind,
                period=period,
                century=two_digit_year_century,
            )
            row_issues = list(dict.fromkeys([*row.issues, *field_issues]))

            visual_row += 1
            origin = {
                "method": READING_METHOD,
                "source_sha256": source_sha256,
                "page": source_page,
                "table": table.table_index,
                "row": row.row_index,
                "visual_row": visual_row,
            }

            if kind == "transaction":
                raw_vendor = raw["vendor_name"].strip()
                ditto_match = _DITTO_TOKEN_RE.fullmatch(raw_vendor)
                if ditto_match is not None:
                    prior = state["last_payee"]
                    expanded, payee_audit = expand_house_ditto_payee(prior)
                    values["vendor_name"] = expanded
                    if payee_audit:
                        audit_entry = dict(payee_audit[0])
                        audit_entry["raw_before"] = raw_vendor
                        if ditto_match.group(1) == "0":
                            audit_entry["rule"] = "printed-ditto-payee-ocr-zero"
                        normalizations.append(audit_entry)
                    else:
                        row_issues.append("ditto_payee_unresolved_in_observation")
                else:
                    state["last_payee"] = (
                        {"value": values["vendor_name"], "origin": origin} if values["vendor_name"] else None
                    )
            else:
                state["last_payee"] = None

            # Record explicit context-unresolved flags matching house_disbursements_observations.
            if state["organization"] is None:
                row_issues.append("office_context_unresolved")
            required_context = CONTEXT_FIELDS if kind == "transaction" else CONTEXT_FIELDS[:3]
            for ctx_field in required_context:
                if state[ctx_field] is None:
                    row_issues.append(ctx_field + "_context_unresolved")

            record = {
                "line": visual_row,
                "row_kind": kind,
                "source_role": f"{table.table_kind}_{kind}",
                **{field: state[field] for field in CONTEXT_FIELDS},
                **values,
                "amount": qtd if kind == "transaction" else None,
                "ytd_amount": ytd,
                "qtd_amount": qtd,
                "raw_fields": raw,
                "word_indices": None,
                "office_origin": deepcopy(state["office_origin"]),
                "normalizations": normalizations,
                "repairs": [],
                "source_origin": {
                    "method": READING_METHOD,
                    "table": table.table_index,
                    "row": row.row_index,
                    "visual_row": visual_row,
                    "table_kind": table.table_kind,
                    "raw_cells": list(row.raw_cells),
                },
                "issues": list(dict.fromkeys(row_issues)),
            }
            records.append(record)

            # Advance / reset hierarchy AFTER emitting totals.
            if kind == "subtotal":
                if next_cost_category is not None:
                    state["cost_category"] = next_cost_category
                else:
                    # A completed category or program subtotal closes the active cost_category
                    # so it cannot bleed into a subsequent section or continuation page.
                    state["cost_category"] = None
            elif kind == "organization_total":
                if ytd is not None:
                    # 2-column YTD+QTD summary OFFICE TOTALS: introduces that SAME office's
                    # itemized detail ledger immediately below without repeating the Member header.
                    state.update(
                        program=None,
                        cost_category=None,
                        last_payee=None,
                    )
                else:
                    # Detail-ledger OFFICE TOTALS: (QTD-only) terminates the office section.
                    state.update(
                        organization=None,
                        fiscal_or_legislative_year=None,
                        program=None,
                        cost_category=None,
                        office_origin=None,
                        last_payee=None,
                    )

    ending_origin = state.get("office_origin")
    printed_here = isinstance(ending_origin, Mapping) and ending_origin.get("source_page") == source_page
    ending_context: dict[str, Any] | None = None
    if state.get("organization") is not None:
        ending_context = {
            "organizational_group": state["organizational_group"] if state.get("group_printed_on_page") else None,
            "organization": state["organization"],
            "fiscal_or_legislative_year": state["fiscal_or_legislative_year"],
            "program": state["program"],
            "cost_category": state["cost_category"],
            "printed_on_page": printed_here,
        }
    return records, [], False, ending_context


def _parse_dec_opt(value: Any, *, field_name: str) -> Decimal | None:
    if value is None or value == "":
        return None
    return _parse_exact_two_decimal(str(value), field_name=field_name)


def _verify_house_post_map_arithmetic(
    tables: Sequence[ParsedDisbursementTable],
    *,
    gap_lines_by_table: Sequence[Sequence[str]],
    tolerance: Decimal,
) -> list[str]:
    """Verify House detail subtotals, summary subtotals, and OFFICE TOTALS across gap headings & multi-table pages.

    ``spicy_docs.reading.disbursement_ocr_qa.check_house_table`` evaluates each HTML
    ``<table>`` in isolation and only flips ``office_started_on_page`` /
    ``program_started_on_page`` / ``detail_section_started_on_page`` on *in-table*
    heading rows. Retained Flex projections (and multi-table local captures) place
    office/program/category headings in ``<p>`` blocks outside ``<table>`` and split
    summary and detail blocks into separate tables. This deterministic post-map pass
    enforces the same exact-``Decimal`` accounting invariants across full-page
    ``(gap_lines, table.rows)`` order.
    """
    office_started_on_page = False
    office_detail_complete = False
    office_program_totals: list[tuple[Decimal, Decimal]] = []
    office_summary_qtd: Decimal | None = None
    office_detail_tx_sum = Decimal("0.00")
    office_detail_has_rows = False

    current_program: str | None = None
    program_started_on_page = False
    program_summary_rows: list[tuple[Decimal, Decimal]] = []
    summary_programs_seen: set[str | None] = set()
    summary_category_qtd: dict[tuple[str | None, str], Decimal] = {}
    summary_category_qtd_ambiguous: set[tuple[str | None, str]] = set()
    detail_program_explicit = False

    detail_section_started_on_page = False
    detail_section_label: str | None = None
    detail_amounts: list[Decimal] = []
    last_heading_was_cont = False
    office_leading_continuation = False
    reasons: list[str] = []

    def _on_heading(raw_heading: str) -> None:
        nonlocal office_started_on_page, office_detail_complete, office_program_totals
        nonlocal office_summary_qtd, office_detail_tx_sum, office_detail_has_rows
        nonlocal current_program, program_started_on_page, program_summary_rows
        nonlocal summary_programs_seen, summary_category_qtd, summary_category_qtd_ambiguous
        nonlocal detail_program_explicit, detail_section_started_on_page
        nonlocal detail_section_label, detail_amounts, last_heading_was_cont, office_leading_continuation

        for seg in _split_house_heading_segments(raw_heading):
            raw = _collapse(seg)
            if not raw or _RUNNING_HEADER_RE.match(raw) or _ARABIC_PAGE_RE.fullmatch(raw):
                continue
            stripped_con = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", raw)).strip()
            is_cont = bool(_DASH_CON_SUFFIX_RE.search(raw) or _BARE_CON_SUFFIX_RE.search(raw))
            last_heading_was_cont = is_cont

            canon_cat = _canonical_cost_category(stripped_con)
            if canon_cat is not None:
                detail_section_started_on_page = (not is_cont) and (not office_leading_continuation)
                detail_section_label = canon_cat
                detail_amounts = []
                continue

            if _canonical_org_group(raw) is not None:
                if not is_cont:
                    office_started_on_page = False
                    office_detail_complete = False
                    office_leading_continuation = False
                    office_program_totals = []
                    office_summary_qtd = None
                    office_detail_tx_sum = Decimal("0.00")
                    office_detail_has_rows = False
                    current_program = None
                    program_started_on_page = False
                    program_summary_rows = []
                    summary_programs_seen = set()
                    summary_category_qtd = {}
                    summary_category_qtd_ambiguous = set()
                    detail_program_explicit = False
                    detail_section_started_on_page = False
                    detail_section_label = None
                    detail_amounts = []
                continue

            office_match = _OFFICE_HEADING_RE.fullmatch(stripped_con)
            if office_match is not None:
                org_clean = _TRAILING_DASH_RE.sub("", _collapse(office_match.group(3))).strip()
                trailing_prog: str | None = None
                for prog in _KNOWN_HOUSE_PROGRAMS:
                    if org_clean.upper().endswith(" " + prog) and len(org_clean) > len(prog) + 1:
                        trailing_prog = prog
                        break
                office_started_on_page = not is_cont
                office_detail_complete = not is_cont
                office_leading_continuation = is_cont
                office_program_totals = []
                office_summary_qtd = None
                office_detail_tx_sum = Decimal("0.00")
                office_detail_has_rows = False
                current_program = trailing_prog
                program_started_on_page = not is_cont
                program_summary_rows = []
                summary_programs_seen = set()
                summary_category_qtd = {}
                summary_category_qtd_ambiguous = set()
                detail_program_explicit = trailing_prog is not None
                detail_section_started_on_page = not is_cont
                detail_section_label = None
                detail_amounts = []
                continue

            upper = stripped_con.upper()
            if (
                _ALPHA3_RE.search(stripped_con) is not None
                and "TOTALS" not in upper
                and _MONETARY_TOKEN_RE.search(stripped_con) is None
            ):
                current_program = upper
                program_started_on_page = (not is_cont) and (not office_leading_continuation)
                program_summary_rows = []
                detail_program_explicit = True
                detail_section_started_on_page = (not is_cont) and (not office_leading_continuation)
                detail_section_label = None
                detail_amounts = []

    for table_pos, table in enumerate(tables):
        gap_lines = gap_lines_by_table[table_pos] if table_pos < len(gap_lines_by_table) else ()
        for raw_line in gap_lines:
            _on_heading(raw_line)
        for row in table.rows:
            if row.row_kind in {"header", "blank"}:
                continue
            if row.row_kind == "heading":
                raw_h = row.raw_fields.get("heading") or row.raw_fields.get("description") or ""
                _on_heading(raw_h)
                continue

            office_leading_continuation = False
            ytd_val = _parse_dec_opt(row.values.get("ytd_amount"), field_name="ytd_amount")
            qtd_val = _parse_dec_opt(row.values.get("qtd_amount"), field_name="qtd_amount")

            if row.row_kind == "summary":
                detail_section_started_on_page = False
                cat_raw = _collapse(row.raw_fields.get("description", ""))
                cat_canon = _canonical_cost_category(cat_raw) or cat_raw.upper()
                if not program_summary_rows and not last_heading_was_cont and cat_canon == "PERSONNEL COMPENSATION":
                    program_started_on_page = True
                if ytd_val is not None and qtd_val is not None:
                    program_summary_rows.append((ytd_val, qtd_val))
                    summary_programs_seen.add(current_program)
                    sum_key = (current_program, cat_canon)
                    if sum_key in summary_category_qtd:
                        summary_category_qtd_ambiguous.add(sum_key)
                    else:
                        summary_category_qtd[sum_key] = qtd_val
                continue

            if row.row_kind == "transaction":
                if qtd_val is not None:
                    detail_amounts.append(qtd_val)
                    office_detail_tx_sum += qtd_val
                    office_detail_has_rows = True
                continue

            if row.row_kind == "subtotal":
                scope = row.context.get("subtotal_scope")
                if scope == "summary_program" or (ytd_val is not None and qtd_val is not None):
                    detail_section_started_on_page = False
                    if ytd_val is not None and qtd_val is not None:
                        if program_started_on_page and program_summary_rows:
                            ytd_sum = sum((p[0] for p in program_summary_rows), Decimal("0.00"))
                            qtd_sum = sum((p[1] for p in program_summary_rows), Decimal("0.00"))
                            if abs(ytd_sum - ytd_val) > tolerance or abs(qtd_sum - qtd_val) > tolerance:
                                reasons.append("house_summary_subtotal_mismatch")
                        office_program_totals.append((ytd_val, qtd_val))
                    program_summary_rows = []
                    program_started_on_page = False
                elif qtd_val is not None:
                    next_cat, cleaned_sub_label = _detect_merged_subtotal_next_category(row.raw_cells)
                    sub_desc = cleaned_sub_label or _collapse(row.raw_fields.get("description", ""))
                    sub_cat = _canonical_cost_category(_TRAILING_TOTALS_RE.sub("", sub_desc).strip())
                    if detail_section_started_on_page and (
                        sub_cat is not None or (detail_section_label is None and detail_amounts)
                    ):
                        computed = sum(detail_amounts, Decimal("0.00"))
                        if abs(computed - qtd_val) > tolerance:
                            reasons.append("house_section_subtotal_mismatch")
                        if (
                            detail_section_label is not None
                            and sub_cat == detail_section_label
                            and (detail_program_explicit or len(summary_programs_seen) <= 1)
                        ):
                            lookup_prog = (
                                current_program
                                if detail_program_explicit
                                else (next(iter(summary_programs_seen)) if len(summary_programs_seen) == 1 else None)
                            )
                            dkey = (lookup_prog, detail_section_label)
                            if dkey in summary_category_qtd and dkey not in summary_category_qtd_ambiguous:
                                if abs(qtd_val - summary_category_qtd[dkey]) > tolerance:
                                    reasons.append("house_detail_vs_summary_mismatch")
                    detail_amounts = []
                    if next_cat is not None:
                        detail_section_started_on_page = True
                        detail_section_label = next_cat
                    else:
                        detail_section_started_on_page = False
                        detail_section_label = None
                continue

            if row.row_kind == "office_total":
                if ytd_val is not None and qtd_val is not None:
                    if office_started_on_page:
                        all_pairs = [
                            *office_program_totals,
                            *(program_summary_rows if program_started_on_page else []),
                        ]
                        if all_pairs:
                            ytd_sum = sum((p[0] for p in all_pairs), Decimal("0.00"))
                            qtd_sum = sum((p[1] for p in all_pairs), Decimal("0.00"))
                            if abs(ytd_sum - ytd_val) > tolerance or abs(qtd_sum - qtd_val) > tolerance:
                                reasons.append("house_office_total_mismatch")
                    office_summary_qtd = qtd_val
                    office_program_totals = []
                    program_summary_rows = []
                    program_started_on_page = False
                    office_started_on_page = False
                    detail_section_started_on_page = False
                    detail_program_explicit = False
                elif qtd_val is not None:
                    if office_detail_complete:
                        if office_detail_has_rows and abs(office_detail_tx_sum - qtd_val) > tolerance:
                            reasons.append("house_office_total_mismatch")
                        if office_summary_qtd is not None and abs(office_summary_qtd - qtd_val) > tolerance:
                            reasons.append("house_office_total_mismatch")
                    office_started_on_page = False
                    office_detail_complete = False
                    office_program_totals = []
                    office_summary_qtd = None
                    office_detail_tx_sum = Decimal("0.00")
                    office_detail_has_rows = False
                    program_summary_rows = []
                    program_started_on_page = False
                    summary_programs_seen = set()
                    summary_category_qtd = {}
                    summary_category_qtd_ambiguous = set()
                    detail_program_explicit = False
                    detail_section_started_on_page = False
                    detail_section_label = None
                    detail_amounts = []

    return list(dict.fromkeys(reasons))


def _expected_house_flex_degrees(page_map_entry: HousePageMapEntry | None) -> int:
    """Return the mandatory clockwise rotation for a House retained-Flex page (0 index, 90 ledger)."""
    return 0 if (page_map_entry is not None and page_map_entry.is_non_financial_index) else 90


def _reconciliation_digest(page: Mapping[str, Any]) -> str:
    payload = {
        "rule": page["rule"],
        "reading_method": page["reading_method"],
        "source_sha256": page["source_sha256"],
        "source_byte_size": page["source_byte_size"],
        "page": page["page"],
        "source_page": page["source_page"],
        "physical_pages": page["physical_pages"],
        "printed_page": page["printed_page"],
        "report_period_start": page["report_period_start"],
        "report_period_end": page["report_period_end"],
        "status": page["status"],
        "header_basis": page["header_basis"],
        "header": page["header"],
        "records": page["records"],
        "issues": page["issues"],
        "ocr_audit": page["structured_provenance"]["ocr_audit"],
        "context_origin": page["structured_provenance"]["context_origin"],
        "ending_context": page["structured_provenance"]["ending_context"],
    }
    return _sha256_bytes(_canonical_json_bytes(payload))


def _assemble_house_page(
    *,
    source_sha256: str,
    source_byte_size: int,
    source_page: int,
    physical_pages: int,
    printed_page: str | None,
    report_period_start: date,
    report_period_end: date,
    status: str,
    header_basis: str | None,
    context_origin: dict[str, Any] | None,
    records: list[dict[str, Any]],
    issues: list[str],
    ocr_audit: dict[str, Any],
    ending_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    page: dict[str, Any] = {
        "rule": RULE,
        "reading_method": READING_METHOD,
        "source_sha256": source_sha256,
        "source_byte_size": source_byte_size,
        "page": source_page,
        "source_page": source_page,
        "physical_pages": physical_pages,
        "printed_page": printed_page,
        "report_period_start": report_period_start.isoformat(),
        "report_period_end": report_period_end.isoformat(),
        "status": status,
        "header": None,
        "header_basis": header_basis,
        "records": records,
        "issues": list(dict.fromkeys(issues)),
        "structured_provenance": {
            "ocr_audit": ocr_audit,
            "context_origin": context_origin,
            "ending_context": ending_context,
            "reconciliation_sha256": "",
        },
    }
    page["structured_provenance"]["reconciliation_sha256"] = _reconciliation_digest(page)
    return page


def _verify_and_resolve_house_carried_context(
    *,
    carried_context: Mapping[str, Any],
    origin_capture_bytes: bytes | None = None,
    origin_flex_capture_bytes: Mapping[str, bytes] | None = None,
    source_sha256: str,
    source_byte_size: int,
    source_page: int,
    physical_pages: int,
    report_period_start: date,
    report_period_end: date,
    two_digit_year_century: int,
    current_printed_page: str | None,
    page_map: HouseVolumePageMap | None,
    thresholds: QaThresholds,
    source_id: str | None = None,
    expected_flex_clockwise_degrees: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Cryptographically verify and re-parse an earlier qualified local-OCR or retained-Flex House origin page."""
    if (origin_capture_bytes is None) == (origin_flex_capture_bytes is None):
        raise ValueError(
            "House carried_context requires exactly one of origin_capture_bytes or origin_flex_capture_bytes"
        )
    base_required = {
        "origin_source_page",
        "origin_printed_page",
        "origin_witness_sha256",
        "origin_witness_bytes",
        *CONTEXT_FIELDS,
    }
    required = base_required | {"origin_flex_capture"} if origin_flex_capture_bytes is not None else base_required
    if not isinstance(carried_context, Mapping) or set(carried_context.keys()) != required:
        raise ValueError("House carried_context has missing or unexpected fields")

    origin_page = carried_context["origin_source_page"]
    if type(origin_page) is not int or not 1 <= origin_page < source_page:
        raise ValueError(f"House carried_context origin_source_page {origin_page!r} must precede page {source_page}")

    origin_sha = _normalize_sha256(carried_context["origin_witness_sha256"], field_name="origin_witness_sha256")
    origin_bytes = carried_context["origin_witness_bytes"]
    if origin_flex_capture_bytes is not None:
        obs_b = origin_flex_capture_bytes["observation"]
        page_b = origin_flex_capture_bytes["page_record"]
        resp_b = origin_flex_capture_bytes["response"]
        obs_sha, page_sha, resp_sha = _sha256_bytes(obs_b), _sha256_bytes(page_b), _sha256_bytes(resp_b)
        actual_sha, actual_bytes = flex_bundle_digest(
            observation_sha256=obs_sha,
            observation_bytes=len(obs_b),
            page_record_sha256=page_sha,
            page_record_bytes=len(page_b),
            response_sha256=resp_sha,
            response_bytes=len(resp_b),
        )
        expected_decl_flex = {
            "observation": {"sha256": obs_sha, "bytes": len(obs_b)},
            "page_record": {"sha256": page_sha, "bytes": len(page_b)},
            "response": {"sha256": resp_sha, "bytes": len(resp_b)},
        }
        decl_flex = carried_context["origin_flex_capture"]
        if not isinstance(decl_flex, Mapping) or dict(decl_flex) != expected_decl_flex:
            raise ValueError("House carried_context origin_flex_capture digests differ from pinned origin bundle bytes")
        if type(origin_bytes) is not int or origin_bytes != actual_bytes or actual_sha != origin_sha:
            raise ValueError("House carried_context origin witness digest/size differs from pinned Flex bundle bytes")
    else:
        assert origin_capture_bytes is not None
        if type(origin_bytes) is not int or origin_bytes != len(origin_capture_bytes):
            raise ValueError("House carried_context origin witness byte size differs from pinned bytes")
        if _sha256_bytes(origin_capture_bytes) != origin_sha:
            raise ValueError("House carried_context origin witness SHA-256 differs from pinned bytes")

    origin_printed = carried_context["origin_printed_page"]
    if not isinstance(origin_printed, str) or _parse_arabic_page_int(origin_printed) is None:
        raise ValueError("House carried_context origin_printed_page must be a positive Arabic page string")

    curr_arabic = _parse_arabic_page_int(current_printed_page)
    orig_arabic = _parse_arabic_page_int(origin_printed)
    assert orig_arabic is not None
    if curr_arabic is None or curr_arabic <= orig_arabic:
        raise ValueError(
            f"House carried_context current printed_page {current_printed_page!r} does not follow "
            f"origin_printed_page {origin_printed!r}"
        )

    # Verify strict adjacency via page_map (including origin_page itself AND all intervening pages).
    if page_map is not None:
        by_phys = page_map.by_physical_page()
        origin_entry = by_phys[origin_page]
        if origin_entry.is_front_or_back_matter or origin_entry.is_non_financial_index:
            raise ValueError(
                f"House carried_context origin page {origin_page} is non-ledger ({origin_entry.section_role})"
            )
        prev_label = origin_entry.printed_page
        if prev_label != origin_printed:
            raise ValueError("House carried_context origin_printed_page differs from verified page_map")
        for step_page in range(origin_page + 1, source_page + 1):
            step_entry = by_phys[step_page]
            if step_entry.is_front_or_back_matter or step_entry.is_non_financial_index:
                raise ValueError(
                    f"House carried_context crosses non-ledger page {step_page} ({step_entry.section_role})"
                )
            if not _is_arabic_page_next(prev_label, step_entry.printed_page):
                raise ValueError(
                    f"House carried_context crosses printed-page gap {prev_label!r} -> {step_entry.printed_page!r}"
                )
            prev_label = step_entry.printed_page
    elif source_page != origin_page + 1 or not _is_arabic_page_next(origin_printed, current_printed_page):
        raise ValueError(
            "House carried_context without page_map requires strictly consecutive physical (+1) and printed (+1) pages"
        )

    # Independently replay the origin capture through the FULL fail-closed reader so
    # cross-volume/wrong-page stamps, quarantine gates, inter-table headings, and
    # summary vs detail OFFICE TOTALS: semantics can never drift from read_local_ocr_house_ledger_page.
    if expected_flex_clockwise_degrees is not None and (
        type(expected_flex_clockwise_degrees) is not int or expected_flex_clockwise_degrees != 90
    ):
        raise ValueError(
            "House carried_context origin witness requires sideways 90-degree ledger orientation, "
            f"got {expected_flex_clockwise_degrees!r}"
        )
    origin_result = read_local_ocr_house_ledger_page(
        source_sha256=source_sha256,
        source_byte_size=source_byte_size,
        source_page=origin_page,
        physical_pages=physical_pages,
        report_period_start=report_period_start,
        report_period_end=report_period_end,
        two_digit_year_century=two_digit_year_century,
        capture_bytes=origin_capture_bytes,
        flex_capture_bytes=origin_flex_capture_bytes,
        page_map=page_map,
        carried_context=None,
        carried_context_origin_bytes=None,
        carried_context_origin_flex_bytes=None,
        thresholds=thresholds,
        source_id=source_id,
        expected_flex_clockwise_degrees=90,
    )
    if origin_result["status"] != STATUS_LEDGER_READ:
        reasons = origin_result["structured_provenance"]["ocr_audit"].get("quarantine_reasons", [])
        raise ValueError(
            f"House carried_context origin witness did not qualify as ledger_read "
            f"(status={origin_result['status']!r}, reasons={reasons!r})"
        )
    if origin_result["printed_page"] != origin_printed:
        raise ValueError(
            f"House carried_context origin_printed_page {origin_printed!r} differs from re-parsed origin "
            f"{origin_result['printed_page']!r}"
        )

    ending = origin_result["structured_provenance"].get("ending_context")
    if not isinstance(ending, Mapping) or ending.get("organization") is None or not ending.get("printed_on_page"):
        raise ValueError("House carried_context origin witness has no active organization printed at page end")

    # Across strictly immediate (+1) physical adjacency, all 5 ending context fields are
    # proven exact from re-parsing the predecessor. Across >1-page spans, carry only the
    # office-level tuple (organizational_group, organization, fiscal_or_legislative_year)
    # and require program/cost_category to be None so intervening shifts can never go stale.
    expected_fields = {
        field: (ending[field] if source_page == origin_page + 1 or field in CONTEXT_FIELDS[:3] else None)
        for field in CONTEXT_FIELDS
    }
    for field in CONTEXT_FIELDS:
        if carried_context[field] != expected_fields[field]:
            raise ValueError(
                f"House carried_context field {field!r} ({carried_context[field]!r}) differs from re-parsed origin "
                f"({expected_fields[field]!r})"
            )

    verified_fields = dict(expected_fields)
    context_origin = {
        **verified_fields,
        "origin_source_page": origin_page,
        "origin_printed_page": origin_printed,
        "origin_witness_sha256": origin_sha,
        "origin_witness_bytes": origin_bytes,
        "source_kind": ("retained_flex_origin_page" if origin_flex_capture_bytes is not None else "local_ocr_page"),
    }
    return verified_fields, context_origin


def read_local_ocr_house_ledger_page(
    *,
    source_sha256: str,
    source_byte_size: int,
    source_page: int,
    physical_pages: int,
    report_period_start: date,
    report_period_end: date,
    two_digit_year_century: int = 2000,
    capture_bytes: bytes | None = None,
    flex_capture_bytes: Mapping[str, bytes] | None = None,
    page_map: HouseVolumePageMap | None = None,
    carried_context: Mapping[str, Any] | None = None,
    carried_context_origin_bytes: bytes | None = None,
    carried_context_origin_flex_bytes: Mapping[str, bytes] | None = None,
    thresholds: QaThresholds | None = None,
    rapidocr_text: str | None = None,
    rapidocr_amounts: Sequence[str] | None = None,
    source_id: str | None = None,
    expected_flex_clockwise_degrees: int | None = None,
) -> dict[str, Any]:
    """Deterministically parse, QA-gate, and reconcile one pre-2011 House local-OCR or retained-Flex page."""
    if capture_bytes is not None and flex_capture_bytes is not None:
        raise ValueError("Cannot supply both capture_bytes and flex_capture_bytes for the same House page")
    if carried_context_origin_bytes is not None and carried_context_origin_flex_bytes is not None:
        raise ValueError("Cannot supply both carried_context_origin_bytes and carried_context_origin_flex_bytes")
    source_sha = _normalize_sha256(source_sha256, field_name="source_sha256")
    if type(source_byte_size) is not int or source_byte_size < 1:
        raise ValueError("source_byte_size must be a positive integer")
    if type(source_page) is not int or source_page < 1:
        raise ValueError("source_page must be a positive integer")
    if type(physical_pages) is not int or physical_pages < source_page:
        raise ValueError("physical_pages must be >= source_page")
    if report_period_end < report_period_start:
        raise ValueError("report_period_end precedes report_period_start")
    century = _validate_century(two_digit_year_century)

    eff_thresholds = thresholds_from_mapping(thresholds.to_dict() if thresholds is not None else None)
    threshold_dict = eff_thresholds.to_dict()

    page_map_entry: HousePageMapEntry | None = None
    if page_map is not None:
        if (
            page_map.source_sha256 != source_sha
            or page_map.source_byte_size != source_byte_size
            or page_map.physical_page_count != physical_pages
            or page_map.period_start != report_period_start.isoformat()
            or page_map.period_end != report_period_end.isoformat()
        ):
            raise ValueError("House page_map identity or report period differs from page original")
        page_map_entry = page_map.by_physical_page()[source_page]

    # 1. Non-financial front/back/blank pagination role -> strictly records=[].
    if page_map_entry is not None and page_map_entry.is_front_or_back_matter:
        ex_capture_kind: str | None = None
        ex_witness_sha: str | None = None
        ex_witness_bytes: int | None = None
        ex_flex_audit: dict[str, Any] | None = None
        if capture_bytes is not None:
            ex_capture_kind = CAPTURE_KIND_LOCAL_FAST_OCR
            ex_witness_sha = _sha256_bytes(capture_bytes)
            ex_witness_bytes = len(capture_bytes)
        elif flex_capture_bytes is not None:
            ex_capture_kind = CAPTURE_KIND_RETAINED_FLEX
            eff_source_id = source_id or (page_map.source_id if page_map is not None else None)
            ex_bundle = verify_and_decode_retained_flex_bundle(
                observation_bytes=flex_capture_bytes["observation"],
                page_record_bytes=flex_capture_bytes["page_record"],
                response_bytes=flex_capture_bytes["response"],
                source_sha256=source_sha,
                source_page=source_page,
                source_id=eff_source_id,
                expected_clockwise_degrees=None,
            )
            ex_witness_sha = ex_bundle.witness_sha256
            ex_witness_bytes = ex_bundle.witness_bytes
            ex_flex_audit = ex_bundle.build_flex_audit(())
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=page_map_entry.printed_page,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_FRONT_BACK_OR_BLANK,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_FRONT_BACK_OR_BLANK],
            ocr_audit={
                "capture_kind": ex_capture_kind,
                "thresholds": threshold_dict,
                "witness_sha256": ex_witness_sha,
                "witness_bytes": ex_witness_bytes,
                "qa_status": "excluded_pagination_role",
                "quarantine_reasons": [],
                "warning_codes": [],
                "table_kinds_observed": [],
                "pagination_entry": page_map_entry.to_dict(),
                "flex_audit": ex_flex_audit,
            },
        )

    # 2. Pending page (no local fast-ocr or retained Flex capture supplied) -> strictly records=[].
    if capture_bytes is None and flex_capture_bytes is None:
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=page_map_entry.printed_page if page_map_entry is not None else None,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_PENDING_LOCAL_OCR,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_PENDING_LOCAL_OCR],
            ocr_audit={
                "capture_kind": None,
                "thresholds": threshold_dict,
                "witness_sha256": None,
                "witness_bytes": None,
                "qa_status": "pending_local_ocr",
                "quarantine_reasons": [],
                "warning_codes": [],
                "table_kinds_observed": [],
                "pagination_entry": page_map_entry.to_dict() if page_map_entry is not None else None,
                "flex_audit": None,
            },
        )

    # 3. Parse capture (local fast-ocr OR cryptographically verified retained Flex bundle).
    extra_quarantine: list[str] = []
    extra_warnings: list[str] = []
    flex_audit: dict[str, Any] | None = None
    conf: dict[str, float] | None = None
    fast_silicon_head: Any = None
    meta: Mapping[str, Any] | None = None

    flex_clockwise_degrees: int | None = None
    if flex_capture_bytes is not None:
        capture_kind = CAPTURE_KIND_RETAINED_FLEX
        required_deg = _expected_house_flex_degrees(page_map_entry)
        if expected_flex_clockwise_degrees is not None:
            if type(expected_flex_clockwise_degrees) is not int:
                raise ValueError(
                    f"House expected_flex_clockwise_degrees must be an integer, got {expected_flex_clockwise_degrees!r}"
                )
            if page_map_entry is not None and expected_flex_clockwise_degrees != required_deg:
                raise ValueError(
                    f"House expected_flex_clockwise_degrees {expected_flex_clockwise_degrees} conflicts with "
                    f"page_map role orientation {required_deg}"
                )
            if page_map_entry is None and expected_flex_clockwise_degrees not in {0, 90}:
                raise ValueError(
                    f"House expected_flex_clockwise_degrees must be 0 (index) or 90 (ledger), "
                    f"got {expected_flex_clockwise_degrees!r}"
                )
            eff_expected_deg = expected_flex_clockwise_degrees
        else:
            eff_expected_deg = required_deg
        eff_source_id = source_id or (page_map.source_id if page_map is not None else None)
        bundle = verify_and_decode_retained_flex_bundle(
            observation_bytes=flex_capture_bytes["observation"],
            page_record_bytes=flex_capture_bytes["page_record"],
            response_bytes=flex_capture_bytes["response"],
            source_sha256=source_sha,
            source_page=source_page,
            source_id=eff_source_id,
            expected_clockwise_degrees=eff_expected_deg,
        )
        flex_clockwise_degrees = bundle.orientation_clockwise_degrees
        witness_sha = bundle.witness_sha256
        witness_len = bundle.witness_bytes
        finish_reason: Any = "completed"
        ocr_text, proj_norms, proj_reasons = project_house_flex_outcome_to_html(bundle.outcome)
        flex_audit = bundle.build_flex_audit(proj_norms)
        extra_quarantine.extend(bundle.quarantine_reasons)
        extra_quarantine.extend(proj_reasons)
        extra_warnings.extend(bundle.warning_codes)
    else:
        assert capture_bytes is not None
        capture_kind = CAPTURE_KIND_LOCAL_FAST_OCR
        witness_sha = _sha256_bytes(capture_bytes)
        witness_len = len(capture_bytes)
        capture = _loads_strict_json(capture_bytes.decode("utf-8"))
        if not isinstance(capture, Mapping) or not isinstance(capture.get("text"), str):
            raise ValueError("Local-OCR House capture JSON must be a mapping containing string 'text'")
        if capture.get("source_sha256") is not None:
            cap_sha = _normalize_sha256(capture["source_sha256"], field_name="capture.source_sha256")
            if cap_sha != source_sha:
                raise ValueError("Local-OCR House capture source_sha256 differs from selected original")
        if capture.get("page") is not None and (type(capture["page"]) is not int or capture["page"] != source_page):
            raise ValueError("Local-OCR House capture page differs from selected physical page")
        ocr_text = capture["text"]
        finish_reason = capture.get("finish_reason")
        if finish_reason != "stop":
            extra_quarantine.append("local_ocr_non_stop_finish_reason")
        conf, conf_errs = _extract_capture_confidence(capture)
        extra_quarantine.extend(conf_errs)
        fast_silicon_head = capture.get("fast_silicon_head")
        meta = capture.get("metadata") if isinstance(capture.get("metadata"), Mapping) else None

    qa: PageQaResult = evaluate_disbursement_ocr_page(
        f"{source_sha}:p{source_page}",
        ocr_text,
        ocr_metadata=meta,
        logprob_confidence=conf,
        rapidocr_text=rapidocr_text,
        rapidocr_amounts=rapidocr_amounts,
        thresholds=eff_thresholds,
    )
    parsed = qa.parsed_page
    table_kinds = [t.table_kind for t in parsed.tables]

    resolved_printed = (
        page_map_entry.printed_page
        if page_map_entry is not None
        else _extract_printed_page_from_non_table(parsed.non_table_lines)
    )

    def _audit(reasons: list[str], *, qa_status_override: str | None = None) -> dict[str, Any]:
        return {
            "capture_kind": capture_kind,
            "thresholds": threshold_dict,
            "witness_sha256": witness_sha,
            "witness_bytes": witness_len,
            "fast_silicon_head": fast_silicon_head,
            "finish_reason": finish_reason,
            "p05_logprob": conf["p05_logprob"] if conf is not None else None,
            "min_window_logprob": conf["min_window_logprob"] if conf is not None else None,
            "low_conf_frac": conf["low_conf_frac"] if conf is not None else None,
            "qa_status": qa_status_override or qa.status,
            "quarantine_reasons": list(dict.fromkeys(reasons)),
            "warning_codes": list(dict.fromkeys([*qa.warning_codes, *extra_warnings])),
            "table_kinds_observed": table_kinds,
            "is_non_financial_index": bool(qa.metrics.get("is_non_financial_index")),
            "pagination_entry": page_map_entry.to_dict() if page_map_entry is not None else None,
            "flex_audit": flex_audit,
        }

    # 4. Route verified non-financial alphabetical employee index pages cleanly (records=[]).
    is_verified_index = (
        not extra_quarantine
        and qa.status == "auto_qualified"
        and bool(qa.metrics.get("is_non_financial_index"))
        and bool(table_kinds)
        and all(tk == "non_financial_index" for tk in table_kinds)
        and (capture_kind != CAPTURE_KIND_RETAINED_FLEX or flex_clockwise_degrees == 0)
    )
    if is_verified_index:
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_NON_FINANCIAL_INDEX,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_NON_FINANCIAL_INDEX],
            ocr_audit=_audit([], qa_status_override="non_financial_index"),
        )

    # If page_map explicitly marks this page as non-financial index, never let financial rows leak.
    if page_map_entry is not None and page_map_entry.is_non_financial_index:
        all_reasons = list(dict.fromkeys([*extra_quarantine, *qa.quarantine_reasons, "index_page_unverified"]))
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_QUARANTINED,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, *all_reasons],
            ocr_audit=_audit(all_reasons),
        )

    # 5. Strict House financial table-kind allowlist, ledger orientation, & detached financial guard.
    if capture_kind == CAPTURE_KIND_RETAINED_FLEX and flex_clockwise_degrees != 90:
        extra_quarantine.append("retained_flex_unexpected_orientation")
    if not table_kinds:
        extra_quarantine.append("local_ocr_no_tables_parsed")
    elif any(tk not in ALLOWED_HOUSE_FINANCIAL_TABLE_KINDS for tk in table_kinds):
        extra_quarantine.append("local_ocr_disallowed_table_kind")

    if _has_detached_financial_line(parsed.non_table_lines):
        extra_quarantine.append("local_ocr_detached_non_table_monetary_line")

    if qa.status != "auto_qualified" or extra_quarantine:
        all_reasons = list(dict.fromkeys([*extra_quarantine, *qa.quarantine_reasons]))
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_QUARANTINED,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, *all_reasons],
            ocr_audit=_audit(all_reasons),
        )

    # 6. Resolve initial context (printed on page vs cryptographically verified carried_context).
    gap_lines_by_table = _extract_table_gap_lines(ocr_text, parsed.tables)
    lead_state, declared_own = _extract_house_page_initial_headings(parsed, gap_lines_by_table=gap_lines_by_table)
    initial_ctx: dict[str, Any] | None = None
    initial_origin: dict[str, Any] | None = None
    header_basis: str
    context_origin: dict[str, Any] | None = None

    if declared_own:
        if carried_context is not None:
            raise ValueError(
                f"House page {source_page} declares its own office/group heading; refusing carried_context override"
            )
        header_basis = "printed_on_page"
        context_origin = {
            **{k: lead_state[k] for k in CONTEXT_FIELDS},
            "origin_source_page": source_page,
            "origin_printed_page": resolved_printed,
            "origin_witness_sha256": witness_sha,
            "origin_witness_bytes": witness_len,
            "source_kind": ("retained_flex_page" if capture_kind == CAPTURE_KIND_RETAINED_FLEX else "local_ocr_page"),
        }
    elif carried_context is not None:
        if carried_context_origin_bytes is None and carried_context_origin_flex_bytes is None:
            raise ValueError(f"House page {source_page} declares carried_context without pinned origin witness bytes")
        initial_ctx, context_origin = _verify_and_resolve_house_carried_context(
            carried_context=carried_context,
            origin_capture_bytes=carried_context_origin_bytes,
            origin_flex_capture_bytes=carried_context_origin_flex_bytes,
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            two_digit_year_century=century,
            current_printed_page=resolved_printed,
            page_map=page_map,
            thresholds=eff_thresholds,
            source_id=source_id or (page_map.source_id if page_map is not None else None),
            expected_flex_clockwise_degrees=90,
        )
        initial_origin = {
            "source_page": context_origin["origin_source_page"],
            "printed_page": context_origin["origin_printed_page"],
        }
        header_basis = "contiguous_local_ocr_section"
    else:
        header_basis = "unresolved"

    # 7. Map all verified House tables into exact typed records (applying pre-table & inter-table headings).
    records, row_q_reasons, hard_quarantine, ending_context = _map_house_tables(
        parsed.tables,
        gap_lines_by_table=gap_lines_by_table,
        source_sha256=source_sha,
        source_page=source_page,
        report_period_start=report_period_start,
        report_period_end=report_period_end,
        two_digit_year_century=century,
        initial_context=initial_ctx,
        initial_office_origin=initial_origin,
    )
    if hard_quarantine or not records:
        reasons = row_q_reasons if hard_quarantine else ["local_ocr_empty_financial_table"]
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_QUARANTINED,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, *reasons],
            ocr_audit=_audit(reasons),
        )

    # 8. Verify full-page cross-table & gap-heading House accounting invariants (subtotals, summaries, OFFICE TOTALS).
    arith_reasons = _verify_house_post_map_arithmetic(
        parsed.tables,
        gap_lines_by_table=gap_lines_by_table,
        tolerance=Decimal(str(eff_thresholds.balance_tolerance)),
    )
    if arith_reasons:
        return _assemble_house_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed,
            report_period_start=report_period_start,
            report_period_end=report_period_end,
            status=STATUS_QUARANTINED,
            header_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, *arith_reasons],
            ocr_audit=_audit(arith_reasons),
        )

    page_issues: list[str] = [*qa.warning_codes, *extra_warnings]
    if any(
        issue.endswith("_context_unresolved") or issue == "ditto_payee_unresolved_in_observation"
        for rec in records
        for issue in rec["issues"]
    ):
        page_issues.append("context_requires_original_continuity")

    return _assemble_house_page(
        source_sha256=source_sha,
        source_byte_size=source_byte_size,
        source_page=source_page,
        physical_pages=physical_pages,
        printed_page=resolved_printed,
        report_period_start=report_period_start,
        report_period_end=report_period_end,
        status=STATUS_LEDGER_READ,
        header_basis=header_basis,
        context_origin=context_origin,
        records=records,
        issues=page_issues,
        ocr_audit=_audit([]),
        ending_context=ending_context,
    )


def validate_local_ocr_house_ledger_page(page: Mapping[str, Any]) -> None:
    """Independently verify schema, digest, quarantine, date, and amount invariants."""
    if page.get("rule") != RULE or page.get("reading_method") != READING_METHOD:
        raise ValueError("Unsupported local-OCR House ledger rule or reading_method")
    status = page.get("status")
    if status not in ALLOWED_PAGE_STATUSES:
        raise ValueError(f"Unsupported local-OCR House ledger page status: {status!r}")

    required_keys = {
        "rule",
        "reading_method",
        "source_sha256",
        "source_byte_size",
        "page",
        "source_page",
        "physical_pages",
        "printed_page",
        "report_period_start",
        "report_period_end",
        "status",
        "header",
        "header_basis",
        "records",
        "issues",
        "structured_provenance",
    }
    if set(page.keys()) != required_keys:
        raise ValueError("Local-OCR House ledger page has unexpected or missing top-level fields")

    if page["page"] != page["source_page"] or type(page["source_page"]) is not int or page["source_page"] < 1:
        raise ValueError("Local-OCR House ledger page number is invalid")
    if type(page["physical_pages"]) is not int or page["physical_pages"] < page["source_page"]:
        raise ValueError("Local-OCR House ledger physical_pages is invalid")
    if page.get("header") is not None:
        raise ValueError("Local-OCR House ledger header must be None (no native PDF pixel geometry)")
    if page.get("header_basis") not in ALLOWED_HEADER_BASES:
        raise ValueError(f"Unsupported local-OCR House ledger header_basis: {page.get('header_basis')!r}")

    prov = page.get("structured_provenance")
    if not isinstance(prov, Mapping) or set(prov.keys()) != {
        "ocr_audit",
        "context_origin",
        "ending_context",
        "reconciliation_sha256",
    }:
        raise ValueError("Local-OCR House ledger structured_provenance has missing or unexpected fields")

    audit = prov["ocr_audit"]
    if not isinstance(audit, Mapping) or not isinstance(audit.get("thresholds"), Mapping):
        raise ValueError("Local-OCR House ledger ocr_audit requires thresholds mapping")
    thresholds_from_mapping(audit["thresholds"])

    if prov["reconciliation_sha256"] != _reconciliation_digest(page):
        raise ValueError("Local-OCR House ledger page digest differs from its reconciled content")

    records = page["records"]
    if not isinstance(records, list):
        raise ValueError("Local-OCR House ledger records must be a list")

    if status in ZERO_RECORD_STATUSES:
        if records:
            raise ValueError(f"Non-emitted local-OCR House ledger status {status!r} must not emit records")
        if page.get("header_basis") is not None:
            raise ValueError(f"Non-emitted local-OCR House ledger status {status!r} must set header_basis=None")
        if status == STATUS_NON_FINANCIAL_INDEX:
            capture_kind = audit.get("capture_kind", CAPTURE_KIND_LOCAL_FAST_OCR)
            if capture_kind not in ALLOWED_CAPTURE_KINDS:
                raise ValueError(f"Unsupported House ledger capture_kind: {capture_kind!r}")
            if audit.get("qa_status") != "non_financial_index" or audit.get("quarantine_reasons") != []:
                raise ValueError("Non-financial index page ocr_audit is inconsistent with verified index status")
            if capture_kind == CAPTURE_KIND_RETAINED_FLEX:
                if audit.get("finish_reason") != "completed":
                    raise ValueError("Retained Flex House index page requires finish_reason='completed'")
                validate_flex_audit_mapping(
                    audit.get("flex_audit"),
                    expected_witness_sha256=audit.get("witness_sha256"),
                    expected_witness_bytes=audit.get("witness_bytes"),
                    expected_clockwise_degrees=0,
                    require_no_disqualifying_uncertainties=True,
                )
            else:
                if audit.get("finish_reason") != "stop" or audit.get("flex_audit") is not None:
                    raise ValueError("Local-OCR House index page ocr_audit is inconsistent with local_fast_ocr")
        elif status == STATUS_FRONT_BACK_OR_BLANK and audit.get("capture_kind") == CAPTURE_KIND_RETAINED_FLEX:
            validate_flex_audit_mapping(
                audit.get("flex_audit"),
                expected_witness_sha256=audit.get("witness_sha256"),
                expected_witness_bytes=audit.get("witness_bytes"),
            )
        return

    if page.get("header_basis") is None:
        raise ValueError("Qualified local-OCR House ledger page requires non-None header_basis")
    capture_kind = audit.get("capture_kind", CAPTURE_KIND_LOCAL_FAST_OCR)
    if capture_kind not in ALLOWED_CAPTURE_KINDS:
        raise ValueError(f"Unsupported House ledger capture_kind: {capture_kind!r}")
    if audit.get("qa_status") != "auto_qualified" or audit.get("quarantine_reasons") != []:
        raise ValueError("Qualified local-OCR House ledger page ocr_audit is inconsistent with accepted ledger status")
    if capture_kind == CAPTURE_KIND_RETAINED_FLEX:
        if audit.get("finish_reason") != "completed":
            raise ValueError("Retained Flex House ledger page requires finish_reason='completed'")
        validate_flex_audit_mapping(
            audit.get("flex_audit"),
            expected_witness_sha256=audit.get("witness_sha256"),
            expected_witness_bytes=audit.get("witness_bytes"),
            expected_clockwise_degrees=90,
            require_no_disqualifying_uncertainties=True,
        )
    else:
        if audit.get("finish_reason") != "stop" or audit.get("flex_audit") is not None:
            raise ValueError("Local-OCR House ledger page ocr_audit is inconsistent with local_fast_ocr")

    if not records:
        raise ValueError("Qualified local-OCR House ledger page must contain at least one financial record")

    seen_lines: list[int] = []
    for row in records:
        line = row.get("line")
        if type(line) is not int or line < 1:
            raise ValueError(f"Local-OCR House ledger record requires positive integer line, got {line!r}")
        seen_lines.append(line)

        rk = row.get("row_kind")
        if rk not in ROW_KINDS:
            raise ValueError(f"Unsupported local-OCR House ledger row_kind: {rk!r}")

        ytd_raw = row.get("ytd_amount")
        qtd_raw = row.get("qtd_amount")
        amt_raw = row.get("amount")
        if ytd_raw is not None:
            _parse_exact_two_decimal(ytd_raw, field_name="record.ytd_amount")
        if qtd_raw is not None:
            _parse_exact_two_decimal(qtd_raw, field_name="record.qtd_amount")
        if ytd_raw is None and qtd_raw is None:
            raise ValueError("Local-OCR House ledger record must carry ytd_amount or qtd_amount")
        if rk == "transaction":
            if amt_raw is None or qtd_raw is None or ytd_raw is not None or amt_raw != qtd_raw:
                raise ValueError("Local-OCR House transaction requires amount == qtd_amount and ytd_amount is None")
            _parse_exact_two_decimal(amt_raw, field_name="record.amount")
        elif amt_raw is not None:
            raise ValueError(f"Local-OCR House {rk!r} row must set amount=None")

        raw_fields = row.get("raw_fields")
        if (
            not isinstance(raw_fields, Mapping)
            or tuple(raw_fields.keys()) != RAW_FIELDS
            or any(not isinstance(v, str) for v in raw_fields.values())
        ):
            raise ValueError("Local-OCR House ledger record raw_fields must match exact 9-column string schema")

        if row.get("word_indices") is not None:
            raise ValueError("Local-OCR House ledger record word_indices must be None")

        for date_field in ("transaction_date", "service_start_date", "service_end_date"):
            val = row.get(date_field)
            if val is not None:
                _parse_iso_date(val, field_name=f"record.{date_field}")

    if seen_lines != sorted(set(seen_lines)):
        raise ValueError("Local-OCR House ledger repeats or reorders source lines")


def verify_local_ocr_house_ledger_stream_continuity(page: Mapping[str, Any], stream_state: dict[str, Any]) -> None:
    """Enforce whole-stream continuity so ``carried_context`` never crosses breaks or new offices."""
    if page.get("reading_method") != READING_METHOD:
        stream_state.clear()
        return

    status = page.get("status")
    if status != STATUS_LEDGER_READ:
        stream_state.clear()
        return

    basis = page.get("header_basis")
    prov = page.get("structured_provenance") or {}
    origin = prov.get("context_origin")
    curr_page = page["source_page"]
    curr_printed = page.get("printed_page")

    # 1. Validate incoming carried_context BEFORE checking ending_context (a continuation
    # page that closes its office with detail OFFICE TOTALS: has ending_context=None, yet
    # its incoming carry MUST still be strictly verified against the preceding stream!).
    if basis == "contiguous_local_ocr_section":
        if not isinstance(origin, Mapping):
            raise ValueError(f"House page {curr_page} uses contiguous_local_ocr_section without context_origin")
        active = stream_state.get("active_origin")
        prev_page = stream_state.get("last_page")
        prev_printed = stream_state.get("last_printed")
        origin_page_no = origin.get("origin_source_page")
        is_immediate = type(origin_page_no) is int and curr_page == origin_page_no + 1
        fields_to_match = CONTEXT_FIELDS if is_immediate else CONTEXT_FIELDS[:3]
        if (
            active is None
            or prev_page is None
            or curr_page != prev_page + 1
            or not _is_arabic_page_next(prev_printed, curr_printed)
            or origin_page_no != active.get("origin_source_page")
            or origin.get("origin_printed_page") != active.get("origin_printed_page")
            or origin.get("origin_witness_sha256") != active.get("origin_witness_sha256")
            or any(origin.get(field) != active.get(field) for field in fields_to_match)
            or (not is_immediate and any(origin.get(field) is not None for field in CONTEXT_FIELDS[3:]))
        ):
            raise ValueError(
                f"House page {curr_page} carried_context breaks stream continuity "
                f"(prev_page={prev_page!r}, prev_printed={prev_printed!r}, curr_printed={curr_printed!r})"
            )

    # 2. Update outgoing stream state from this page's ending_context.
    ending = prov.get("ending_context")
    if not isinstance(ending, Mapping) or ending.get("organization") is None:
        stream_state.clear()
        return

    printed_here = bool(ending.get("printed_on_page"))
    if printed_here:
        stream_state["active_origin"] = {
            **{field: ending[field] for field in CONTEXT_FIELDS},
            "origin_source_page": curr_page,
            "origin_printed_page": curr_printed,
            "origin_witness_sha256": prov["ocr_audit"]["witness_sha256"],
        }
    elif basis != "contiguous_local_ocr_section":
        stream_state.clear()
        return

    stream_state["last_page"] = curr_page
    stream_state["last_printed"] = curr_printed


def _verify_house_qualification_item(
    item: Mapping[str, Any],
    *,
    source: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], HouseVolumePageMap | None, list[dict[str, Any]]]:
    """Verify full cryptographic qualification-to-item closure for local-OCR House replay."""
    if "capture_binding" in item:
        raise ValueError("Local OCR House ledger observation must not carry capture_binding")
    qualification = _loads_strict_json(verify_pin(dict(item["qualification"])).read_text(encoding="utf-8"))
    if not isinstance(qualification, dict) or qualification.get("schema") != QUALIFICATION_SCHEMA:
        raise ValueError(f"Expected qualification schema {QUALIFICATION_SCHEMA!r}")

    q_status = qualification.get("status")
    if q_status not in ALLOWED_QUALIFICATION_STATUSES:
        raise ValueError("Local OCR House ledger observation has no accepted qualification status")
    if qualification.get("expected_page_status") not in QUALIFICATION_STATUS_TO_PAGE_STATUSES[q_status]:
        raise ValueError(
            f"House qualification status {q_status!r} is inconsistent with expected_page_status "
            f"{qualification.get('expected_page_status')!r}"
        )

    item_page = item.get("page")
    q_page = qualification.get("page")
    q_phys = qualification.get("physical_pages")
    q_bytes = qualification.get("source_byte_size")
    q_sid = qualification.get("source_id")
    if type(q_page) is not int or q_page < 1 or type(item_page) is not int or item_page != q_page:
        raise ValueError("Local OCR House ledger qualification names a different original page")
    if type(q_phys) is not int or q_phys < q_page:
        raise ValueError("Local OCR House ledger qualification requires valid physical_pages")
    if type(q_bytes) is not int or q_bytes < 1:
        raise ValueError("Local OCR House ledger qualification requires positive integer source_byte_size")
    if not isinstance(q_sid, str) or not q_sid.strip():
        raise ValueError("Local OCR House ledger qualification requires non-empty source_id")
    q_sha = _normalize_sha256(qualification.get("source_sha256"), field_name="qualification.source_sha256")
    p_start = _parse_iso_date(str(qualification.get("report_period_start") or ""), field_name="report_period_start")
    p_end = _parse_iso_date(str(qualification.get("report_period_end") or ""), field_name="report_period_end")
    if p_end < p_start:
        raise ValueError("Local OCR House ledger qualification report_period_end precedes report_period_start")

    if source is not None:
        if source.get("chamber") != "house":
            raise ValueError("Local OCR House ledger observation requires chamber='house'")
        if q_sid != source.get("id"):
            raise ValueError("Local OCR House ledger qualification names a different source_id")
        phys = source.get("physical_page_count")
        if type(phys) is not int or phys < 1 or q_phys != phys:
            raise ValueError("Local OCR House ledger qualification names a different physical_page_count")
        if q_sha != source.get("source_sha256") or q_bytes != source.get("source_byte_size"):
            raise ValueError("Local OCR House ledger qualification names a different original")
        if p_start.isoformat() != source.get("period_start") or p_end.isoformat() != source.get("period_end"):
            raise ValueError("Local OCR House ledger qualification names a different report period")

    review_ev = qualification.get("review_evidence")
    if not isinstance(review_ev, list) or not review_ev:
        raise ValueError("Local OCR House ledger qualification omits its independent source review")

    _validate_century(qualification.get("two_digit_year_century", 2000))
    thresholds_from_mapping(qualification.get("thresholds"))

    artifacts: list[dict[str, Any]] = [
        dict(item["qualification"]),
        *(dict(p) for p in item.get("evidence", [])),
        *(dict(p) for p in review_ev),
    ]

    # Verify page_map pin, byte-size/period match, and exact coupling when source declares part_coverage.
    declared_pm = qualification.get("page_map")
    item_pm = item.get("page_map")
    if q_status == QUALIFICATION_STATUS_EXCLUDED_ROLE and (declared_pm is None or item_pm is None):
        raise ValueError("Excluded House pagination-role observation requires a pinned page_map")
    if (declared_pm is None) != (item_pm is None):
        raise ValueError("House qualification page_map declaration differs from observation item")
    if source is not None and source.get("part_coverage") is not None:
        cov_pm = source["part_coverage"].get("page_map")
        if item_pm != cov_pm:
            raise ValueError("House observation page_map pin differs from source part_coverage")
    page_map: HouseVolumePageMap | None = None
    if item_pm is not None:
        if not isinstance(item_pm, Mapping) or declared_pm != {field: item_pm[field] for field in ("sha256", "bytes")}:
            raise ValueError("House qualification page_map digest differs from pinned page_map")
        page_map = load_and_verify_house_page_map(
            item_pm,
            expected_source_sha256=q_sha,
            expected_physical_page_count=q_phys,
            expected_source_id=q_sid,
        )
        if (
            page_map.source_byte_size != q_bytes
            or page_map.period_start != p_start.isoformat()
            or page_map.period_end != p_end.isoformat()
        ):
            raise ValueError("House page_map source_byte_size or report period differs from qualification")
        artifacts.append(dict(item_pm))

    # Verify capture lane: mutually exclusive local_fast_ocr capture vs 3-file retained Flex bundle.
    needs_capture = q_status in {
        QUALIFICATION_STATUS_ACCEPTED,
        QUALIFICATION_STATUS_NON_FINANCIAL_INDEX,
        QUALIFICATION_STATUS_QUARANTINED,
    }
    declared_cap = qualification.get("capture")
    item_cap = item.get("capture")
    declared_flex = qualification.get("flex_capture")
    item_flex = item.get("flex_capture")

    has_local = declared_cap is not None or item_cap is not None
    has_flex = declared_flex is not None or item_flex is not None
    if has_local and has_flex:
        raise ValueError("House observation cannot supply both capture and flex_capture")
    if q_status == QUALIFICATION_STATUS_PENDING and (has_local or has_flex):
        raise ValueError("Pending House observation must not attach a capture or flex_capture pin")
    if needs_capture and not (has_local or has_flex):
        raise ValueError(f"House qualification status {q_status!r} requires a pinned capture or flex_capture")

    if has_local:
        if "expected_flex_clockwise_degrees" in qualification:
            raise ValueError("House local_fast_ocr qualification must not declare expected_flex_clockwise_degrees")
        if not isinstance(declared_cap, Mapping) or not isinstance(item_cap, Mapping):
            raise ValueError("House capture pin must match qualification")
        if type(item_cap.get("bytes")) is not int:
            raise ValueError("House capture pin bytes must be an integer")
        if declared_cap != {field: item_cap[field] for field in ("sha256", "bytes")}:
            raise ValueError("House qualification capture digest differs from pinned capture")
        verify_bounded_pin(item_cap, max_bytes=MAX_FLEX_ARTIFACT_BYTES, label="house.capture")
        artifacts.append(dict(item_cap))
    elif has_flex:
        if not isinstance(declared_flex, Mapping) or not isinstance(item_flex, Mapping):
            raise ValueError("House flex_capture pins must match qualification")
        if "expected_flex_clockwise_degrees" in qualification:
            decl_deg = qualification["expected_flex_clockwise_degrees"]
            if q_status == QUALIFICATION_STATUS_EXCLUDED_ROLE:
                if decl_deg is not None and (type(decl_deg) is not int or decl_deg not in {0, 90, 180, 270}):
                    raise ValueError(
                        f"House excluded-role qualification expected_flex_clockwise_degrees is invalid: {decl_deg!r}"
                    )
            else:
                q_entry = page_map.by_physical_page()[q_page] if page_map is not None else None
                required_deg = (
                    0
                    if (
                        q_status == QUALIFICATION_STATUS_NON_FINANCIAL_INDEX
                        or (q_entry is not None and q_entry.is_non_financial_index)
                    )
                    else 90
                )
                if type(decl_deg) is not int or decl_deg != required_deg:
                    raise ValueError(
                        f"House qualification expected_flex_clockwise_degrees must be {required_deg}, got {decl_deg!r}"
                    )
        artifacts.extend(verify_flex_capture_pins(item_flex, declared_flex, label="house.flex_capture"))
    elif "expected_flex_clockwise_degrees" in qualification:
        raise ValueError("House qualification without flex_capture must not declare expected_flex_clockwise_degrees")

    # Verify optional carried_context + pinned origin witness (local_fast_ocr OR retained Flex, mutually exclusive).
    carried = qualification.get("carried_context")
    origin_pin = item.get("carried_context_origin_capture")
    origin_flex_pins = item.get("carried_context_origin_flex_capture")
    if origin_pin is not None and origin_flex_pins is not None:
        raise ValueError(
            "House observation cannot supply both carried_context_origin_capture and "
            "carried_context_origin_flex_capture"
        )
    if carried is None:
        if origin_pin is not None or origin_flex_pins is not None:
            raise ValueError("House carried_context origin witness presence differs from qualification")
    else:
        if q_status != QUALIFICATION_STATUS_ACCEPTED:
            raise ValueError("House carried_context is only permitted on accepted_local_ocr observations")
        if not isinstance(carried, Mapping):
            raise ValueError("House carried_context must be a mapping")
        if origin_flex_pins is not None:
            decl_origin_flex = carried.get("origin_flex_capture")
            if not isinstance(decl_origin_flex, Mapping):
                raise ValueError("House Flex carried_context requires origin_flex_capture digest map")
            artifacts.extend(
                verify_flex_capture_pins(
                    origin_flex_pins, decl_origin_flex, label="house.carried_context_origin_flex_capture"
                )
            )
            bundle_sha, bundle_bytes = flex_bundle_digest(
                observation_sha256=origin_flex_pins["observation"]["sha256"],
                observation_bytes=origin_flex_pins["observation"]["bytes"],
                page_record_sha256=origin_flex_pins["page_record"]["sha256"],
                page_record_bytes=origin_flex_pins["page_record"]["bytes"],
                response_sha256=origin_flex_pins["response"]["sha256"],
                response_bytes=origin_flex_pins["response"]["bytes"],
            )
            if (
                carried.get("origin_witness_sha256") != bundle_sha
                or type(carried.get("origin_witness_bytes")) is not int
                or carried.get("origin_witness_bytes") != bundle_bytes
            ):
                raise ValueError("House Flex carried_context origin witness digest differs from origin_flex_capture")
        elif origin_pin is not None:
            if not isinstance(origin_pin, Mapping):
                raise ValueError("House carried_context origin witness pin must be a mapping")
            if carried.get("origin_flex_capture") is not None:
                raise ValueError("House local_fast_ocr carried_context must not declare origin_flex_capture")
            if (
                type(origin_pin.get("bytes")) is not int
                or type(carried.get("origin_witness_bytes")) is not int
                or carried.get("origin_witness_sha256") != origin_pin.get("sha256")
                or carried.get("origin_witness_bytes") != origin_pin.get("bytes")
            ):
                raise ValueError("House carried_context origin witness digest differs from pinned origin capture")
            verify_bounded_pin(
                origin_pin,
                max_bytes=MAX_FLEX_ARTIFACT_BYTES,
                label="house.carried_context_origin_capture",
            )
            artifacts.append(dict(origin_pin))
        else:
            raise ValueError("House carried_context requires matching pinned origin capture or origin flex_capture")

    for artifact in artifacts:
        verify_pin(artifact)
    return qualification, page_map, artifacts


def verify_house_ledger_qualification_inputs(
    source: Mapping[str, Any], item: Mapping[str, Any]
) -> list[dict[str, Any]]:
    """Verify cryptographic pins for one ``source-qualified-local-ocr-house-ledger/1`` item."""
    _, _, artifacts = _verify_house_qualification_item(item, source=source)
    return artifacts


def read_retained_local_ocr_house_ledger(item: Mapping[str, Any]) -> dict[str, Any]:
    """Replay one verified ``source-qualified-local-ocr-house-ledger/1`` observation item."""
    qualification, page_map, _ = _verify_house_qualification_item(item, source=None)
    expected_page_status = qualification["expected_page_status"]
    thresholds = thresholds_from_mapping(qualification.get("thresholds"))
    century = _validate_century(qualification.get("two_digit_year_century", 2000))

    capture_bytes: bytes | None = None
    flex_capture_bytes: dict[str, bytes] | None = None
    if item.get("capture") is not None:
        capture_path = verify_bounded_pin(
            item["capture"],
            max_bytes=MAX_FLEX_ARTIFACT_BYTES,
            label="house.capture",
        )
        capture_bytes = capture_path.read_bytes()
    elif item.get("flex_capture") is not None:
        flex_capture_bytes = load_flex_capture_bytes(item["flex_capture"], label="house.flex_capture")

    carried_origin_bytes: bytes | None = None
    carried_origin_flex_bytes: dict[str, bytes] | None = None
    if item.get("carried_context_origin_capture") is not None:
        origin_path = verify_bounded_pin(
            item["carried_context_origin_capture"],
            max_bytes=MAX_FLEX_ARTIFACT_BYTES,
            label="house.carried_context_origin_capture",
        )
        carried_origin_bytes = origin_path.read_bytes()
    elif item.get("carried_context_origin_flex_capture") is not None:
        carried_origin_flex_bytes = load_flex_capture_bytes(
            item["carried_context_origin_flex_capture"],
            label="house.carried_context_origin_flex_capture",
        )

    expected_deg: int | None = None
    if flex_capture_bytes is not None and qualification["status"] != QUALIFICATION_STATUS_EXCLUDED_ROLE:
        q_entry = page_map.by_physical_page()[qualification["page"]] if page_map is not None else None
        expected_deg = (
            0
            if (
                qualification["status"] == QUALIFICATION_STATUS_NON_FINANCIAL_INDEX
                or (q_entry is not None and q_entry.is_non_financial_index)
            )
            else 90
        )

    page = read_local_ocr_house_ledger_page(
        source_sha256=qualification["source_sha256"],
        source_byte_size=qualification["source_byte_size"],
        source_page=qualification["page"],
        physical_pages=qualification["physical_pages"],
        report_period_start=_parse_iso_date(qualification["report_period_start"], field_name="report_period_start"),
        report_period_end=_parse_iso_date(qualification["report_period_end"], field_name="report_period_end"),
        two_digit_year_century=century,
        capture_bytes=capture_bytes,
        flex_capture_bytes=flex_capture_bytes,
        page_map=page_map,
        carried_context=qualification.get("carried_context"),
        carried_context_origin_bytes=carried_origin_bytes,
        carried_context_origin_flex_bytes=carried_origin_flex_bytes,
        thresholds=thresholds,
        source_id=qualification["source_id"],
        expected_flex_clockwise_degrees=expected_deg,
    )
    if page["status"] != expected_page_status:
        raise ValueError(
            f"Replayed House page {qualification['page']} status {page['status']!r} differs from "
            f"qualification expected_page_status {expected_page_status!r}"
        )
    expected_digest = qualification.get("expected_reconciliation_sha256")
    if expected_digest is not None and page["structured_provenance"]["reconciliation_sha256"] != expected_digest:
        raise ValueError(
            f"Replayed House page {qualification['page']} reconciliation digest differs from qualification"
        )
    validate_local_ocr_house_ledger_page(page)
    return page


def build_house_pre2011_ledger_proof(
    *,
    volumes: Sequence[Mapping[str, Any]],
    output_dir: Path,
    archive_root: Path,
    review_evidence: Sequence[Mapping[str, Any]],
    thresholds: QaThresholds | None = None,
    two_digit_year_century: int = 2000,
) -> dict[str, Any]:
    """Assemble pinned page maps, qualifications, selection, and read/build proof for pre-2011 House volumes.

    Each volume spec dict must provide:
    - ``id``, ``url``, ``kind`` (``"part"`` or ``"full"``), ``part_number`` (if ``kind == "part"``),
      ``source_sha256``, ``source_byte_size``, ``physical_page_count``,
      ``period_start``, ``period_end``,
      ``page_map_entries`` (list of dicts covering physical pages ``1..N``),
      ``captures_by_page`` (mapping ``int -> Path`` for pages with local ``fast-ocr`` JSON captures).
    """
    from spicy_regs.pipelines.congressional_disbursement_pages import read_pages
    from spicy_regs.pipelines.congressional_disbursement_tables import build

    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    eff_thresholds = thresholds_from_mapping(thresholds.to_dict() if thresholds is not None else None)
    threshold_dict = eff_thresholds.to_dict()
    century = _validate_century(two_digit_year_century)

    review_pins = [dict(p) for p in review_evidence]
    if not review_pins:
        raise ValueError("build_house_pre2011_ledger_proof requires at least one pinned review_evidence artifact")
    for rpin in review_pins:
        verify_pin(rpin)

    selection_files: list[dict[str, Any]] = []
    volume_summaries: list[dict[str, Any]] = []

    for spec in volumes:
        vol_id = str(spec["id"])
        vol_dir = output_dir / "inputs" / vol_id
        qual_dir = vol_dir / "qualifications"
        qual_dir.mkdir(parents=True, exist_ok=True)

        source_sha = _normalize_sha256(spec["source_sha256"], field_name=f"{vol_id}.source_sha256")
        source_bytes = int(spec["source_byte_size"])
        phys_count = int(spec["physical_page_count"])
        period_start = _parse_iso_date(str(spec["period_start"]), field_name=f"{vol_id}.period_start")
        period_end = _parse_iso_date(str(spec["period_end"]), field_name=f"{vol_id}.period_end")
        part_no = int(spec.get("part_number") or 1)
        kind = str(spec.get("kind") or "part")

        pm_payload = {
            "schema": HOUSE_PAGE_MAP_SCHEMA,
            "source_id": vol_id,
            "source_sha256": source_sha,
            "source_byte_size": source_bytes,
            "physical_page_count": phys_count,
            "part_number": part_no,
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "entries": list(spec["page_map_entries"]),
        }
        pm_path = vol_dir / "page_map.json"
        pm_path.write_text(json.dumps(pm_payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        pm_pin = pin(pm_path)
        pm = load_and_verify_house_page_map(
            pm_pin,
            expected_source_sha256=source_sha,
            expected_physical_page_count=phys_count,
            expected_source_id=vol_id,
            expected_part_number=part_no,
        )

        captures_by_page: Mapping[int, Path] = spec.get("captures_by_page") or {}
        flex_captures_by_page: Mapping[int, Mapping[str, Path]] = spec.get("flex_captures_by_page") or {}
        selected_pages = sorted(spec.get("reading_pages") or range(1, phys_count + 1))

        structured_observations: list[dict[str, Any]] = []
        status_counts: Counter[str] = Counter()
        capture_kind_counts: Counter[str] = Counter()
        row_kind_counts: Counter[str] = Counter()
        total_records = 0

        active_carry: dict[str, Any] | None = None
        active_origin_pin: dict[str, Any] | None = None
        active_origin_bytes: bytes | None = None
        active_origin_flex_pins: dict[str, dict[str, Any]] | None = None
        active_origin_flex_bytes: dict[str, bytes] | None = None
        last_emitted_phys: int | None = None
        last_emitted_printed: str | None = None

        for pno in selected_pages:
            entry = pm.by_physical_page()[pno]
            cap_path = captures_by_page.get(pno)
            flex_paths = flex_captures_by_page.get(pno) if cap_path is None else None
            cap_pin = pin(Path(cap_path)) if cap_path is not None else None
            cap_bytes = Path(cap_path).read_bytes() if cap_path is not None else None
            flex_pins = (
                {k: pin(Path(flex_paths[k])) for k in ("observation", "page_record", "response")}
                if flex_paths is not None
                else None
            )
            flex_bytes = (
                {k: Path(flex_paths[k]).read_bytes() for k in ("observation", "page_record", "response")}
                if flex_paths is not None
                else None
            )
            has_any_cap = cap_bytes is not None or flex_bytes is not None

            # Determine whether verified carried_context applies on this page (supports cross-lane carry!).
            candidate_carry: dict[str, Any] | None = None
            candidate_origin_pin: dict[str, Any] | None = None
            candidate_origin_bytes: bytes | None = None
            candidate_origin_flex_pins: dict[str, dict[str, Any]] | None = None
            candidate_origin_flex_bytes: dict[str, bytes] | None = None
            if (
                not entry.is_front_or_back_matter
                and not entry.is_non_financial_index
                and has_any_cap
                and active_carry is not None
                and (active_origin_bytes is not None or active_origin_flex_bytes is not None)
                and last_emitted_phys == pno - 1
                and _is_arabic_page_next(last_emitted_printed, entry.printed_page)
            ):
                # Check if this page declares its own office/group heading first.
                probe = read_local_ocr_house_ledger_page(
                    source_sha256=source_sha,
                    source_byte_size=source_bytes,
                    source_page=pno,
                    physical_pages=phys_count,
                    report_period_start=period_start,
                    report_period_end=period_end,
                    two_digit_year_century=century,
                    capture_bytes=cap_bytes,
                    flex_capture_bytes=flex_bytes,
                    page_map=pm,
                    thresholds=eff_thresholds,
                    source_id=vol_id,
                )
                if probe["status"] == STATUS_LEDGER_READ and probe["header_basis"] == "unresolved":
                    if pno == active_carry["origin_source_page"] + 1:
                        candidate_carry = dict(active_carry)
                    else:
                        candidate_carry = {
                            **active_carry,
                            "program": None,
                            "cost_category": None,
                        }
                    candidate_origin_pin = active_origin_pin
                    candidate_origin_bytes = active_origin_bytes
                    candidate_origin_flex_pins = active_origin_flex_pins
                    candidate_origin_flex_bytes = active_origin_flex_bytes

            page = read_local_ocr_house_ledger_page(
                source_sha256=source_sha,
                source_byte_size=source_bytes,
                source_page=pno,
                physical_pages=phys_count,
                report_period_start=period_start,
                report_period_end=period_end,
                two_digit_year_century=century,
                capture_bytes=cap_bytes,
                flex_capture_bytes=flex_bytes,
                page_map=pm,
                carried_context=candidate_carry,
                carried_context_origin_bytes=candidate_origin_bytes,
                carried_context_origin_flex_bytes=candidate_origin_flex_bytes,
                thresholds=eff_thresholds,
                source_id=vol_id,
            )

            pstatus = page["status"]
            if pstatus == STATUS_LEDGER_READ:
                q_status = QUALIFICATION_STATUS_ACCEPTED
            elif pstatus == STATUS_NON_FINANCIAL_INDEX:
                q_status = QUALIFICATION_STATUS_NON_FINANCIAL_INDEX
            elif pstatus == STATUS_QUARANTINED:
                q_status = QUALIFICATION_STATUS_QUARANTINED
            elif pstatus == STATUS_FRONT_BACK_OR_BLANK:
                q_status = QUALIFICATION_STATUS_EXCLUDED_ROLE
            elif pstatus == STATUS_PENDING_LOCAL_OCR:
                q_status = QUALIFICATION_STATUS_PENDING
            else:
                raise ValueError(f"Unexpected page status {pstatus!r}")

            qual_payload: dict[str, Any] = {
                "schema": QUALIFICATION_SCHEMA,
                "status": q_status,
                "expected_page_status": pstatus,
                "expected_reconciliation_sha256": page["structured_provenance"]["reconciliation_sha256"],
                "source_id": vol_id,
                "source_sha256": source_sha,
                "source_byte_size": source_bytes,
                "page": pno,
                "physical_pages": phys_count,
                "report_period_start": period_start.isoformat(),
                "report_period_end": period_end.isoformat(),
                "two_digit_year_century": century,
                "thresholds": threshold_dict,
                "page_map": {"sha256": pm_pin["sha256"], "bytes": pm_pin["bytes"]},
                "review_evidence": review_pins,
            }
            if cap_pin is not None and q_status != QUALIFICATION_STATUS_PENDING:
                qual_payload["capture"] = {"sha256": cap_pin["sha256"], "bytes": cap_pin["bytes"]}
            elif flex_pins is not None and q_status != QUALIFICATION_STATUS_PENDING:
                qual_payload["flex_capture"] = flex_capture_digest_summary(flex_pins)
                if q_status != QUALIFICATION_STATUS_EXCLUDED_ROLE:
                    qual_payload["expected_flex_clockwise_degrees"] = (
                        0 if (entry.is_non_financial_index or pstatus == STATUS_NON_FINANCIAL_INDEX) else 90
                    )
            if candidate_carry is not None:
                qual_payload["carried_context"] = candidate_carry

            qual_path = qual_dir / f"p{pno:04d}.json"
            qual_path.write_text(json.dumps(qual_payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            qual_pin = pin(qual_path)

            obs_item: dict[str, Any] = {
                "page": pno,
                "qualification": qual_pin,
                "page_map": pm_pin,
            }
            if cap_pin is not None and q_status != QUALIFICATION_STATUS_PENDING:
                obs_item["capture"] = cap_pin
            elif flex_pins is not None and q_status != QUALIFICATION_STATUS_PENDING:
                obs_item["flex_capture"] = flex_pins
            if candidate_origin_pin is not None:
                obs_item["carried_context_origin_capture"] = candidate_origin_pin
            elif candidate_origin_flex_pins is not None:
                obs_item["carried_context_origin_flex_capture"] = candidate_origin_flex_pins
            structured_observations.append(obs_item)

            status_counts[pstatus] += 1
            ck = str(page["structured_provenance"]["ocr_audit"].get("capture_kind") or "none")
            capture_kind_counts[f"{ck}:{pstatus}"] += 1
            total_records += len(page["records"])
            for rec in page["records"]:
                row_kind_counts[rec["row_kind"]] += 1

            # Update stream carry tracker strictly matching verify_local_ocr_house_ledger_stream_continuity.
            if pstatus == STATUS_LEDGER_READ:
                ending = page["structured_provenance"].get("ending_context")
                if not isinstance(ending, Mapping) or ending.get("organization") is None:
                    active_carry = None
                    active_origin_pin = None
                    active_origin_bytes = None
                    active_origin_flex_pins = None
                    active_origin_flex_bytes = None
                    last_emitted_phys = None
                    last_emitted_printed = None
                elif ending.get("printed_on_page"):
                    if cap_pin is not None and cap_bytes is not None:
                        active_carry = {
                            **{field: ending[field] for field in CONTEXT_FIELDS},
                            "origin_source_page": pno,
                            "origin_printed_page": entry.printed_page,
                            "origin_witness_sha256": cap_pin["sha256"],
                            "origin_witness_bytes": cap_pin["bytes"],
                        }
                        active_origin_pin = cap_pin
                        active_origin_bytes = cap_bytes
                        active_origin_flex_pins = None
                        active_origin_flex_bytes = None
                    else:
                        assert flex_pins is not None and flex_bytes is not None
                        audit = page["structured_provenance"]["ocr_audit"]
                        active_carry = {
                            **{field: ending[field] for field in CONTEXT_FIELDS},
                            "origin_source_page": pno,
                            "origin_printed_page": entry.printed_page,
                            "origin_witness_sha256": audit["witness_sha256"],
                            "origin_witness_bytes": audit["witness_bytes"],
                            "origin_flex_capture": flex_capture_digest_summary(flex_pins),
                        }
                        active_origin_pin = None
                        active_origin_bytes = None
                        active_origin_flex_pins = flex_pins
                        active_origin_flex_bytes = flex_bytes
                    last_emitted_phys = pno
                    last_emitted_printed = entry.printed_page
                elif page["header_basis"] == "contiguous_local_ocr_section" and active_carry is not None:
                    last_emitted_phys = pno
                    last_emitted_printed = entry.printed_page
                else:
                    active_carry = None
                    active_origin_pin = None
                    active_origin_bytes = None
                    active_origin_flex_pins = None
                    active_origin_flex_bytes = None
                    last_emitted_phys = None
                    last_emitted_printed = None
            else:
                active_carry = None
                active_origin_pin = None
                active_origin_bytes = None
                active_origin_flex_pins = None
                active_origin_flex_bytes = None
                last_emitted_phys = None
                last_emitted_printed = None

        arabic_pages = pm.canonical_arabic_printed_pages()
        source_entry: dict[str, Any] = {
            "id": vol_id,
            "chamber": "house",
            "format": "pdf",
            "kind": kind,
            "url": str(spec["url"]),
            "source_sha256": source_sha,
            "source_byte_size": source_bytes,
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "physical_page_count": phys_count,
            "reading_pages": selected_pages,
            "reading_scope": str(
                spec.get("reading_scope")
                or f"Full physical page span ({len(selected_pages)} pages) via deterministic local-OCR House ledger consumer."
            ),
            "structured_observations": structured_observations,
        }
        if kind == "part":
            source_entry["part_number"] = part_no
            source_entry["part_coverage"] = {
                "schema": HOUSE_MULTIPART_COVERAGE_SCHEMA,
                "part_number": part_no,
                "printed_page_start": min(arabic_pages),
                "printed_page_end": max(arabic_pages),
                "page_map": pm_pin,
            }
        if spec.get("evidence_directory"):
            source_entry["evidence_directory"] = str(spec["evidence_directory"])
        selection_files.append(source_entry)
        volume_summaries.append(
            {
                "id": vol_id,
                "part_number": part_no if kind == "part" else None,
                "pages": len(selected_pages),
                "records": total_records,
                "page_statuses": dict(status_counts),
                "capture_kinds": dict(capture_kind_counts),
                "row_kinds": dict(row_kind_counts),
            }
        )

    selection_path = output_dir / "selection.json"
    selection_path.write_text(
        json.dumps({"schema": "congressional-disbursement-selection/1", "files": selection_files}, indent=2) + "\n",
        encoding="utf-8",
    )

    reading_dir = output_dir / "reading"
    read_manifest = read_pages(
        selection_path,
        reading_dir,
        chamber="house",
        archive_root=archive_root,
        profile="ledger",
    )

    tables_dir = output_dir / "tables"
    artifact, evidence = build(reading_dir / "manifest.json", tables_dir)

    proof = {
        "schema": PROOF_MANIFEST_SCHEMA,
        "selection": pin(selection_path),
        "reading_manifest": pin(reading_dir / "manifest.json"),
        "generation_dir": str((tables_dir / "generation").resolve()),
        "generation_pin": {
            "logical_id": artifact.pin.logical_id,
            "artifact_digest": artifact.pin.artifact_digest,
        },
        "evidence_dir": str(evidence.resolve()),
        "volumes": volume_summaries,
        "read_manifest_summary": {
            "complete": read_manifest["complete"],
            "pages": read_manifest["pages"],
            "records": read_manifest["records"],
        },
    }
    proof_path = output_dir / "proof_manifest.json"
    proof_path.write_text(json.dumps(proof, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return proof
