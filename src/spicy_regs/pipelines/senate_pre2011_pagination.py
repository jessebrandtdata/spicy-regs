"""Cryptographically pinned canonical pagination and anomaly contract for pre-2011 Senate PDFs.

Verifies per-volume physical-to-printed page maps (`page_maps/*.jsonl`) and
reconciliation receipts (`senate-12vol-pagination-and-anomalies/1`) without
modifying original PDF bytes or applying blanket deduplication.

Enforces fail-closed invariants:
- Every volume pagination map is strictly bound to ``source_sha256`` and
  ``physical_page_count`` (plus optional ``source_byte_size``); mismatched or
  unseen PDFs are rejected with ``ValueError``.
- Exact physical page coverage ``1..physical_page_count`` with zero gaps and
  zero duplicate physical page numbers.
- Zero duplicate ``(section, printed_label)`` entries among
  ``canonical_for_extraction == True`` rows.
- Every non-canonical ``ledger_or_summary`` page MUST declare a non-empty
  ``repeat_block_id`` AND have a corresponding ``canonical_for_extraction == True``
  twin carrying the exact same ``(section, printed_label)`` in the same volume,
  so singleton financial pages (e.g., ``B-468``/``B-469`` in S. Doc. 111-2 Pt 1
  or ``B-2-34`` in S. Doc. 111-12 Pt 2) can never be silently dropped.
- Provenance-preserving Section D official-mail heading quarter-end
  normalization: preserves ``literal_heading_date`` verbatim, accepts in-period
  dates, normalizes out-of-period publisher typos ONLY via an explicit
  SHA-256-and-page-pinned anomaly attestation whose normalized date falls within
  the report period, and fails closed with
  ``quarantined_date_outside_report_period`` otherwise.

Makes zero network, API, GPU/MLX, or R2 calls.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from types import MappingProxyType
from typing import Any

from spicy_regs.pipelines.congressional_disbursement_pages import pin, verify_pin

RECEIPT_SCHEMA = "senate-12vol-pagination-and-anomalies/1"
PAGINATION_AUDIT_SCHEMA = "senate-pre2011-pagination-selection-audit/1"
MAIL_HEADING_ATTESTATION_SCHEMA = "senate-pre2011-mail-heading-attestation/1"
STRUCTURAL_ANOMALY_SCHEMA = "senate-pre2011-structural-anomaly-attestation/1"

LEDGER_OR_SUMMARY_ROLE = "ledger_or_summary"
FINANCIAL_SECTIONS: frozenset[str] = frozenset({"A", "B", "B-2", "C", "D"})
FINANCIAL_SECTION_ORDER: tuple[str, ...] = ("A", "B", "B-2", "C", "D")
ALLOWED_NON_FINANCIAL_ROLES: frozenset[str] = frozenset(
    {
        "front_cover_or_prelim",
        "contents",
        "back_blank_or_cover",
        "intentional_blank",
        "unprinted_blank_verso",
    }
)
ALLOWED_PAGE_ROLES: frozenset[str] = ALLOWED_NON_FINANCIAL_ROLES | {LEDGER_OR_SUMMARY_ROLE}

MAIL_STATUS_LITERAL_IN_PERIOD = "literal_in_period"
MAIL_STATUS_NORMALIZED_ATTESTED = "normalized_from_attested_publisher_error"
MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD = "quarantined_date_outside_report_period"
MAIL_STATUS_QUARANTINED_UNPARSEABLE = "quarantined_unparseable_heading_date"

_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_SLASH_DATE_RE = re.compile(r"^(\d{1,2})[/-](\d{1,2})[/-](\d{2}|\d{4})$")
_MONTH_NAME_DATE_RE = re.compile(
    r"^(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?\s+(\d{1,2}),?\s+(\d{4})$",
    re.IGNORECASE,
)
_TITLE_MISPRINT_RE = re.compile(
    r"Cover prints '([^']+)' while title page \(p\. (\d+)\) prints '([^']+)'",
    re.IGNORECASE,
)
_LABEL_RANGE_RE = re.compile(r"^([A-Z](?:-\d+)?)-(\d+)\.\.\1-(\d+)$")
_PART_SUFFIX_RE = re.compile(r"^part-(\d+)$")
_SOURCE_PART_PREFIX_RE = re.compile(r"^(.*-)part-\d+$")
_MONTH_MAP: dict[str, int] = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _sha256_bytes(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _normalize_sha256(value: Any, *, field_name: str = "sha256") -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a SHA-256 string")
    raw = value.strip().lower()
    if _SHA256_RE.fullmatch(raw):
        return raw
    if _HEX64_RE.fullmatch(raw):
        return "sha256:" + raw
    raise ValueError(f"{field_name} must be a valid sha256:<64-hex> digest, got {value!r}")


def _require_positive_int(value: Any, *, field_name: str) -> int:
    if type(value) is not int or value < 1:
        raise ValueError(f"{field_name} must be a positive integer, got {value!r}")
    return value


def _require_non_negative_int(value: Any, *, field_name: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer, got {value!r}")
    return value


def _require_non_empty_str(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string, got {value!r}")
    return value.strip()


def _coerce_iso_date(value: str | date, *, field_name: str) -> date:
    if isinstance(value, date) and type(value) is date:
        return value
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be an ISO YYYY-MM-DD date string or datetime.date, got {value!r}")
    raw = value.strip()
    if _ISO_DATE_RE.fullmatch(raw) is None:
        raise ValueError(f"{field_name} must be an ISO YYYY-MM-DD date string, got {value!r}")
    try:
        return date.fromisoformat(raw)
    except ValueError as error:
        raise ValueError(f"{field_name} is not a valid calendar date: {value!r}") from error


def _parse_period_span(period: Any, *, field_name: str = "period") -> tuple[str, str]:
    raw = _require_non_empty_str(period, field_name=field_name)
    parts = raw.split("/")
    if len(parts) != 2:
        raise ValueError(f"{field_name} must have format 'YYYY-MM-DD/YYYY-MM-DD', got {period!r}")
    start = _coerce_iso_date(parts[0], field_name=f"{field_name}.start")
    end = _coerce_iso_date(parts[1], field_name=f"{field_name}.end")
    if end < start:
        raise ValueError(f"{field_name} end precedes start: {period!r}")
    return start.isoformat(), end.isoformat()


def _parse_mail_heading_date(literal_date: str) -> date | None:
    """Parse common Senate Section D mail-heading dates strictly (no fuzzy guessing)."""
    raw = literal_date.strip()
    if not raw:
        return None
    iso_match = _ISO_DATE_RE.fullmatch(raw)
    if iso_match is not None:
        try:
            return date(int(iso_match.group(1)), int(iso_match.group(2)), int(iso_match.group(3)))
        except ValueError:
            return None
    slash_match = _SLASH_DATE_RE.fullmatch(raw)
    if slash_match is not None:
        month, day, year_text = int(slash_match.group(1)), int(slash_match.group(2)), slash_match.group(3)
        if len(year_text) == 2:
            yy = int(year_text)
            year = 2000 + yy if yy <= 68 else 1900 + yy
        else:
            year = int(year_text)
        try:
            return date(year, month, day)
        except ValueError:
            return None
    month_match = _MONTH_NAME_DATE_RE.fullmatch(raw)
    if month_match is not None:
        month = _MONTH_MAP[month_match.group(1).lower()]
        day = int(month_match.group(2))
        year = int(month_match.group(3))
        try:
            return date(year, month, day)
        except ValueError:
            return None
    return None


def _validate_pin_dict(value: Any, *, field_name: str = "evidence_pin") -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a pin mapping with path, sha256, and bytes")
    path_str = _require_non_empty_str(value.get("path"), field_name=f"{field_name}.path")
    digest = _normalize_sha256(value.get("sha256"), field_name=f"{field_name}.sha256")
    byte_count = _require_non_negative_int(value.get("bytes"), field_name=f"{field_name}.bytes")
    return {"path": path_str, "sha256": digest, "bytes": byte_count}


def _freeze_mapping(value: Mapping[str, Any]) -> Mapping[str, Any]:
    return MappingProxyType(dict(value))


def _expand_printed_label_range(label_range: str) -> list[str]:
    """Expand inclusive printed label ranges such as ``D-1..D-5`` or ``B-2-16..B-2-33``."""
    raw = _require_non_empty_str(label_range, field_name="printed_labels")
    match = _LABEL_RANGE_RE.fullmatch(raw)
    if match is None:
        return [raw]
    prefix, start_s, end_s = match.group(1), match.group(2), match.group(3)
    start_n, end_n = int(start_s), int(end_s)
    if end_n < start_n:
        raise ValueError(f"Printed label range is reversed: {label_range!r}")
    return [f"{prefix}-{n}" for n in range(start_n, end_n + 1)]


def _section_sort_key(section: str) -> tuple[int, str]:
    try:
        return (FINANCIAL_SECTION_ORDER.index(section), section)
    except ValueError:
        return (len(FINANCIAL_SECTION_ORDER), section)


@dataclass(frozen=True)
class PageMapEntry:
    """Single verified physical-page row from a Senate volume pagination map."""

    source_id: str
    physical_page: int
    section: str
    page_role: str
    canonical_for_extraction: bool
    printed_label: str | None = None
    printed_roman: str | None = None
    document_number: str | None = None
    part_number: int | None = None
    label_evidence: str | None = None
    vision_label: str | None = None
    embedded_label: str | None = None
    repeat_block_id: str | None = None
    repeat_pass: int | None = None
    anomaly_flags: tuple[str, ...] = ()

    @property
    def is_financial(self) -> bool:
        return self.page_role == LEDGER_OR_SUMMARY_ROLE

    @property
    def is_excluded_rescan(self) -> bool:
        return self.page_role == LEDGER_OR_SUMMARY_ROLE and not self.canonical_for_extraction

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "document_number": self.document_number,
            "part_number": self.part_number,
            "physical_page": self.physical_page,
            "printed_label": self.printed_label,
            "printed_roman": self.printed_roman,
            "section": self.section,
            "page_role": self.page_role,
            "label_evidence": self.label_evidence,
            "vision_label": self.vision_label,
            "embedded_label": self.embedded_label,
            "repeat_block_id": self.repeat_block_id,
            "repeat_pass": self.repeat_pass,
            "canonical_for_extraction": self.canonical_for_extraction,
            "anomaly_flags": list(self.anomaly_flags),
        }


@dataclass(frozen=True)
class RepeatBlockSpec:
    """Verified repeated-scan interval metadata for a Senate volume."""

    repeat_block_id: str
    source_id: str
    printed_start: str
    printed_end: str
    extra_physical_positions: int
    pass1_physical: tuple[int, int]
    pass2_physical: tuple[int, int]
    canonical_pass: int
    status: str | None = None
    canonical_rationale: str | None = None
    visual_verification_pngs: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "repeat_block_id": self.repeat_block_id,
            "source_id": self.source_id,
            "printed_start": self.printed_start,
            "printed_end": self.printed_end,
            "extra_physical_positions": self.extra_physical_positions,
            "pass1_physical": list(self.pass1_physical),
            "pass2_physical": list(self.pass2_physical),
            "canonical_pass": self.canonical_pass,
            "status": self.status,
            "canonical_rationale": self.canonical_rationale,
            "visual_verification_pngs": list(self.visual_verification_pngs),
        }


@dataclass(frozen=True)
class ExcludedRescanPage:
    """Immutable provenance record for a single excluded duplicate-rescan physical page."""

    physical_page: int
    printed_label: str
    section: str
    page_role: str
    repeat_block_id: str
    repeat_pass: int
    canonical_physical_page: int
    canonical_repeat_pass: int | None
    label_evidence: str | None = None
    anomaly_flags: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "physical_page": self.physical_page,
            "printed_label": self.printed_label,
            "section": self.section,
            "page_role": self.page_role,
            "repeat_block_id": self.repeat_block_id,
            "repeat_pass": self.repeat_pass,
            "canonical_physical_page": self.canonical_physical_page,
            "canonical_repeat_pass": self.canonical_repeat_pass,
            "label_evidence": self.label_evidence,
            "anomaly_flags": list(self.anomaly_flags),
        }


@dataclass(frozen=True)
class SenateVolumePageMap:
    """Verified, cryptographically pinned pagination map for one pre-2011 Senate PDF volume."""

    source_id: str
    source_sha256: str
    physical_page_count: int
    page_map_pin: Mapping[str, Any]
    entries: tuple[PageMapEntry, ...]
    excluded_rescan_records: tuple[ExcludedRescanPage, ...]
    source_byte_size: int | None = None
    document_number: str | None = None
    part_number: int | None = None
    period_start: str | None = None
    period_end: str | None = None
    repeat_blocks: tuple[RepeatBlockSpec, ...] = ()
    _by_physical_page: Mapping[int, PageMapEntry] = field(init=False, repr=False, compare=False)
    _canonical_by_key: Mapping[tuple[str, str], PageMapEntry] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_sha256", _normalize_sha256(self.source_sha256, field_name="source_sha256"))
        object.__setattr__(
            self,
            "page_map_pin",
            _freeze_mapping(_validate_pin_dict(self.page_map_pin, field_name="page_map_pin")),
        )
        by_page = {entry.physical_page: entry for entry in self.entries}
        canonical_by_key = {
            (entry.section, entry.printed_label): entry
            for entry in self.entries
            if entry.canonical_for_extraction and entry.printed_label is not None
        }
        object.__setattr__(self, "_by_physical_page", MappingProxyType(by_page))
        object.__setattr__(self, "_canonical_by_key", MappingProxyType(canonical_by_key))

    @property
    def canonical_reading_pages(self) -> list[int]:
        """Ordered ascending physical pages canonical for financial extraction."""
        return [entry.physical_page for entry in self.entries if entry.canonical_for_extraction]

    @property
    def excluded_rescan_pages(self) -> list[dict[str, Any]]:
        """Ordered excluded duplicate-rescan provenance records (never singletons)."""
        return [record.to_dict() for record in self.excluded_rescan_records]

    @property
    def non_financial_pages(self) -> list[int]:
        """Ordered ascending physical pages that are front matter, contents, blanks, or back matter."""
        return [entry.physical_page for entry in self.entries if not entry.is_financial]

    @property
    def sections_present(self) -> tuple[str, ...]:
        present = {entry.section for entry in self.entries if entry.canonical_for_extraction}
        return tuple(sorted(present, key=_section_sort_key))

    @property
    def section_counts(self) -> dict[str, int]:
        counts = Counter(entry.section for entry in self.entries if entry.canonical_for_extraction)
        return {section: counts[section] for section in sorted(counts, key=_section_sort_key)}

    def entry_for_physical_page(self, physical_page: int) -> PageMapEntry:
        page_num = _require_positive_int(physical_page, field_name="physical_page")
        entry = self._by_physical_page.get(page_num)
        if entry is None:
            raise KeyError(
                f"Physical page {page_num} is outside volume {self.source_id!r} (1..{self.physical_page_count})"
            )
        return entry

    def canonical_entry_for_label(self, printed_label: str, *, section: str | None = None) -> PageMapEntry | None:
        label = _require_non_empty_str(printed_label, field_name="printed_label")
        if section is not None:
            return self._canonical_by_key.get((section, label))
        matches = [entry for (_, lbl), entry in self._canonical_by_key.items() if lbl == label]
        if len(matches) > 1:
            raise ValueError(f"Printed label {label!r} is ambiguous across sections in {self.source_id!r}")
        return matches[0] if matches else None

    def canonical_pages_for_sections(self, sections: Collection[str] | None = None) -> list[int]:
        if sections is None:
            return self.canonical_reading_pages
        normalized = _validate_section_filter(sections)
        return [
            entry.physical_page
            for entry in self.entries
            if entry.canonical_for_extraction and entry.section in normalized
        ]

    def verify_source_identity(
        self,
        *,
        source_sha256: str,
        physical_page_count: int,
        source_byte_size: int | None = None,
        source_id: str | None = None,
        period_start: str | None = None,
        period_end: str | None = None,
    ) -> None:
        """Fail closed if the supplied PDF identity differs from this pinned map."""
        actual_sha = _normalize_sha256(source_sha256, field_name="source_sha256")
        if actual_sha != self.source_sha256:
            raise ValueError(
                f"Pagination map for {self.source_id!r} is pinned to {self.source_sha256}, "
                f"refusing mismatched source_sha256 {actual_sha}"
            )
        actual_pages = _require_positive_int(physical_page_count, field_name="physical_page_count")
        if actual_pages != self.physical_page_count:
            raise ValueError(
                f"Pagination map for {self.source_id!r} is pinned to {self.physical_page_count} physical pages, "
                f"refusing mismatched physical_page_count {actual_pages}"
            )
        if source_byte_size is not None:
            actual_bytes = _require_positive_int(source_byte_size, field_name="source_byte_size")
            if self.source_byte_size is not None and actual_bytes != self.source_byte_size:
                raise ValueError(
                    f"Pagination map for {self.source_id!r} is pinned to {self.source_byte_size} bytes, "
                    f"refusing mismatched source_byte_size {actual_bytes}"
                )
        if source_id is not None:
            actual_id = _require_non_empty_str(source_id, field_name="source_id")
            if actual_id != self.source_id:
                raise ValueError(
                    f"Pagination map belongs to source_id {self.source_id!r}, refusing mismatched {actual_id!r}"
                )
        if period_start is not None and self.period_start is not None:
            actual_start = _coerce_iso_date(period_start, field_name="period_start").isoformat()
            if actual_start != self.period_start:
                raise ValueError(
                    f"Pagination map for {self.source_id!r} is pinned to period_start {self.period_start}, "
                    f"refusing mismatched {actual_start}"
                )
        if period_end is not None and self.period_end is not None:
            actual_end = _coerce_iso_date(period_end, field_name="period_end").isoformat()
            if actual_end != self.period_end:
                raise ValueError(
                    f"Pagination map for {self.source_id!r} is pinned to period_end {self.period_end}, "
                    f"refusing mismatched {actual_end}"
                )

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "source_sha256": self.source_sha256,
            "source_byte_size": self.source_byte_size,
            "document_number": self.document_number,
            "part_number": self.part_number,
            "period_start": self.period_start,
            "period_end": self.period_end,
            "physical_page_count": self.physical_page_count,
            "canonical_financial_pages": len(self.canonical_reading_pages),
            "excluded_duplicate_rescan_pages": len(self.excluded_rescan_records),
            "non_financial_pages": len(self.non_financial_pages),
            "section_counts": self.section_counts,
            "repeat_block_ids": [blk.repeat_block_id for blk in self.repeat_blocks],
            "page_map_pin": dict(self.page_map_pin),
        }


@dataclass(frozen=True)
class CanonicalReadingSelectionAudit:
    """Immutable provenance audit record for canonical reading-page selection."""

    source_id: str
    source_sha256: str
    source_byte_size: int | None
    physical_pages: int
    canonical_pages: int
    excluded_duplicate_rescan_pages: int
    excluded_non_financial_pages: int
    volume_canonical_pages: int
    excluded_other_section_pages: int
    requested_sections: tuple[str, ...] | None
    selected_sections: tuple[str, ...]
    excluded_rescan_page_numbers: tuple[int, ...]
    excluded_rescan_records: tuple[ExcludedRescanPage, ...]
    non_financial_page_numbers: tuple[int, ...]
    page_map_pin: Mapping[str, Any]
    reading_scope: str
    schema: str = PAGINATION_AUDIT_SCHEMA

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_sha256", _normalize_sha256(self.source_sha256, field_name="source_sha256"))
        object.__setattr__(
            self,
            "page_map_pin",
            _freeze_mapping(_validate_pin_dict(self.page_map_pin, field_name="page_map_pin")),
        )
        accounted = (
            self.canonical_pages
            + self.excluded_other_section_pages
            + self.excluded_duplicate_rescan_pages
            + self.excluded_non_financial_pages
        )
        if accounted != self.physical_pages:
            raise ValueError(
                f"Pagination audit conservation failure for {self.source_id!r}: "
                f"accounted {accounted} != physical_pages {self.physical_pages}"
            )
        if self.canonical_pages + self.excluded_other_section_pages != self.volume_canonical_pages:
            raise ValueError(
                f"Pagination audit section split failure for {self.source_id!r}: "
                f"{self.canonical_pages} + {self.excluded_other_section_pages} != {self.volume_canonical_pages}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "source_id": self.source_id,
            "source_sha256": self.source_sha256,
            "source_byte_size": self.source_byte_size,
            "physical_pages": self.physical_pages,
            "canonical_pages": self.canonical_pages,
            "volume_canonical_pages": self.volume_canonical_pages,
            "excluded_other_section_pages": self.excluded_other_section_pages,
            "excluded_duplicate_rescan_pages": self.excluded_duplicate_rescan_pages,
            "excluded_non_financial_pages": self.excluded_non_financial_pages,
            "requested_sections": list(self.requested_sections) if self.requested_sections is not None else None,
            "selected_sections": list(self.selected_sections),
            "excluded_rescan_page_numbers": list(self.excluded_rescan_page_numbers),
            "excluded_rescan_records": [rec.to_dict() for rec in self.excluded_rescan_records],
            "non_financial_page_numbers": list(self.non_financial_page_numbers),
            "page_map_pin": dict(self.page_map_pin),
            "reading_scope": self.reading_scope,
        }


@dataclass(frozen=True)
class MailHeadingAnomalyAttestation:
    """SHA-256-and-page-pinned attestation for a verified Section D mail-heading date typo."""

    anomaly_id: str
    source_sha256: str
    physical_page: int
    printed_label: str
    expected_literal_date: str
    normalized_quarter_end: str
    evidence_pin: Mapping[str, Any]
    source_id: str | None = None
    document_number: str | None = None
    printed_fy: str | None = None
    status: str | None = None
    handling_rule: str | None = None
    evidence_source_path: str | None = None
    schema: str = MAIL_HEADING_ATTESTATION_SCHEMA

    def __post_init__(self) -> None:
        object.__setattr__(self, "anomaly_id", _require_non_empty_str(self.anomaly_id, field_name="anomaly_id"))
        object.__setattr__(self, "source_sha256", _normalize_sha256(self.source_sha256, field_name="source_sha256"))
        _require_positive_int(self.physical_page, field_name="physical_page")
        object.__setattr__(
            self, "printed_label", _require_non_empty_str(self.printed_label, field_name="printed_label")
        )
        object.__setattr__(
            self,
            "expected_literal_date",
            _require_non_empty_str(self.expected_literal_date, field_name="expected_literal_date"),
        )
        normalized_iso = _coerce_iso_date(self.normalized_quarter_end, field_name="normalized_quarter_end").isoformat()
        object.__setattr__(self, "normalized_quarter_end", normalized_iso)
        object.__setattr__(
            self,
            "evidence_pin",
            _freeze_mapping(_validate_pin_dict(self.evidence_pin, field_name="evidence_pin")),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "anomaly_id": self.anomaly_id,
            "source_id": self.source_id,
            "document_number": self.document_number,
            "source_sha256": self.source_sha256,
            "physical_page": self.physical_page,
            "printed_label": self.printed_label,
            "expected_literal_date": self.expected_literal_date,
            "normalized_quarter_end": self.normalized_quarter_end,
            "printed_fy": self.printed_fy,
            "status": self.status,
            "handling_rule": self.handling_rule,
            "evidence_source_path": self.evidence_source_path,
            "evidence_pin": dict(self.evidence_pin),
        }


@dataclass(frozen=True)
class MailHeadingNormalizationResult:
    """Provenance-preserving result from normalizing a Section D official-mail heading date."""

    status: str
    source_sha256: str
    physical_page: int
    printed_label: str
    literal_heading_date: str
    parsed_literal_date: str | None
    normalized_quarter_end: str | None
    report_period_start: str
    report_period_end: str
    anomaly_id: str | None = None
    evidence_pin: Mapping[str, Any] | None = None
    handling_rule: str | None = None
    reason: str = ""

    def __post_init__(self) -> None:
        if self.evidence_pin is not None:
            object.__setattr__(
                self,
                "evidence_pin",
                _freeze_mapping(_validate_pin_dict(self.evidence_pin, field_name="evidence_pin")),
            )

    @property
    def is_quarantined(self) -> bool:
        return self.normalized_quarter_end is None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "source_sha256": self.source_sha256,
            "physical_page": self.physical_page,
            "printed_label": self.printed_label,
            "literal_heading_date": self.literal_heading_date,
            "parsed_literal_date": self.parsed_literal_date,
            "normalized_quarter_end": self.normalized_quarter_end,
            "report_period_start": self.report_period_start,
            "report_period_end": self.report_period_end,
            "anomaly_id": self.anomaly_id,
            "evidence_pin": dict(self.evidence_pin) if self.evidence_pin is not None else None,
            "handling_rule": self.handling_rule,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class VolumeStructuralAnomaly:
    """Pinned publisher/structural anomaly note bound to a specific Senate PDF volume."""

    anomaly_id: str
    category: str
    source_id: str
    source_sha256: str
    physical_page_count: int
    document_number: str
    part_number: int
    status: str
    summary: str
    evidence_pin: Mapping[str, Any]
    affected_physical_pages: tuple[int, ...] = ()
    mail_heading_attestations: tuple[MailHeadingAnomalyAttestation, ...] = ()
    details: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))
    schema: str = STRUCTURAL_ANOMALY_SCHEMA

    def __post_init__(self) -> None:
        object.__setattr__(self, "anomaly_id", _require_non_empty_str(self.anomaly_id, field_name="anomaly_id"))
        object.__setattr__(self, "category", _require_non_empty_str(self.category, field_name="category"))
        object.__setattr__(self, "source_id", _require_non_empty_str(self.source_id, field_name="source_id"))
        object.__setattr__(self, "source_sha256", _normalize_sha256(self.source_sha256, field_name="source_sha256"))
        _require_positive_int(self.physical_page_count, field_name="physical_page_count")
        object.__setattr__(
            self,
            "evidence_pin",
            _freeze_mapping(_validate_pin_dict(self.evidence_pin, field_name="evidence_pin")),
        )
        object.__setattr__(self, "details", _freeze_mapping(self.details))

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "anomaly_id": self.anomaly_id,
            "category": self.category,
            "source_id": self.source_id,
            "source_sha256": self.source_sha256,
            "physical_page_count": self.physical_page_count,
            "document_number": self.document_number,
            "part_number": self.part_number,
            "status": self.status,
            "summary": self.summary,
            "affected_physical_pages": list(self.affected_physical_pages),
            "mail_heading_attestations": [att.to_dict() for att in self.mail_heading_attestations],
            "details": dict(self.details),
            "evidence_pin": dict(self.evidence_pin),
        }


@dataclass(frozen=True)
class PaginationReceiptVerification:
    """Verified corpus-level pagination receipt spanning all mapped Senate PDF volumes."""

    schema: str
    receipt_pin: Mapping[str, Any]
    volumes: Mapping[str, SenateVolumePageMap]
    volumes_by_sha256: Mapping[str, SenateVolumePageMap]
    total_physical_pages: int
    total_canonical_financial_pages: int
    total_duplicate_rescan_pages: int
    total_non_financial_pages: int
    total_repeated_scan_intervals: int
    mail_heading_attestations: tuple[MailHeadingAnomalyAttestation, ...]
    structural_anomalies: tuple[VolumeStructuralAnomaly, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "receipt_pin",
            _freeze_mapping(_validate_pin_dict(self.receipt_pin, field_name="receipt_pin")),
        )
        object.__setattr__(self, "volumes", _freeze_mapping(self.volumes))
        object.__setattr__(self, "volumes_by_sha256", _freeze_mapping(self.volumes_by_sha256))

    @property
    def volume_count(self) -> int:
        return len(self.volumes)

    def volume_for_source(self, source: Mapping[str, Any]) -> SenateVolumePageMap:
        """Resolve and strictly identity-verify the pagination map for a selection source dict."""
        source_id = _require_non_empty_str(source.get("id"), field_name="source.id")
        page_map = self.volumes.get(source_id)
        if page_map is None:
            raise ValueError(f"No verified pagination map exists for source_id {source_id!r}")
        phys = _extract_source_physical_page_count(source)
        page_map.verify_source_identity(
            source_sha256=_require_non_empty_str(source.get("source_sha256"), field_name="source.source_sha256"),
            physical_page_count=phys,
            source_byte_size=source.get("source_byte_size"),
            source_id=source_id,
            period_start=source.get("period_start"),
            period_end=source.get("period_end"),
        )
        return page_map

    def mail_attestations_for_sha256(self, source_sha256: str) -> tuple[MailHeadingAnomalyAttestation, ...]:
        norm_sha = _normalize_sha256(source_sha256, field_name="source_sha256")
        return tuple(att for att in self.mail_heading_attestations if att.source_sha256 == norm_sha)

    def structural_anomalies_for_volume(self, source_id: str) -> tuple[VolumeStructuralAnomaly, ...]:
        sid = _require_non_empty_str(source_id, field_name="source_id")
        return tuple(item for item in self.structural_anomalies if item.source_id == sid)

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "receipt_pin": dict(self.receipt_pin),
            "volume_count": self.volume_count,
            "total_physical_pages": self.total_physical_pages,
            "total_canonical_financial_pages": self.total_canonical_financial_pages,
            "total_duplicate_rescan_pages": self.total_duplicate_rescan_pages,
            "total_non_financial_pages": self.total_non_financial_pages,
            "total_repeated_scan_intervals": self.total_repeated_scan_intervals,
            "mail_heading_attestation_count": len(self.mail_heading_attestations),
            "structural_anomaly_count": len(self.structural_anomalies),
            "volumes": {sid: vm.to_summary_dict() for sid, vm in self.volumes.items()},
        }


def _validate_section_filter(sections: Collection[str]) -> frozenset[str]:
    if isinstance(sections, (str, bytes)):
        raise ValueError("sections must be a collection of section names (e.g. {'A'}), not a raw string")
    items = list(sections)
    if not items:
        raise ValueError("sections filter must be non-empty when specified")
    normalized: set[str] = set()
    for sec in items:
        if not isinstance(sec, str) or sec not in FINANCIAL_SECTIONS:
            raise ValueError(
                f"Unknown or non-financial section {sec!r}; expected a subset of {sorted(FINANCIAL_SECTIONS)}"
            )
        normalized.add(sec)
    return frozenset(normalized)


def _extract_source_physical_page_count(source: Mapping[str, Any]) -> int:
    phys = source.get("physical_page_count")
    if phys is None:
        norm_qual = source.get("normalization_qualification")
        if isinstance(norm_qual, Mapping):
            phys = norm_qual.get("physical_pages")
    if phys is None:
        raise ValueError(
            "Source selection requires 'physical_page_count' (or 'normalization_qualification.physical_pages') "
            "to verify canonical pagination bindings"
        )
    return _require_positive_int(phys, field_name="source.physical_page_count")


def _parse_page_map_row(
    raw: Any,
    *,
    line_number: int,
    expected_source_id: str,
    expected_source_sha256: str,
    physical_page_count: int,
    expected_document_number: str | None,
    expected_part_number: int | None,
) -> PageMapEntry:
    if not isinstance(raw, Mapping):
        raise ValueError(f"Page map line {line_number} must be a JSON object")

    row_source_id = _require_non_empty_str(raw.get("source_id"), field_name=f"line {line_number} source_id")
    if row_source_id != expected_source_id:
        raise ValueError(
            f"Page map line {line_number} belongs to source_id {row_source_id!r}, expected {expected_source_id!r}"
        )

    for sha_key in ("source_sha256", "original_sha256"):
        if raw.get(sha_key) is not None:
            row_sha = _normalize_sha256(raw[sha_key], field_name=f"line {line_number} {sha_key}")
            if row_sha != expected_source_sha256:
                raise ValueError(
                    f"Page map line {line_number} {sha_key} {row_sha} differs from pinned {expected_source_sha256}"
                )

    doc_num = raw.get("document_number")
    if doc_num is not None:
        doc_num = _require_non_empty_str(doc_num, field_name=f"line {line_number} document_number")
        if expected_document_number is not None and doc_num != expected_document_number:
            raise ValueError(
                f"Page map line {line_number} document_number {doc_num!r} differs from {expected_document_number!r}"
            )

    part_num = raw.get("part_number")
    if part_num is not None:
        part_num = _require_positive_int(part_num, field_name=f"line {line_number} part_number")
        if expected_part_number is not None and part_num != expected_part_number:
            raise ValueError(
                f"Page map line {line_number} part_number {part_num!r} differs from {expected_part_number!r}"
            )

    physical_page = _require_positive_int(raw.get("physical_page"), field_name=f"line {line_number} physical_page")
    if physical_page > physical_page_count:
        raise ValueError(
            f"Page map line {line_number} physical_page {physical_page} exceeds physical_page_count "
            f"{physical_page_count}"
        )

    page_role = _require_non_empty_str(raw.get("page_role"), field_name=f"line {line_number} page_role")
    if page_role not in ALLOWED_PAGE_ROLES:
        raise ValueError(f"Page map line {line_number} has unknown page_role {page_role!r}")

    section = _require_non_empty_str(raw.get("section"), field_name=f"line {line_number} section")

    canonical = raw.get("canonical_for_extraction")
    if type(canonical) is not bool:
        raise ValueError(f"Page map line {line_number} canonical_for_extraction must be a boolean, got {canonical!r}")

    printed_label_raw = raw.get("printed_label")
    printed_label: str | None = None
    if printed_label_raw is not None:
        printed_label = _require_non_empty_str(printed_label_raw, field_name=f"line {line_number} printed_label")

    printed_roman_raw = raw.get("printed_roman")
    printed_roman: str | None = None
    if printed_roman_raw is not None:
        printed_roman = _require_non_empty_str(printed_roman_raw, field_name=f"line {line_number} printed_roman")

    repeat_block_raw = raw.get("repeat_block_id")
    repeat_block_id: str | None = None
    if repeat_block_raw is not None:
        repeat_block_id = _require_non_empty_str(repeat_block_raw, field_name=f"line {line_number} repeat_block_id")

    repeat_pass_raw = raw.get("repeat_pass")
    repeat_pass: int | None = None
    if repeat_pass_raw is not None:
        repeat_pass = _require_positive_int(repeat_pass_raw, field_name=f"line {line_number} repeat_pass")

    if (repeat_block_id is None) != (repeat_pass is None):
        raise ValueError(
            f"Page map line {line_number} (physical_page={physical_page}) must specify both "
            f"repeat_block_id and repeat_pass together or leave both null"
        )

    raw_flags = raw.get("anomaly_flags", [])
    if not isinstance(raw_flags, list) or any(not isinstance(flag, str) or not flag.strip() for flag in raw_flags):
        raise ValueError(f"Page map line {line_number} anomaly_flags must be a list of non-empty strings")
    anomaly_flags = tuple(flag.strip() for flag in raw_flags)

    if page_role == LEDGER_OR_SUMMARY_ROLE:
        if section not in FINANCIAL_SECTIONS:
            raise ValueError(
                f"Page map line {line_number} (physical_page={physical_page}) has financial role "
                f"{LEDGER_OR_SUMMARY_ROLE!r} with non-financial section {section!r}"
            )
        if printed_label is None:
            raise ValueError(
                f"Page map line {line_number} (physical_page={physical_page}) has financial role "
                f"{LEDGER_OR_SUMMARY_ROLE!r} without a printed_label"
            )
    else:
        if canonical:
            raise ValueError(
                f"Page map line {line_number} (physical_page={physical_page}) has non-financial role "
                f"{page_role!r} but sets canonical_for_extraction=True"
            )
        if repeat_block_id is not None:
            raise ValueError(
                f"Page map line {line_number} (physical_page={physical_page}) has non-financial role "
                f"{page_role!r} with unexpected repeat_block_id {repeat_block_id!r}"
            )

    def _opt_str(key: str) -> str | None:
        val = raw.get(key)
        if val is None:
            return None
        if not isinstance(val, str):
            raise ValueError(f"Page map line {line_number} {key} must be a string or null")
        return val

    return PageMapEntry(
        source_id=row_source_id,
        document_number=doc_num,
        part_number=part_num,
        physical_page=physical_page,
        printed_label=printed_label,
        printed_roman=printed_roman,
        section=section,
        page_role=page_role,
        label_evidence=_opt_str("label_evidence"),
        vision_label=_opt_str("vision_label"),
        embedded_label=_opt_str("embedded_label"),
        repeat_block_id=repeat_block_id,
        repeat_pass=repeat_pass,
        canonical_for_extraction=canonical,
        anomaly_flags=anomaly_flags,
    )


def _validate_repeat_blocks(
    repeat_blocks: Sequence[Mapping[str, Any]],
    *,
    source_id: str,
    entries_by_page: Mapping[int, PageMapEntry],
    physical_page_count: int,
) -> tuple[RepeatBlockSpec, ...]:
    specs: list[RepeatBlockSpec] = []
    seen_ids: set[str] = set()
    claimed_pages: set[int] = set()

    for raw in repeat_blocks:
        rb_id = _require_non_empty_str(raw.get("repeat_block_id"), field_name="repeat_block_id")
        if rb_id in seen_ids:
            raise ValueError(f"Duplicate repeat_block_id {rb_id!r} for volume {source_id!r}")
        seen_ids.add(rb_id)

        blk_source_id = _require_non_empty_str(raw.get("source_id"), field_name=f"{rb_id}.source_id")
        if blk_source_id != source_id:
            raise ValueError(f"Repeat block {rb_id!r} belongs to {blk_source_id!r}, expected {source_id!r}")

        printed_start = _require_non_empty_str(raw.get("printed_start"), field_name=f"{rb_id}.printed_start")
        printed_end = _require_non_empty_str(raw.get("printed_end"), field_name=f"{rb_id}.printed_end")
        extra_positions = _require_positive_int(
            raw.get("extra_physical_positions"), field_name=f"{rb_id}.extra_physical_positions"
        )
        canonical_pass = raw.get("canonical_pass")
        if canonical_pass not in (1, 2):
            raise ValueError(f"Repeat block {rb_id!r} canonical_pass must be 1 or 2, got {canonical_pass!r}")

        def _parse_span(key: str) -> tuple[int, int]:
            span = raw.get(key)
            if not isinstance(span, Sequence) or isinstance(span, (str, bytes)) or len(span) != 2:
                raise ValueError(f"Repeat block {rb_id!r} {key} must be a 2-element [start, end] span")
            lo = _require_positive_int(span[0], field_name=f"{rb_id}.{key}[0]")
            hi = _require_positive_int(span[1], field_name=f"{rb_id}.{key}[1]")
            if hi < lo or hi > physical_page_count:
                raise ValueError(
                    f"Repeat block {rb_id!r} {key} [{lo}, {hi}] is invalid for physical_page_count={physical_page_count}"
                )
            return (lo, hi)

        p1_lo, p1_hi = _parse_span("pass1_physical")
        p2_lo, p2_hi = _parse_span("pass2_physical")
        p1_pages = list(range(p1_lo, p1_hi + 1))
        p2_pages = list(range(p2_lo, p2_hi + 1))

        if len(p1_pages) != extra_positions or len(p2_pages) != extra_positions:
            raise ValueError(
                f"Repeat block {rb_id!r} span lengths ({len(p1_pages)}, {len(p2_pages)}) differ from "
                f"extra_physical_positions ({extra_positions})"
            )
        if set(p1_pages) & set(p2_pages):
            raise ValueError(f"Repeat block {rb_id!r} pass1_physical and pass2_physical overlap")
        overlap_existing = claimed_pages & (set(p1_pages) | set(p2_pages))
        if overlap_existing:
            raise ValueError(
                f"Repeat block {rb_id!r} overlaps pages already claimed by another repeat block: "
                f"{sorted(overlap_existing)[:5]}"
            )
        claimed_pages.update(p1_pages)
        claimed_pages.update(p2_pages)

        p1_entries = [entries_by_page[p] for p in p1_pages]
        p2_entries = [entries_by_page[p] for p in p2_pages]

        for pass_num, pass_entries in ((1, p1_entries), (2, p2_entries)):
            expected_canonical = canonical_pass == pass_num
            for entry in pass_entries:
                if entry.repeat_block_id != rb_id or entry.repeat_pass != pass_num:
                    raise ValueError(
                        f"Repeat block {rb_id!r} pass {pass_num} physical page {entry.physical_page} "
                        f"declares ({entry.repeat_block_id!r}, pass={entry.repeat_pass!r}) in page map"
                    )
                if entry.canonical_for_extraction is not expected_canonical:
                    raise ValueError(
                        f"Repeat block {rb_id!r} pass {pass_num} physical page {entry.physical_page} "
                        f"has canonical_for_extraction={entry.canonical_for_extraction}, expected {expected_canonical}"
                    )

        p1_keys = [(e.section, e.printed_label) for e in p1_entries]
        p2_keys = [(e.section, e.printed_label) for e in p2_entries]
        if p1_keys != p2_keys:
            raise ValueError(f"Repeat block {rb_id!r} Pass 1 and Pass 2 printed label sequences do not match 1:1")
        if p1_entries[0].printed_label != printed_start or p1_entries[-1].printed_label != printed_end:
            raise ValueError(
                f"Repeat block {rb_id!r} printed endpoints ({p1_entries[0].printed_label!r}, "
                f"{p1_entries[-1].printed_label!r}) differ from declared ({printed_start!r}, {printed_end!r})"
            )

        raw_pngs = raw.get("visual_verification_pngs", ())
        if not isinstance(raw_pngs, Sequence) or isinstance(raw_pngs, (str, bytes)):
            raise ValueError(f"Repeat block {rb_id!r} visual_verification_pngs must be a sequence of paths")
        specs.append(
            RepeatBlockSpec(
                repeat_block_id=rb_id,
                source_id=source_id,
                printed_start=printed_start,
                printed_end=printed_end,
                extra_physical_positions=extra_positions,
                pass1_physical=(p1_lo, p1_hi),
                pass2_physical=(p2_lo, p2_hi),
                canonical_pass=canonical_pass,
                status=raw.get("status") if isinstance(raw.get("status"), str) else None,
                canonical_rationale=(
                    raw.get("canonical_rationale") if isinstance(raw.get("canonical_rationale"), str) else None
                ),
                visual_verification_pngs=tuple(str(p) for p in raw_pngs),
            )
        )

    observed_rb_ids = {entry.repeat_block_id for entry in entries_by_page.values() if entry.repeat_block_id is not None}
    if observed_rb_ids != seen_ids:
        raise ValueError(
            f"Volume {source_id!r} page map repeat_block_ids {sorted(observed_rb_ids)} differ from "
            f"declared repeat blocks {sorted(seen_ids)}"
        )
    observed_rb_pages = {entry.physical_page for entry in entries_by_page.values() if entry.repeat_block_id is not None}
    if observed_rb_pages != claimed_pages:
        raise ValueError(
            f"Volume {source_id!r} page map repeat_block pages differ from declared repeat block spans: "
            f"extra={sorted(observed_rb_pages - claimed_pages)[:5]}, "
            f"missing={sorted(claimed_pages - observed_rb_pages)[:5]}"
        )
    return tuple(specs)


def load_and_verify_volume_page_map(
    page_map_path: Path | str,
    *,
    source_id: str,
    source_sha256: str,
    physical_page_count: int,
    source_byte_size: int | None = None,
    document_number: str | None = None,
    part_number: int | None = None,
    period_start: str | None = None,
    period_end: str | None = None,
    expected_canonical_pages: int | None = None,
    expected_duplicate_rescan_pages: int | None = None,
    expected_repeat_block_ids: Sequence[str] | None = None,
    repeat_blocks: Sequence[Mapping[str, Any]] | None = None,
    expected_page_map_pin: Mapping[str, Any] | None = None,
) -> SenateVolumePageMap:
    """Load a per-volume pagination JSONL map and verify all fail-closed invariants."""
    norm_source_id = _require_non_empty_str(source_id, field_name="source_id")
    norm_sha256 = _normalize_sha256(source_sha256, field_name="source_sha256")
    phys_count = _require_positive_int(physical_page_count, field_name="physical_page_count")

    norm_byte_size: int | None = None
    if source_byte_size is not None:
        norm_byte_size = _require_positive_int(source_byte_size, field_name="source_byte_size")

    norm_doc_num: str | None = None
    if document_number is not None:
        norm_doc_num = _require_non_empty_str(document_number, field_name="document_number")

    norm_part_num: int | None = None
    if part_number is not None:
        norm_part_num = _require_positive_int(part_number, field_name="part_number")

    norm_period_start: str | None = None
    norm_period_end: str | None = None
    if period_start is not None or period_end is not None:
        if period_start is None or period_end is None:
            raise ValueError("period_start and period_end must be provided together")
        start_d = _coerce_iso_date(period_start, field_name="period_start")
        end_d = _coerce_iso_date(period_end, field_name="period_end")
        if end_d < start_d:
            raise ValueError(f"period_end {end_d.isoformat()} precedes period_start {start_d.isoformat()}")
        norm_period_start = start_d.isoformat()
        norm_period_end = end_d.isoformat()

    path = Path(page_map_path)
    if not path.is_file():
        raise ValueError(f"Pagination page map does not exist: {path}")
    actual_pin = pin(path)
    if expected_page_map_pin is not None:
        verified_path = verify_pin(dict(expected_page_map_pin))
        if verified_path.resolve() != path.resolve():
            raise ValueError("expected_page_map_pin points to a different page map file")

    raw_lines = path.read_text(encoding="utf-8").splitlines()
    entries_by_page: dict[int, PageMapEntry] = {}
    duplicate_physical_pages: list[int] = []

    for line_number, line in enumerate(raw_lines, start=1):
        if not line.strip():
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError as error:
            raise ValueError(f"Malformed JSON in {path.name} line {line_number}: {error}") from error
        entry = _parse_page_map_row(
            parsed,
            line_number=line_number,
            expected_source_id=norm_source_id,
            expected_source_sha256=norm_sha256,
            physical_page_count=phys_count,
            expected_document_number=norm_doc_num,
            expected_part_number=norm_part_num,
        )
        if entry.physical_page in entries_by_page:
            duplicate_physical_pages.append(entry.physical_page)
        else:
            entries_by_page[entry.physical_page] = entry

    if duplicate_physical_pages:
        raise ValueError(
            f"Pagination map for {norm_source_id!r} contains duplicate physical_page numbers: "
            f"{sorted(set(duplicate_physical_pages))[:10]}"
        )

    expected_pages = set(range(1, phys_count + 1))
    observed_pages = set(entries_by_page.keys())
    if observed_pages != expected_pages:
        missing = sorted(expected_pages - observed_pages)
        extra = sorted(observed_pages - expected_pages)
        raise ValueError(
            f"Pagination map for {norm_source_id!r} does not cover exact physical pages 1..{phys_count}: "
            f"missing={missing[:10]} (count={len(missing)}), extra={extra[:10]} (count={len(extra)})"
        )

    ordered_entries = tuple(entries_by_page[p] for p in range(1, phys_count + 1))

    # 1. Verify zero duplicate (section, printed_label) among canonical rows.
    canonical_by_key: dict[tuple[str, str], PageMapEntry] = {}
    for entry in ordered_entries:
        if not entry.canonical_for_extraction:
            continue
        if not entry.is_financial or entry.printed_label is None:
            raise ValueError(
                f"Canonical page {entry.physical_page} in {norm_source_id!r} must be a labeled financial page"
            )
        key = (entry.section, entry.printed_label)
        prior = canonical_by_key.get(key)
        if prior is not None:
            raise ValueError(
                f"Duplicate canonical (section, printed_label)={key!r} in {norm_source_id!r} at physical pages "
                f"{prior.physical_page} and {entry.physical_page}"
            )
        canonical_by_key[key] = entry

    # 2. Verify every non-canonical financial page has a non-empty repeat_block_id AND a canonical twin
    #    carrying the exact same (section, printed_label) in the same volume.
    excluded_records: list[ExcludedRescanPage] = []
    non_canonical_keys_by_block: dict[str, set[tuple[str, str]]] = defaultdict(set)

    for entry in ordered_entries:
        if not entry.is_excluded_rescan:
            continue
        if entry.repeat_block_id is None or entry.repeat_pass is None:
            raise ValueError(
                f"Non-canonical financial page {entry.physical_page} ({entry.printed_label!r}) in "
                f"{norm_source_id!r} lacks a repeat_block_id/repeat_pass — cannot exclude without verified rescan block"
            )
        assert entry.printed_label is not None
        key = (entry.section, entry.printed_label)
        twin = canonical_by_key.get(key)
        if twin is None:
            raise ValueError(
                f"Orphaned non-canonical financial page {entry.physical_page} ({entry.section} / "
                f"{entry.printed_label!r}) in {norm_source_id!r} has no canonical twin with the exact same "
                f"printed label — refusing to drop a singleton financial page"
            )
        if twin.repeat_block_id != entry.repeat_block_id:
            raise ValueError(
                f"Excluded rescan page {entry.physical_page} ({entry.printed_label!r}, repeat_block_id="
                f"{entry.repeat_block_id!r}) disagrees with its canonical twin at page {twin.physical_page} "
                f"(repeat_block_id={twin.repeat_block_id!r})"
            )
        if twin.repeat_pass == entry.repeat_pass:
            raise ValueError(
                f"Excluded rescan page {entry.physical_page} ({entry.printed_label!r}) shares repeat_pass="
                f"{entry.repeat_pass} with its canonical twin at page {twin.physical_page}"
            )
        non_canonical_keys_by_block[entry.repeat_block_id].add(key)
        excluded_records.append(
            ExcludedRescanPage(
                physical_page=entry.physical_page,
                printed_label=entry.printed_label,
                section=entry.section,
                page_role=entry.page_role,
                repeat_block_id=entry.repeat_block_id,
                repeat_pass=entry.repeat_pass,
                canonical_physical_page=twin.physical_page,
                canonical_repeat_pass=twin.repeat_pass,
                label_evidence=entry.label_evidence,
                anomaly_flags=entry.anomaly_flags,
            )
        )

    # 3. Verify every canonical page carrying a repeat_block_id has at least one excluded duplicate twin.
    for entry in ordered_entries:
        if entry.canonical_for_extraction and entry.repeat_block_id is not None:
            assert entry.printed_label is not None
            key = (entry.section, entry.printed_label)
            if key not in non_canonical_keys_by_block.get(entry.repeat_block_id, set()):
                raise ValueError(
                    f"Canonical page {entry.physical_page} ({entry.printed_label!r}) declares repeat_block_id="
                    f"{entry.repeat_block_id!r} without any paired non-canonical duplicate twin"
                )

    # 4. Optional declared expectations cross-check.
    if expected_canonical_pages is not None:
        exp_canon = _require_non_negative_int(expected_canonical_pages, field_name="expected_canonical_pages")
        if len(canonical_by_key) != exp_canon:
            raise ValueError(
                f"Volume {norm_source_id!r} canonical financial page count {len(canonical_by_key)} differs from "
                f"expected {exp_canon}"
            )

    if expected_duplicate_rescan_pages is not None:
        exp_dup = _require_non_negative_int(
            expected_duplicate_rescan_pages, field_name="expected_duplicate_rescan_pages"
        )
        if len(excluded_records) != exp_dup:
            raise ValueError(
                f"Volume {norm_source_id!r} duplicate rescan count {len(excluded_records)} differs from "
                f"expected {exp_dup}"
            )

    observed_rb_ids = {entry.repeat_block_id for entry in ordered_entries if entry.repeat_block_id is not None}
    if expected_repeat_block_ids is not None:
        expected_rb_set = {
            _require_non_empty_str(rb, field_name="expected_repeat_block_ids[]") for rb in expected_repeat_block_ids
        }
        if observed_rb_ids != expected_rb_set:
            raise ValueError(
                f"Volume {norm_source_id!r} repeat_block_ids {sorted(observed_rb_ids)} differ from "
                f"expected {sorted(expected_rb_set)}"
            )

    verified_repeat_blocks: tuple[RepeatBlockSpec, ...] = ()
    if repeat_blocks is not None:
        verified_repeat_blocks = _validate_repeat_blocks(
            repeat_blocks,
            source_id=norm_source_id,
            entries_by_page=entries_by_page,
            physical_page_count=phys_count,
        )

    return SenateVolumePageMap(
        source_id=norm_source_id,
        source_sha256=norm_sha256,
        physical_page_count=phys_count,
        source_byte_size=norm_byte_size,
        document_number=norm_doc_num or ordered_entries[0].document_number,
        part_number=norm_part_num if norm_part_num is not None else ordered_entries[0].part_number,
        period_start=norm_period_start,
        period_end=norm_period_end,
        page_map_pin=actual_pin,
        entries=ordered_entries,
        excluded_rescan_records=tuple(excluded_records),
        repeat_blocks=verified_repeat_blocks,
    )


def build_canonical_reading_pages_for_source(
    source: Mapping[str, Any],
    page_map: SenateVolumePageMap,
    *,
    sections: Collection[str] | None = None,
) -> tuple[list[int], CanonicalReadingSelectionAudit]:
    """Build ordered canonical ``reading_pages`` and an immutable audit record for a selection source dict."""
    if not isinstance(source, Mapping):
        raise ValueError("source must be a congressional-disbursement-selection/1 source mapping")
    if not isinstance(page_map, SenateVolumePageMap):
        raise ValueError("page_map must be a verified SenateVolumePageMap")

    chamber = source.get("chamber")
    if chamber is not None and chamber != "senate":
        raise ValueError(f"Expected chamber='senate' for Senate pagination selection, got {chamber!r}")
    fmt = source.get("format")
    if fmt is not None and fmt != "pdf":
        raise ValueError(f"Expected format='pdf' for Senate pagination selection, got {fmt!r}")

    source_sha256 = source.get("source_sha256")
    if source_sha256 is None:
        raise ValueError("Source selection requires 'source_sha256' to bind canonical pagination map")
    physical_page_count = _extract_source_physical_page_count(source)
    source_id = _require_non_empty_str(source.get("id"), field_name="source.id")

    page_map.verify_source_identity(
        source_sha256=source_sha256,
        physical_page_count=physical_page_count,
        source_byte_size=source.get("source_byte_size"),
        source_id=source_id,
        period_start=source.get("period_start"),
        period_end=source.get("period_end"),
    )

    requested_sections: tuple[str, ...] | None = None
    if sections is not None:
        valid_sections = _validate_section_filter(sections)
        requested_sections = tuple(sorted(valid_sections, key=_section_sort_key))
        selected_entries = [
            entry for entry in page_map.entries if entry.canonical_for_extraction and entry.section in valid_sections
        ]
    else:
        selected_entries = [entry for entry in page_map.entries if entry.canonical_for_extraction]

    reading_pages = [entry.physical_page for entry in selected_entries]
    selected_sections = tuple(sorted({entry.section for entry in selected_entries}, key=_section_sort_key))
    volume_canonical_count = len(page_map.canonical_reading_pages)
    excluded_other_section_pages = volume_canonical_count - len(reading_pages)
    non_financial_pages = tuple(page_map.non_financial_pages)
    excluded_rescan_page_numbers = tuple(rec.physical_page for rec in page_map.excluded_rescan_records)

    scope_sections = (
        "all canonical financial sections (" + ", ".join(selected_sections) + ")"
        if requested_sections is None
        else "sections " + ", ".join(requested_sections)
    )
    reading_scope = (
        f"Verified canonical pre-2011 Senate pagination for {page_map.source_id} ({scope_sections}): "
        f"{len(reading_pages)} canonical pages of {page_map.physical_page_count} physical pages "
        f"(excluded {len(excluded_rescan_page_numbers)} duplicate rescans, "
        f"{len(non_financial_pages)} non-financial pages"
        + (
            f", {excluded_other_section_pages} canonical pages outside requested sections"
            if excluded_other_section_pages
            else ""
        )
        + ")."
    )

    audit = CanonicalReadingSelectionAudit(
        source_id=page_map.source_id,
        source_sha256=page_map.source_sha256,
        source_byte_size=page_map.source_byte_size,
        physical_pages=page_map.physical_page_count,
        canonical_pages=len(reading_pages),
        excluded_duplicate_rescan_pages=len(excluded_rescan_page_numbers),
        excluded_non_financial_pages=len(non_financial_pages),
        volume_canonical_pages=volume_canonical_count,
        excluded_other_section_pages=excluded_other_section_pages,
        requested_sections=requested_sections,
        selected_sections=selected_sections,
        excluded_rescan_page_numbers=excluded_rescan_page_numbers,
        excluded_rescan_records=page_map.excluded_rescan_records,
        non_financial_page_numbers=non_financial_pages,
        page_map_pin=page_map.page_map_pin,
        reading_scope=reading_scope,
    )
    return reading_pages, audit


def _coerce_mail_heading_attestation(
    item: MailHeadingAnomalyAttestation | Mapping[str, Any],
) -> MailHeadingAnomalyAttestation:
    if isinstance(item, MailHeadingAnomalyAttestation):
        return item
    if not isinstance(item, Mapping):
        raise ValueError("Each mail-heading anomaly attestation must be a MailHeadingAnomalyAttestation or mapping")
    schema = item.get("schema")
    if schema is not None and schema != MAIL_HEADING_ATTESTATION_SCHEMA:
        raise ValueError(f"Unsupported mail-heading attestation schema {schema!r}")
    return MailHeadingAnomalyAttestation(
        anomaly_id=_require_non_empty_str(item.get("anomaly_id"), field_name="attestation.anomaly_id"),
        source_sha256=_normalize_sha256(item.get("source_sha256"), field_name="attestation.source_sha256"),
        physical_page=_require_positive_int(item.get("physical_page"), field_name="attestation.physical_page"),
        printed_label=_require_non_empty_str(item.get("printed_label"), field_name="attestation.printed_label"),
        expected_literal_date=_require_non_empty_str(
            item.get("expected_literal_date"), field_name="attestation.expected_literal_date"
        ),
        normalized_quarter_end=_coerce_iso_date(
            item["normalized_quarter_end"], field_name="attestation.normalized_quarter_end"
        ).isoformat()
        if "normalized_quarter_end" in item
        else _require_non_empty_str(None, field_name="attestation.normalized_quarter_end"),
        evidence_pin=_validate_pin_dict(item.get("evidence_pin"), field_name="attestation.evidence_pin"),
        source_id=item.get("source_id") if isinstance(item.get("source_id"), str) else None,
        document_number=item.get("document_number") if isinstance(item.get("document_number"), str) else None,
        printed_fy=item.get("printed_fy") if isinstance(item.get("printed_fy"), str) else None,
        status=item.get("status") if isinstance(item.get("status"), str) else None,
        handling_rule=item.get("handling_rule") if isinstance(item.get("handling_rule"), str) else None,
        evidence_source_path=(
            item.get("evidence_source_path") if isinstance(item.get("evidence_source_path"), str) else None
        ),
    )


def normalize_senate_mail_heading_quarter_end(
    source_sha256: str,
    physical_page: int,
    printed_label: str,
    literal_heading_date: str,
    report_period_start: str | date,
    report_period_end: str | date,
    *,
    attested_anomalies: Sequence[MailHeadingAnomalyAttestation | Mapping[str, Any]] = (),
    verify_evidence_pin: bool = False,
) -> MailHeadingNormalizationResult:
    """Normalize a Section D official-mail heading quarter-end date while preserving literal text.

    Always preserves ``literal_heading_date`` verbatim. Dates within
    ``[report_period_start, report_period_end]`` return ``literal_in_period``.
    Dates outside the report period normalize ONLY when matched by an explicit
    SHA-256 + physical-page + printed-label + expected-literal-date attestation
    whose normalized date falls inside ``[report_period_start, report_period_end]``;
    otherwise fails closed with ``quarantined_date_outside_report_period``.
    """
    norm_sha = _normalize_sha256(source_sha256, field_name="source_sha256")
    page_num = _require_positive_int(physical_page, field_name="physical_page")
    label = _require_non_empty_str(printed_label, field_name="printed_label")
    if not isinstance(literal_heading_date, str):
        raise ValueError(f"literal_heading_date must be a string, got {literal_heading_date!r}")
    period_start = _coerce_iso_date(report_period_start, field_name="report_period_start")
    period_end = _coerce_iso_date(report_period_end, field_name="report_period_end")
    if period_end < period_start:
        raise ValueError(
            f"report_period_end {period_end.isoformat()} precedes report_period_start {period_start.isoformat()}"
        )

    parsed_literal = _parse_mail_heading_date(literal_heading_date)
    if parsed_literal is None:
        return MailHeadingNormalizationResult(
            status=MAIL_STATUS_QUARANTINED_UNPARSEABLE,
            source_sha256=norm_sha,
            physical_page=page_num,
            printed_label=label,
            literal_heading_date=literal_heading_date,
            parsed_literal_date=None,
            normalized_quarter_end=None,
            report_period_start=period_start.isoformat(),
            report_period_end=period_end.isoformat(),
            reason=f"Literal heading date {literal_heading_date!r} could not be parsed as a valid calendar date.",
        )

    if period_start <= parsed_literal <= period_end:
        return MailHeadingNormalizationResult(
            status=MAIL_STATUS_LITERAL_IN_PERIOD,
            source_sha256=norm_sha,
            physical_page=page_num,
            printed_label=label,
            literal_heading_date=literal_heading_date,
            parsed_literal_date=parsed_literal.isoformat(),
            normalized_quarter_end=parsed_literal.isoformat(),
            report_period_start=period_start.isoformat(),
            report_period_end=period_end.isoformat(),
            reason="Literal heading date parses cleanly within the volume report period.",
        )

    # Literal heading date lies outside [report_period_start, report_period_end]:
    # require an explicit SHA-256 + physical_page + printed_label + expected_literal_date attestation.
    coerced = [_coerce_mail_heading_attestation(item) for item in attested_anomalies]
    literal_stripped = literal_heading_date.strip()

    exact_matches: list[MailHeadingAnomalyAttestation] = []
    same_page_wrong_literal: list[MailHeadingAnomalyAttestation] = []
    for att in coerced:
        if att.source_sha256 == norm_sha and att.physical_page == page_num and att.printed_label == label:
            if att.expected_literal_date == literal_stripped:
                exact_matches.append(att)
            else:
                same_page_wrong_literal.append(att)

    if len({att.normalized_quarter_end for att in exact_matches}) > 1:
        raise ValueError(
            f"Conflicting mail-heading attestations for ({norm_sha}, page={page_num}, label={label!r}, "
            f"literal={literal_stripped!r})"
        )

    if not exact_matches:
        if same_page_wrong_literal:
            expected_literals = sorted({att.expected_literal_date for att in same_page_wrong_literal})
            reason = (
                f"Literal heading date {literal_heading_date!r} ({parsed_literal.isoformat()}) lies outside "
                f"[{period_start.isoformat()}, {period_end.isoformat()}] and does not match attested "
                f"expected_literal_date {expected_literals!r} for page {page_num} ({label})."
            )
        else:
            reason = (
                f"Literal heading date {literal_heading_date!r} ({parsed_literal.isoformat()}) lies outside "
                f"[{period_start.isoformat()}, {period_end.isoformat()}] with no matching SHA-256-and-page-pinned "
                f"anomaly attestation."
            )
        return MailHeadingNormalizationResult(
            status=MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD,
            source_sha256=norm_sha,
            physical_page=page_num,
            printed_label=label,
            literal_heading_date=literal_heading_date,
            parsed_literal_date=parsed_literal.isoformat(),
            normalized_quarter_end=None,
            report_period_start=period_start.isoformat(),
            report_period_end=period_end.isoformat(),
            reason=reason,
        )

    matched = exact_matches[0]
    attested_date = _coerce_iso_date(matched.normalized_quarter_end, field_name="attestation.normalized_quarter_end")
    if not (period_start <= attested_date <= period_end):
        return MailHeadingNormalizationResult(
            status=MAIL_STATUS_QUARANTINED_OUTSIDE_PERIOD,
            source_sha256=norm_sha,
            physical_page=page_num,
            printed_label=label,
            literal_heading_date=literal_heading_date,
            parsed_literal_date=parsed_literal.isoformat(),
            normalized_quarter_end=None,
            report_period_start=period_start.isoformat(),
            report_period_end=period_end.isoformat(),
            reason=(
                f"Attested normalized_quarter_end {attested_date.isoformat()} for anomaly {matched.anomaly_id!r} "
                f"lies outside [{period_start.isoformat()}, {period_end.isoformat()}]; refusing normalization."
            ),
        )

    if verify_evidence_pin:
        verify_pin(dict(matched.evidence_pin))

    return MailHeadingNormalizationResult(
        status=MAIL_STATUS_NORMALIZED_ATTESTED,
        source_sha256=norm_sha,
        physical_page=page_num,
        printed_label=label,
        literal_heading_date=literal_heading_date,
        parsed_literal_date=parsed_literal.isoformat(),
        normalized_quarter_end=attested_date.isoformat(),
        report_period_start=period_start.isoformat(),
        report_period_end=period_end.isoformat(),
        anomaly_id=matched.anomaly_id,
        evidence_pin=matched.evidence_pin,
        handling_rule=matched.handling_rule,
        reason=(
            f"Normalized out-of-period publisher heading date {literal_heading_date!r} "
            f"({parsed_literal.isoformat()}) to {attested_date.isoformat()} via pinned attestation "
            f"{matched.anomaly_id!r}."
        ),
    )


def _load_receipt_payload(
    receipt: Path | str | Mapping[str, Any],
    *,
    receipt_pin: Mapping[str, Any] | None = None,
    verify_evidence_files: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], Path | None]:
    if isinstance(receipt, (Path, str)):
        path = Path(receipt)
        if not path.is_file():
            raise ValueError(f"Pagination receipt does not exist: {path}")
        actual_pin = pin(path)
        if receipt_pin is not None:
            verified = verify_pin(dict(receipt_pin))
            if verified.resolve() != path.resolve():
                raise ValueError("receipt_pin refers to a different file than receipt path")
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError(f"Pagination receipt {path} must be a JSON object")
        return payload, actual_pin, path
    if isinstance(receipt, Mapping):
        payload = dict(receipt)
        if receipt_pin is not None:
            validated_pin = _validate_pin_dict(receipt_pin, field_name="receipt_pin")
            if verify_evidence_files:
                verify_pin(validated_pin)
            return (
                payload,
                validated_pin,
                Path(validated_pin["path"]) if Path(validated_pin["path"]).is_file() else None,
            )
        if verify_evidence_files:
            raise ValueError("verify_evidence_files=True requires a file-backed receipt or receipt_pin")
        canonical = _canonical_json_bytes(payload)
        synthetic_pin = {
            "path": "<in-memory-pagination-receipt>",
            "sha256": _sha256_bytes(canonical),
            "bytes": len(canonical),
        }
        return payload, synthetic_pin, None
    raise ValueError("receipt must be a file Path/str or decoded JSON mapping")


def _index_receipt_volumes(receipt_payload: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    schema = receipt_payload.get("schema")
    if schema != RECEIPT_SCHEMA:
        raise ValueError(f"Expected pagination receipt schema {RECEIPT_SCHEMA!r}, got {schema!r}")
    raw_volumes = receipt_payload.get("volumes")
    if not isinstance(raw_volumes, list) or not raw_volumes:
        raise ValueError("Pagination receipt requires a non-empty 'volumes' list")
    by_id: dict[str, dict[str, Any]] = {}
    seen_shas: set[str] = set()
    for item in raw_volumes:
        if not isinstance(item, Mapping):
            raise ValueError("Each entry in receipt['volumes'] must be an object")
        sid = _require_non_empty_str(item.get("source_id"), field_name="volume.source_id")
        if sid in by_id:
            raise ValueError(f"Duplicate volume source_id {sid!r} in pagination receipt")
        sha = _normalize_sha256(item.get("original_sha256"), field_name=f"{sid}.original_sha256")
        if sha in seen_shas:
            raise ValueError(f"Duplicate original_sha256 {sha} across volumes in pagination receipt")
        seen_shas.add(sha)
        _require_positive_int(item.get("physical_pages"), field_name=f"{sid}.physical_pages")
        vol_copy = dict(item)
        vol_copy["_normalized_sha256"] = sha
        by_id[sid] = vol_copy
    return by_id


def _resolve_anomaly_source_ids(raw_source_id: str, volumes_by_id: Mapping[str, Mapping[str, Any]]) -> list[str]:
    tokens = [part.strip() for part in raw_source_id.split("&") if part.strip()]
    if not tokens:
        raise ValueError(f"Structural anomaly has empty source_id: {raw_source_id!r}")
    resolved: list[str] = []
    last_prefix: str | None = None
    for token in tokens:
        if token in volumes_by_id:
            resolved.append(token)
            prefix_match = _SOURCE_PART_PREFIX_RE.fullmatch(token)
            last_prefix = prefix_match.group(1) if prefix_match else None
            continue
        if _PART_SUFFIX_RE.fullmatch(token) and last_prefix is not None:
            expanded = last_prefix + token
            if expanded in volumes_by_id:
                resolved.append(expanded)
                continue
        raise ValueError(f"Structural anomaly references unknown volume source_id {token!r} in {raw_source_id!r}")
    return resolved


def _match_mail_anomaly_id(
    receipt_payload: Mapping[str, Any],
    *,
    source_id: str,
    printed_labels: str,
    printed_quarter_ending: str,
    normalized_iso: str,
    volumes_by_id: Mapping[str, Mapping[str, Any]],
) -> str:
    dashed_date = printed_quarter_ending.strip().replace("/", "-")
    candidates: list[str] = []
    for raw in receipt_payload.get("publisher_and_structural_anomalies", []):
        if not isinstance(raw, Mapping):
            continue
        raw_sid = raw.get("source_id")
        if not isinstance(raw_sid, str):
            continue
        try:
            sids = _resolve_anomaly_source_ids(raw_sid, volumes_by_id)
        except ValueError:
            continue
        if source_id not in sids:
            continue
        aid = str(raw.get("id", ""))
        summary = str(raw.get("summary", ""))
        if "mail-heading" in aid.lower() or "mail heading" in summary.lower() or dashed_date in aid:
            candidates.append(aid)
    if len(candidates) == 1:
        return candidates[0]
    for aid in candidates:
        if dashed_date in aid:
            return aid
    label_slug = printed_labels.strip().lower().replace("..", "-to-")
    return f"{source_id}-section-d-{label_slug}-{dashed_date}-normalized-{normalized_iso}"


def extract_mail_heading_attestations(
    receipt: Path | str | Mapping[str, Any],
    *,
    source_id: str | None = None,
    source_sha256: str | None = None,
    receipt_pin: Mapping[str, Any] | None = None,
    verify_evidence_files: bool = False,
) -> tuple[MailHeadingAnomalyAttestation, ...]:
    """Extract SHA-256-and-page-pinned Section D mail-heading date attestations from a receipt."""
    payload, effective_receipt_pin, _ = _load_receipt_payload(
        receipt, receipt_pin=receipt_pin, verify_evidence_files=verify_evidence_files
    )
    volumes_by_id = _index_receipt_volumes(payload)
    filter_sha = _normalize_sha256(source_sha256, field_name="source_sha256") if source_sha256 is not None else None
    filter_sid = _require_non_empty_str(source_id, field_name="source_id") if source_id is not None else None

    audit_entries = payload.get("section_d_official_mail_heading_audit_60_pages", [])
    if not isinstance(audit_entries, list):
        raise ValueError("Receipt section_d_official_mail_heading_audit_60_pages must be a list")

    attestations: list[MailHeadingAnomalyAttestation] = []
    for entry in audit_entries:
        if not isinstance(entry, Mapping):
            raise ValueError("Each Section D audit entry must be an object")
        sid = _require_non_empty_str(entry.get("source_id"), field_name="section_d.source_id")
        vol = volumes_by_id.get(sid)
        if vol is None:
            raise ValueError(f"Section D audit references unknown volume source_id {sid!r}")
        vol_sha = vol["_normalized_sha256"]
        if filter_sid is not None and sid != filter_sid:
            continue
        if filter_sha is not None and vol_sha != filter_sha:
            continue

        period_start_s, period_end_s = _parse_period_span(entry.get("report_period"), field_name=f"{sid}.report_period")
        period_start = date.fromisoformat(period_start_s)
        period_end = date.fromisoformat(period_end_s)
        doc_num = str(entry.get("document_number") or vol.get("document_number") or "")

        for q_key in ("q1_pages", "q2_pages"):
            block = entry.get(q_key)
            if not isinstance(block, Mapping):
                raise ValueError(f"Section D audit for {sid!r} is missing {q_key}")
            printed_raw = _require_non_empty_str(
                block.get("printed_quarter_ending"), field_name=f"{sid}.{q_key}.printed_quarter_ending"
            )
            expected_raw = _require_non_empty_str(
                block.get("expected_quarter_ending"), field_name=f"{sid}.{q_key}.expected_quarter_ending"
            )
            printed_date = _parse_mail_heading_date(printed_raw)
            expected_date = _parse_mail_heading_date(expected_raw)
            if printed_date is None or expected_date is None:
                raise ValueError(
                    f"Section D audit for {sid!r}.{q_key} has unparseable date: "
                    f"printed={printed_raw!r}, expected={expected_raw!r}"
                )
            if not (period_start <= expected_date <= period_end):
                raise ValueError(
                    f"Section D audit for {sid!r}.{q_key} expected_quarter_ending {expected_date.isoformat()} "
                    f"lies outside report period {period_start_s}/{period_end_s}"
                )
            if printed_date == expected_date:
                continue

            span = block.get("physical")
            if not isinstance(span, Sequence) or isinstance(span, (str, bytes)) or len(span) != 2:
                raise ValueError(f"Section D audit for {sid!r}.{q_key} requires a 2-element physical span")
            lo = _require_positive_int(span[0], field_name=f"{sid}.{q_key}.physical[0]")
            hi = _require_positive_int(span[1], field_name=f"{sid}.{q_key}.physical[1]")
            if hi < lo or hi > vol["physical_pages"]:
                raise ValueError(f"Section D audit physical span [{lo}, {hi}] is invalid for {sid!r}")
            phys_pages = list(range(lo, hi + 1))

            printed_labels_raw = _require_non_empty_str(
                block.get("printed_labels"), field_name=f"{sid}.{q_key}.printed_labels"
            )
            labels = _expand_printed_label_range(printed_labels_raw)
            if len(labels) != len(phys_pages):
                raise ValueError(
                    f"Section D audit for {sid!r}.{q_key} label count ({len(labels)}) differs from "
                    f"physical page span length ({len(phys_pages)})"
                )

            evidence_pngs_raw = block.get("evidence_pngs", [])
            if not isinstance(evidence_pngs_raw, list):
                raise ValueError(f"Section D audit for {sid!r}.{q_key} evidence_pngs must be a list")

            anomaly_id = _match_mail_anomaly_id(
                payload,
                source_id=sid,
                printed_labels=printed_labels_raw,
                printed_quarter_ending=printed_raw,
                normalized_iso=expected_date.isoformat(),
                volumes_by_id=volumes_by_id,
            )

            for idx, (phys_page, label) in enumerate(zip(phys_pages, labels, strict=True)):
                evidence_path_str: str | None = None
                if idx < len(evidence_pngs_raw) and isinstance(evidence_pngs_raw[idx], str):
                    evidence_path_str = evidence_pngs_raw[idx]
                evidence_pin_value = effective_receipt_pin
                if evidence_path_str is not None:
                    ev_path = Path(evidence_path_str)
                    if ev_path.is_file():
                        evidence_pin_value = pin(ev_path)
                    elif verify_evidence_files:
                        raise ValueError(
                            f"Declared Section D evidence PNG for {sid!r} page {phys_page} ({label}) "
                            f"is missing on disk: {ev_path}"
                        )
                attestations.append(
                    MailHeadingAnomalyAttestation(
                        anomaly_id=anomaly_id,
                        source_id=sid,
                        document_number=doc_num or None,
                        source_sha256=vol_sha,
                        physical_page=phys_page,
                        printed_label=label,
                        expected_literal_date=printed_raw,
                        normalized_quarter_end=expected_date.isoformat(),
                        printed_fy=block.get("printed_fy") if isinstance(block.get("printed_fy"), str) else None,
                        status=block.get("status") if isinstance(block.get("status"), str) else None,
                        handling_rule=(
                            block.get("handling_rule") if isinstance(block.get("handling_rule"), str) else None
                        ),
                        evidence_source_path=evidence_path_str,
                        evidence_pin=evidence_pin_value,
                    )
                )

    return tuple(attestations)


def _classify_structural_anomaly(anomaly_id: str, summary: str) -> str:
    lower_id = anomaly_id.lower()
    lower_sum = summary.lower()
    if "mail-heading" in lower_id or "mail heading" in lower_sum:
        return "section_d_mail_heading_year_error"
    if "contents" in lower_id or "a6-contents" in lower_id or "toc" in lower_id:
        return "toc_section_discrepancy"
    if "cover-vs-title" in lower_id or "designation-misprint" in lower_id:
        return "title_designation_misprint"
    if "extra-positions" in lower_id or "repeat" in lower_id:
        return "repeated_scan_blocks"
    if "metadata" in lower_id:
        return "catalog_metadata_note"
    return "structural_anomaly"


def extract_volume_anomaly_attestations(
    receipt: Path | str | Mapping[str, Any],
    *,
    source_id: str | None = None,
    source_sha256: str | None = None,
    receipt_pin: Mapping[str, Any] | None = None,
    verify_evidence_files: bool = False,
) -> tuple[VolumeStructuralAnomaly, ...]:
    """Surface volume-pinned structural anomaly attestations from a reconciliation receipt."""
    payload, effective_receipt_pin, _ = _load_receipt_payload(
        receipt, receipt_pin=receipt_pin, verify_evidence_files=verify_evidence_files
    )
    volumes_by_id = _index_receipt_volumes(payload)
    filter_sha = _normalize_sha256(source_sha256, field_name="source_sha256") if source_sha256 is not None else None
    filter_sid = _require_non_empty_str(source_id, field_name="source_id") if source_id is not None else None

    mail_attestations = extract_mail_heading_attestations(
        payload,
        receipt_pin=effective_receipt_pin
        if effective_receipt_pin["path"] != "<in-memory-pagination-receipt>"
        else None,
        verify_evidence_files=verify_evidence_files,
    )
    mail_by_key: dict[tuple[str, str], list[MailHeadingAnomalyAttestation]] = defaultdict(list)
    for att in mail_attestations:
        if att.source_id is not None:
            mail_by_key[(att.source_id, att.anomaly_id)].append(att)

    repeat_blocks_by_source: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for blk in payload.get("repeated_scan_blocks", []):
        if isinstance(blk, Mapping) and isinstance(blk.get("source_id"), str):
            repeat_blocks_by_source[blk["source_id"]].append(blk)

    raw_anomalies = payload.get("publisher_and_structural_anomalies", [])
    if not isinstance(raw_anomalies, list):
        raise ValueError("Receipt publisher_and_structural_anomalies must be a list")

    results: list[VolumeStructuralAnomaly] = []
    for raw in raw_anomalies:
        if not isinstance(raw, Mapping):
            raise ValueError("Each entry in publisher_and_structural_anomalies must be an object")
        anomaly_id = _require_non_empty_str(raw.get("id"), field_name="anomaly.id")
        raw_sid = _require_non_empty_str(raw.get("source_id"), field_name=f"{anomaly_id}.source_id")
        status = _require_non_empty_str(raw.get("status"), field_name=f"{anomaly_id}.status")
        summary = _require_non_empty_str(raw.get("summary"), field_name=f"{anomaly_id}.summary")
        category = _classify_structural_anomaly(anomaly_id, summary)

        resolved_sids = _resolve_anomaly_source_ids(raw_sid, volumes_by_id)
        for sid in resolved_sids:
            vol = volumes_by_id[sid]
            vol_sha = vol["_normalized_sha256"]
            if filter_sid is not None and sid != filter_sid:
                continue
            if filter_sha is not None and vol_sha != filter_sha:
                continue

            linked_mail = tuple(mail_by_key.get((sid, anomaly_id), ()))
            affected_pages: list[int] = []
            details: dict[str, Any] = {}

            if category == "section_d_mail_heading_year_error" and linked_mail:
                affected_pages = [att.physical_page for att in linked_mail]
                details = {
                    "printed_labels": [att.printed_label for att in linked_mail],
                    "expected_literal_date": linked_mail[0].expected_literal_date,
                    "normalized_quarter_end": linked_mail[0].normalized_quarter_end,
                    "printed_fy": linked_mail[0].printed_fy,
                    "handling_rule": linked_mail[0].handling_rule,
                }
            elif category == "toc_section_discrepancy":
                unprinted = [p for p in vol.get("unprinted_blank_dividers", []) if type(p) is int]
                sec_a = vol.get("sections", {}).get("A", {}) if isinstance(vol.get("sections"), Mapping) else {}
                sec_a_span = sec_a.get("physical_span_inclusive") if isinstance(sec_a, Mapping) else None
                if (
                    isinstance(sec_a_span, list)
                    and len(sec_a_span) == 2
                    and type(sec_a_span[1]) is int
                    and (sec_a_span[1] + 1) in unprinted
                ):
                    affected_pages = [sec_a_span[1] + 1]
                else:
                    affected_pages = list(unprinted)
                details = {
                    "toc_section_a_advertised": vol.get("toc_section_a_advertised"),
                    "actual_section_a_printed_range": sec_a.get("printed_range"),
                    "actual_section_a_pages": sec_a.get("nominal_printed_pages"),
                    "unprinted_blank_dividers": unprinted,
                }
            elif category == "repeated_scan_blocks":
                vol_blocks = repeat_blocks_by_source.get(sid, [])
                for blk in vol_blocks:
                    for key in ("pass1_physical", "pass2_physical"):
                        span = blk.get(key)
                        if isinstance(span, list) and len(span) == 2 and all(type(x) is int for x in span):
                            affected_pages.extend(range(span[0], span[1] + 1))
                affected_pages = sorted(set(affected_pages))
                details = {
                    "repeat_block_ids": list(vol.get("repeat_block_ids", [])),
                    "duplicate_rescan_pages": vol.get("duplicate_rescan_pages"),
                }
            elif category == "title_designation_misprint":
                details = {
                    "canonical_document_number": vol.get("document_number"),
                }
                misprint_match = _TITLE_MISPRINT_RE.search(summary)
                if misprint_match is not None:
                    title_page = int(misprint_match.group(2))
                    if 1 <= title_page <= vol["physical_pages"]:
                        affected_pages = [title_page]
                    details["cover_designation"] = misprint_match.group(1)
                    details["literal_title_page_designation"] = misprint_match.group(3)

            results.append(
                VolumeStructuralAnomaly(
                    anomaly_id=anomaly_id,
                    category=category,
                    source_id=sid,
                    source_sha256=vol_sha,
                    physical_page_count=vol["physical_pages"],
                    document_number=str(vol.get("document_number", raw.get("document_number", ""))),
                    part_number=_require_positive_int(vol.get("part_number"), field_name=f"{sid}.part_number"),
                    status=status,
                    summary=summary,
                    affected_physical_pages=tuple(affected_pages),
                    mail_heading_attestations=linked_mail,
                    details=details,
                    evidence_pin=effective_receipt_pin,
                )
            )

    return tuple(results)


def _resolve_volume_page_map_path(
    volume_entry: Mapping[str, Any],
    *,
    receipt_path: Path,
    page_maps_dir: Path | str | None,
) -> Path:
    raw_path = _require_non_empty_str(
        volume_entry.get("page_map_jsonl"), field_name=f"{volume_entry.get('source_id')}.page_map_jsonl"
    )
    candidate = Path(raw_path)
    if page_maps_dir is not None:
        return Path(page_maps_dir) / candidate.name
    if candidate.is_absolute():
        return candidate
    return (receipt_path.parent / candidate).resolve()


def _verify_volume_section_declarations(
    volume_entry: Mapping[str, Any],
    page_map: SenateVolumePageMap,
) -> None:
    sections_decl = volume_entry.get("sections")
    if sections_decl is None:
        return
    if not isinstance(sections_decl, Mapping) or not sections_decl:
        raise ValueError(f"Volume {page_map.source_id!r} sections declaration must be a non-empty mapping")

    canonical_by_sec = Counter(entry.section for entry in page_map.entries if entry.canonical_for_extraction)
    all_fin_by_sec = Counter(entry.section for entry in page_map.entries if entry.is_financial)
    if set(sections_decl.keys()) != set(canonical_by_sec.keys()) or set(sections_decl.keys()) != set(
        all_fin_by_sec.keys()
    ):
        raise ValueError(
            f"Volume {page_map.source_id!r} declared sections {sorted(sections_decl.keys())} differ from "
            f"page map sections {sorted(all_fin_by_sec.keys())}"
        )

    for sec, spec in sections_decl.items():
        if not isinstance(spec, Mapping):
            raise ValueError(f"Volume {page_map.source_id!r} section {sec!r} spec must be a mapping")
        nom = _require_positive_int(spec.get("nominal_printed_pages"), field_name=f"{page_map.source_id}.{sec}.nominal")
        phys_assigned = _require_positive_int(
            spec.get("physical_pages_assigned"), field_name=f"{page_map.source_id}.{sec}.physical_pages_assigned"
        )
        excess = _require_non_negative_int(
            spec.get("excess_physical_positions"), field_name=f"{page_map.source_id}.{sec}.excess_physical_positions"
        )
        if nom != canonical_by_sec[sec]:
            raise ValueError(
                f"Volume {page_map.source_id!r} section {sec!r} nominal_printed_pages {nom} differs from "
                f"canonical count {canonical_by_sec[sec]}"
            )
        if phys_assigned != all_fin_by_sec[sec]:
            raise ValueError(
                f"Volume {page_map.source_id!r} section {sec!r} physical_pages_assigned {phys_assigned} differs from "
                f"page map count {all_fin_by_sec[sec]}"
            )
        if excess != phys_assigned - nom:
            raise ValueError(
                f"Volume {page_map.source_id!r} section {sec!r} excess_physical_positions {excess} != "
                f"{phys_assigned} - {nom}"
            )
        span = spec.get("physical_span_inclusive")
        if span is not None:
            if not isinstance(span, Sequence) or isinstance(span, (str, bytes)) or len(span) != 2:
                raise ValueError(f"Volume {page_map.source_id!r} section {sec!r} span must be [lo, hi]")
            sec_pages = [e.physical_page for e in page_map.entries if e.is_financial and e.section == sec]
            if [min(sec_pages), max(sec_pages)] != [span[0], span[1]]:
                raise ValueError(
                    f"Volume {page_map.source_id!r} section {sec!r} physical span {[min(sec_pages), max(sec_pages)]} "
                    f"differs from declared {list(span)}"
                )


def verify_pagination_receipt(
    receipt_path: Path | str,
    *,
    page_maps_dir: Path | str | None = None,
    verify_evidence_files: bool = False,
) -> PaginationReceiptVerification:
    """Load and cryptographically verify a complete multi-volume Senate pagination receipt."""
    payload, receipt_pin, resolved_receipt_path = _load_receipt_payload(
        receipt_path, verify_evidence_files=verify_evidence_files
    )
    assert resolved_receipt_path is not None

    if payload.get("original_bytes_modified") is not False:
        raise ValueError("Pagination receipt must certify original_bytes_modified=false")
    if payload.get("blanket_deduplication_performed") is not False:
        raise ValueError("Pagination receipt must certify blanket_deduplication_performed=false")

    volumes_by_id_raw = _index_receipt_volumes(payload)

    raw_repeat_blocks = payload.get("repeated_scan_blocks", [])
    if not isinstance(raw_repeat_blocks, list):
        raise ValueError("Receipt repeated_scan_blocks must be a list")
    repeat_blocks_by_source: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    global_rb_ids: set[str] = set()
    for blk in raw_repeat_blocks:
        if not isinstance(blk, Mapping):
            raise ValueError("Each entry in repeated_scan_blocks must be an object")
        rb_id = _require_non_empty_str(blk.get("repeat_block_id"), field_name="repeat_block.repeat_block_id")
        if rb_id in global_rb_ids:
            raise ValueError(f"Duplicate repeat_block_id {rb_id!r} across receipt")
        global_rb_ids.add(rb_id)
        blk_sid = _require_non_empty_str(blk.get("source_id"), field_name=f"{rb_id}.source_id")
        if blk_sid not in volumes_by_id_raw:
            raise ValueError(f"Repeat block {rb_id!r} references unknown volume {blk_sid!r}")
        repeat_blocks_by_source[blk_sid].append(blk)

    verified_volumes: dict[str, SenateVolumePageMap] = {}
    verified_by_sha256: dict[str, SenateVolumePageMap] = {}

    for sid, vol_raw in volumes_by_id_raw.items():
        period_start, period_end = _parse_period_span(vol_raw.get("period"), field_name=f"{sid}.period")
        page_map_path = _resolve_volume_page_map_path(
            vol_raw, receipt_path=resolved_receipt_path, page_maps_dir=page_maps_dir
        )
        page_map = load_and_verify_volume_page_map(
            page_map_path,
            source_id=sid,
            source_sha256=vol_raw["_normalized_sha256"],
            physical_page_count=vol_raw["physical_pages"],
            source_byte_size=vol_raw.get("original_bytes"),
            document_number=vol_raw.get("document_number"),
            part_number=vol_raw.get("part_number"),
            period_start=period_start,
            period_end=period_end,
            expected_canonical_pages=vol_raw.get("nominal_unique_financial_pages"),
            expected_duplicate_rescan_pages=vol_raw.get("duplicate_rescan_pages"),
            expected_repeat_block_ids=vol_raw.get("repeat_block_ids"),
            repeat_blocks=repeat_blocks_by_source.get(sid, ()),
        )
        _verify_volume_section_declarations(vol_raw, page_map)
        verified_volumes[sid] = page_map
        verified_by_sha256[page_map.source_sha256] = page_map

    total_physical = sum(vm.physical_page_count for vm in verified_volumes.values())
    total_canonical = sum(len(vm.canonical_reading_pages) for vm in verified_volumes.values())
    total_duplicates = sum(len(vm.excluded_rescan_records) for vm in verified_volumes.values())
    total_non_financial = sum(len(vm.non_financial_pages) for vm in verified_volumes.values())
    total_intervals = sum(len(vm.repeat_blocks) for vm in verified_volumes.values())
    vols_with_repeats = sum(1 for vm in verified_volumes.values() if vm.excluded_rescan_records)
    vols_zero_repeats = len(verified_volumes) - vols_with_repeats

    if total_canonical + total_duplicates + total_non_financial != total_physical:
        raise ValueError(
            f"Corpus page conservation error: {total_canonical} + {total_duplicates} + "
            f"{total_non_financial} != {total_physical}"
        )

    totals = payload.get("corpus_totals")
    if isinstance(totals, Mapping):
        expected_checks = {
            "volumes_mapped": len(verified_volumes),
            "total_physical_pages": total_physical,
            "total_unique_canonical_financial_pages": total_canonical,
            "total_duplicate_rescan_pages": total_duplicates,
            "volumes_with_repeated_scan_blocks": vols_with_repeats,
            "volumes_100pct_continuous_zero_repeats": vols_zero_repeats,
            "total_repeated_scan_intervals": total_intervals,
            "unexplained_positions_remaining": 0,
            "missing_printed_pages_remaining": 0,
        }
        for key, actual_val in expected_checks.items():
            if key in totals and totals[key] != actual_val:
                raise ValueError(
                    f"Receipt corpus_totals[{key!r}]={totals[key]!r} disagrees with verified value {actual_val!r}"
                )

    # Cross-check Section D audit pages against verified Section D entries in each volume page map.
    raw_section_d_audit = payload.get("section_d_official_mail_heading_audit_60_pages", [])
    if not isinstance(raw_section_d_audit, list):
        raise ValueError("Receipt section_d_official_mail_heading_audit_60_pages must be a list")
    for entry in raw_section_d_audit:
        if not isinstance(entry, Mapping):
            raise ValueError("Each Section D audit entry must be an object")
        sid = _require_non_empty_str(entry.get("source_id"), field_name="section_d.source_id")
        vm = verified_volumes.get(sid)
        if vm is None:
            raise ValueError(f"Section D audit references unknown volume {sid!r}")
        for q_key in ("q1_pages", "q2_pages"):
            block = entry.get(q_key)
            if not isinstance(block, Mapping):
                raise ValueError(f"Section D audit for {sid!r} is missing {q_key}")
            span = block.get("physical")
            if not isinstance(span, Sequence) or isinstance(span, (str, bytes)) or len(span) != 2:
                raise ValueError(f"Section D audit for {sid!r}.{q_key} requires a 2-element physical span")
            lo = _require_positive_int(span[0], field_name=f"{sid}.{q_key}.physical[0]")
            hi = _require_positive_int(span[1], field_name=f"{sid}.{q_key}.physical[1]")
            if hi < lo or hi > vm.physical_page_count:
                raise ValueError(f"Section D audit physical span [{lo}, {hi}] is invalid for {sid!r}")
            labels = _expand_printed_label_range(
                _require_non_empty_str(block.get("printed_labels"), field_name=f"{sid}.{q_key}.printed_labels")
            )
            if len(labels) != hi - lo + 1:
                raise ValueError(
                    f"Section D audit for {sid!r}.{q_key} label count ({len(labels)}) differs from "
                    f"physical page span length ({hi - lo + 1})"
                )
            for phys_page, expected_label in zip(range(lo, hi + 1), labels, strict=True):
                row = vm.entry_for_physical_page(phys_page)
                if not row.canonical_for_extraction or row.section != "D" or row.printed_label != expected_label:
                    raise ValueError(
                        f"Section D audit mismatch for {sid!r} physical page {phys_page}: "
                        f"expected canonical Section D label {expected_label!r}, observed "
                        f"(canonical={row.canonical_for_extraction}, section={row.section!r}, "
                        f"printed_label={row.printed_label!r})"
                    )

    mail_attestations = extract_mail_heading_attestations(
        resolved_receipt_path, verify_evidence_files=verify_evidence_files
    )
    structural_anomalies = extract_volume_anomaly_attestations(
        resolved_receipt_path, verify_evidence_files=verify_evidence_files
    )

    if verify_evidence_files:
        for att in mail_attestations:
            verify_pin(dict(att.evidence_pin))

    return PaginationReceiptVerification(
        schema=RECEIPT_SCHEMA,
        receipt_pin=receipt_pin,
        volumes=verified_volumes,
        volumes_by_sha256=verified_by_sha256,
        total_physical_pages=total_physical,
        total_canonical_financial_pages=total_canonical,
        total_duplicate_rescan_pages=total_duplicates,
        total_non_financial_pages=total_non_financial,
        total_repeated_scan_intervals=total_intervals,
        mail_heading_attestations=mail_attestations,
        structural_anomalies=structural_anomalies,
    )
