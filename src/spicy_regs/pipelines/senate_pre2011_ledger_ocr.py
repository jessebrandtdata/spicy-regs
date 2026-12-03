"""Deterministic local-OCR ledger consumer and verifier for pre-2011 Senate disbursements.

Consumes retained local ``fast-ocr`` HTML/GFM captures for historical Senate
payee/payroll disbursement pages (Sections B, B-2, C) together with
cryptographically pinned canonical pagination maps
(:mod:`spicy_regs.pipelines.senate_pre2011_pagination`) and replays every page
deterministically through ``spicy_docs.reading.disbursement_ocr_tables`` and
``spicy_docs.reading.disbursement_ocr_qa``.

Enforces fail-closed invariants:
- Zero unverified or degraded rows leak into ``senate_disbursements``: pages
  failing any QA gate (confidence, accounting balance, row alignment, duplicate
  tables, detached monetary overflow, non-``stop`` finish reason, missing or
  non-finite confidence metadata, or any unclassified/non-Senate table) emit
  ``records=[]`` with ``status="quarantined_local_ocr_ledger"`` and explicit
  issue codes.
- Strict threshold safety bounds: refuses ``NaN``/``Inf``/``bool`` values,
  unknown threshold keys, non-zero balance tolerances, disabled duplicate/
  overflow guards, or relaxed confidence/RapidOCR thresholds.
- Strict summary-vs-detail separation: ``senate_office_summary`` upper tables,
  Section A ``senate_appropriation_summary`` tables, and Section D
  ``senate_mail_allocations`` tables NEVER emit into ``senate_disbursements``
  ledger rows.
- Exact pagination-role separation: duplicate rescan pages proven by a pinned
  ``senate_pre2011_pagination`` map emit ``records=[]`` with
  ``status="duplicate_rescan_superseded"``; non-financial front/back/blank pages
  emit ``records=[]`` with ``status="non_financial_front_back_or_blank"``.
- Tamper-evident office-context carry: pages declaring a new office section
  never inherit a prior Senator's context; continuation pages accept
  ``carried_context`` ONLY when backed by a SHA-256-pinned earlier qualified
  origin witness re-parsed on replay, verified strictly adjacent (`+1`) with no
  intervening non-financial dividers or printed-page gaps in ``page_map``, AND
  verified continuously across the full page stream so carry can never cross a
  quarantined, pending, non-financial, or new-office page.
- Exact two-decimal signed ``Decimal`` amounts, strict ``MM/DD/YYYY`` date
  parsing (flagging malformed/out-of-period dates without guessing missing
  digits), voucher-header/continuation inheritance with explicit ``group_origin``
  and ``payee_origin``, verbatim ``raw_fields``, and tamper-evident
  ``reconciliation_sha256`` page digests.
- Verified disjoint multi-part period coverage (``disbursement-multipart-coverage/1``)
  restricted exclusively to ``("senate", "ledger")`` ``kind="part"`` volumes,
  requiring every observation item to pin the volume's exact ``page_map`` and
  proving zero canonical non-Section-A printed-page overlap across parts.

Makes zero network, API, GPU/MLX, or R2 calls.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from spicy_docs.reading.disbursement_ocr_qa import (
    PageQaResult,
    QaThresholds,
    evaluate_disbursement_ocr_page,
)
from spicy_docs.reading.disbursement_ocr_tables import ParsedDisbursementPage, ParsedDisbursementTable
from spicy_docs.schemas.senate_expenditure_tables import funding_year_label
from spicy_regs.pipelines.congressional_disbursement_pages import pin, verify_pin
from spicy_regs.pipelines.retained_flex_ledger_ocr import (
    ALLOWED_CAPTURE_KINDS,
    CAPTURE_KIND_LOCAL_FAST_OCR,
    CAPTURE_KIND_RETAINED_FLEX,
    MAX_FLEX_ARTIFACT_BYTES,
    flex_bundle_digest,
    flex_capture_digest_summary,
    load_flex_capture_bytes,
    project_senate_flex_outcome_to_html,
    validate_flex_audit_mapping,
    verify_and_decode_retained_flex_bundle,
    verify_bounded_pin,
    verify_flex_capture_pins,
)
from spicy_regs.pipelines.senate_pre2011_pagination import (
    MailHeadingAnomalyAttestation,
    PageMapEntry,
    SenateVolumePageMap,
    load_and_verify_volume_page_map,
    normalize_senate_mail_heading_quarter_end,
)

RULE = "senate-local-ocr-disbursement-ledger/1"
READING_METHOD = "qualified_local_ocr_ledger"
QUALIFICATION_SCHEMA = "source-qualified-local-ocr-senate-ledger/1"
MULTIPART_COVERAGE_SCHEMA = "disbursement-multipart-coverage/1"
PROOF_MANIFEST_SCHEMA = "senate-pre2011-ledger-ocr-proof/1"

STATUS_LEDGER_READ = "local_ocr_ledger_read"
STATUS_OFFICE_SUMMARY_ONLY = "local_ocr_office_summary_only"
STATUS_QUARANTINED = "quarantined_local_ocr_ledger"
STATUS_DUPLICATE_RESCAN = "duplicate_rescan_superseded"
STATUS_NON_FINANCIAL = "non_financial_front_back_or_blank"
STATUS_SECTION_A = "section_a_summary_separate_family"
STATUS_SECTION_D = "section_d_mail_allocations_separate_family"
STATUS_PENDING_LOCAL_OCR = "pending_local_ocr_ledger"

ALLOWED_PAGE_STATUSES: frozenset[str] = frozenset(
    {
        STATUS_LEDGER_READ,
        STATUS_OFFICE_SUMMARY_ONLY,
        STATUS_QUARANTINED,
        STATUS_DUPLICATE_RESCAN,
        STATUS_NON_FINANCIAL,
        STATUS_SECTION_A,
        STATUS_SECTION_D,
        STATUS_PENDING_LOCAL_OCR,
    }
)
ZERO_RECORD_STATUSES: frozenset[str] = ALLOWED_PAGE_STATUSES - {STATUS_LEDGER_READ}

QUALIFICATION_STATUS_ACCEPTED = "accepted_local_ocr"
QUALIFICATION_STATUS_QUARANTINED = "quarantined_local_ocr"
QUALIFICATION_STATUS_EXCLUDED_ROLE = "excluded_pagination_role"
QUALIFICATION_STATUS_PENDING = "pending_local_ocr"
ALLOWED_QUALIFICATION_STATUSES: frozenset[str] = frozenset(
    {
        QUALIFICATION_STATUS_ACCEPTED,
        QUALIFICATION_STATUS_QUARANTINED,
        QUALIFICATION_STATUS_EXCLUDED_ROLE,
        QUALIFICATION_STATUS_PENDING,
    }
)
QUALIFICATION_STATUS_TO_PAGE_STATUSES: dict[str, frozenset[str]] = {
    QUALIFICATION_STATUS_ACCEPTED: frozenset({STATUS_LEDGER_READ, STATUS_OFFICE_SUMMARY_ONLY}),
    QUALIFICATION_STATUS_QUARANTINED: frozenset({STATUS_QUARANTINED}),
    QUALIFICATION_STATUS_EXCLUDED_ROLE: frozenset(
        {STATUS_DUPLICATE_RESCAN, STATUS_NON_FINANCIAL, STATUS_SECTION_A, STATUS_SECTION_D}
    ),
    QUALIFICATION_STATUS_PENDING: frozenset({STATUS_PENDING_LOCAL_OCR}),
}

ALLOWED_SENATE_TABLE_KINDS: frozenset[str] = frozenset(
    {
        "senate_payee_ledger",
        "senate_office_summary",
        "senate_mail_allocations",
        "senate_appropriation_summary",
    }
)
ALLOWED_ROW_KINDS: frozenset[str] = frozenset({"transaction", "payroll", "subtotal", "unassigned_amount"})
NATIVE_RAW_FIELD_KEYS: tuple[str, ...] = (
    "document",
    "date_posted",
    "payee",
    "service_start",
    "service_end",
    "description",
    "amount",
)
CONTEXT_FIELDS: tuple[str, ...] = (
    "office",
    "account_label",
    "funding_year",
    "funding_year_end",
    "appropriation_title",
)
ALLOWED_CONTEXT_BASES: frozenset[str | None] = frozenset(
    {"printed_on_page", "contiguous_local_ocr_section", "unresolved", None}
)
_ALLOWED_THRESHOLD_KEYS: frozenset[str] = frozenset(
    {
        "p05_logprob_quarantine_threshold",
        "p05_logprob_warning_threshold",
        "min_window_logprob_quarantine_threshold",
        "low_conf_frac_quarantine_threshold",
        "balance_tolerance",
        "rapidocr_min_recall",
        "rapidocr_min_precision",
        "quarantine_on_duplicate_tables",
        "quarantine_on_detached_monetary_lines",
        "quarantine_on_merged_heading_total",
    }
)

#: Exact retained Google Books download URLs verified from acquisition receipts
#: (never synthesized; override or extend via ``source_urls``).
RETAINED_PRE2011_SENATE_URLS: dict[str, str] = {
    "senate-2008-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=oNBdgDMqdJEC&output=pdf",
    "senate-2008-04-01-pdf-part-2": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=PyQ04InVpCAC&output=pdf",
    "senate-2008-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=_NNAoh1lnukC&output=pdf",
    "senate-2008-10-01-pdf-part-2": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=OoyNNdJYIw8C&output=pdf",
    "senate-2009-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Fr.pdf?id=_JqMqHqpkc0C&output=pdf",
    "senate-2009-04-01-pdf-part-2": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=WHF6CogHDB4C&output=pdf",
    "senate-2009-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Pa.pdf?id=3LTigrvfDZwC&output=pdf",
    "senate-2010-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=wEQTzPNPD8wC&output=pdf",
    "senate-2010-04-01-pdf-part-2": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=88HpBtoxCjQC&output=pdf",
    "senate-2010-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_fr.pdf?id=bjhOAQAAMAAJ&output=pdf",
    "senate-2010-10-01-pdf-part-2": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_fr.pdf?id=1DhOAQAAMAAJ&output=pdf",
}

_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_EXACT_TWO_DECIMAL_RE = re.compile(r"^-?\d+\.\d{2}$")
_STRICT_SLASH_DATE_RE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_SENATE_PRINTED_LABEL_RE = re.compile(r"^([A-Z]-(?:[0-9]+-)*)([0-9]+)$")
_IMG_TAG_RE = re.compile(r"<img\b[^>]*>", re.IGNORECASE)
_WATERMARK_RE = re.compile(
    r"^(?:digitized\s+by\s+google|google\s+digital\s+by|digital\s+by\s+google|google|original\s+from\b.*)$",
    re.IGNORECASE,
)
_LATEX_OR_SYMBOL_NOISE_RE = re.compile(r"^(?:\$\^?\{?\*?\}?\$|[\W_]+)$")
_BARE_SHORT_INT_RE = re.compile(r"^\d{1,4}$")
_SECTION_HEADING_RE = re.compile(
    r"^(?:DETAILED\s+AND\s+SUMMARY\s+STATEMENT\s+OF\b.*|SUMMARY\s+OF\s+TRANSACTIONS\s+BY\s+APPROPRIATIONS\b.*)$",
    re.IGNORECASE,
)
_ALPHA_WORD_RE = re.compile(r"[A-Za-z]{2,}")
_HTML_TABLE_OPEN_RE = re.compile(r"<table\b", re.IGNORECASE)
_GFM_DELIM_CELL_RE = re.compile(r"^:?-{1,}:?$")
_MAIL_QUARTER_END_RE = re.compile(
    r"QUARTER\s+ENDING\s+([0-9]{1,2}[/-][0-9]{1,2}[/-][0-9]{2,4}|[A-Za-z]+\.?\s+[0-9]{1,2},?\s+[0-9]{4})",
    re.IGNORECASE,
)

# Content-addressed cache of verified immutable SenateVolumePageMap objects keyed strictly on
# verified (page_map_sha256, page_map_bytes, source_sha256, physical_page_count, source_id).
# Every caller still runs verify_pin(page_map_pin) on disk before checking this cache.
_VERIFIED_PAGE_MAP_CACHE: dict[tuple[str, int, str, int, str], SenateVolumePageMap] = {}


def _reject_non_finite_json_constant(token: str) -> Any:
    raise ValueError(f"Refusing non-finite JSON numeric constant: {token!r}")


def _loads_strict_json(raw_text: str) -> Any:
    return json.loads(raw_text, parse_constant=_reject_non_finite_json_constant)


def _collapse(text: str) -> str:
    return " ".join(text.split())


def _collapse_field(text: str) -> str:
    return _collapse(text.replace("\\n", " "))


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


def _require_finite_number(value: Any, *, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field_name} must be a finite int/float (not bool/str), got {value!r}")
    numeric = float(value)
    if not math.isfinite(numeric):
        raise ValueError(f"{field_name} must be finite, got {value!r}")
    return numeric


def _require_bool(value: Any, *, field_name: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"{field_name} must be a bool, got {value!r}")
    return value


def _parse_exact_two_decimal(value: Any, *, field_name: str = "amount") -> Decimal:
    if not isinstance(value, str) or _EXACT_TWO_DECIMAL_RE.fullmatch(value) is None:
        raise ValueError(f"{field_name} must be an exact two-decimal string, got {value!r}")
    if value == "-0.00":
        raise ValueError(f"{field_name} must not use signed negative zero '-0.00'")
    try:
        parsed = Decimal(value)
    except InvalidOperation as error:
        raise ValueError(f"{field_name} is not a valid decimal: {value!r}") from error
    if not parsed.is_finite() or format(parsed, ".2f") != value:
        raise ValueError(f"{field_name} differs from exact two-decimal representation: {value!r}")
    return Decimal("0.00") if parsed == 0 else parsed


def _fmt_decimal(value: Decimal) -> str:
    return "0.00" if value == 0 else format(value, ".2f")


def _parse_strict_slash_date(raw: str) -> str | None:
    """Parse strict ``MM/DD/YYYY`` into ISO ``YYYY-MM-DD`` without guessing missing digits."""
    stripped = raw.strip()
    match = _STRICT_SLASH_DATE_RE.fullmatch(stripped)
    if match is None:
        return None
    month, day, year = int(match.group(1)), int(match.group(2)), int(match.group(3))
    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return None


def _parse_iso_date(value: str, *, field_name: str) -> date:
    if not isinstance(value, str) or _ISO_DATE_RE.fullmatch(value.strip()) is None:
        raise ValueError(f"{field_name} must be ISO YYYY-MM-DD, got {value!r}")
    return date.fromisoformat(value.strip())


def _is_printed_label_next(prev_label: str | None, curr_label: str | None) -> bool:
    """Return True strictly when both labels share a Senate section prefix and ``curr == prev + 1``."""
    if not prev_label or not curr_label:
        return False
    m_prev = _SENATE_PRINTED_LABEL_RE.fullmatch(prev_label.strip())
    m_curr = _SENATE_PRINTED_LABEL_RE.fullmatch(curr_label.strip())
    if m_prev is None or m_curr is None:
        return False
    return m_prev.group(1) == m_curr.group(1) and int(m_curr.group(2)) == int(m_prev.group(2)) + 1


def _is_printed_label_after(origin_label: str | None, current_label: str | None) -> bool:
    """Return True when both labels share a Senate section prefix and ``current > origin``."""
    if not origin_label or not current_label:
        return False
    m_orig = _SENATE_PRINTED_LABEL_RE.fullmatch(origin_label.strip())
    m_curr = _SENATE_PRINTED_LABEL_RE.fullmatch(current_label.strip())
    if m_orig is None or m_curr is None:
        return False
    return m_orig.group(1) == m_curr.group(1) and int(m_curr.group(2)) > int(m_orig.group(2))


def thresholds_from_mapping(cfg: Mapping[str, Any] | None) -> QaThresholds:
    """Build :class:`QaThresholds` while refusing non-finite, unknown, or weakened safety bounds."""
    defaults = QaThresholds()
    if cfg is None:
        return defaults
    if not isinstance(cfg, Mapping):
        raise ValueError("thresholds must be a mapping when provided")
    unknown = set(cfg) - _ALLOWED_THRESHOLD_KEYS
    if unknown:
        raise ValueError(f"Unsupported threshold keys: {sorted(unknown)}")
    if not cfg:
        return defaults

    p05 = _require_finite_number(
        cfg.get("p05_logprob_quarantine_threshold", defaults.p05_logprob_quarantine_threshold),
        field_name="p05_logprob_quarantine_threshold",
    )
    if p05 < defaults.p05_logprob_quarantine_threshold:
        raise ValueError(
            f"Refusing weakened p05_logprob_quarantine_threshold={p05} "
            f"(minimum allowed {defaults.p05_logprob_quarantine_threshold})"
        )

    min_win_raw = cfg.get("min_window_logprob_quarantine_threshold", defaults.min_window_logprob_quarantine_threshold)
    if min_win_raw is None:
        raise ValueError("Refusing disabled min_window_logprob_quarantine_threshold")
    min_win = _require_finite_number(min_win_raw, field_name="min_window_logprob_quarantine_threshold")
    assert defaults.min_window_logprob_quarantine_threshold is not None
    if min_win < defaults.min_window_logprob_quarantine_threshold:
        raise ValueError(
            f"Refusing weakened min_window_logprob_quarantine_threshold={min_win} "
            f"(minimum allowed {defaults.min_window_logprob_quarantine_threshold})"
        )

    low_frac_raw = cfg.get("low_conf_frac_quarantine_threshold", defaults.low_conf_frac_quarantine_threshold)
    if low_frac_raw is None:
        raise ValueError("Refusing disabled low_conf_frac_quarantine_threshold")
    low_frac = _require_finite_number(low_frac_raw, field_name="low_conf_frac_quarantine_threshold")
    assert defaults.low_conf_frac_quarantine_threshold is not None
    if low_frac > defaults.low_conf_frac_quarantine_threshold or low_frac < 0.0:
        raise ValueError(
            f"Refusing weakened low_conf_frac_quarantine_threshold={low_frac} "
            f"(maximum allowed {defaults.low_conf_frac_quarantine_threshold})"
        )

    rapid_recall = _require_finite_number(
        cfg.get("rapidocr_min_recall", defaults.rapidocr_min_recall),
        field_name="rapidocr_min_recall",
    )
    if rapid_recall < defaults.rapidocr_min_recall or rapid_recall > 1.0:
        raise ValueError(
            f"Refusing weakened rapidocr_min_recall={rapid_recall} (minimum allowed {defaults.rapidocr_min_recall})"
        )

    rapid_precision = _require_finite_number(
        cfg.get("rapidocr_min_precision", defaults.rapidocr_min_precision),
        field_name="rapidocr_min_precision",
    )
    if rapid_precision < defaults.rapidocr_min_precision or rapid_precision > 1.0:
        raise ValueError(
            f"Refusing weakened rapidocr_min_precision={rapid_precision} "
            f"(minimum allowed {defaults.rapidocr_min_precision})"
        )

    tol_raw = cfg.get("balance_tolerance", _fmt_decimal(defaults.balance_tolerance))
    if not isinstance(tol_raw, str):
        raise ValueError(f"balance_tolerance must be an exact two-decimal string, got {tol_raw!r}")
    tol = _parse_exact_two_decimal(tol_raw, field_name="balance_tolerance")
    if tol != Decimal("0.00"):
        raise ValueError(f"Refusing non-zero balance_tolerance={tol}; exact $0.00 balance is required")

    dup_q = _require_bool(
        cfg.get("quarantine_on_duplicate_tables", True),
        field_name="quarantine_on_duplicate_tables",
    )
    det_q = _require_bool(
        cfg.get("quarantine_on_detached_monetary_lines", True),
        field_name="quarantine_on_detached_monetary_lines",
    )
    if not dup_q or not det_q:
        raise ValueError("Refusing disabled duplicate-table or detached-monetary-overflow quarantine gates")

    merged_q = _require_bool(
        cfg.get("quarantine_on_merged_heading_total", False),
        field_name="quarantine_on_merged_heading_total",
    )
    warn_raw = cfg.get("p05_logprob_warning_threshold", defaults.p05_logprob_warning_threshold)
    warn = (
        _require_finite_number(warn_raw, field_name="p05_logprob_warning_threshold") if warn_raw is not None else None
    )
    return QaThresholds(
        p05_logprob_quarantine_threshold=p05,
        p05_logprob_warning_threshold=warn,
        min_window_logprob_quarantine_threshold=min_win,
        low_conf_frac_quarantine_threshold=low_frac,
        balance_tolerance=tol,
        rapidocr_min_recall=rapid_recall,
        rapidocr_min_precision=rapid_precision,
        quarantine_on_duplicate_tables=True,
        quarantine_on_detached_monetary_lines=True,
        quarantine_on_merged_heading_total=merged_q,
    )


def _load_verified_page_map_cached(
    page_map_pin: Mapping[str, Any],
    *,
    source_id: str,
    source_sha256: str,
    physical_page_count: int,
    source_byte_size: int | None = None,
    period_start: str | None = None,
    period_end: str | None = None,
) -> SenateVolumePageMap:
    """Verify disk bytes via ``verify_pin`` and return a verified immutable page map."""
    path = verify_pin(dict(page_map_pin))
    norm_sha = _normalize_sha256(source_sha256, field_name="source_sha256")
    cache_key = (
        str(page_map_pin["sha256"]),
        int(page_map_pin["bytes"]),
        norm_sha,
        int(physical_page_count),
        source_id,
    )
    cached = _VERIFIED_PAGE_MAP_CACHE.get(cache_key)
    if cached is not None:
        cached.verify_source_identity(
            source_sha256=norm_sha,
            physical_page_count=physical_page_count,
            source_byte_size=source_byte_size,
            source_id=source_id,
            period_start=period_start,
            period_end=period_end,
        )
        return cached
    loaded = load_and_verify_volume_page_map(
        path,
        source_id=source_id,
        source_sha256=norm_sha,
        physical_page_count=physical_page_count,
        source_byte_size=source_byte_size,
        period_start=period_start,
        period_end=period_end,
    )
    if len(_VERIFIED_PAGE_MAP_CACHE) >= 64:
        _VERIFIED_PAGE_MAP_CACHE.clear()
    _VERIFIED_PAGE_MAP_CACHE[cache_key] = loaded
    return loaded


def verify_source_part_coverage(source: Mapping[str, Any]) -> tuple[SenateVolumePageMap, dict[str, Any]]:
    """Strictly verify one Senate part source's ``part_coverage`` declaration and observation coupling."""
    if source.get("chamber") != "senate" or source.get("kind") != "part":
        raise ValueError("Multiple Disbursement PDF originals share a report period; qualify full/part coverage first")
    coverage = source.get("part_coverage")
    if not isinstance(coverage, Mapping) or coverage.get("schema") != MULTIPART_COVERAGE_SCHEMA:
        raise ValueError("Multiple Disbursement PDF originals share a report period; qualify full/part coverage first")
    part_num = coverage.get("part_number")
    if type(part_num) is not int or part_num < 1:
        raise ValueError("Multiple Disbursement PDF originals share a report period; qualify full/part coverage first")
    if coverage.get("period_start") != source.get("period_start") or coverage.get("period_end") != source.get(
        "period_end"
    ):
        raise ValueError("Multiple Disbursement PDF originals share a report period; qualify full/part coverage first")
    phys = source.get("physical_page_count")
    if type(phys) is not int or phys < 1:
        raise ValueError("part_coverage requires a positive integer physical_page_count on source")
    pm_pin = coverage.get("page_map")
    if not isinstance(pm_pin, Mapping):
        raise ValueError("Multiple Disbursement PDF originals share a report period; qualify full/part coverage first")
    pm_pin_dict = dict(pm_pin)
    verify_pin(pm_pin_dict)
    page_map = _load_verified_page_map_cached(
        pm_pin_dict,
        source_id=source["id"],
        source_sha256=source["source_sha256"],
        physical_page_count=phys,
        source_byte_size=source.get("source_byte_size"),
        period_start=source["period_start"],
        period_end=source["period_end"],
    )
    if page_map.part_number != part_num:
        raise ValueError(
            f"part_coverage.part_number={part_num} differs from pagination map part_number={page_map.part_number}"
        )

    # Every structured observation on a part_coverage source MUST pin this exact page_map,
    # and any page omitted from structured_observations (native fallback) MUST be canonical non-Section-A.
    observations = source.get("structured_observations") or []
    observed_pages: set[int] = set()
    for item in observations:
        observed_pages.add(item["page"])
        if item.get("page_map") != pm_pin_dict:
            raise ValueError(
                f"Structured observation for page {item.get('page')} on part-covered source {source['id']!r} "
                f"must pin the exact source part_coverage.page_map"
            )
    selected_pages = source.get("reading_pages") or list(range(1, page_map.physical_page_count + 1))
    for pno in selected_pages:
        if pno in observed_pages:
            continue
        entry = page_map.entry_for_physical_page(pno)
        if not entry.canonical_for_extraction or entry.section == "A":
            raise ValueError(
                f"Unobserved native fallback page {pno} ({entry.section}/{entry.printed_label}) on part-covered "
                f"source {source['id']!r} is non-canonical or Section A; route through pinned observations"
            )
    return page_map, pm_pin_dict


def verify_multipart_disjoint_coverage(sources: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Verify that multiple Senate ``kind='part'`` ledger PDFs sharing a report period are strictly disjoint.

    Refuses:
    - Any non-Senate source, any mixture of ``full`` and ``part`` (or multiple ``full``) sources.
    - Any source missing a verified ``part_coverage`` pin (``disbursement-multipart-coverage/1``)
      or decoupling its ``structured_observations`` from ``part_coverage.page_map``.
    - Duplicate ``source_sha256``, duplicate ``source['id']``, duplicate ``part_number``,
      ``part_number != page_map.part_number``, or mismatched period bounds.
    - Any overlapping canonical non-Section-A ``(section, printed_label)`` across parts'
      selected ``reading_pages``.

    Returns a mapping ``source_id -> list[pin_dict]`` of verified pagination-map pins to retain.
    """
    if len(sources) < 2:
        return {}
    seen_part_numbers: set[int] = set()
    seen_source_ids: set[str] = set()
    seen_source_shas: set[str] = set()
    seen_ledger_labels: dict[tuple[str, str], str] = {}
    retained_pins: dict[str, list[dict[str, Any]]] = {}
    expected_period = (sources[0]["period_start"], sources[0]["period_end"])

    for source in sources:
        if (source["period_start"], source["period_end"]) != expected_period:
            raise ValueError(
                "Multiple Disbursement PDF originals share a report period; qualify full/part coverage first"
            )
        page_map, pm_pin_dict = verify_source_part_coverage(source)
        part_num = int(source["part_coverage"]["part_number"])
        norm_sha = _normalize_sha256(source["source_sha256"], field_name="source.source_sha256")
        if source["id"] in seen_source_ids or norm_sha in seen_source_shas or part_num in seen_part_numbers:
            raise ValueError(
                "Multiple Disbursement PDF originals share a report period; qualify full/part coverage first"
            )
        seen_source_ids.add(source["id"])
        seen_source_shas.add(norm_sha)
        seen_part_numbers.add(part_num)

        selected_pages = set(source.get("reading_pages") or range(1, page_map.physical_page_count + 1))
        for entry in page_map.entries:
            if entry.physical_page not in selected_pages:
                continue
            if not entry.canonical_for_extraction or entry.section == "A" or entry.printed_label is None:
                continue
            key = (entry.section, entry.printed_label)
            prior_source = seen_ledger_labels.get(key)
            if prior_source is not None:
                raise ValueError(
                    f"Multiple Disbursement PDF originals share a report period with overlapping "
                    f"canonical ledger page {key!r} across {prior_source!r} and {source['id']!r}"
                )
            seen_ledger_labels[key] = source["id"]
        retained_pins[source["id"]] = [pm_pin_dict]
    return retained_pins


def _is_gfm_delimiter_line(line: str) -> bool:
    if "|" not in line:
        return False
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    cells = [cell.strip() for cell in stripped.split("|")]
    return len(cells) >= 2 and all(_GFM_DELIM_CELL_RE.fullmatch(cell) is not None for cell in cells)


def _extract_pre_table_lines(raw_text: str) -> list[str]:
    """Return non-empty lines appearing strictly before the first HTML or GFM table."""
    html_match = _HTML_TABLE_OPEN_RE.search(raw_text)
    prefix = raw_text[: html_match.start()] if html_match is not None else raw_text
    raw_lines = prefix.splitlines()
    for idx in range(len(raw_lines) - 1):
        if "|" in raw_lines[idx] and _is_gfm_delimiter_line(raw_lines[idx + 1]):
            raw_lines = raw_lines[:idx]
            break
    return [line for line in raw_lines if line.strip()]


def _is_section_heading(line: str) -> bool:
    return _SECTION_HEADING_RE.fullmatch(line) is not None


def _clean_header_lines(lines: Sequence[str], *, excluded_printed_labels: set[str]) -> list[str]:
    cleaned: list[str] = []
    for raw in lines:
        without_img = _IMG_TAG_RE.sub(" ", raw)
        collapsed = _collapse(without_img)
        if not collapsed:
            continue
        if _WATERMARK_RE.fullmatch(collapsed) is not None:
            continue
        if _LATEX_OR_SYMBOL_NOISE_RE.fullmatch(collapsed) is not None:
            continue
        if _BARE_SHORT_INT_RE.fullmatch(collapsed) is not None:
            continue
        if collapsed in excluded_printed_labels or _SENATE_PRINTED_LABEL_RE.fullmatch(collapsed) is not None:
            continue
        cleaned.append(collapsed)
    return cleaned


def _is_valid_office_text(candidate: str | None) -> bool:
    if not candidate:
        return False
    collapsed = _collapse(candidate)
    if not collapsed:
        return False
    if _WATERMARK_RE.fullmatch(collapsed) is not None or _is_section_heading(collapsed):
        return False
    return _ALPHA_WORD_RE.search(collapsed) is not None


def extract_senate_ocr_page_context(
    parsed_page: ParsedDisbursementPage,
    *,
    authoritative_printed_page: str | None = None,
    raw_text: str | None = None,
) -> dict[str, Any]:
    """Extract Senate office/funding-year/appropriation context from one OCR page.

    Restricts header parsing strictly to pre-table lines when ``raw_text`` is
    provided, matches section headings case-insensitively (including minor OCR
    truncations), strips Google Books watermarks / ``<img>`` tags / pure symbol
    and bare-number noise, anchors office extraction after the section heading
    when present above ``Funding Year``, and fails closed (``office=None``,
    ``context_basis='unresolved'``) whenever a new office section lacks a
    readable office heading.
    """
    ocr_printed = parsed_page.printed_page_label
    issues: list[str] = []

    if authoritative_printed_page is not None:
        printed_page: str | None = authoritative_printed_page
        if (
            ocr_printed is not None
            and _SENATE_PRINTED_LABEL_RE.fullmatch(ocr_printed) is not None
            and ocr_printed != authoritative_printed_page
        ):
            issues.append("printed_page_label_ocr_differs_from_page_map")
    else:
        printed_page = ocr_printed if (ocr_printed and _SENATE_PRINTED_LABEL_RE.fullmatch(ocr_printed)) else None

    excluded_labels = {lbl for lbl in (ocr_printed, printed_page) if lbl}
    source_lines = _extract_pre_table_lines(raw_text) if raw_text is not None else list(parsed_page.non_table_lines)
    cleaned = _clean_header_lines(source_lines, excluded_printed_labels=excluded_labels)

    heading_indices = [idx for idx, ln in enumerate(cleaned) if _is_section_heading(ln)]
    section_heading = cleaned[heading_indices[0]] if heading_indices else None
    has_office_summary = any(t.table_kind == "senate_office_summary" for t in parsed_page.tables)

    fy_matches = [(idx, found) for idx, ln in enumerate(cleaned) if (found := funding_year_label(ln)) is not None]
    stated = has_office_summary or section_heading is not None or bool(fy_matches)

    context: dict[str, Any] = {
        "office": None,
        "account_label": None,
        "funding_year": None,
        "funding_year_end": None,
        "appropriation_title": None,
        "printed_page": printed_page,
        "section_heading": section_heading,
    }

    if not stated:
        return {
            "stated": False,
            "context": context,
            "context_basis": "unresolved",
            "issues": issues,
        }

    if len(fy_matches) == 1:
        fy_idx, (fy_start, fy_end) = fy_matches[0]
        context["funding_year"] = fy_start
        context["funding_year_end"] = fy_end

        headings_before_fy = [idx for idx in heading_indices if idx < fy_idx]
        if headings_before_fy:
            last_heading = headings_before_fy[-1]
            between = [ln for ln in cleaned[last_heading + 1 : fy_idx] if not _is_section_heading(ln)]
            if between:
                office_lines = between
            else:
                # Observed visual OCR ordering: OFFICE -> Detailed and Summary... -> Funding Year.
                office_lines = [ln for ln in cleaned[:last_heading] if not _is_section_heading(ln)]
        else:
            office_lines = [ln for ln in cleaned[:fy_idx] if not _is_section_heading(ln)]

        title_lines = [ln for ln in cleaned[fy_idx + 1 :] if not _is_section_heading(ln)]
        candidate_office = " ".join(office_lines) or None
        if _is_valid_office_text(candidate_office):
            context["office"] = candidate_office
            context["appropriation_title"] = " ".join(title_lines) or None
            return {
                "stated": True,
                "context": context,
                "context_basis": "printed_on_page",
                "issues": issues,
            }

        # New office section started without a readable office heading above Funding Year ->
        # fail closed! When >=2 non-heading lines sit below Funding Year (e.g. Funding Year
        # OCR'd above both office and appropriation), leave appropriation_title None too so
        # the office name never pollutes appropriation_title.
        context["appropriation_title"] = title_lines[0] if len(title_lines) == 1 else None
        issues.append("office_context_unresolved")
        return {
            "stated": True,
            "context": context,
            "context_basis": "unresolved",
            "issues": issues,
        }

    non_heading_lines = [ln for ln in cleaned if not _is_section_heading(ln)]
    if (
        not fy_matches
        and len(non_heading_lines) >= 2
        and non_heading_lines[-1].upper() == "EXPENSES OF INQUIRIES AND INVESTIGATIONS"
        and _is_valid_office_text(non_heading_lines[0])
    ):
        # Historical committee pages without a Funding Year line (mirrors native senate_disbursements.py).
        context["office"] = non_heading_lines[0]
        context["account_label"] = " ".join(non_heading_lines[1:-1]) or None
        context["appropriation_title"] = non_heading_lines[-1]
        return {
            "stated": True,
            "context": context,
            "context_basis": "printed_on_page",
            "issues": issues,
        }

    issues.append("office_context_unresolved")
    return {
        "stated": True,
        "context": context,
        "context_basis": "unresolved",
        "issues": issues,
    }


def _decode_ocr_capture(capture_bytes: bytes) -> tuple[str, dict[str, Any] | None, str | None, dict[str, Any]]:
    """Decode one retained local ``fast-ocr`` JSON capture, refusing non-finite JSON constants."""
    payload = _loads_strict_json(capture_bytes.decode("utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("text"), str):
        raise ValueError("Local OCR Senate ledger capture JSON requires a string 'text' field")
    meta = payload.get("metadata")
    meta_dict = meta if isinstance(meta, dict) else {}
    conf = meta_dict.get("logprob_confidence")
    conf_dict = conf if isinstance(conf, dict) else None
    finish_reason = payload.get("finish_reason")
    if finish_reason is None:
        finish_reason = meta_dict.get("finish_reason")
    finish_str = str(finish_reason) if finish_reason is not None else None
    return payload["text"], conf_dict, finish_str, payload


def _has_valid_confidence(conf: Mapping[str, Any] | None) -> bool:
    if not isinstance(conf, Mapping):
        return False
    p05 = conf.get("p05_logprob")
    if isinstance(p05, bool) or not isinstance(p05, (int, float)) or not math.isfinite(float(p05)):
        return False
    for opt_key in ("min_window_logprob", "low_conf_frac"):
        val = conf.get(opt_key)
        if val is not None and (
            isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val))
        ):
            return False
    return True


def _audit_section_d_mail_heading(
    parsed_page: ParsedDisbursementPage,
    *,
    source_sha256: str,
    source_page: int,
    printed_label: str | None,
    report_period_start: str,
    report_period_end: str,
    mail_heading_attestations: Sequence[MailHeadingAnomalyAttestation],
) -> dict[str, Any] | None:
    """Audit Section D quarter-end heading date via ``senate_pre2011_pagination`` without guessing."""
    candidates = list(parsed_page.non_table_lines)
    for tbl in parsed_page.tables:
        candidates.extend(tbl.headers)
    literal_date: str | None = None
    for line in candidates:
        m = _MAIL_QUARTER_END_RE.search(_collapse(line))
        if m is not None:
            literal_date = m.group(1).strip().rstrip(".,;:")
            break
    if literal_date is None:
        return None
    result = normalize_senate_mail_heading_quarter_end(
        source_sha256=source_sha256,
        physical_page=source_page,
        printed_label=printed_label or f"p{source_page}",
        literal_heading_date=literal_date,
        report_period_start=report_period_start,
        report_period_end=report_period_end,
        attested_anomalies=mail_heading_attestations,
        verify_evidence_pin=bool(mail_heading_attestations),
    )
    return result.to_dict()


def _verify_and_resolve_carried_context(
    *,
    source: Mapping[str, Any],
    carried_context: Mapping[str, Any],
    origin_capture_bytes: bytes | None = None,
    origin_flex_capture_bytes: Mapping[str, bytes] | None = None,
    source_page: int,
    current_printed_page: str | None,
    page_map: SenateVolumePageMap | None,
    current_page_map_entry: PageMapEntry | None,
    thresholds: QaThresholds,
    expected_flex_clockwise_degrees: int | None = 90,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Cryptographically re-verify a pinned carried-context origin witness and strict pagination continuity."""
    if (origin_capture_bytes is None) == (origin_flex_capture_bytes is None):
        raise ValueError("carried_context requires exactly one of origin_capture_bytes or origin_flex_capture_bytes")
    origin_page = carried_context.get("origin_source_page")
    if type(origin_page) is not int or origin_page < 1 or origin_page >= source_page:
        raise ValueError(
            f"carried_context.origin_source_page={origin_page!r} must be an integer strictly before page {source_page}"
        )
    origin_printed = carried_context.get("origin_printed_page")
    if not isinstance(origin_printed, str) or not origin_printed.strip():
        raise ValueError("carried_context requires non-empty origin_printed_page")
    origin_printed = origin_printed.strip()
    if current_printed_page is not None and not _is_printed_label_after(origin_printed, current_printed_page):
        raise ValueError(
            f"carried_context origin_printed_page {origin_printed!r} does not precede "
            f"current printed_page {current_printed_page!r} within the same Senate section"
        )

    origin_pin_meta = carried_context.get("origin_witness")
    if not isinstance(origin_pin_meta, Mapping):
        raise ValueError("carried_context requires pinned origin_witness {sha256, bytes}")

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
        decl_flex = carried_context.get("origin_flex_capture")
        expected_decl_flex = {
            "observation": {"sha256": obs_sha, "bytes": len(obs_b)},
            "page_record": {"sha256": page_sha, "bytes": len(page_b)},
            "response": {"sha256": resp_sha, "bytes": len(resp_b)},
        }
        if not isinstance(decl_flex, Mapping) or dict(decl_flex) != expected_decl_flex:
            raise ValueError("carried_context origin_flex_capture digests differ from pinned origin bundle bytes")
    else:
        assert origin_capture_bytes is not None
        if carried_context.get("origin_flex_capture") is not None:
            raise ValueError("local_fast_ocr carried_context must not declare origin_flex_capture")
        actual_sha = _sha256_bytes(origin_capture_bytes)
        actual_bytes = len(origin_capture_bytes)

    if (
        _normalize_sha256(origin_pin_meta.get("sha256"), field_name="carried_context.origin_witness.sha256")
        != actual_sha
        or type(origin_pin_meta.get("bytes")) is not int
        or origin_pin_meta["bytes"] != actual_bytes
    ):
        raise ValueError("carried_context origin_witness bytes differ from declared qualification pin")

    origin_section: str | None = None
    if page_map is not None:
        origin_entry = page_map.entry_for_physical_page(origin_page)
        origin_section = origin_entry.section
        if not origin_entry.canonical_for_extraction:
            raise ValueError(f"carried_context origin physical page {origin_page} is not canonical in pagination map")
        if origin_entry.printed_label != origin_printed:
            raise ValueError(
                f"carried_context origin_printed_page {origin_printed!r} differs from "
                f"pagination map label {origin_entry.printed_label!r}"
            )
        if current_page_map_entry is not None and origin_entry.section != current_page_map_entry.section:
            raise ValueError(
                f"carried_context origin section {origin_entry.section!r} differs from "
                f"current section {current_page_map_entry.section!r}"
            )
        # Verify EVERY intervening physical page between origin_page and source_page in the pinned page_map:
        # duplicate rescans are ignored, while ANY non-financial divider, section switch, or printed-label gap
        # (> +1) MUST refuse carried_context!
        prev_label = origin_entry.printed_label
        for mid_pno in range(origin_page + 1, source_page + 1):
            mid_entry = page_map.entry_for_physical_page(mid_pno)
            if mid_entry.is_excluded_rescan:
                continue
            if not mid_entry.is_financial or not mid_entry.canonical_for_extraction:
                raise ValueError(
                    f"carried_context cannot cross non-financial or non-canonical physical page {mid_pno} "
                    f"({mid_entry.page_role}) between {origin_page} and {source_page}"
                )
            if mid_entry.section != origin_entry.section:
                raise ValueError(
                    f"carried_context cannot cross section boundary {mid_entry.section!r} on physical page {mid_pno}"
                )
            if not _is_printed_label_next(prev_label, mid_entry.printed_label):
                raise ValueError(
                    f"carried_context cannot cross printed-page gap {prev_label!r} -> {mid_entry.printed_label!r} "
                    f"at physical page {mid_pno}"
                )
            prev_label = mid_entry.printed_label
    else:
        # Without a volume page_map, only immediate +1 physical and +1 printed adjacency can be verified.
        if source_page != origin_page + 1 or (
            current_printed_page is not None and not _is_printed_label_next(origin_printed, current_printed_page)
        ):
            raise ValueError(
                f"carried_context without pinned page_map requires immediate +1 adjacency "
                f"(origin={origin_page}/{origin_printed}, current={source_page}/{current_printed_page})"
            )

    # Independently replay the origin witness through the FULL fail-closed interpreter so
    # both local_fast_ocr and retained_openai_flex origins share 100% identical QA,
    # source-identity, orientation, uncertainty, and header invariants.
    origin_result = interpret_local_ocr_senate_ledger_page(
        source=source,
        source_page=origin_page,
        printed_page=origin_printed,
        section=origin_section,
        capture_bytes=origin_capture_bytes,
        flex_capture_bytes=origin_flex_capture_bytes,
        page_map=page_map,
        carried_context=None,
        carried_context_origin_bytes=None,
        carried_context_origin_flex_bytes=None,
        thresholds=thresholds,
        expected_flex_clockwise_degrees=90,
    )
    if origin_result["status"] not in {STATUS_LEDGER_READ, STATUS_OFFICE_SUMMARY_ONLY}:
        reasons = origin_result["ocr_audit"].get("quarantine_reasons", [])
        raise ValueError(
            f"carried_context origin page {origin_page} is not auto_qualified "
            f"(status={origin_result['status']!r}, reasons={reasons!r})"
        )
    if origin_result["context_basis"] != "printed_on_page":
        raise ValueError(f"carried_context origin page {origin_page} does not state a complete printed office header")
    if origin_result["printed_page"] != origin_printed:
        raise ValueError(
            f"carried_context origin_printed_page {origin_printed!r} differs from re-parsed origin "
            f"{origin_result['printed_page']!r}"
        )

    expected_fields = {k: origin_result["context"][k] for k in CONTEXT_FIELDS}
    declared_fields = {k: carried_context.get(k) for k in CONTEXT_FIELDS}
    if declared_fields != expected_fields:
        raise ValueError(
            f"carried_context fields {declared_fields} differ from re-parsed origin page {origin_page} {expected_fields}"
        )

    origin_record = {
        **expected_fields,
        "origin_source_page": origin_page,
        "origin_printed_page": origin_printed,
        "origin_witness_sha256": actual_sha,
        "origin_witness_bytes": actual_bytes,
        "origin_word_indices": [],
        "source_kind": (
            "retained_flex_origin_page" if origin_flex_capture_bytes is not None else "local_ocr_origin_page"
        ),
    }
    return expected_fields, origin_record


def verify_local_ocr_ledger_stream_continuity(page: Mapping[str, Any], state: dict[str, Any]) -> None:
    """Enforce whole-stream contiguity so ``carried_context`` can never cross gaps, quarantines, or other offices."""
    if page.get("reading_method") != READING_METHOD:
        state["active_origin"] = None
        state["last_printed_page"] = None
        return

    status = page.get("status")
    if status == STATUS_DUPLICATE_RESCAN:
        return

    if status not in {STATUS_LEDGER_READ, STATUS_OFFICE_SUMMARY_ONLY}:
        state["active_origin"] = None
        state["last_printed_page"] = None
        return

    basis = page.get("context_basis")
    printed_page = page.get("printed_page")
    if basis == "printed_on_page":
        origin = page.get("context_origin") or {}
        state["active_origin"] = {
            "origin_source_page": origin.get("origin_source_page"),
            "origin_printed_page": origin.get("origin_printed_page"),
            "origin_witness_sha256": origin.get("origin_witness_sha256"),
            "fields": {k: page["context"].get(k) for k in CONTEXT_FIELDS},
        }
        state["last_printed_page"] = printed_page
        return

    if basis == "contiguous_local_ocr_section":
        active = state.get("active_origin")
        last_printed = state.get("last_printed_page")
        origin = page.get("context_origin") or {}
        if active is None or not _is_printed_label_next(last_printed, printed_page):
            raise ValueError(
                f"Local-OCR Senate ledger page {page.get('source_page')} ({printed_page!r}) claims "
                f"contiguous_local_ocr_section across a non-contiguous, quarantined, pending, or unresolved boundary "
                f"(last_printed={last_printed!r})"
            )
        actual_fields = {k: page["context"].get(k) for k in CONTEXT_FIELDS}
        if (
            origin.get("origin_source_page") != active["origin_source_page"]
            or origin.get("origin_printed_page") != active["origin_printed_page"]
            or origin.get("origin_witness_sha256") != active["origin_witness_sha256"]
            or actual_fields != active["fields"]
        ):
            raise ValueError(
                f"Local-OCR Senate ledger page {page.get('source_page')} ({printed_page!r}) carried_context "
                f"differs from the active preceding office section in the page stream"
            )
        state["last_printed_page"] = printed_page
        return

    # Unresolved context breaks carry for all subsequent pages.
    state["active_origin"] = None
    state["last_printed_page"] = None


def _map_senate_payee_ledger_tables(
    ledger_tables: Sequence[ParsedDisbursementTable],
    *,
    source_page: int,
    report_period_start: str,
    report_period_end: str,
) -> tuple[list[dict[str, Any]], list[str], bool]:
    """Map parsed ``senate_payee_ledger`` tables to exact ``senate_disbursements`` schema records.

    Returns ``(records, extra_page_issues, hard_quarantine_triggered)``.
    """
    records: list[dict[str, Any]] = []
    extra_page_issues: list[str] = []
    next_line_floor = 0

    for table in ledger_tables:
        groups: list[dict[str, Any]] = []
        current: dict[str, Any] | None = None
        last_transaction: dict[str, Any] | None = None

        for row in table.rows:
            if row.row_kind in {"header", "blank"}:
                continue

            line_no = max(next_line_floor + 1, int(row.row_index))
            next_line_floor = line_no

            raw_doc = row.raw_fields.get("document_no", "")
            raw_posted = row.raw_fields.get("date_posted", "")
            raw_payee = row.raw_fields.get("payee_name", "")
            raw_start = row.raw_fields.get("service_start_date", "")
            raw_end = row.raw_fields.get("service_end_date", "")
            raw_desc = row.raw_fields.get("description", "")
            raw_amt = row.raw_fields.get("amount", "")

            raw_fields = {
                "document": raw_doc,
                "date_posted": raw_posted,
                "payee": raw_payee,
                "service_start": raw_start,
                "service_end": raw_end,
                "description": raw_desc,
                "amount": raw_amt,
            }

            if row.row_kind == "voucher_header":
                doc_clean = _collapse_field(raw_doc)
                posted_clean = _collapse_field(raw_posted)
                payee_clean = _collapse_field(raw_payee)
                start_clean = _collapse_field(raw_start)
                end_clean = _collapse_field(raw_end)
                desc_clean = _collapse_field(raw_desc)
                current = {
                    "source_page": source_page,
                    "line": line_no,
                    "values": {
                        "document": doc_clean,
                        "date_posted": posted_clean,
                        "payee": payee_clean,
                        "service_start": start_clean,
                        "service_end": end_clean,
                    },
                    "notes": [desc_clean] if desc_clean else [],
                    "note_repairs": [dict(item) for item in row.normalizations],
                    "rows": [],
                }
                groups.append(current)
                last_transaction = current if doc_clean else None
                continue

            if row.row_kind == "description_continuation":
                desc_clean = _collapse_field(raw_desc)
                if current is not None and desc_clean:
                    current["notes"].append(desc_clean)
                    for item in row.normalizations:
                        current["note_repairs"].append(dict(item))
                elif current is None and desc_clean:
                    extra_page_issues.append("orphan_description_continuation")
                continue

            # Every remaining row must carry a valid exact two-decimal amount.
            amount_str = row.values.get("amount")
            if amount_str is None:
                return [], ["missing_priced_row_amount"], True
            try:
                amount_dec = _parse_exact_two_decimal(amount_str, field_name="amount")
            except ValueError:
                return [], ["invalid_priced_row_amount"], True
            amount_formatted = _fmt_decimal(amount_dec)

            repairs = [dict(item) for item in row.normalizations]
            row_issues = list(row.issues)

            if row.row_kind == "category_subtotal":
                current = None
                last_transaction = None
                records.append(
                    {
                        "line": line_no,
                        "row_kind": "subtotal",
                        "document": None,
                        "date_posted": None,
                        "payee": None,
                        "service_start": None,
                        "service_end": None,
                        "description": _collapse_field(raw_desc) or None,
                        "amount": amount_formatted,
                        "group_notes": None,
                        "group_origin": None,
                        "payee_origin": None,
                        "raw_fields": raw_fields,
                        "word_indices": [],
                        "issues": list(dict.fromkeys(row_issues)),
                        "repairs": repairs,
                    }
                )
                continue

            if row.row_kind == "payroll_entry":
                payee_clean = _collapse_field(raw_payee) or None
                start_clean = _collapse_field(raw_start)
                end_clean = _collapse_field(raw_end)
                desc_clean = _collapse_field(raw_desc) or None
                current = {
                    "source_page": source_page,
                    "line": line_no,
                    "values": {
                        "document": "",
                        "date_posted": "",
                        "payee": payee_clean or "",
                        "service_start": start_clean,
                        "service_end": end_clean,
                    },
                    "notes": [],
                    "note_repairs": [],
                    "rows": [],
                }
                groups.append(current)
                last_transaction = None

                service_start_iso = _parse_strict_slash_date(start_clean) if start_clean else None
                service_end_iso = _parse_strict_slash_date(end_clean) if end_clean else None
                if start_clean and service_start_iso is None:
                    row_issues.append("invalid_service_start")
                if end_clean and service_end_iso is None:
                    row_issues.append("invalid_service_end")
                if service_start_iso and service_end_iso and service_end_iso < service_start_iso:
                    row_issues.append("reversed_service_dates")
                if any(d and d > report_period_end for d in (service_start_iso, service_end_iso)):
                    row_issues.append("service_after_report_period")

                record = {
                    "line": line_no,
                    "row_kind": "payroll",
                    "document": None,
                    "date_posted": None,
                    "payee": payee_clean,
                    "service_start": service_start_iso,
                    "service_end": service_end_iso,
                    "description": desc_clean,
                    "amount": amount_formatted,
                    "group_notes": None,
                    "group_origin": {"source_page": source_page, "line": line_no},
                    "payee_origin": None,
                    "raw_fields": raw_fields,
                    "word_indices": [],
                    "issues": list(dict.fromkeys(row_issues)),
                    "repairs": repairs,
                }
                current["rows"].append(record)
                records.append(record)
                continue

            if row.row_kind == "transaction":
                doc_clean = _collapse_field(raw_doc)
                posted_clean = _collapse_field(raw_posted)
                payee_clean = _collapse_field(raw_payee)
                start_clean = _collapse_field(raw_start)
                end_clean = _collapse_field(raw_end)
                desc_clean = _collapse_field(raw_desc) or None

                is_continuation = row.context.get("continuation_row") == "true" or (
                    not doc_clean and not posted_clean and not payee_clean
                )
                payee_origin: dict[str, Any] | None = None

                if is_continuation:
                    if last_transaction is not None:
                        current = last_transaction
                        resolved_doc = doc_clean or current["values"]["document"]
                        resolved_posted = posted_clean or current["values"]["date_posted"]
                        resolved_payee = payee_clean or current["values"]["payee"]
                        resolved_start = start_clean or current["values"]["service_start"]
                        resolved_end = end_clean or current["values"]["service_end"]
                        if not payee_clean and resolved_payee:
                            payee_origin = {
                                "rule": "voucher-group-inheritance",
                                "source_page": source_page,
                                "line": current["line"],
                                "value": resolved_payee,
                            }
                        out_kind = "transaction"
                        group_origin: dict[str, Any] | None = {
                            "source_page": current["source_page"],
                            "line": current["line"],
                        }
                    else:
                        current = None
                        resolved_doc = doc_clean
                        resolved_posted = posted_clean
                        resolved_payee = payee_clean
                        resolved_start = start_clean
                        resolved_end = end_clean
                        out_kind = "unassigned_amount"
                        group_origin = None
                        row_issues.append("orphan_continuation_row")
                else:
                    current = {
                        "source_page": source_page,
                        "line": line_no,
                        "values": {
                            "document": doc_clean,
                            "date_posted": posted_clean,
                            "payee": payee_clean,
                            "service_start": start_clean,
                            "service_end": end_clean,
                        },
                        "notes": [],
                        "note_repairs": [],
                        "rows": [],
                    }
                    groups.append(current)
                    last_transaction = current if doc_clean else None
                    resolved_doc = doc_clean
                    resolved_posted = posted_clean
                    resolved_payee = payee_clean
                    resolved_start = start_clean
                    resolved_end = end_clean
                    out_kind = "transaction"
                    group_origin = {"source_page": source_page, "line": line_no}

                date_posted_iso = _parse_strict_slash_date(resolved_posted) if resolved_posted else None
                service_start_iso = _parse_strict_slash_date(resolved_start) if resolved_start else None
                service_end_iso = _parse_strict_slash_date(resolved_end) if resolved_end else None

                if resolved_posted and date_posted_iso is None:
                    row_issues.append("invalid_date_posted")
                if resolved_start and service_start_iso is None:
                    row_issues.append("invalid_service_start")
                if resolved_end and service_end_iso is None:
                    row_issues.append("invalid_service_end")
                if service_start_iso and service_end_iso and service_end_iso < service_start_iso:
                    row_issues.append("reversed_service_dates")
                if date_posted_iso and not (report_period_start <= date_posted_iso <= report_period_end):
                    row_issues.append("posted_date_outside_report_period")
                if any(d and d > report_period_end for d in (service_start_iso, service_end_iso)):
                    row_issues.append("service_after_report_period")

                record = {
                    "line": line_no,
                    "row_kind": out_kind,
                    "document": resolved_doc or None,
                    "date_posted": date_posted_iso,
                    "payee": resolved_payee or None,
                    "service_start": service_start_iso,
                    "service_end": service_end_iso,
                    "description": desc_clean,
                    "amount": amount_formatted,
                    "group_notes": None,
                    "group_origin": group_origin,
                    "payee_origin": payee_origin,
                    "raw_fields": raw_fields,
                    "word_indices": [],
                    "issues": list(dict.fromkeys(row_issues)),
                    "repairs": repairs,
                }
                if current is not None:
                    current["rows"].append(record)
                records.append(record)
                continue

            # Unknown row_kind inside a senate_payee_ledger table -> fail closed!
            return [], [f"unsupported_ledger_row_kind:{row.row_kind}"], True

        for group in groups:
            note_text = "\n".join(group["notes"]) or None
            note_repairs = group["note_repairs"]
            for rec in group["rows"]:
                rec["group_notes"] = note_text
                if note_repairs:
                    rec["repairs"] = [*rec["repairs"], *note_repairs]

    return records, list(dict.fromkeys(extra_page_issues)), False


def compute_page_counts(page: Mapping[str, Any]) -> dict[str, int]:
    """Compute exact deterministic coverage counts for one interpreted ledger page."""
    records = page.get("records", ())
    kinds = Counter(row["row_kind"] for row in records)
    neg_count = sum(1 for row in records if Decimal(row["amount"]) < Decimal("0.00"))
    audit = page.get("ocr_audit") or {}
    return {
        "records": len(records),
        "transactions": kinds.get("transaction", 0),
        "payroll": kinds.get("payroll", 0),
        "subtotals": kinds.get("subtotal", 0),
        "unassigned_amounts": kinds.get("unassigned_amount", 0),
        "negative_amounts": neg_count,
        "office_summary_tables_excluded": int(audit.get("office_summary_tables_excluded", 0)),
    }


def _reconciliation_digest(payload: Mapping[str, Any]) -> str:
    return _sha256_bytes(
        _canonical_json_bytes(
            {
                "source_sha256": payload["source_sha256"],
                "source_page": payload["source_page"],
                "printed_page": payload["printed_page"],
                "status": payload["status"],
                "context": payload["context"],
                "context_basis": payload["context_basis"],
                "context_origin": payload["context_origin"],
                "records": payload["records"],
                "issues": payload["issues"],
                "ocr_audit": payload["ocr_audit"],
            }
        )
    )


def _assemble_page(
    *,
    source_sha256: str,
    source_byte_size: int,
    source_page: int,
    physical_pages: int,
    printed_page: str | None,
    report_period_start: str,
    report_period_end: str,
    status: str,
    context: dict[str, Any],
    context_basis: str | None,
    context_origin: dict[str, Any] | None,
    records: list[dict[str, Any]],
    issues: list[str],
    ocr_audit: dict[str, Any],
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
        "report_period_start": report_period_start,
        "report_period_end": report_period_end,
        "status": status,
        "context": context,
        "context_basis": context_basis,
        "context_origin": context_origin,
        "records": records,
        "issues": list(dict.fromkeys(issues)),
        "ocr_audit": ocr_audit,
    }
    page["reconciliation_sha256"] = _reconciliation_digest(page)
    return page


def interpret_local_ocr_senate_ledger_page(
    *,
    source: Mapping[str, Any],
    source_page: int,
    printed_page: str | None,
    section: str | None = None,
    capture_bytes: bytes | None = None,
    flex_capture_bytes: Mapping[str, bytes] | None = None,
    page_map: SenateVolumePageMap | None = None,
    page_map_entry: PageMapEntry | None = None,
    carried_context: Mapping[str, Any] | None = None,
    carried_context_origin_bytes: bytes | None = None,
    carried_context_origin_flex_bytes: Mapping[str, bytes] | None = None,
    mail_heading_attestations: Sequence[MailHeadingAnomalyAttestation] = (),
    thresholds: QaThresholds | None = None,
    pending_reason: str | None = None,
    expected_flex_clockwise_degrees: int | None = 90,
) -> dict[str, Any]:
    """Deterministically interpret one pre-2011 Senate physical page into a ledger observation."""
    if capture_bytes is not None and flex_capture_bytes is not None:
        raise ValueError("Cannot supply both capture_bytes and flex_capture_bytes for the same Senate page")
    if carried_context_origin_bytes is not None and carried_context_origin_flex_bytes is not None:
        raise ValueError("Cannot supply both carried_context_origin_bytes and carried_context_origin_flex_bytes")
    if type(expected_flex_clockwise_degrees) is not int or expected_flex_clockwise_degrees != 90:
        raise ValueError(
            "Pre-2011 Senate retained Flex ledgers require strict upright expected_flex_clockwise_degrees == 90"
        )
    source_sha = _normalize_sha256(source["source_sha256"], field_name="source.source_sha256")
    source_byte_size = int(source["source_byte_size"])
    physical_pages = int(source["physical_page_count"])
    period_start = _parse_iso_date(source["period_start"], field_name="source.period_start").isoformat()
    period_end = _parse_iso_date(source["period_end"], field_name="source.period_end").isoformat()
    if period_end < period_start:
        raise ValueError("source report period end precedes start")
    if type(source_page) is not int or not 1 <= source_page <= physical_pages:
        raise ValueError(f"source_page {source_page!r} is outside 1..{physical_pages}")

    eff_thresholds = thresholds if thresholds is not None else QaThresholds()
    # Re-validate even a caller-constructed QaThresholds object against safety floors.
    eff_thresholds = thresholds_from_mapping(eff_thresholds.to_dict())
    thresholds_dict = eff_thresholds.to_dict()

    if page_map is not None and page_map_entry is None:
        page_map_entry = page_map.entry_for_physical_page(source_page)
    if page_map_entry is not None:
        if page_map_entry.physical_page != source_page:
            raise ValueError(
                f"page_map_entry physical_page {page_map_entry.physical_page} != source_page {source_page}"
            )
        if printed_page is not None and page_map_entry.printed_label != printed_page:
            raise ValueError(
                f"Declared printed_page {printed_page!r} differs from pagination map {page_map_entry.printed_label!r}"
            )
        if section is not None and page_map_entry.section != section:
            raise ValueError(f"Declared section {section!r} differs from pagination map {page_map_entry.section!r}")
        printed_page = page_map_entry.printed_label
        section = page_map_entry.section

    empty_context = {
        "office": None,
        "account_label": None,
        "funding_year": None,
        "funding_year_end": None,
        "appropriation_title": None,
        "printed_page": printed_page,
        "section_heading": None,
    }
    pagination_meta = page_map_entry.to_dict() if page_map_entry is not None else None

    def _non_ocr_audit(
        *,
        capture_kind: str | None = None,
        witness_sha: str | None = None,
        witness_len: int | None = None,
        finish_reason: str | None = None,
        table_kinds: Sequence[str] = (),
        mail_audit: dict[str, Any] | None = None,
        flex_audit: dict[str, Any] | None = None,
        quarantine_reasons: Sequence[str] = (),
        warning_codes: Sequence[str] = (),
    ) -> dict[str, Any]:
        return {
            "capture_kind": capture_kind,
            "thresholds": thresholds_dict,
            "witness_sha256": witness_sha,
            "witness_bytes": witness_len,
            "finish_reason": finish_reason,
            "qa_status": None,
            "quarantine_reasons": list(dict.fromkeys(quarantine_reasons)),
            "warning_codes": list(dict.fromkeys(warning_codes)),
            "table_kinds_observed": list(table_kinds),
            "office_summary_tables_excluded": 0,
            "pagination_entry": pagination_meta,
            "mail_heading_audit": mail_audit,
            "flex_audit": flex_audit,
        }

    # 1. Pagination-role exclusions (never emit ledger rows from non-financial, duplicate rescans, or Section A).
    # If an optional flex_capture_bytes bundle is attached to an excluded-role page, still verify its
    # cryptographic integrity (expected_clockwise_degrees=None since front matter may be portrait) so
    # forged/corrupted Flex bundles are never silently accepted.
    if page_map_entry is not None and (
        not page_map_entry.is_financial or page_map_entry.is_excluded_rescan or page_map_entry.section == "A"
    ):
        ex_capture_kind: str | None = None
        ex_witness_sha: str | None = None
        ex_witness_len: int | None = None
        ex_finish: str | None = None
        ex_flex_audit: dict[str, Any] | None = None
        if flex_capture_bytes is not None:
            ex_bundle = verify_and_decode_retained_flex_bundle(
                observation_bytes=flex_capture_bytes["observation"],
                page_record_bytes=flex_capture_bytes["page_record"],
                response_bytes=flex_capture_bytes["response"],
                source_sha256=source_sha,
                source_page=source_page,
                source_id=str(source.get("id") or "") or None,
                expected_clockwise_degrees=None,
            )
            ex_capture_kind = CAPTURE_KIND_RETAINED_FLEX
            ex_witness_sha = ex_bundle.witness_sha256
            ex_witness_len = ex_bundle.witness_bytes
            ex_finish = "completed"
            ex_flex_audit = ex_bundle.build_flex_audit(())
        elif capture_bytes is not None:
            ex_capture_kind = CAPTURE_KIND_LOCAL_FAST_OCR
            ex_witness_sha = _sha256_bytes(capture_bytes)
            ex_witness_len = len(capture_bytes)
        ex_audit = _non_ocr_audit(
            capture_kind=ex_capture_kind,
            witness_sha=ex_witness_sha,
            witness_len=ex_witness_len,
            finish_reason=ex_finish,
            flex_audit=ex_flex_audit,
        )
        if not page_map_entry.is_financial:
            return _assemble_page(
                source_sha256=source_sha,
                source_byte_size=source_byte_size,
                source_page=source_page,
                physical_pages=physical_pages,
                printed_page=printed_page,
                report_period_start=period_start,
                report_period_end=period_end,
                status=STATUS_NON_FINANCIAL,
                context=empty_context,
                context_basis=None,
                context_origin=None,
                records=[],
                issues=[STATUS_NON_FINANCIAL, f"page_role:{page_map_entry.page_role}"],
                ocr_audit=ex_audit,
            )
        if page_map_entry.is_excluded_rescan:
            return _assemble_page(
                source_sha256=source_sha,
                source_byte_size=source_byte_size,
                source_page=source_page,
                physical_pages=physical_pages,
                printed_page=printed_page,
                report_period_start=period_start,
                report_period_end=period_end,
                status=STATUS_DUPLICATE_RESCAN,
                context=empty_context,
                context_basis=None,
                context_origin=None,
                records=[],
                issues=[STATUS_DUPLICATE_RESCAN],
                ocr_audit=ex_audit,
            )
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_SECTION_A,
            context=empty_context,
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_SECTION_A],
            ocr_audit=ex_audit,
        )

    # 2. Section D official mail allocations (kept strictly out of payee ledger rows; audit heading if OCR captured).
    if section == "D":
        mail_audit = None
        witness_sha = None
        witness_len = None
        finish_reason = None
        sec_d_capture_kind: str | None = None
        sec_d_flex_audit: dict[str, Any] | None = None
        sec_d_q_reasons: list[str] = []
        sec_d_warnings: list[str] = []
        table_kinds: list[str] = []
        if capture_bytes is not None:
            sec_d_capture_kind = CAPTURE_KIND_LOCAL_FAST_OCR
            witness_sha = _sha256_bytes(capture_bytes)
            witness_len = len(capture_bytes)
            text, conf, finish_reason, _ = _decode_ocr_capture(capture_bytes)
            qa_d = evaluate_disbursement_ocr_page(
                f"p{source_page:04d}",
                text,
                logprob_confidence=conf if _has_valid_confidence(conf) else None,
                thresholds=eff_thresholds,
            )
            table_kinds = [t.table_kind for t in qa_d.parsed_page.tables]
            mail_audit = _audit_section_d_mail_heading(
                qa_d.parsed_page,
                source_sha256=source_sha,
                source_page=source_page,
                printed_label=printed_page,
                report_period_start=period_start,
                report_period_end=period_end,
                mail_heading_attestations=mail_heading_attestations,
            )
        elif flex_capture_bytes is not None:
            sec_d_capture_kind = CAPTURE_KIND_RETAINED_FLEX
            bundle_d = verify_and_decode_retained_flex_bundle(
                observation_bytes=flex_capture_bytes["observation"],
                page_record_bytes=flex_capture_bytes["page_record"],
                response_bytes=flex_capture_bytes["response"],
                source_sha256=source_sha,
                source_page=source_page,
                source_id=str(source.get("id") or "") or None,
                expected_clockwise_degrees=90,
            )
            witness_sha = bundle_d.witness_sha256
            witness_len = bundle_d.witness_bytes
            finish_reason = "completed"
            text_d, proj_norms_d, proj_q_d = project_senate_flex_outcome_to_html(bundle_d.outcome)
            sec_d_flex_audit = bundle_d.build_flex_audit(proj_norms_d)
            sec_d_q_reasons.extend(bundle_d.quarantine_reasons)
            sec_d_q_reasons.extend(proj_q_d)
            sec_d_warnings.extend(bundle_d.warning_codes)
            qa_d = evaluate_disbursement_ocr_page(
                f"p{source_page:04d}",
                text_d,
                logprob_confidence=None,
                thresholds=eff_thresholds,
            )
            table_kinds = [t.table_kind for t in qa_d.parsed_page.tables]
            mail_audit = _audit_section_d_mail_heading(
                qa_d.parsed_page,
                source_sha256=source_sha,
                source_page=source_page,
                printed_label=printed_page,
                report_period_start=period_start,
                report_period_end=period_end,
                mail_heading_attestations=mail_heading_attestations,
            )
        sec_d_issues = [STATUS_SECTION_D, *sec_d_q_reasons, *sec_d_warnings]
        if mail_audit is not None and mail_audit.get("normalized_quarter_end") is None:
            sec_d_issues.append(str(mail_audit["status"]))
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_SECTION_D,
            context=empty_context,
            context_basis=None,
            context_origin=None,
            records=[],
            issues=sec_d_issues,
            ocr_audit=_non_ocr_audit(
                capture_kind=sec_d_capture_kind,
                witness_sha=witness_sha,
                witness_len=witness_len,
                finish_reason=finish_reason,
                table_kinds=table_kinds,
                mail_audit=mail_audit,
                flex_audit=sec_d_flex_audit,
                quarantine_reasons=sec_d_q_reasons,
                warning_codes=sec_d_warnings,
            ),
        )

    # 3. Pending local OCR lane (canonical ledger page with no OCR capture yet).
    if capture_bytes is None and flex_capture_bytes is None:
        if not pending_reason or not isinstance(pending_reason, str) or not pending_reason.strip():
            raise ValueError(
                f"Page {source_page} lacks capture_bytes/flex_capture_bytes and has no explicit pending_reason or excluded pagination role"
            )
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_PENDING_LOCAL_OCR,
            context=empty_context,
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_PENDING_LOCAL_OCR, pending_reason.strip()],
            ocr_audit=_non_ocr_audit(),
        )

    # 4. Deterministic parse + QA evaluation of the pinned local OCR or retained Flex capture.
    extra_quarantine: list[str] = []
    extra_warnings: list[str] = []
    flex_audit: dict[str, Any] | None = None
    conf: dict[str, Any] | None = None
    conf_valid = False

    if flex_capture_bytes is not None:
        capture_kind = CAPTURE_KIND_RETAINED_FLEX
        bundle = verify_and_decode_retained_flex_bundle(
            observation_bytes=flex_capture_bytes["observation"],
            page_record_bytes=flex_capture_bytes["page_record"],
            response_bytes=flex_capture_bytes["response"],
            source_sha256=source_sha,
            source_page=source_page,
            source_id=str(source.get("id") or "") or None,
            expected_clockwise_degrees=expected_flex_clockwise_degrees,
        )
        witness_sha = bundle.witness_sha256
        witness_len = bundle.witness_bytes
        finish_reason: str | None = "completed"
        text, proj_norms, proj_reasons = project_senate_flex_outcome_to_html(bundle.outcome)
        flex_audit = bundle.build_flex_audit(proj_norms)
        extra_quarantine.extend(bundle.quarantine_reasons)
        extra_quarantine.extend(proj_reasons)
        extra_warnings.extend(bundle.warning_codes)
    else:
        assert capture_bytes is not None
        capture_kind = CAPTURE_KIND_LOCAL_FAST_OCR
        witness_sha = _sha256_bytes(capture_bytes)
        witness_len = len(capture_bytes)
        text, conf, finish_reason, _ = _decode_ocr_capture(capture_bytes)
        if finish_reason is not None and finish_reason != "stop":
            extra_quarantine.append(f"ocr_finish_reason_{finish_reason}")
        conf_valid = _has_valid_confidence(conf)
        if not conf_valid:
            extra_quarantine.append("missing_ocr_confidence_metadata")

    qa: PageQaResult = evaluate_disbursement_ocr_page(
        f"{source.get('id', 'senate')}_p{source_page:04d}",
        text,
        logprob_confidence=conf if conf_valid else None,
        thresholds=eff_thresholds,
    )
    parsed = qa.parsed_page
    table_kinds = [t.table_kind for t in parsed.tables]

    if not parsed.tables:
        extra_quarantine.append("zero_parsed_tables")
    bad_kinds = [tk for tk in table_kinds if tk not in ALLOWED_SENATE_TABLE_KINDS]
    if bad_kinds:
        extra_quarantine.append("unexpected_or_unclassified_table_kind")

    extracted_ctx = extract_senate_ocr_page_context(
        parsed,
        authoritative_printed_page=printed_page,
        raw_text=text,
    )
    resolved_printed_page = extracted_ctx["context"]["printed_page"]

    def _ocr_audit(reasons: Sequence[str], *, mail_audit: dict[str, Any] | None = None) -> dict[str, Any]:
        return {
            "capture_kind": capture_kind,
            "thresholds": thresholds_dict,
            "witness_sha256": witness_sha,
            "witness_bytes": witness_len,
            "finish_reason": finish_reason,
            "p05_logprob": float(conf["p05_logprob"]) if conf_valid and conf is not None else None,
            "min_window_logprob": (
                float(conf["min_window_logprob"])
                if conf_valid and conf is not None and conf.get("min_window_logprob") is not None
                else None
            ),
            "low_conf_frac": (
                float(conf["low_conf_frac"])
                if conf_valid and conf is not None and conf.get("low_conf_frac") is not None
                else None
            ),
            "qa_status": qa.status,
            "quarantine_reasons": list(dict.fromkeys(reasons)),
            "warning_codes": list(dict.fromkeys([*qa.warning_codes, *extra_warnings])),
            "table_kinds_observed": table_kinds,
            "office_summary_tables_excluded": sum(1 for tk in table_kinds if tk == "senate_office_summary"),
            "pagination_entry": pagination_meta,
            "mail_heading_audit": mail_audit,
            "flex_audit": flex_audit,
        }

    if qa.status != "auto_qualified" or extra_quarantine:
        all_reasons = list(dict.fromkeys([*extra_quarantine, *qa.quarantine_reasons]))
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_QUARANTINED,
            context={**empty_context, "printed_page": resolved_printed_page},
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, *all_reasons],
            ocr_audit=_ocr_audit(all_reasons),
        )

    # 5. Route non-ledger Senate table families cleanly without emitting payee rows.
    if all(tk == "senate_appropriation_summary" for tk in table_kinds):
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_SECTION_A,
            context={**empty_context, "printed_page": resolved_printed_page},
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_SECTION_A],
            ocr_audit=_ocr_audit([]),
        )

    if all(tk == "senate_mail_allocations" for tk in table_kinds):
        mail_audit = _audit_section_d_mail_heading(
            parsed,
            source_sha256=source_sha,
            source_page=source_page,
            printed_label=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            mail_heading_attestations=mail_heading_attestations,
        )
        sec_d_issues = [STATUS_SECTION_D]
        if mail_audit is not None and mail_audit.get("normalized_quarter_end") is None:
            sec_d_issues.append(str(mail_audit["status"]))
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_SECTION_D,
            context={**empty_context, "printed_page": resolved_printed_page},
            context_basis=None,
            context_origin=None,
            records=[],
            issues=sec_d_issues,
            ocr_audit=_ocr_audit([], mail_audit=mail_audit),
        )

    # Refuse mixed Section A/D + payee ledger tables on one page (structural anomaly).
    if any(tk in {"senate_appropriation_summary", "senate_mail_allocations"} for tk in table_kinds):
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_QUARANTINED,
            context={**empty_context, "printed_page": resolved_printed_page},
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, "mixed_senate_section_tables"],
            ocr_audit=_ocr_audit(["mixed_senate_section_tables"]),
        )

    # 6. Resolve page context (own printed office header OR cryptographically verified carried_context).
    page_context_dict = dict(extracted_ctx["context"])
    page_issues = [*extracted_ctx["issues"], *extra_warnings]
    context_basis: str | None = extracted_ctx["context_basis"]
    context_origin: dict[str, Any] | None = None

    if extracted_ctx["stated"]:
        if carried_context is not None:
            raise ValueError(
                f"Page {source_page} declares its own Senate office section; refusing carried_context override"
            )
        if context_basis == "printed_on_page":
            context_origin = {
                **{k: page_context_dict[k] for k in CONTEXT_FIELDS},
                "origin_source_page": source_page,
                "origin_printed_page": resolved_printed_page,
                "origin_witness_sha256": witness_sha,
                "origin_witness_bytes": witness_len,
                "origin_word_indices": [],
                "source_kind": (
                    "retained_flex_page" if capture_kind == CAPTURE_KIND_RETAINED_FLEX else "local_ocr_page"
                ),
            }
    elif carried_context is not None:
        if carried_context_origin_bytes is None and carried_context_origin_flex_bytes is None:
            raise ValueError(f"Page {source_page} declares carried_context without pinned origin witness bytes")
        verified_fields, context_origin = _verify_and_resolve_carried_context(
            source=source,
            carried_context=carried_context,
            origin_capture_bytes=carried_context_origin_bytes,
            origin_flex_capture_bytes=carried_context_origin_flex_bytes,
            source_page=source_page,
            current_printed_page=resolved_printed_page,
            page_map=page_map,
            current_page_map_entry=page_map_entry,
            thresholds=eff_thresholds,
            expected_flex_clockwise_degrees=expected_flex_clockwise_degrees,
        )
        page_context_dict.update(verified_fields)
        context_basis = "contiguous_local_ocr_section"
    else:
        context_basis = "unresolved"
        page_issues.append("office_context_unresolved")

    # 7. Map ONLY senate_payee_ledger tables into typed records; exclude senate_office_summary completely!
    ledger_tables = [t for t in parsed.tables if t.table_kind == "senate_payee_ledger"]
    office_summary_count = sum(1 for t in parsed.tables if t.table_kind == "senate_office_summary")

    if not ledger_tables:
        # Verified senate_office_summary-only page (zero lower-ledger activity).
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_OFFICE_SUMMARY_ONLY,
            context=page_context_dict,
            context_basis=context_basis,
            context_origin=context_origin,
            records=[],
            issues=page_issues,
            ocr_audit=_ocr_audit([]),
        )

    records, row_map_issues, hard_quarantine = _map_senate_payee_ledger_tables(
        ledger_tables,
        source_page=source_page,
        report_period_start=period_start,
        report_period_end=period_end,
    )
    if hard_quarantine:
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_QUARANTINED,
            context={**empty_context, "printed_page": resolved_printed_page},
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, *row_map_issues],
            ocr_audit=_ocr_audit(row_map_issues),
        )

    page_issues.extend(row_map_issues)
    if not records:
        if office_summary_count >= 1:
            return _assemble_page(
                source_sha256=source_sha,
                source_byte_size=source_byte_size,
                source_page=source_page,
                physical_pages=physical_pages,
                printed_page=resolved_printed_page,
                report_period_start=period_start,
                report_period_end=period_end,
                status=STATUS_OFFICE_SUMMARY_ONLY,
                context=page_context_dict,
                context_basis=context_basis,
                context_origin=context_origin,
                records=[],
                issues=page_issues,
                ocr_audit=_ocr_audit([]),
            )
        return _assemble_page(
            source_sha256=source_sha,
            source_byte_size=source_byte_size,
            source_page=source_page,
            physical_pages=physical_pages,
            printed_page=resolved_printed_page,
            report_period_start=period_start,
            report_period_end=period_end,
            status=STATUS_QUARANTINED,
            context={**empty_context, "printed_page": resolved_printed_page},
            context_basis=None,
            context_origin=None,
            records=[],
            issues=[STATUS_QUARANTINED, "empty_ledger_table"],
            ocr_audit=_ocr_audit(["empty_ledger_table"]),
        )

    return _assemble_page(
        source_sha256=source_sha,
        source_byte_size=source_byte_size,
        source_page=source_page,
        physical_pages=physical_pages,
        printed_page=resolved_printed_page,
        report_period_start=period_start,
        report_period_end=period_end,
        status=STATUS_LEDGER_READ,
        context=page_context_dict,
        context_basis=context_basis,
        context_origin=context_origin,
        records=records,
        issues=page_issues,
        ocr_audit=_ocr_audit([]),
    )


def validate_local_ocr_senate_ledger_page(page: Mapping[str, Any]) -> None:
    """Independently verify schema, digest, quarantine, date, and amount invariants."""
    if page.get("rule") != RULE or page.get("reading_method") != READING_METHOD:
        raise ValueError("Unsupported local-OCR Senate ledger rule or reading_method")
    status = page.get("status")
    if status not in ALLOWED_PAGE_STATUSES:
        raise ValueError(f"Unsupported local-OCR Senate ledger page status: {status!r}")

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
        "context",
        "context_basis",
        "context_origin",
        "records",
        "issues",
        "ocr_audit",
        "reconciliation_sha256",
    }
    if set(page.keys()) != required_keys:
        raise ValueError("Local-OCR Senate ledger page has unexpected or missing top-level fields")

    if page["page"] != page["source_page"] or type(page["source_page"]) is not int or page["source_page"] < 1:
        raise ValueError("Local-OCR Senate ledger page number is invalid")
    if type(page["physical_pages"]) is not int or page["physical_pages"] < page["source_page"]:
        raise ValueError("Local-OCR Senate ledger physical_pages is invalid")
    if page.get("context_basis") not in ALLOWED_CONTEXT_BASES:
        raise ValueError(f"Unsupported local-OCR Senate ledger context_basis: {page.get('context_basis')!r}")

    context = page["context"]
    if not isinstance(context, Mapping) or any(field not in context for field in CONTEXT_FIELDS):
        raise ValueError("Local-OCR Senate ledger context omits required fields")

    audit = page.get("ocr_audit")
    if not isinstance(audit, Mapping):
        raise ValueError("Local-OCR Senate ledger page omits ocr_audit")
    if not isinstance(audit.get("thresholds"), Mapping):
        raise ValueError("Local-OCR Senate ledger ocr_audit requires thresholds mapping")
    thresholds_from_mapping(audit["thresholds"])

    if page["reconciliation_sha256"] != _reconciliation_digest(page):
        raise ValueError("Local-OCR Senate ledger page digest differs from its reconciled content")

    records = page["records"]
    if not isinstance(records, list):
        raise ValueError("Local-OCR Senate ledger records must be a list")

    if status in ZERO_RECORD_STATUSES:
        if records:
            raise ValueError(f"Non-emitted local-OCR Senate ledger status {status!r} must not emit records")
        if status == STATUS_OFFICE_SUMMARY_ONLY:
            capture_kind = audit.get("capture_kind", CAPTURE_KIND_LOCAL_FAST_OCR)
            if capture_kind not in ALLOWED_CAPTURE_KINDS:
                raise ValueError(f"Unsupported Senate ledger capture_kind: {capture_kind!r}")
            if audit.get("qa_status") != "auto_qualified" or audit.get("quarantine_reasons") != []:
                raise ValueError("Office-summary-only Senate page ocr_audit is inconsistent with accepted status")
            if capture_kind == CAPTURE_KIND_RETAINED_FLEX:
                if audit.get("finish_reason") != "completed":
                    raise ValueError("Retained Flex Senate page requires finish_reason='completed'")
                validate_flex_audit_mapping(
                    audit.get("flex_audit"),
                    expected_witness_sha256=audit.get("witness_sha256"),
                    expected_witness_bytes=audit.get("witness_bytes"),
                    expected_clockwise_degrees=90,
                    require_no_disqualifying_uncertainties=True,
                )
            else:
                if audit.get("finish_reason") not in {"stop", None} or audit.get("flex_audit") is not None:
                    raise ValueError("Local-OCR Senate page ocr_audit is inconsistent with local_fast_ocr")
        elif audit.get("capture_kind") == CAPTURE_KIND_RETAINED_FLEX and audit.get("flex_audit") is not None:
            validate_flex_audit_mapping(
                audit.get("flex_audit"),
                expected_witness_sha256=audit.get("witness_sha256"),
                expected_witness_bytes=audit.get("witness_bytes"),
            )
        return

    capture_kind = audit.get("capture_kind", CAPTURE_KIND_LOCAL_FAST_OCR)
    if capture_kind not in ALLOWED_CAPTURE_KINDS:
        raise ValueError(f"Unsupported Senate ledger capture_kind: {capture_kind!r}")
    if audit.get("qa_status") != "auto_qualified" or audit.get("quarantine_reasons") != []:
        raise ValueError("Qualified Senate ledger page ocr_audit is inconsistent with accepted status")
    if capture_kind == CAPTURE_KIND_RETAINED_FLEX:
        if audit.get("finish_reason") != "completed":
            raise ValueError("Retained Flex Senate ledger page requires finish_reason='completed'")
        validate_flex_audit_mapping(
            audit.get("flex_audit"),
            expected_witness_sha256=audit.get("witness_sha256"),
            expected_witness_bytes=audit.get("witness_bytes"),
            expected_clockwise_degrees=90,
            require_no_disqualifying_uncertainties=True,
        )
    else:
        if audit.get("finish_reason") not in {"stop", None} or audit.get("flex_audit") is not None:
            raise ValueError("Local-OCR Senate ledger page ocr_audit is inconsistent with local_fast_ocr")

    if not records:
        raise ValueError("Qualified local-OCR Senate ledger page must contain at least one financial record")

    seen_lines: list[int] = []
    for row in records:
        line = row.get("line")
        if type(line) is not int or line < 1:
            raise ValueError(f"Local-OCR Senate ledger record requires positive integer line, got {line!r}")
        seen_lines.append(line)

        rk = row.get("row_kind")
        if rk not in ALLOWED_ROW_KINDS:
            raise ValueError(f"Unsupported local-OCR Senate ledger row_kind: {rk!r}")

        _parse_exact_two_decimal(row.get("amount"), field_name="record.amount")

        raw_fields = row.get("raw_fields")
        if (
            not isinstance(raw_fields, Mapping)
            or tuple(raw_fields.keys()) != NATIVE_RAW_FIELD_KEYS
            or any(not isinstance(v, str) for v in raw_fields.values())
        ):
            raise ValueError("Local-OCR Senate ledger record raw_fields must match exact 7-column string schema")

        if row.get("word_indices") != []:
            raise ValueError("Local-OCR Senate ledger record word_indices must be an empty list")

        for date_field in ("date_posted", "service_start", "service_end"):
            val = row.get(date_field)
            if val is not None:
                _parse_iso_date(val, field_name=f"record.{date_field}")

        if rk == "subtotal":
            if (
                row.get("document") is not None
                or row.get("date_posted") is not None
                or row.get("payee") is not None
                or row.get("group_origin") is not None
            ):
                raise ValueError("Local-OCR Senate ledger subtotal row must not carry voucher identity or group_origin")
        elif rk == "payroll":
            if row.get("document") is not None or row.get("date_posted") is not None:
                raise ValueError("Local-OCR Senate ledger payroll row must not carry voucher document or date_posted")

    if seen_lines != sorted(set(seen_lines)):
        raise ValueError("Local-OCR Senate ledger repeats or reorders source lines")


def _verify_senate_qualification_item(
    item: Mapping[str, Any],
    *,
    source: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], SenateVolumePageMap | None, list[dict[str, Any]]]:
    """Verify full cryptographic qualification-to-item closure for Senate OCR/Flex ledger replay."""
    if "capture_binding" in item:
        raise ValueError("Local OCR Senate ledger observation must not carry capture_binding")
    qualification = _loads_strict_json(verify_pin(dict(item["qualification"])).read_text(encoding="utf-8"))
    if not isinstance(qualification, dict) or qualification.get("schema") != QUALIFICATION_SCHEMA:
        raise ValueError(f"Expected qualification schema {QUALIFICATION_SCHEMA!r}")
    q_status = qualification.get("status")
    if (source is not None and source.get("chamber") != "senate") or q_status not in ALLOWED_QUALIFICATION_STATUSES:
        raise ValueError("Local OCR Senate ledger observation has no accepted qualification status")
    if qualification.get("expected_page_status") not in QUALIFICATION_STATUS_TO_PAGE_STATUSES[q_status]:
        raise ValueError(
            f"Qualification status {q_status!r} is inconsistent with expected_page_status "
            f"{qualification.get('expected_page_status')!r}"
        )

    q_sid = qualification.get("source_id")
    q_page = qualification.get("page")
    q_phys = qualification.get("physical_pages")
    q_bytes = qualification.get("source_byte_size")
    item_page = item.get("page")
    if not isinstance(q_sid, str) or not q_sid.strip():
        raise ValueError("Local OCR Senate ledger qualification requires non-empty source_id")
    if type(q_page) is not int or q_page < 1 or type(item_page) is not int or item_page != q_page:
        raise ValueError("Local OCR ledger qualification names a different original page")
    if type(q_phys) is not int or q_phys < q_page:
        raise ValueError("Local OCR ledger qualification requires valid physical_pages")
    if type(q_bytes) is not int or q_bytes < 1:
        raise ValueError("Local OCR ledger qualification requires positive integer source_byte_size")
    if "expected_flex_clockwise_degrees" in qualification:
        decl_deg = qualification["expected_flex_clockwise_degrees"]
        if type(decl_deg) is not int or decl_deg != 90:
            raise ValueError(
                f"Senate ledger qualification expected_flex_clockwise_degrees must be strict int 90, got {decl_deg!r}"
            )
    q_sha = _normalize_sha256(qualification.get("source_sha256"), field_name="qualification.source_sha256")
    p_start = _parse_iso_date(str(qualification.get("report_period_start") or ""), field_name="report_period_start")
    p_end = _parse_iso_date(str(qualification.get("report_period_end") or ""), field_name="report_period_end")
    if p_end < p_start:
        raise ValueError("Local OCR Senate ledger qualification report_period_end precedes report_period_start")

    if source is not None:
        if q_sid != source.get("id"):
            raise ValueError("Local OCR ledger qualification names a different source_id")
        phys = source.get("physical_page_count")
        if type(phys) is not int or phys < 1 or q_phys != phys:
            raise ValueError("Local OCR ledger source requires a matching positive integer physical_page_count")
        if q_sha != source.get("source_sha256") or q_bytes != source.get("source_byte_size"):
            raise ValueError("Local OCR ledger qualification names a different original")
        if p_start.isoformat() != source.get("period_start") or p_end.isoformat() != source.get("period_end"):
            raise ValueError("Local OCR ledger qualification names a different report period")

    review_ev = qualification.get("review_evidence")
    if not isinstance(review_ev, list) or not review_ev:
        raise ValueError("Local OCR ledger qualification omits its independent source review")

    # Validate threshold safety bounds up front.
    thresholds_from_mapping(qualification.get("thresholds"))

    artifacts: list[dict[str, Any]] = [
        dict(item["qualification"]),
        *(dict(p) for p in item.get("evidence", [])),
        *(dict(p) for p in review_ev),
    ]

    # Verify optional/required page_map pin (and exact coupling when source declares part_coverage).
    declared_pm = qualification.get("page_map")
    item_pm = item.get("page_map")
    if q_status == QUALIFICATION_STATUS_EXCLUDED_ROLE and (declared_pm is None or item_pm is None):
        raise ValueError("Excluded pagination-role observation requires a pinned canonical page_map")
    if (declared_pm is None) != (item_pm is None):
        raise ValueError("Local OCR ledger page_map presence differs between observation item and qualification")
    if source is not None and source.get("part_coverage") is not None:
        cov_pm = source["part_coverage"].get("page_map")
        if item_pm != cov_pm:
            raise ValueError("Local OCR ledger observation page_map must match source part_coverage.page_map")
    page_map: SenateVolumePageMap | None = None
    if item_pm is not None:
        if not isinstance(item_pm, Mapping) or declared_pm != {k: item_pm[k] for k in ("sha256", "bytes")}:
            raise ValueError("Local OCR ledger page_map pin differs from its qualification")
        page_map = _load_verified_page_map_cached(
            item_pm,
            source_id=q_sid,
            source_sha256=q_sha,
            physical_page_count=q_phys,
            source_byte_size=q_bytes,
            period_start=p_start.isoformat(),
            period_end=p_end.isoformat(),
        )
        artifacts.append(dict(item_pm))

    # Verify capture lane: mutually exclusive local_fast_ocr witness vs 3-file retained Flex bundle.
    declared_witness = qualification.get("witness")
    witness_obj = item.get("local_ocr_ledger_witness")
    witness_capture = witness_obj.get("capture") if isinstance(witness_obj, Mapping) else None
    declared_flex = qualification.get("flex_capture")
    item_flex = item.get("flex_capture")

    has_local = declared_witness is not None or witness_capture is not None
    has_flex = declared_flex is not None or item_flex is not None
    if has_local and has_flex:
        raise ValueError("Senate ledger observation cannot supply both local_ocr_ledger_witness and flex_capture")
    if q_status == QUALIFICATION_STATUS_PENDING and (has_local or has_flex):
        raise ValueError("Pending Senate ledger observation must not attach a witness or flex_capture")
    if q_status in {QUALIFICATION_STATUS_ACCEPTED, QUALIFICATION_STATUS_QUARANTINED} and not (has_local or has_flex):
        raise ValueError("Local OCR Senate ledger observation requires a pinned witness capture or flex_capture")

    if has_local:
        if "expected_flex_clockwise_degrees" in qualification:
            raise ValueError("Senate local_fast_ocr qualification must not declare expected_flex_clockwise_degrees")
        if (declared_witness is None) != (witness_capture is None):
            raise ValueError("Local OCR ledger witness presence differs between observation item and qualification")
        assert witness_capture is not None
        if type(witness_capture.get("bytes")) is not int:
            raise ValueError("Local OCR ledger witness bytes must be an integer")
        if declared_witness != {k: witness_capture[k] for k in ("sha256", "bytes")}:
            raise ValueError("Local OCR ledger witness pin differs from its qualification")
        verify_bounded_pin(witness_capture, max_bytes=MAX_FLEX_ARTIFACT_BYTES, label="senate.witness.capture")
        artifacts.append(dict(witness_capture))
        if isinstance(witness_obj, Mapping) and witness_obj.get("image") is not None:
            artifacts.append(dict(witness_obj["image"]))
    elif has_flex:
        if declared_flex is None or item_flex is None:
            raise ValueError("Senate ledger flex_capture presence differs between observation item and qualification")
        artifacts.extend(verify_flex_capture_pins(item_flex, declared_flex, label="senate.flex_capture"))
    elif "expected_flex_clockwise_degrees" in qualification:
        raise ValueError("Senate qualification without flex_capture must not declare expected_flex_clockwise_degrees")

    # Verify optional carried_context origin witness pin (local_fast_ocr OR retained Flex, mutually exclusive).
    carried_ctx = qualification.get("carried_context")
    carried_item_pin = item.get("carried_context_origin_witness")
    carried_flex_pins = item.get("carried_context_origin_flex_capture")
    if carried_item_pin is not None and carried_flex_pins is not None:
        raise ValueError(
            "Senate ledger observation cannot supply both carried_context_origin_witness and "
            "carried_context_origin_flex_capture"
        )
    if carried_ctx is None:
        if carried_item_pin is not None or carried_flex_pins is not None:
            raise ValueError("Local OCR ledger carried_context origin witness differs from qualification")
    else:
        if q_status != QUALIFICATION_STATUS_ACCEPTED:
            raise ValueError("Senate ledger carried_context is only permitted on accepted_local_ocr observations")
        if not isinstance(carried_ctx, Mapping):
            raise ValueError("Senate ledger carried_context must be a mapping")
        if carried_flex_pins is not None:
            decl_origin_flex = carried_ctx.get("origin_flex_capture")
            if not isinstance(decl_origin_flex, Mapping):
                raise ValueError("Flex carried_context requires origin_flex_capture digest map")
            artifacts.extend(
                verify_flex_capture_pins(
                    carried_flex_pins, decl_origin_flex, label="senate.carried_context_origin_flex_capture"
                )
            )
            bundle_sha, bundle_bytes = flex_bundle_digest(
                observation_sha256=carried_flex_pins["observation"]["sha256"],
                observation_bytes=carried_flex_pins["observation"]["bytes"],
                page_record_sha256=carried_flex_pins["page_record"]["sha256"],
                page_record_bytes=carried_flex_pins["page_record"]["bytes"],
                response_sha256=carried_flex_pins["response"]["sha256"],
                response_bytes=carried_flex_pins["response"]["bytes"],
            )
            if carried_ctx.get("origin_witness") != {"sha256": bundle_sha, "bytes": bundle_bytes}:
                raise ValueError("Flex carried_context origin_witness digest differs from origin_flex_capture")
        elif carried_item_pin is not None:
            if carried_ctx.get("origin_flex_capture") is not None:
                raise ValueError("local_fast_ocr carried_context must not declare origin_flex_capture")
            origin_decl = carried_ctx.get("origin_witness")
            if (
                not isinstance(carried_item_pin, Mapping)
                or type(carried_item_pin.get("bytes")) is not int
                or origin_decl != {k: carried_item_pin[k] for k in ("sha256", "bytes")}
            ):
                raise ValueError("Local OCR ledger carried_context origin witness pin differs from qualification")
            verify_bounded_pin(
                carried_item_pin,
                max_bytes=MAX_FLEX_ARTIFACT_BYTES,
                label="senate.carried_context_origin_witness",
            )
            artifacts.append(dict(carried_item_pin))
        else:
            raise ValueError("Local OCR ledger carried_context omits pinned origin witness")

    # Verify optional Section D mail-heading attestation evidence pins (every attestation requires evidence_pin).
    for att in qualification.get("mail_heading_attestations", ()):
        if not isinstance(att, Mapping) or not isinstance(att.get("evidence_pin"), Mapping):
            raise ValueError("Local OCR ledger mail_heading_attestations entry requires an evidence_pin")
        artifacts.append(dict(att["evidence_pin"]))

    for artifact in artifacts:
        verify_pin(artifact)
    return qualification, page_map, artifacts


def verify_ledger_qualification_inputs(source: Mapping[str, Any], item: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Verify cryptographic pins for one ``source-qualified-local-ocr-senate-ledger/1`` item."""
    _, _, artifacts = _verify_senate_qualification_item(item, source=source)
    return artifacts


def read_retained_local_ocr_senate_ledger(item: Mapping[str, Any]) -> dict[str, Any]:
    """Replay one pinned local-OCR or retained-Flex Senate ledger observation inside ``disbursement_page_profiles``."""
    qualification, page_map, _ = _verify_senate_qualification_item(item, source=None)
    q_status = qualification["status"]

    source_desc = {
        "id": qualification["source_id"],
        "source_sha256": qualification["source_sha256"],
        "source_byte_size": qualification["source_byte_size"],
        "physical_page_count": qualification["physical_pages"],
        "period_start": qualification["report_period_start"],
        "period_end": qualification["report_period_end"],
    }
    page_map_entry = page_map.entry_for_physical_page(qualification["page"]) if page_map is not None else None

    capture_bytes: bytes | None = None
    flex_capture_bytes: dict[str, bytes] | None = None
    witness_obj = item.get("local_ocr_ledger_witness")
    witness_capture = witness_obj.get("capture") if isinstance(witness_obj, Mapping) else None
    if witness_capture is not None:
        capture_path = verify_bounded_pin(
            witness_capture, max_bytes=MAX_FLEX_ARTIFACT_BYTES, label="senate.local_ocr_capture"
        )
        capture_bytes = capture_path.read_bytes()
    elif item.get("flex_capture") is not None:
        flex_capture_bytes = load_flex_capture_bytes(item["flex_capture"], label="senate.flex_capture")

    carried_ctx = qualification.get("carried_context")
    carried_origin_bytes: bytes | None = None
    carried_origin_flex_bytes: dict[str, bytes] | None = None
    if item.get("carried_context_origin_witness") is not None:
        origin_path = verify_bounded_pin(
            item["carried_context_origin_witness"],
            max_bytes=MAX_FLEX_ARTIFACT_BYTES,
            label="senate.carried_context_origin_witness",
        )
        carried_origin_bytes = origin_path.read_bytes()
    elif item.get("carried_context_origin_flex_capture") is not None:
        carried_origin_flex_bytes = load_flex_capture_bytes(
            item["carried_context_origin_flex_capture"],
            label="senate.carried_context_origin_flex_capture",
        )

    mail_attestations: list[MailHeadingAnomalyAttestation] = []
    for raw_att in qualification.get("mail_heading_attestations", ()):
        verify_pin(dict(raw_att["evidence_pin"]))
        mail_attestations.append(
            MailHeadingAnomalyAttestation(
                anomaly_id=raw_att["anomaly_id"],
                source_sha256=raw_att["source_sha256"],
                physical_page=raw_att["physical_page"],
                printed_label=raw_att["printed_label"],
                expected_literal_date=raw_att["expected_literal_date"],
                normalized_quarter_end=raw_att["normalized_quarter_end"],
                evidence_pin=raw_att["evidence_pin"],
                source_id=raw_att.get("source_id"),
                document_number=raw_att.get("document_number"),
                printed_fy=raw_att.get("printed_fy"),
                status=raw_att.get("status"),
                handling_rule=raw_att.get("handling_rule"),
                evidence_source_path=raw_att.get("evidence_source_path"),
            )
        )

    thresholds = thresholds_from_mapping(qualification.get("thresholds"))
    page = interpret_local_ocr_senate_ledger_page(
        source=source_desc,
        source_page=qualification["page"],
        printed_page=qualification.get("printed_page"),
        section=qualification.get("section"),
        capture_bytes=capture_bytes,
        flex_capture_bytes=flex_capture_bytes,
        page_map=page_map,
        page_map_entry=page_map_entry,
        carried_context=carried_ctx,
        carried_context_origin_bytes=carried_origin_bytes,
        carried_context_origin_flex_bytes=carried_origin_flex_bytes,
        mail_heading_attestations=mail_attestations,
        thresholds=thresholds,
        pending_reason=qualification.get("pending_reason"),
        expected_flex_clockwise_degrees=90,
    )
    validate_local_ocr_senate_ledger_page(page)

    actual_counts = compute_page_counts(page)
    if actual_counts != qualification.get("counts"):
        raise ValueError(
            f"Local-OCR Senate ledger coverage {actual_counts} differs from qualified counts {qualification.get('counts')}"
        )
    if page["status"] != qualification.get("expected_page_status"):
        raise ValueError(
            f"Local-OCR Senate ledger page_status {page['status']!r} differs from "
            f"qualified {qualification.get('expected_page_status')!r}"
        )
    if page["status"] not in QUALIFICATION_STATUS_TO_PAGE_STATUSES[q_status]:
        raise ValueError(
            f"Local-OCR Senate ledger page_status {page['status']!r} violates qualification status {q_status!r}"
        )
    return page


def build_local_pre2011_senate_ledger_proof(
    *,
    ocr_root: Path,
    pagination_receipt_path: Path,
    archive_root: Path,
    output_dir: Path,
    source_ids: Sequence[str],
    review_evidence_paths: Sequence[Path] = (),
    source_urls: Mapping[str, str] | None = None,
    include_non_ocr_canonical_as_pending: bool = True,
    flex_bundles_by_source_page: Mapping[tuple[str, int], Mapping[str, Path]] | None = None,
) -> dict[str, Any]:
    """Run an end-to-end local Parquet + DuckDB readback proof over completed pre-2011 Senate volumes.

    Supports both local ``fast-ocr`` captures (under ``ocr_root``) and optional
    retained OpenAI Flex 3-file bundles (``flex_bundles_by_source_page``),
    automatically resolving verified cross-lane ``carried_context``.
    Writes strictly to ``output_dir`` (no live R2 publication, no archive mutation, no GPU/API calls).
    """
    import duckdb

    from spicy_regs.generations import verify_generation
    from spicy_regs.pipelines.congressional_disbursement_pages import read_pages
    from spicy_regs.pipelines.congressional_disbursement_tables import build
    from spicy_regs.pipelines.senate_pre2011_pagination import verify_pagination_receipt
    from spicy_regs.schemas.senate_disbursements import TABLES
    from spicy_regs.source_evidence import verify_evidence

    ocr_root = Path(ocr_root).resolve()
    pagination_receipt_path = Path(pagination_receipt_path).resolve()
    archive_root = Path(archive_root).resolve()
    output_dir = Path(output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    flex_map = dict(flex_bundles_by_source_page) if flex_bundles_by_source_page else {}

    verified_pagination = verify_pagination_receipt(pagination_receipt_path)
    review_pins = [dict(verified_pagination.receipt_pin), *(pin(Path(p)) for p in review_evidence_paths)]
    url_map = {**RETAINED_PRE2011_SENATE_URLS, **(dict(source_urls) if source_urls else {})}

    qual_dir = output_dir / "qualifications"
    qual_dir.mkdir(parents=True, exist_ok=True)

    selection_files: list[dict[str, Any]] = []
    thresholds = QaThresholds()
    thresholds_dict = thresholds.to_dict()
    capture_kind_counts: Counter[tuple[str, str, str]] = Counter()

    for source_id in source_ids:
        page_map = verified_pagination.volumes.get(source_id)
        if page_map is None:
            raise ValueError(f"No verified pagination map for source_id={source_id!r}")
        if source_id not in url_map:
            raise ValueError(f"Missing exact retained URL for source_id={source_id!r}; supply source_urls")
        if page_map.period_start is None or page_map.period_end is None:
            raise ValueError(f"Pagination map for {source_id!r} lacks period_start/period_end")
        if page_map.part_number is None:
            raise ValueError(f"Pagination map for {source_id!r} lacks part_number")

        raw_sha = page_map.source_sha256
        raw_hex = raw_sha.removeprefix("sha256:")
        raw_path = archive_root / "objects" / "sha256" / raw_hex[:2] / raw_hex
        if not raw_path.is_file():
            raise FileNotFoundError(f"Retained PDF missing in raw archive: {raw_path}")
        raw_bytes = raw_path.stat().st_size
        page_map.verify_source_identity(
            source_sha256=raw_sha,
            physical_page_count=page_map.physical_page_count,
            source_byte_size=raw_bytes,
            source_id=source_id,
            period_start=page_map.period_start,
            period_end=page_map.period_end,
        )

        vol_ocr_dir = ocr_root / source_id
        if not vol_ocr_dir.is_dir() and not any(sid == source_id for sid, _ in flex_map):
            raise FileNotFoundError(f"Local OCR directory missing for {source_id!r}: {vol_ocr_dir}")

        pm_pin = dict(page_map.page_map_pin)
        mail_atts = verified_pagination.mail_attestations_for_sha256(raw_sha)
        mail_atts_by_page: dict[int, list[MailHeadingAnomalyAttestation]] = {}
        for att in mail_atts:
            mail_atts_by_page.setdefault(att.physical_page, []).append(att)

        source_desc = {
            "id": source_id,
            "source_sha256": raw_sha,
            "source_byte_size": raw_bytes,
            "physical_page_count": page_map.physical_page_count,
            "period_start": page_map.period_start,
            "period_end": page_map.period_end,
        }

        reading_pages: list[int] = []
        structured_observations: list[dict[str, Any]] = []

        # Strict contiguous office-context carry state (supports cross-lane fast-ocr <-> retained Flex!):
        # active_carry = (carried_ctx_dict, origin_local_pin_or_None, origin_local_bytes_or_None,
        #                 origin_flex_pins_or_None, origin_flex_bytes_or_None)
        active_carry: (
            tuple[
                dict[str, Any],
                dict[str, Any] | None,
                bytes | None,
                dict[str, dict[str, Any]] | None,
                dict[str, bytes] | None,
            ]
            | None
        ) = None
        last_contiguous_entry: PageMapEntry | None = None

        for entry in page_map.entries:
            phys = entry.physical_page
            ocr_path = vol_ocr_dir / f"p{phys:04d}.json"
            has_local_ocr = ocr_path.is_file()
            flex_paths = flex_map.get((source_id, phys)) if not has_local_ocr else None
            has_flex = flex_paths is not None
            has_any_ocr = has_local_ocr or has_flex

            if (
                entry.is_financial
                and entry.canonical_for_extraction
                and entry.section not in {"A", "D"}
                and not has_any_ocr
            ):
                if not include_non_ocr_canonical_as_pending:
                    active_carry = None
                    last_contiguous_entry = None
                    continue

            reading_pages.append(phys)

            witness_pin: dict[str, Any] | None = None
            capture_bytes: bytes | None = None
            flex_pins: dict[str, dict[str, Any]] | None = None
            flex_bytes: dict[str, bytes] | None = None
            pending_reason: str | None = None
            carried_for_page: dict[str, Any] | None = None
            carried_pin_for_page: dict[str, Any] | None = None
            carried_bytes_for_page: bytes | None = None
            carried_flex_pins_for_page: dict[str, dict[str, Any]] | None = None
            carried_flex_bytes_for_page: dict[str, bytes] | None = None

            if entry.is_excluded_rescan:
                # Duplicate rescan twin: emit 0 rows and preserve active canonical carry unchanged.
                q_status = QUALIFICATION_STATUS_EXCLUDED_ROLE
            elif not entry.is_financial or entry.section == "A":
                q_status = QUALIFICATION_STATUS_EXCLUDED_ROLE
                active_carry = None
                last_contiguous_entry = None
            elif entry.section == "D":
                q_status = QUALIFICATION_STATUS_EXCLUDED_ROLE
                active_carry = None
                last_contiguous_entry = None
                if has_local_ocr:
                    witness_pin = pin(ocr_path)
                    capture_bytes = ocr_path.read_bytes()
                elif has_flex and flex_paths is not None:
                    flex_pins = {k: pin(Path(flex_paths[k])) for k in ("observation", "page_record", "response")}
                    flex_bytes = {
                        k: Path(flex_paths[k]).read_bytes() for k in ("observation", "page_record", "response")
                    }
            elif not has_any_ocr:
                q_status = QUALIFICATION_STATUS_PENDING
                pending_reason = "retained_flex_or_unreread_canonical_page"
                active_carry = None
                last_contiguous_entry = None
            else:
                if has_local_ocr:
                    witness_pin = pin(ocr_path)
                    capture_bytes = ocr_path.read_bytes()
                else:
                    assert flex_paths is not None
                    flex_pins = {k: pin(Path(flex_paths[k])) for k in ("observation", "page_record", "response")}
                    flex_bytes = {
                        k: Path(flex_paths[k]).read_bytes() for k in ("observation", "page_record", "response")
                    }
                q_status = QUALIFICATION_STATUS_ACCEPTED

                # Enforce STRICT +1 printed-label adjacency before considering carry.
                contiguous_from_prev = (
                    active_carry is not None
                    and last_contiguous_entry is not None
                    and entry.section == last_contiguous_entry.section
                    and _is_printed_label_next(last_contiguous_entry.printed_label, entry.printed_label)
                )
                if not contiguous_from_prev:
                    active_carry = None

                if active_carry is not None:
                    # Probe whether this page declares its own header (stated=True) before attaching carry.
                    probe_text: str | None = None
                    probe_conf: dict[str, Any] | None = None
                    probe_ready = False
                    if capture_bytes is not None:
                        probe_text, probe_conf, probe_finish, _ = _decode_ocr_capture(capture_bytes)
                        probe_ready = (probe_finish is None or probe_finish == "stop") and _has_valid_confidence(
                            probe_conf
                        )
                    elif flex_bytes is not None:
                        probe_bundle = verify_and_decode_retained_flex_bundle(
                            observation_bytes=flex_bytes["observation"],
                            page_record_bytes=flex_bytes["page_record"],
                            response_bytes=flex_bytes["response"],
                            source_sha256=raw_sha,
                            source_page=phys,
                            source_id=source_id,
                            expected_clockwise_degrees=90,
                        )
                        probe_text, _, probe_proj_reasons = project_senate_flex_outcome_to_html(probe_bundle.outcome)
                        probe_ready = not probe_bundle.quarantine_reasons and not probe_proj_reasons
                    if probe_ready and probe_text is not None:
                        probe_qa = evaluate_disbursement_ocr_page(
                            f"{source_id}_p{phys:04d}",
                            probe_text,
                            logprob_confidence=probe_conf,
                            thresholds=thresholds,
                        )
                        probe_tks = [t.table_kind for t in probe_qa.parsed_page.tables]
                        if (
                            probe_qa.status == "auto_qualified"
                            and probe_tks
                            and all(tk in {"senate_payee_ledger", "senate_office_summary"} for tk in probe_tks)
                        ):
                            probe_ctx = extract_senate_ocr_page_context(
                                probe_qa.parsed_page,
                                authoritative_printed_page=entry.printed_label,
                                raw_text=probe_text,
                            )
                            if not probe_ctx["stated"]:
                                (
                                    carried_for_page,
                                    carried_pin_for_page,
                                    carried_bytes_for_page,
                                    carried_flex_pins_for_page,
                                    carried_flex_bytes_for_page,
                                ) = active_carry

            page_mail_atts = mail_atts_by_page.get(phys, [])
            page = interpret_local_ocr_senate_ledger_page(
                source=source_desc,
                source_page=phys,
                printed_page=entry.printed_label,
                section=entry.section,
                capture_bytes=capture_bytes,
                flex_capture_bytes=flex_bytes,
                page_map=page_map,
                page_map_entry=entry,
                carried_context=carried_for_page,
                carried_context_origin_bytes=carried_bytes_for_page,
                carried_context_origin_flex_bytes=carried_flex_bytes_for_page,
                mail_heading_attestations=page_mail_atts,
                thresholds=thresholds,
                pending_reason=pending_reason,
            )
            validate_local_ocr_senate_ledger_page(page)
            capture_kind_counts[(source_id, str(page["ocr_audit"].get("capture_kind") or "none"), page["status"])] += 1

            # Advance or reset contiguous context carry strictly!
            if page["status"] in {STATUS_LEDGER_READ, STATUS_OFFICE_SUMMARY_ONLY}:
                last_contiguous_entry = entry
                if page["context_basis"] == "printed_on_page":
                    if witness_pin is not None and capture_bytes is not None:
                        active_carry = (
                            {
                                "origin_source_page": phys,
                                "origin_printed_page": entry.printed_label,
                                "origin_witness": {"sha256": witness_pin["sha256"], "bytes": witness_pin["bytes"]},
                                **{k: page["context"][k] for k in CONTEXT_FIELDS},
                            },
                            witness_pin,
                            capture_bytes,
                            None,
                            None,
                        )
                    elif flex_pins is not None and flex_bytes is not None:
                        active_carry = (
                            {
                                "origin_source_page": phys,
                                "origin_printed_page": entry.printed_label,
                                "origin_witness": {
                                    "sha256": page["ocr_audit"]["witness_sha256"],
                                    "bytes": page["ocr_audit"]["witness_bytes"],
                                },
                                "origin_flex_capture": flex_capture_digest_summary(flex_pins),
                                **{k: page["context"][k] for k in CONTEXT_FIELDS},
                            },
                            None,
                            None,
                            flex_pins,
                            flex_bytes,
                        )
                elif page["context_basis"] == "unresolved":
                    active_carry = None
            elif page["status"] == STATUS_DUPLICATE_RESCAN:
                pass
            else:
                active_carry = None
                last_contiguous_entry = None

            if page["status"] == STATUS_QUARANTINED:
                q_status = QUALIFICATION_STATUS_QUARANTINED
            elif page["status"] in {STATUS_LEDGER_READ, STATUS_OFFICE_SUMMARY_ONLY}:
                q_status = QUALIFICATION_STATUS_ACCEPTED
            elif page["status"] == STATUS_PENDING_LOCAL_OCR:
                q_status = QUALIFICATION_STATUS_PENDING
            else:
                q_status = QUALIFICATION_STATUS_EXCLUDED_ROLE

            qualification: dict[str, Any] = {
                "schema": QUALIFICATION_SCHEMA,
                "status": q_status,
                "expected_page_status": page["status"],
                "source_id": source_id,
                "source_sha256": raw_sha,
                "source_byte_size": raw_bytes,
                "page": phys,
                "physical_pages": page_map.physical_page_count,
                "printed_page": entry.printed_label,
                "section": entry.section,
                "report_period_start": page_map.period_start,
                "report_period_end": page_map.period_end,
                "page_map": {"sha256": pm_pin["sha256"], "bytes": pm_pin["bytes"]},
                "witness": (
                    {"sha256": witness_pin["sha256"], "bytes": witness_pin["bytes"]}
                    if witness_pin is not None
                    else None
                ),
                "carried_context": carried_for_page,
                "mail_heading_attestations": [att.to_dict() for att in page_mail_atts],
                "pending_reason": pending_reason,
                "thresholds": thresholds_dict,
                "counts": compute_page_counts(page),
                "review_evidence": review_pins,
            }
            if flex_pins is not None:
                qualification["flex_capture"] = flex_capture_digest_summary(flex_pins)
            q_path = qual_dir / f"{source_id}_p{phys:04d}.qualification.json"
            q_path.write_text(json.dumps(qualification, indent=2) + "\n", encoding="utf-8")

            obs_item: dict[str, Any] = {
                "page": phys,
                "qualification": pin(q_path),
                "local_ocr_ledger_witness": (
                    {"capture": witness_pin, "image": None} if witness_pin is not None else None
                ),
                "page_map": pm_pin,
                "carried_context_origin_witness": carried_pin_for_page,
                "evidence": [],
            }
            if flex_pins is not None:
                obs_item["flex_capture"] = flex_pins
            if carried_flex_pins_for_page is not None:
                obs_item["carried_context_origin_flex_capture"] = carried_flex_pins_for_page
            structured_observations.append(obs_item)

        selection_files.append(
            {
                "id": source_id,
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": url_map[source_id],
                "source_sha256": raw_sha,
                "source_byte_size": raw_bytes,
                "physical_page_count": page_map.physical_page_count,
                "period_start": page_map.period_start,
                "period_end": page_map.period_end,
                "part_coverage": {
                    "schema": MULTIPART_COVERAGE_SCHEMA,
                    "part_number": page_map.part_number,
                    "period_start": page_map.period_start,
                    "period_end": page_map.period_end,
                    "page_map": pm_pin,
                },
                "reading_pages": reading_pages,
                "reading_scope": f"Pre-2011 local fast-ocr Senate ledger qualification ({source_id})",
                "structured_observations": structured_observations,
            }
        )

    selection_path = output_dir / "selection.json"
    selection_path.write_text(
        json.dumps({"schema": "congressional-disbursement-selection/1", "files": selection_files}, indent=2) + "\n",
        encoding="utf-8",
    )

    reading_dir = output_dir / "reading"
    reading_manifest = read_pages(
        selection_path,
        reading_dir,
        chamber="senate",
        archive_root=archive_root,
        profile="ledger",
    )

    tables_dir = output_dir / "tables"
    artifact, evidence_dir = build(reading_dir / "manifest.json", tables_dir)
    generation_dir = tables_dir / "generation"
    verified_gen = verify_generation(generation_dir, expected_pin=artifact.pin)
    admitted_evidence = verify_evidence(evidence_dir, archive_root=archive_root)

    rows_glob = str(generation_dir / TABLES[0] / "**" / "*.parquet")
    pages_glob = str(generation_dir / TABLES[1] / "**" / "*.parquet")

    with duckdb.connect(":memory:") as con:
        page_status_rows = con.execute(
            f"SELECT source_file_id, page_status, COUNT(*)::BIGINT, COALESCE(SUM(record_count), 0)::BIGINT "
            f"FROM read_parquet('{pages_glob}', hive_partitioning=true) "
            f"GROUP BY 1, 2 ORDER BY 1, 2"
        ).fetchall()
        row_kind_counts = con.execute(
            f"SELECT source_file_id, row_kind, COUNT(*)::BIGINT, "
            f"COUNT(*) FILTER (WHERE amount < 0)::BIGINT AS neg_rows, "
            f"SUM(amount)::VARCHAR AS net_sum "
            f"FROM read_parquet('{rows_glob}', hive_partitioning=true) "
            f"GROUP BY 1, 2 ORDER BY 1, 2"
        ).fetchall()
        leaked_non_ledger_rows = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{pages_glob}', hive_partitioning=true) "
            f"WHERE page_status != '{STATUS_LEDGER_READ}' AND record_count != 0"
        ).fetchone()
        null_amounts = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{rows_glob}', hive_partitioning=true) WHERE amount IS NULL"
        ).fetchone()
        dup_keys = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM ("
            f"  SELECT source_sha256, source_page, source_line, COUNT(*) AS c "
            f"  FROM read_parquet('{rows_glob}', hive_partitioning=true) "
            f"  GROUP BY 1, 2, 3 HAVING COUNT(*) > 1"
            f")"
        ).fetchone()
        continuation_inherited = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{rows_glob}', hive_partitioning=true) "
            f"WHERE payee_origin_json IS NOT NULL"
        ).fetchone()
        group_notes_count = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{rows_glob}', hive_partitioning=true) "
            f"WHERE group_notes IS NOT NULL"
        ).fetchone()
        context_basis_counts = con.execute(
            f"SELECT context_basis, COUNT(*)::BIGINT "
            f"FROM read_parquet('{rows_glob}', hive_partitioning=true) "
            f"GROUP BY 1 ORDER BY 1"
        ).fetchall()
        funding_year_counts = con.execute(
            f"SELECT funding_year, COUNT(*)::BIGINT "
            f"FROM read_parquet('{rows_glob}', hive_partitioning=true) "
            f"WHERE funding_year IS NOT NULL "
            f"GROUP BY 1 ORDER BY 1"
        ).fetchall()
        date_issue_counts = con.execute(
            f"SELECT issue, COUNT(*)::BIGINT "
            f"FROM read_parquet('{rows_glob}', hive_partitioning=true), UNNEST(issue_codes) AS t(issue) "
            f"WHERE issue IN ('invalid_date_posted', 'invalid_service_start', 'invalid_service_end', "
            f"'reversed_service_dates', 'posted_date_outside_report_period', 'service_after_report_period') "
            f"GROUP BY 1 ORDER BY 1"
        ).fetchall()
        total_rows_tbl = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{rows_glob}', hive_partitioning=true)"
        ).fetchone()
        total_pages_tbl = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{pages_glob}', hive_partitioning=true)"
        ).fetchone()

    summary: dict[str, Any] = {
        "schema": PROOF_MANIFEST_SCHEMA,
        "cost_usd": 0.0,
        "source_ids": list(source_ids),
        "generation_logical_id": verified_gen.pin.logical_id,
        "generation_artifact_digest": verified_gen.pin.artifact_digest,
        "evidence_artifact_digest": admitted_evidence.pin.artifact_digest,
        "reading_complete": reading_manifest["complete"],
        "total_pages_in_parquet": int(total_pages_tbl[0]) if total_pages_tbl else 0,
        "total_rows_in_parquet": int(total_rows_tbl[0]) if total_rows_tbl else 0,
        "leaked_non_ledger_rows": int(leaked_non_ledger_rows[0]) if leaked_non_ledger_rows else -1,
        "null_amounts": int(null_amounts[0]) if null_amounts else -1,
        "duplicate_source_line_keys": int(dup_keys[0]) if dup_keys else -1,
        "continuation_inherited_rows": int(continuation_inherited[0]) if continuation_inherited else 0,
        "group_notes_rows": int(group_notes_count[0]) if group_notes_count else 0,
        "page_status_breakdown": [
            {"source_file_id": r[0], "page_status": r[1], "pages": int(r[2]), "rows": int(r[3])}
            for r in page_status_rows
        ],
        "row_kind_breakdown": [
            {
                "source_file_id": r[0],
                "row_kind": r[1],
                "rows": int(r[2]),
                "negative_rows": int(r[3]),
                "net_sum": r[4],
            }
            for r in row_kind_counts
        ],
        "context_basis_breakdown": {(r[0] or "null"): int(r[1]) for r in context_basis_counts},
        "funding_year_breakdown": {str(r[0]): int(r[1]) for r in funding_year_counts},
        "date_issue_breakdown": {str(r[0]): int(r[1]) for r in date_issue_counts},
        "capture_kind_breakdown": [
            {"source_file_id": sid, "capture_kind": ck, "page_status": st, "pages": int(cnt)}
            for (sid, ck, st), cnt in sorted(capture_kind_counts.items())
        ],
    }
    (output_dir / "proof_readback_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary
