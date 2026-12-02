"""Deterministic local-OCR normalizer and cross-witness reconciler for pre-2011 Senate summaries.

Consumes retained local ``fast-ocr`` HTML/GFM captures for historical Senate
Appropriation Summary (A-section) grids across Part I, optional Part II
cross-witnesses, and optional tight native-DPI table crops alongside
tamper-evident SHA-256-bound visually-verified overrides and GPO print-blank
attestations.

Enforces:
- Exact horizontal accounting balance to ``$0.00``:
  ``funds_available + supplementals + transfers + rescissions_withdrawals
    + net_expenditures + (revolving_fund_receipts or 0) == unexpended_balance``
- Strict separation between verbatim blank cells (``""`` -> ``None``,
  ``value_status='blank'``) and printed zeros (``"0.00"`` -> ``Decimal('0.00')``,
  ``value_status='parsed'``).
- Explicit GPO source print-blank preservation (e.g. ``S. Doc. 111-17``
  ``A-3``/``A-4``/``A-5`` bottom-right ``UNEXPENDED BALANCE`` cells) bound to
  verified page-image evidence — refusing unverified missing cells.
- Tamper-evident manual-review override bindings (PDF SHA-256, physical page,
  printed page label, crop PNG SHA-256, evaluated witness SHA-256s, original
  witness observation, independent review SHA-256, and exact ``$0.00`` balance).
- Honest page-level quarantine for over-inked 1-bit JBIG2 scans
  (``S. Doc. 110-19``, ``S. Doc. 111-8`` including illegible ``A-2``) so zero
  unverified or partial-period rows leak into ``senate_financial_summary_rows``
  or ``senate_financial_summary_values``.
- Explicit ``externally_blocked`` period declarations (``S. Doc. 110-15``,
  ``2007-10-01..2008-03-31``, ``ss-vc41``) without fabricating PDF records.

Makes zero network, API, GPU, or R2 calls.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

from spicy_regs.pipelines.congressional_disbursement_pages import pin, verify_pin

RULE = "senate-local-ocr-financial-summaries/1"
READING_METHOD = "qualified_local_ocr_summary"
QUALIFICATION_SCHEMA = "source-qualified-local-ocr-senate-summary/1"
OVERRIDE_SCHEMA = "senate-summary-visual-override/1"
PRINT_BLANK_SCHEMA = "senate-summary-gpo-print-blank/1"
RECONCILIATION_MANIFEST_SCHEMA = "senate-pre2011-summary-ocr-reconciliation/1"
EXTERNALLY_BLOCKED_SCHEMA = "senate-summary-externally-blocked-period/1"

APPROPRIATION_MONEY_ROLES: tuple[str, ...] = (
    "funds_available",
    "supplementals",
    "transfers",
    "rescissions_withdrawals",
    "net_expenditures",
    "revolving_fund_receipts",
    "unexpended_balance",
)
REQUIRED_MONEY_ROLES: tuple[str, ...] = (
    "funds_available",
    "supplementals",
    "transfers",
    "rescissions_withdrawals",
    "net_expenditures",
)
APPROPRIATION_COLUMN_LABELS: tuple[str, ...] = (
    "APPROPRIATION TITLE",
    "NO.",
    "FUNDS AVAILABLE",
    "SUPPLEMENTALS",
    "TRANSFERS",
    "RESCISSIONS/ WITHDRAWALS",
    "NET EXPENDITURES",
    "REVOLVING FUND RECEIPTS",
    "UNEXPENDED BALANCE",
)

#: Exact retained Google Books download URLs for the 6 pre-2011 Part I Senate volumes
#: archived in the local central raw archive (never synthesized; override via ``source_urls``).
RETAINED_PRE2011_SENATE_PART1_URLS: dict[str, str] = {
    "senate-2008-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=oNBdgDMqdJEC&output=pdf",
    "senate-2008-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=_NNAoh1lnukC&output=pdf",
    "senate-2009-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Fr.pdf?id=_JqMqHqpkc0C&output=pdf",
    "senate-2009-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Pa.pdf?id=3LTigrvfDZwC&output=pdf",
    "senate-2010-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=wEQTzPNPD8wC&output=pdf",
    "senate-2010-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_fr.pdf?id=bjhOAQAAMAAJ&output=pdf",
}

ALLOWED_PAGE_STATUSES: frozenset[str] = frozenset(
    {
        "summary_read_from_local_ocr",
        "summary_read_from_local_ocr_with_reviewed_overrides",
        "ocr_quarantined_jbig2",
        "ocr_quarantined_illegible_source",
        "ocr_quarantined_imbalanced",
    }
)
QUARANTINED_PAGE_STATUSES: frozenset[str] = frozenset(
    {
        "ocr_quarantined_jbig2",
        "ocr_quarantined_illegible_source",
        "ocr_quarantined_imbalanced",
    }
)
ALLOWED_SCAN_CLASSES: frozenset[str] = frozenset(
    {
        "crisp_recoverable",
        "source_overinked_1bit_jbig2",
    }
)
RETAINED_PRE2011_SENATE_PART1_URLS: dict[str, str] = {
    "senate-2008-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Ap.pdf?id=oNBdgDMqdJEC&output=pdf",
    "senate-2008-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=_NNAoh1lnukC&output=pdf",
    "senate-2009-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Fr.pdf?id=_JqMqHqpkc0C&output=pdf",
    "senate-2009-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_Pa.pdf?id=3LTigrvfDZwC&output=pdf",
    "senate-2010-04-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate.pdf?id=wEQTzPNPD8wC&output=pdf",
    "senate-2010-10-01-pdf-part-1": "https://books.google.com/books/download/Report_of_the_Secretary_of_the_Senate_fr.pdf?id=bjhOAQAAMAAJ&output=pdf",
}

_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_FOUR_DIGIT_ACCOUNT_RE = re.compile(r"^\d{4}$")
_FUNDING_PAT = r"(?:\d{4}(?:\s*[-–]\s*\d{4})?|X(?:\s*\((?:NO-YEAR|REVOLVING)\))?)"
_FUNDING_RE = re.compile(rf"^{_FUNDING_PAT}$", re.IGNORECASE)
_COMBINED_TITLE_FUNDING_RE = re.compile(rf"^(.+?)\s+({_FUNDING_PAT})$", re.IGNORECASE)
_CLIPPED_THOUSANDS_DOT_RE = re.compile(r"^(?P<prefix>-?\$?|\$-?)(?P<groups>\d{1,3}(?:\.\d{3})+)\.(?P<cents>\d{2})$")
_STRICT_TWO_DECIMAL_MONEY_RE = re.compile(
    r"^(?:(?:-?\$?|\$-?)(?:\d{1,3}(?:,\d{3})+|\d+|)\.\d{2}|\(\$?(?:\d{1,3}(?:,\d{3})+|\d+|)\.\d{2}\))$"
)
_LEADING_ZERO_GROUPED_RE = re.compile(r"^(?:-?\$?|\$-?|\(?\$?)0\d*(?:,\d{3})+\.\d{2}\)?$")
_EXACT_TWO_DECIMAL_RE = re.compile(r"^-?\d+\.\d{2}$")
_HTML_TABLE_RE = re.compile(r"<table\b[^>]*>.*?</table>", re.IGNORECASE | re.DOTALL)
_PRINTED_LABEL_RE = re.compile(r"^[A-Z]-\d+(?:-\d+)*$", re.IGNORECASE)
_MONTHS: dict[str, int] = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}
_HEADER_DATE_RE = re.compile(
    r"\b(" + "|".join(_MONTHS) + r")\s+(\d{1,2}),?\s+(\d{4})\b",
    re.IGNORECASE,
)


def _collapse(text: str) -> str:
    return " ".join(text.split())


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


def _fmt_decimal(value: Decimal) -> str:
    return "0.00" if value == 0 else format(value, ".2f")


def _format_comma_amount(decimal_text: str | None) -> str:
    if decimal_text is None:
        return ""
    amount = Decimal(decimal_text)
    if amount == 0:
        return "0.00"
    return f"{amount:,.2f}"


def _parse_exact_two_decimal(value: Any, *, field_name: str) -> Decimal:
    if not isinstance(value, str) or _EXACT_TWO_DECIMAL_RE.fullmatch(value) is None:
        raise ValueError(f"{field_name} must be an exact two-decimal string, got {value!r}")
    amount = Decimal(value)
    if not amount.is_finite() or format(amount, ".2f") != value:
        raise ValueError(f"{field_name} differs from exact two-decimal representation: {value!r}")
    return Decimal("0.00") if amount == 0 else amount


def _parse_header_date(text: str) -> str | None:
    match = _HEADER_DATE_RE.search(text)
    if match is None:
        return None
    month_name, day_str, year_str = match.group(1).lower(), match.group(2), match.group(3)
    try:
        parsed = date(int(year_str), _MONTHS[month_name], int(day_str))
    except ValueError:
        return None
    return parsed.isoformat()


@dataclass(frozen=True)
class LocalOcrQaThresholds:
    """Deterministic thresholds for local-OCR Senate appropriation QA and reconciliation."""

    p05_logprob_quarantine: float = -0.003
    balance_tolerance: Decimal = Decimal("0.00")
    strict_conflict_quarantine: bool = False

    def __post_init__(self) -> None:
        if self.balance_tolerance < Decimal("0.00"):
            raise ValueError("balance_tolerance must be non-negative")

    def to_dict(self) -> dict[str, Any]:
        return {
            "p05_logprob_quarantine": self.p05_logprob_quarantine,
            "balance_tolerance": _fmt_decimal(self.balance_tolerance),
            "strict_conflict_quarantine": self.strict_conflict_quarantine,
        }


@dataclass(frozen=True)
class ParsedMoneyCell:
    """Verbatim monetary cell observation preserving blank vs printed-zero distinction."""

    raw_literal: str
    is_blank: bool
    is_printed_zero: bool
    normalized_literal: str | None
    amount: Decimal | None
    decimal_text: str | None
    is_valid: bool
    normalizations: tuple[dict[str, str], ...] = ()
    anomalies: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "raw_literal": self.raw_literal,
            "is_blank": self.is_blank,
            "is_printed_zero": self.is_printed_zero,
            "normalized_literal": self.normalized_literal,
            "decimal_text": self.decimal_text,
            "is_valid": self.is_valid,
            "normalizations": [dict(item) for item in self.normalizations],
            "anomalies": list(self.anomalies),
        }


def parse_money_literal(raw: str) -> ParsedMoneyCell:
    """Parse one verbatim monetary cell without conflating blanks and printed zeros."""
    stripped = raw.strip()
    if not stripped:
        return ParsedMoneyCell(
            raw_literal=raw,
            is_blank=True,
            is_printed_zero=False,
            normalized_literal=None,
            amount=None,
            decimal_text=None,
            is_valid=True,
        )

    normalizations: list[dict[str, str]] = []
    working = stripped
    if "\u2212" in working or "\u2013" in working:
        replaced = working.replace("\u2212", "-").replace("\u2013", "-")
        normalizations.append({"rule": "unicode-minus-sign", "before": working, "after": replaced})
        working = replaced

    dot_match = _CLIPPED_THOUSANDS_DOT_RE.fullmatch(working)
    if dot_match is not None:
        replaced = (
            f"{dot_match.group('prefix')}{dot_match.group('groups').replace('.', ',')}.{dot_match.group('cents')}"
        )
        normalizations.append({"rule": "clipped-thousands-dot-separator", "before": working, "after": replaced})
        working = replaced

    if _STRICT_TWO_DECIMAL_MONEY_RE.fullmatch(working) is None:
        return ParsedMoneyCell(
            raw_literal=raw,
            is_blank=False,
            is_printed_zero=False,
            normalized_literal=None,
            amount=None,
            decimal_text=None,
            is_valid=False,
            normalizations=tuple(normalizations),
        )

    if _LEADING_ZERO_GROUPED_RE.fullmatch(working) is not None:
        return ParsedMoneyCell(
            raw_literal=raw,
            is_blank=False,
            is_printed_zero=False,
            normalized_literal=working,
            amount=None,
            decimal_text=None,
            is_valid=False,
            normalizations=tuple(normalizations),
            anomalies=("leading_zero_grouped_amount",),
        )

    numeric = working.replace(",", "").replace("$", "")
    if numeric.startswith("(") and numeric.endswith(")"):
        numeric = "-" + numeric[1:-1]
    if numeric.startswith("."):
        numeric = "0" + numeric
    elif numeric.startswith("-."):
        numeric = "-0" + numeric[1:]

    try:
        parsed = Decimal(numeric)
        formatted = _fmt_decimal(parsed)
        if not parsed.is_finite() or Decimal(formatted) != parsed:
            raise InvalidOperation("Non-exact cents representation")
    except InvalidOperation:
        return ParsedMoneyCell(
            raw_literal=raw,
            is_blank=False,
            is_printed_zero=False,
            normalized_literal=None,
            amount=None,
            decimal_text=None,
            is_valid=False,
            normalizations=tuple(normalizations),
        )

    if parsed == 0:
        parsed = Decimal("0.00")
        formatted = "0.00"

    return ParsedMoneyCell(
        raw_literal=raw,
        is_blank=False,
        is_printed_zero=(parsed == Decimal("0.00")),
        normalized_literal=working,
        amount=parsed,
        decimal_text=formatted,
        is_valid=True,
        normalizations=tuple(normalizations),
    )


class _HtmlTableExtractor(HTMLParser):
    """Stdlib HTML parser extracting verbatim cells from one ``<table>``."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[tuple[str, ...]] = []
        self._depth = 0
        self._in_row = False
        self._cells: list[str] = []
        self._chunks: list[str] | None = None
        self._colspan = 1

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lower = tag.lower()
        if lower == "table":
            self._depth += 1
        elif self._depth != 1:
            return
        elif lower == "tr":
            self._finish_row()
            self._in_row = True
            self._cells = []
        elif lower in {"td", "th"}:
            if not self._in_row:
                self._in_row = True
                self._cells = []
            self._finish_cell()
            self._chunks = []
            self._colspan = 1
            for name, val in attrs:
                if name.lower() == "colspan" and val and val.strip().isdigit():
                    self._colspan = max(1, int(val.strip()))
        elif lower == "br" and self._chunks is not None:
            self._chunks.append(" ")

    def handle_data(self, data: str) -> None:
        if self._depth == 1 and self._chunks is not None:
            self._chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower == "table":
            if self._depth == 1:
                self._finish_row()
            self._depth = max(0, self._depth - 1)
        elif self._depth != 1:
            return
        elif lower in {"td", "th"}:
            self._finish_cell()
        elif lower == "tr":
            self._finish_row()

    def close(self) -> None:
        super().close()
        self._finish_row()

    def _finish_cell(self) -> None:
        if self._chunks is None:
            return
        self._cells.append(_collapse("".join(self._chunks)))
        for _ in range(self._colspan - 1):
            self._cells.append("")
        self._chunks = None
        self._colspan = 1

    def _finish_row(self) -> None:
        self._finish_cell()
        if self._in_row:
            self.rows.append(tuple(self._cells))
            self._cells = []
            self._in_row = False


def _split_gfm_row(line: str) -> list[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [_collapse(cell) for cell in stripped.split("|")]


def _is_gfm_delimiter(line: str) -> bool:
    if "|" not in line:
        return False
    cells = _split_gfm_row(line)
    return bool(cells) and all(re.fullmatch(r":?-{3,}:?", cell.strip()) is not None for cell in cells)


def _extract_raw_tables(text: str) -> tuple[list[tuple[str, list[tuple[str, ...]]]], list[str], list[str]]:
    """Extract HTML and GFM tables plus non-table and detached monetary lines."""
    found: list[tuple[int, int, str, list[tuple[str, ...]]]] = []
    occupied: list[tuple[int, int]] = []

    for match in _HTML_TABLE_RE.finditer(text):
        parser = _HtmlTableExtractor()
        parser.feed(match.group(0))
        parser.close()
        found.append((match.start(), match.end(), "html", parser.rows))
        occupied.append((match.start(), match.end()))

    occupied.sort()
    cursor = 0
    non_html: list[tuple[int, int]] = []
    for start, end in occupied:
        if cursor < start:
            non_html.append((cursor, start))
        cursor = max(cursor, end)
    if cursor < len(text):
        non_html.append((cursor, len(text)))

    gfm_spans: list[tuple[int, int]] = []
    for seg_start, seg_end in non_html:
        segment = text[seg_start:seg_end]
        lines = segment.splitlines(keepends=True)
        offsets: list[int] = []
        pos = seg_start
        for raw_line in lines:
            offsets.append(pos)
            pos += len(raw_line)
        idx = 0
        while idx + 1 < len(lines):
            if "|" in lines[idx] and _is_gfm_delimiter(lines[idx + 1]):
                header = _split_gfm_row(lines[idx])
                delim = _split_gfm_row(lines[idx + 1])
                if len(header) == len(delim) and len(header) >= 2:
                    rows: list[tuple[str, ...]] = [tuple(header)]
                    end_idx = idx + 2
                    while end_idx < len(lines) and lines[end_idx].strip() and "|" in lines[end_idx]:
                        rows.append(tuple(_split_gfm_row(lines[end_idx])))
                        end_idx += 1
                    t_start = offsets[idx]
                    t_end = offsets[end_idx - 1] + len(lines[end_idx - 1])
                    found.append((t_start, t_end, "gfm", rows))
                    gfm_spans.append((t_start, t_end))
                    idx = end_idx
                    continue
            idx += 1

    found.sort(key=lambda item: item[0])
    tables = [(fmt, rows) for _, _, fmt, rows in found]

    all_spans = sorted([*occupied, *gfm_spans])
    non_table_lines: list[str] = []
    detached_monetary: list[str] = []
    pos = 0
    for start, end in [*all_spans, (len(text), len(text))]:
        if pos < start:
            for raw_line in text[pos:start].splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                non_table_lines.append(line)
                cell = parse_money_literal(line)
                if not cell.is_blank and cell.is_valid:
                    detached_monetary.append(line)
        pos = max(pos, end)

    return tables, non_table_lines, detached_monetary


def _is_senate_appropriation_header(cells: Sequence[str]) -> bool:
    upper = tuple(_collapse(cell).upper() for cell in cells)
    if "APPROPRIATION TITLE" in upper:
        return True
    has_opening = any("FUNDS AVAILABLE AS OF" in cell for cell in upper)
    has_closing = any("UNEXPENDED BALANCE AS OF" in cell for cell in upper)
    return has_opening and has_closing


def _is_senate_appropriation_subheader(cells: Sequence[str]) -> bool:
    upper = " ".join(_collapse(cell).upper() for cell in cells)
    if "SUPPLEMENTAL" in upper and any(token in upper for token in ("TRANSFER", "WITHDRAW", "RESC")):
        return True
    padded = tuple(cells) + ("",) * max(0, 9 - len(cells))
    if all(not padded[idx].strip() for idx in (0, 1, 2, 6, 7, 8)):
        mid = [padded[idx].strip() for idx in (3, 4, 5)]
        if all(mid) and not any(any(ch.isdigit() for ch in cell) for cell in mid):
            return True
    return False


def _is_duplicate_financial_table(tables: Sequence[tuple[str, list[tuple[str, ...]]]]) -> bool:
    """Detect zoom_recover-style duplicated financial tables on one OCR page."""
    app_tables = [rows for _, rows in tables if rows and _is_senate_appropriation_header(rows[0])]
    if len(app_tables) < 2:
        return False
    signatures: list[set[tuple[str, ...]]] = []
    for rows in app_tables:
        money_rows: set[tuple[str, ...]] = set()
        for row in rows[1:]:
            norm_vals = tuple(
                cell.decimal_text or ""
                for raw in row[2:9]
                for cell in (parse_money_literal(raw),)
                if not cell.is_blank and cell.is_valid
            )
            if len(norm_vals) >= 2:
                money_rows.add(norm_vals)
        signatures.append(money_rows)
    for i in range(len(signatures)):
        for j in range(i + 1, len(signatures)):
            if not signatures[i] or not signatures[j]:
                continue
            overlap = len(signatures[i] & signatures[j])
            smaller = min(len(signatures[i]), len(signatures[j]))
            if overlap >= 2 or (smaller > 0 and overlap / smaller >= 0.5):
                return True
    return len(app_tables) > 1


@dataclass(frozen=True)
class ParsedWitnessRow:
    """One parsed financial row from a single OCR witness capture."""

    table_index: int
    row_index: int
    row_kind: str
    raw_cells: tuple[str, ...]
    raw_fields: dict[str, str]
    money_cells: dict[str, ParsedMoneyCell]
    values: dict[str, str | None]
    appropriation_title: str | None
    appropriation_number: str | None
    funding_year_literal: str | None
    label: str | None
    balanced: bool
    col7_shifted: bool
    balance_delta: Decimal | None
    normalizations: tuple[dict[str, str], ...] = ()
    issues: tuple[str, ...] = ()

    def value_tuple(self) -> tuple[tuple[str, str | None], ...]:
        return tuple((role, self.values[role]) for role in APPROPRIATION_MONEY_ROLES)


@dataclass(frozen=True)
class ParsedWitnessPage:
    """Complete parsed appropriation-summary witness extracted from one OCR capture."""

    label: str
    part_number: int
    capture_kind: str
    capture_sha256: str
    capture_bytes: int
    printed_page_label: str | None
    heading_unit: str | None
    header_period_start: str | None
    header_period_end: str | None
    headers: tuple[str, ...]
    rows: tuple[ParsedWitnessRow, ...]
    table_count: int
    duplicate_table_detected: bool
    detached_monetary_lines: tuple[str, ...]
    p05_logprob: float | None
    min_window_logprob: float | None
    low_conf_frac: float | None
    parse_issues: tuple[str, ...] = ()


def parse_witness_capture(
    label: str,
    capture_bytes: bytes,
    *,
    part_number: int = 1,
    capture_kind: str = "full_page",
    balance_tolerance: Decimal = Decimal("0.00"),
) -> ParsedWitnessPage:
    """Parse one local ``fast-ocr`` JSON (or HTML/GFM text) witness into typed appropriation rows."""
    if not label or not isinstance(label, str):
        raise ValueError("Witness label must be a non-empty string")
    if part_number not in {1, 2}:
        raise ValueError(f"Witness part_number must be 1 or 2, got {part_number!r}")

    capture_sha = _sha256_bytes(capture_bytes)
    p05_logprob: float | None = None
    min_window_logprob: float | None = None
    low_conf_frac: float | None = None
    printed_from_meta: str | None = None

    decoded = capture_bytes.decode("utf-8")
    stripped = decoded.lstrip()
    if stripped.startswith("{"):
        payload = json.loads(decoded)
        if not isinstance(payload, dict) or not isinstance(payload.get("text"), str):
            raise ValueError(f"Witness {label!r} JSON payload requires a string 'text' field")
        text = payload["text"]
        if isinstance(payload.get("printed_label"), str) and payload["printed_label"].strip():
            printed_from_meta = payload["printed_label"].strip()
        meta = payload.get("metadata")
        if isinstance(meta, dict):
            conf = meta.get("logprob_confidence")
            if isinstance(conf, dict):
                if isinstance(conf.get("p05_logprob"), (int, float)):
                    p05_logprob = float(conf["p05_logprob"])
                if isinstance(conf.get("min_window_logprob"), (int, float)):
                    min_window_logprob = float(conf["min_window_logprob"])
                if isinstance(conf.get("low_conf_frac"), (int, float)):
                    low_conf_frac = float(conf["low_conf_frac"])
    else:
        text = decoded

    raw_tables, non_table_lines, detached_monetary = _extract_raw_tables(text)
    duplicate_detected = _is_duplicate_financial_table(raw_tables)

    heading_unit: str | None = None
    printed_from_text: str | None = None
    for line in non_table_lines:
        if "($)" in line or line.strip() == "$":
            heading_unit = "USD"
        if _PRINTED_LABEL_RE.fullmatch(line.strip()):
            printed_from_text = line.strip()

    parse_issues: list[str] = []
    if duplicate_detected:
        parse_issues.append("duplicate_table_detected")
    if detached_monetary:
        parse_issues.append("detached_monetary_overflow")

    parsed_rows: list[ParsedWitnessRow] = []
    headers: tuple[str, ...] = ()
    header_start: str | None = None
    header_end: str | None = None
    app_table_count = 0

    for table_index, (_, table_rows) in enumerate(raw_tables):
        if not table_rows or not _is_senate_appropriation_header(table_rows[0]):
            continue
        app_table_count += 1
        if app_table_count > 1:
            # Never silently double-count duplicated tables (e.g. zoom_recover artifacts).
            continue

        headers = tuple(table_rows[0])
        if len(headers) >= 3:
            header_start = _parse_header_date(headers[2])
        if len(headers) >= 9:
            header_end = _parse_header_date(headers[8])

        current_title: str | None = None
        current_number: str | None = None
        pending_funding_year: str | None = None
        pending_heading_norm: dict[str, str] | None = None

        for row_index, raw_cells in enumerate(table_rows):
            if row_index == 0:
                continue
            if row_index == 1 and _is_senate_appropriation_subheader(raw_cells):
                continue
            if all(not cell.strip() for cell in raw_cells):
                continue

            padded = tuple(raw_cells) + ("",) * max(0, 9 - len(raw_cells))
            col0 = padded[0].strip()
            col1 = padded[1].strip()
            money_raw = padded[2:9]
            has_money = any(cell.strip() for cell in money_raw)

            if not has_money:
                if _FOUR_DIGIT_ACCOUNT_RE.fullmatch(col1) is not None:
                    combined_heading = _COMBINED_TITLE_FUNDING_RE.fullmatch(col0)
                    if combined_heading is not None:
                        current_title = _collapse(combined_heading.group(1))
                        pending_funding_year = _collapse(combined_heading.group(2))
                        pending_heading_norm = {
                            "rule": "split-trailing-funding-year-from-account-heading",
                            "before": col0,
                            "after": f"{current_title} | {pending_funding_year}",
                        }
                    else:
                        current_title = _collapse(col0) or None
                        pending_funding_year = None
                        pending_heading_norm = None
                    current_number = col1
                continue

            row_issues: list[str] = []
            row_norms: list[dict[str, str]] = []
            if len(raw_cells) != 9:
                row_issues.append("unexpected_column_count")

            is_total = col0.casefold() == "totals"
            funding_literal: str | None = None

            if is_total:
                row_kind = "report_total"
                row_title: str | None = "TOTALS"
                row_number: str | None = None
                row_label: str | None = "TOTALS"
                pending_funding_year = None
                pending_heading_norm = None
            else:
                row_kind = "appropriation_funding_period"
                row_label = None
                if _FOUR_DIGIT_ACCOUNT_RE.fullmatch(col1) is not None:
                    combined = _COMBINED_TITLE_FUNDING_RE.fullmatch(col0)
                    if combined is not None:
                        current_title = _collapse(combined.group(1))
                        current_number = col1
                        funding_literal = _collapse(combined.group(2))
                        row_norms.append(
                            {
                                "rule": "split-combined-title-and-funding-year",
                                "before": col0,
                                "after": f"{current_title} | {funding_literal}",
                            }
                        )
                        pending_funding_year = None
                        pending_heading_norm = None
                    elif _FUNDING_RE.fullmatch(col0) is not None:
                        current_number = col1
                        funding_literal = col0
                    else:
                        current_title = _collapse(col0) or current_title
                        current_number = col1
                        funding_literal = col0 or None
                        row_issues.append("funding_year_unrecognized")
                elif not col0 and pending_funding_year is not None:
                    funding_literal = pending_funding_year
                    if pending_heading_norm is not None:
                        row_norms.append(pending_heading_norm)
                    pending_funding_year = None
                    pending_heading_norm = None
                elif _FUNDING_RE.fullmatch(col0) is not None:
                    funding_literal = col0
                    pending_funding_year = None
                    pending_heading_norm = None
                else:
                    funding_literal = col0 or None
                    row_issues.append("funding_year_unrecognized")
                    pending_funding_year = None
                    pending_heading_norm = None

                row_title = current_title
                row_number = current_number
                if row_title is None:
                    row_issues.append("missing_account_heading_context")

            money_cells = {
                role: parse_money_literal(raw_val)
                for role, raw_val in zip(APPROPRIATION_MONEY_ROLES, money_raw, strict=True)
            }
            for cell in money_cells.values():
                row_norms.extend(cell.normalizations)
            for role, cell in money_cells.items():
                if not cell.is_valid:
                    row_issues.append(f"invalid_money_{role}")
                for anomaly in cell.anomalies:
                    row_issues.append(f"{anomaly}:{role}")

            values = {role: money_cells[role].decimal_text for role in APPROPRIATION_MONEY_ROLES}
            raw_fields = {role: money_cells[role].raw_literal for role in APPROPRIATION_MONEY_ROLES}

            all_valid = all(cell.is_valid for cell in money_cells.values())
            req_present = all(money_cells[role].amount is not None for role in REQUIRED_MONEY_ROLES)
            rev_amount = money_cells["revolving_fund_receipts"].amount
            unexp_amount = money_cells["unexpended_balance"].amount

            balanced = False
            col7_shifted = False
            balance_delta: Decimal | None = None

            if all_valid and req_present:
                req_sum = sum(
                    (money_cells[role].amount for role in REQUIRED_MONEY_ROLES if money_cells[role].amount is not None),
                    Decimal("0.00"),
                )
                if unexp_amount is not None:
                    computed = req_sum + (rev_amount if rev_amount is not None else Decimal("0.00"))
                    balance_delta = computed - unexp_amount
                    balanced = abs(balance_delta) <= balance_tolerance
                elif rev_amount is not None and row_kind == "appropriation_funding_period":
                    # Narrow structural quirk: OCR dropped empty revolving_fund_receipts cell and
                    # placed closing unexpended_balance into column 7. Accept ONLY if exact balance holds.
                    shift_delta = req_sum - rev_amount
                    if abs(shift_delta) <= balance_tolerance:
                        balanced = True
                        col7_shifted = True
                        balance_delta = shift_delta
                        values["unexpended_balance"] = values["revolving_fund_receipts"]
                        values["revolving_fund_receipts"] = None
                        raw_fields["unexpended_balance"] = raw_fields["revolving_fund_receipts"]
                        raw_fields["revolving_fund_receipts"] = ""
                        row_norms.append(
                            {
                                "rule": "col7-shifted-unexpended-balance",
                                "before": money_cells["revolving_fund_receipts"].raw_literal,
                                "after": values["unexpended_balance"] or "",
                            }
                        )

            parsed_rows.append(
                ParsedWitnessRow(
                    table_index=table_index,
                    row_index=row_index,
                    row_kind=row_kind,
                    raw_cells=raw_cells,
                    raw_fields=raw_fields,
                    money_cells=money_cells,
                    values=values,
                    appropriation_title=row_title,
                    appropriation_number=row_number,
                    funding_year_literal=funding_literal,
                    label=row_label,
                    balanced=balanced and not duplicate_detected,
                    col7_shifted=col7_shifted,
                    balance_delta=balance_delta,
                    normalizations=tuple(row_norms),
                    issues=tuple(row_issues),
                )
            )

    if app_table_count == 0:
        parse_issues.append("no_recognized_senate_appropriation_table")

    return ParsedWitnessPage(
        label=label,
        part_number=part_number,
        capture_kind=capture_kind,
        capture_sha256=capture_sha,
        capture_bytes=len(capture_bytes),
        printed_page_label=printed_from_meta or printed_from_text,
        heading_unit=heading_unit,
        header_period_start=header_start,
        header_period_end=header_end,
        headers=headers,
        rows=tuple(parsed_rows),
        table_count=app_table_count,
        duplicate_table_detected=duplicate_detected,
        detached_monetary_lines=tuple(detached_monetary),
        p05_logprob=p05_logprob,
        min_window_logprob=min_window_logprob,
        low_conf_frac=low_conf_frac,
        parse_issues=tuple(parse_issues),
    )


def _check_horizontal_balance(
    values: Mapping[str, str | None],
    *,
    allow_blank_unexpended: bool = False,
    tolerance: Decimal = Decimal("0.00"),
) -> tuple[bool, Decimal | None]:
    if tuple(values.keys()) != APPROPRIATION_MONEY_ROLES:
        raise ValueError("Monetary values must declare exact Senate appropriation role order")
    parsed: dict[str, Decimal | None] = {}
    for role in APPROPRIATION_MONEY_ROLES:
        raw_val = values[role]
        if raw_val is None:
            parsed[role] = None
        else:
            parsed[role] = _parse_exact_two_decimal(raw_val, field_name=role)

    for role in REQUIRED_MONEY_ROLES:
        if parsed[role] is None:
            raise ValueError(f"Required Senate appropriation role {role!r} cannot be None")

    unexp = parsed["unexpended_balance"]
    if unexp is None:
        if allow_blank_unexpended:
            return True, None
        raise ValueError("unexpended_balance cannot be None without explicit GPO print-blank attestation")

    lhs = sum(
        (parsed[role] for role in REQUIRED_MONEY_ROLES if parsed[role] is not None),
        Decimal("0.00"),
    ) + (parsed["revolving_fund_receipts"] or Decimal("0.00"))
    delta = lhs - unexp
    return abs(delta) <= tolerance, delta


def verify_visual_override(
    override: Mapping[str, Any],
    *,
    source_sha256: str,
    source_page: int,
    printed_page: str,
    witness_digests: Mapping[str, str],
    primary_row_values: Mapping[str, str | None],
    max_row_ordinal: int,
    balance_tolerance: Decimal = Decimal("0.00"),
) -> dict[str, Any]:
    """Verify tamper-evident bindings and exact ``$0.00`` balance on a manual visual override."""
    if override.get("schema") != OVERRIDE_SCHEMA:
        raise ValueError(f"Visual override requires schema {OVERRIDE_SCHEMA!r}")
    if override.get("method") != "manual_visual_review":
        raise ValueError("Visual override requires method='manual_visual_review'")

    expected_src = _normalize_sha256(source_sha256, field_name="source_sha256")
    actual_src = _normalize_sha256(override.get("source_sha256"), field_name="override.source_sha256")
    if actual_src != expected_src:
        raise ValueError("Visual override is bound to a different source PDF SHA-256")
    if override.get("source_page") != source_page:
        raise ValueError("Visual override is bound to a different physical source page")
    if override.get("printed_page") != printed_page:
        raise ValueError("Visual override is bound to a different printed page label")

    row_ordinal = override.get("row_ordinal")
    if type(row_ordinal) is not int or not 0 <= row_ordinal < max_row_ordinal:
        raise ValueError(f"Visual override row_ordinal {row_ordinal!r} is outside parsed page rows")

    basis = override.get("basis")
    if not isinstance(basis, str) or not basis.strip():
        raise ValueError("Visual override requires a non-empty audit basis")

    # Verify crop image binding (tamper-evident PNG bytes check).
    crop_pin = override.get("crop_pin")
    if not isinstance(crop_pin, dict):
        raise ValueError("Visual override requires a pinned crop_pin artifact")
    verify_pin(crop_pin)
    crop_sha = _normalize_sha256(crop_pin["sha256"], field_name="override.crop_pin.sha256")

    # Verify independent review binding.
    review_sha = _normalize_sha256(
        override.get("independent_review_sha256"), field_name="override.independent_review_sha256"
    )
    if "independent_review_pin" in override and override["independent_review_pin"] is not None:
        review_pin = override["independent_review_pin"]
        if not isinstance(review_pin, dict):
            raise ValueError("override.independent_review_pin must be a pin dict")
        verify_pin(review_pin)
        if _normalize_sha256(review_pin["sha256"], field_name="independent_review_pin.sha256") != review_sha:
            raise ValueError("Visual override independent_review_sha256 differs from its pinned review file")

    # Verify evaluated witness capture bindings.
    declared_witnesses = override.get("witness_sha256s")
    if not isinstance(declared_witnesses, Mapping) or not declared_witnesses:
        raise ValueError("Visual override must bind at least one evaluated OCR witness SHA-256")
    verified_witnesses: dict[str, str] = {}
    for wlabel, wsha in declared_witnesses.items():
        if wlabel not in witness_digests:
            raise ValueError(f"Visual override names an unevaluated OCR witness {wlabel!r}")
        norm_wsha = _normalize_sha256(wsha, field_name=f"override.witness_sha256s[{wlabel!r}]")
        if norm_wsha != witness_digests[wlabel]:
            raise ValueError(f"Visual override witness digest for {wlabel!r} differs from retained OCR capture")
        verified_witnesses[str(wlabel)] = norm_wsha

    # Verify original OCR observation matches so overrides cannot silently erase OCR error history.
    original_obs = override.get("original_witness_values")
    if not isinstance(original_obs, Mapping):
        raise ValueError("Visual override must preserve original_witness_values for auditability")
    normalized_original = {role: original_obs.get(role) for role in APPROPRIATION_MONEY_ROLES}
    if set(original_obs.keys()) != set(APPROPRIATION_MONEY_ROLES) or normalized_original != dict(primary_row_values):
        raise ValueError("Visual override original_witness_values differs from the actual primary OCR row")

    # Verify resolved monetary values, blank/zero integrity, and exact horizontal balance.
    resolved_raw = override.get("resolved_values")
    if not isinstance(resolved_raw, Mapping) or set(resolved_raw.keys()) != set(APPROPRIATION_MONEY_ROLES):
        raise ValueError("Visual override resolved_values must provide exact 7 Senate appropriation roles")
    resolved_values = {role: resolved_raw[role] for role in APPROPRIATION_MONEY_ROLES}
    allow_blank_unexp = bool(override.get("gpo_print_blank", False))
    balanced, delta = _check_horizontal_balance(
        resolved_values, allow_blank_unexpended=allow_blank_unexp, tolerance=balance_tolerance
    )
    if not balanced:
        raise ValueError(f"Visual override resolved_values fails horizontal accounting balance (delta={delta})")

    raw_fields_in = override.get("raw_fields")
    if raw_fields_in is not None:
        if not isinstance(raw_fields_in, Mapping) or set(raw_fields_in.keys()) != set(APPROPRIATION_MONEY_ROLES):
            raise ValueError("Visual override raw_fields must provide exact 7 Senate appropriation roles")
        resolved_raw_fields: dict[str, str] = {}
        for role in APPROPRIATION_MONEY_ROLES:
            raw_cell = raw_fields_in[role]
            if not isinstance(raw_cell, str):
                raise ValueError(f"Visual override raw_fields[{role!r}] must be a string")
            val = resolved_values[role]
            if val is None:
                if raw_cell.strip():
                    raise ValueError(f"Visual override conflates blank value with nonblank raw_fields[{role!r}]")
                resolved_raw_fields[role] = ""
            else:
                parsed_cell = parse_money_literal(raw_cell)
                if parsed_cell.is_blank or not parsed_cell.is_valid or parsed_cell.decimal_text != val:
                    raise ValueError(
                        f"Visual override raw_fields[{role!r}]={raw_cell!r} disagrees with resolved value {val!r}"
                    )
                resolved_raw_fields[role] = raw_cell
    else:
        resolved_raw_fields = {role: _format_comma_amount(resolved_values[role]) for role in APPROPRIATION_MONEY_ROLES}

    return {
        "schema": OVERRIDE_SCHEMA,
        "method": "manual_visual_review",
        "source_sha256": expected_src,
        "source_page": source_page,
        "printed_page": printed_page,
        "row_ordinal": row_ordinal,
        "basis": basis.strip(),
        "note": str(override.get("note") or ""),
        "crop_sha256": crop_sha,
        "crop_bytes": crop_pin["bytes"],
        "independent_review_sha256": review_sha,
        "witness_sha256s": verified_witnesses,
        "original_witness_values": normalized_original,
        "resolved_values": resolved_values,
        "raw_fields": resolved_raw_fields,
        "gpo_print_blank": allow_blank_unexp,
    }


def verify_gpo_print_blank_attestation(
    attestation: Mapping[str, Any],
    *,
    source_sha256: str,
    source_page: int,
    printed_page: str,
    witness_digests: Mapping[str, str],
    witness_rows: Sequence[tuple[str, ParsedWitnessRow]],
    max_row_ordinal: int,
) -> dict[str, Any]:
    """Verify a tamper-evident visual attestation for a verbatim GPO print-blank cell."""
    if attestation.get("schema") != PRINT_BLANK_SCHEMA:
        raise ValueError(f"GPO print-blank attestation requires schema {PRINT_BLANK_SCHEMA!r}")
    if attestation.get("method") != "visual_source_print_verification":
        raise ValueError("GPO print-blank attestation requires method='visual_source_print_verification'")

    expected_src = _normalize_sha256(source_sha256, field_name="source_sha256")
    actual_src = _normalize_sha256(attestation.get("source_sha256"), field_name="attestation.source_sha256")
    if actual_src != expected_src:
        raise ValueError("GPO print-blank attestation is bound to a different source PDF SHA-256")
    if attestation.get("source_page") != source_page:
        raise ValueError("GPO print-blank attestation is bound to a different physical page")
    if attestation.get("printed_page") != printed_page:
        raise ValueError("GPO print-blank attestation is bound to a different printed page label")

    row_ordinal = attestation.get("row_ordinal")
    if type(row_ordinal) is not int or not 0 <= row_ordinal < max_row_ordinal:
        raise ValueError(f"GPO print-blank attestation row_ordinal {row_ordinal!r} is outside parsed page rows")
    if attestation.get("blank_column") != "unexpended_balance":
        raise ValueError("GPO print-blank attestation only admits blank_column='unexpended_balance'")

    image_pin = attestation.get("page_image_pin")
    if not isinstance(image_pin, dict):
        raise ValueError("GPO print-blank attestation requires a pinned page_image_pin artifact")
    verify_pin(image_pin)
    image_sha = _normalize_sha256(image_pin["sha256"], field_name="attestation.page_image_pin.sha256")

    review_sha = _normalize_sha256(
        attestation.get("independent_review_sha256"), field_name="attestation.independent_review_sha256"
    )
    if "independent_review_pin" in attestation and attestation["independent_review_pin"] is not None:
        review_pin = attestation["independent_review_pin"]
        if not isinstance(review_pin, dict):
            raise ValueError("attestation.independent_review_pin must be a pin dict")
        verify_pin(review_pin)
        if _normalize_sha256(review_pin["sha256"], field_name="independent_review_pin.sha256") != review_sha:
            raise ValueError("GPO print-blank independent_review_sha256 differs from its pinned review file")

    declared_witnesses = attestation.get("witness_sha256s")
    if not isinstance(declared_witnesses, Mapping) or not declared_witnesses:
        raise ValueError("GPO print-blank attestation must bind at least one evaluated OCR witness SHA-256")
    verified_witnesses: dict[str, str] = {}
    for wlabel, wsha in declared_witnesses.items():
        if wlabel not in witness_digests:
            raise ValueError(f"GPO print-blank attestation names an unevaluated OCR witness {wlabel!r}")
        norm_wsha = _normalize_sha256(wsha, field_name=f"attestation.witness_sha256s[{wlabel!r}]")
        if norm_wsha != witness_digests[wlabel]:
            raise ValueError(f"GPO print-blank witness digest for {wlabel!r} differs from retained OCR capture")
        verified_witnesses[str(wlabel)] = norm_wsha

    if not witness_rows:
        raise ValueError("GPO print-blank attestation has no witness rows to confirm")
    for wlabel, row in witness_rows:
        unexp_cell = row.money_cells["unexpended_balance"]
        if not unexp_cell.is_blank or row.values["unexpended_balance"] is not None:
            raise ValueError(
                f"GPO print-blank attestation refused: witness {wlabel!r} observed non-blank "
                f"unexpended_balance={unexp_cell.raw_literal!r}"
            )
        for req_role in REQUIRED_MONEY_ROLES:
            req_cell = row.money_cells[req_role]
            if req_cell.is_blank or not req_cell.is_valid or req_cell.amount is None:
                raise ValueError(f"GPO print-blank attestation refused: witness {wlabel!r} lacks valid {req_role!r}")

    return {
        "schema": PRINT_BLANK_SCHEMA,
        "method": "visual_source_print_verification",
        "source_sha256": expected_src,
        "source_page": source_page,
        "printed_page": printed_page,
        "row_ordinal": row_ordinal,
        "blank_column": "unexpended_balance",
        "page_image_sha256": image_sha,
        "page_image_bytes": image_pin["bytes"],
        "independent_review_sha256": review_sha,
        "witness_sha256s": verified_witnesses,
        "note": str(attestation.get("note") or ""),
    }


def _passes_confidence(witness: ParsedWitnessPage, thresholds: LocalOcrQaThresholds) -> bool:
    if witness.duplicate_table_detected:
        return False
    if witness.p05_logprob is None:
        return True
    return witness.p05_logprob >= thresholds.p05_logprob_quarantine


def _select_context_metadata(
    witness_rows: Sequence[tuple[ParsedWitnessPage, ParsedWitnessRow]],
    *,
    preferred_witness: ParsedWitnessPage,
    preferred_row: ParsedWitnessRow,
    thresholds: LocalOcrQaThresholds,
) -> tuple[str | None, str | None, str | None, str | None, str, dict[str, Any]]:
    """Reconcile row_kind, title, account number, and funding year across witnesses."""
    if preferred_row.row_kind == "report_total":
        return "TOTALS", None, None, "TOTALS", "report_total", {}

    # Prefer balanced high-confidence witnesses for metadata consensus.
    pool = [
        (w, r)
        for w, r in witness_rows
        if r.row_kind == "appropriation_funding_period" and _passes_confidence(w, thresholds)
    ]
    if not pool:
        pool = [(w, r) for w, r in witness_rows if r.row_kind == "appropriation_funding_period"]
    if not pool:
        return (
            preferred_row.appropriation_title,
            preferred_row.appropriation_number,
            preferred_row.funding_year_literal,
            preferred_row.label,
            preferred_row.row_kind,
            {},
        )

    def _vote(getter) -> tuple[str | None, list[str]]:
        votes: Counter[str] = Counter()
        best_score: dict[str, tuple[int, float, int]] = {}
        observed: list[str] = []
        for w, r in pool:
            val = getter(r)
            if val is None or not str(val).strip():
                continue
            sval = str(val).strip()
            observed.append(sval)
            votes[sval] += 1
            score = (
                1 if r.balanced else 0,
                w.p05_logprob if w.p05_logprob is not None else 0.0,
                1 if w.part_number == 1 else 0,
            )
            if sval not in best_score or score > best_score[sval]:
                best_score[sval] = score
        if not votes:
            return None, []
        winner = max(votes, key=lambda key: (votes[key], best_score[key]))
        distinct = sorted(set(observed))
        return winner, distinct

    title, title_vals = _vote(lambda r: r.appropriation_title)
    number, num_vals = _vote(
        lambda r: (
            r.appropriation_number
            if r.appropriation_number and _FOUR_DIGIT_ACCOUNT_RE.fullmatch(r.appropriation_number)
            else None
        )
    )
    fy, fy_vals = _vote(
        lambda r: (
            r.funding_year_literal if r.funding_year_literal and _FUNDING_RE.fullmatch(r.funding_year_literal) else None
        )
    )
    if fy is None:
        fy, fy_vals = _vote(lambda r: r.funding_year_literal)

    diffs: dict[str, Any] = {}
    if len(num_vals) > 1:
        diffs["appropriation_number"] = num_vals
    if len(fy_vals) > 1:
        diffs["funding_year_literal"] = fy_vals
    if len(title_vals) > 1:
        diffs["appropriation_title"] = title_vals

    return (
        title or preferred_row.appropriation_title,
        number or preferred_row.appropriation_number,
        fy or preferred_row.funding_year_literal,
        None,
        "appropriation_funding_period",
        diffs,
    )


def _resolve_header_period(
    witnesses: Sequence[ParsedWitnessPage],
    *,
    report_period_start: str,
    report_period_end: str,
) -> tuple[str, str, list[str]]:
    """Resolve printed summary period dates across witnesses, flagging OCR header noise."""
    observed_pairs = [
        (w.header_period_start, w.header_period_end)
        for w in witnesses
        if w.header_period_start is not None and w.header_period_end is not None
    ]
    issues: list[str] = []
    if (report_period_start, report_period_end) in observed_pairs:
        if any(pair != (report_period_start, report_period_end) for pair in observed_pairs):
            issues.append("header_period_ocr_noise_in_secondary_witness")
        return report_period_start, report_period_end, issues

    valid_pairs = [pair for pair in observed_pairs if pair[0] <= pair[1]]
    if valid_pairs:
        counts = Counter(valid_pairs)
        winner = counts.most_common(1)[0][0]
        if winner == (report_period_start, report_period_end):
            return winner[0], winner[1], issues
        # OCR digit corruption on header year (e.g., "2000" instead of "2008") should not emit bogus dates
        # when the retained report interval is explicitly verified; flag it transparently.
        issues.append("header_period_ocr_noise_fallback_to_report_period")
        return report_period_start, report_period_end, issues

    if observed_pairs:
        issues.append("header_period_ocr_noise_fallback_to_report_period")
    return report_period_start, report_period_end, issues


def reconcile_senate_summary_page(
    *,
    source: Mapping[str, Any],
    source_page: int,
    printed_page: str,
    witnesses: Sequence[Mapping[str, Any]],
    overrides: Sequence[Mapping[str, Any]] = (),
    gpo_print_blanks: Sequence[Mapping[str, Any]] = (),
    scan_class: str = "crisp_recoverable",
    thresholds: LocalOcrQaThresholds = LocalOcrQaThresholds(),
) -> dict[str, Any]:
    """Reconcile multi-witness local-OCR captures for one Senate A-section page.

    Returns a canonical ``senate-local-ocr-financial-summaries/1`` page dict
    that passes ``validate_local_ocr_senate_summary_page`` and feeds directly
    into ``build_disbursement_summaries``.
    """
    if scan_class not in ALLOWED_SCAN_CLASSES:
        raise ValueError(f"Unsupported scan_class {scan_class!r}; expected one of {sorted(ALLOWED_SCAN_CLASSES)}")
    if not witnesses:
        raise ValueError("At least one OCR witness capture is required")
    if type(source_page) is not int or source_page < 1:
        raise ValueError(f"source_page must be a positive integer, got {source_page!r}")
    physical_pages = source.get("physical_page_count") or source.get("physical_pages")
    if type(physical_pages) is not int or physical_pages < source_page:
        raise ValueError("source requires physical_page_count >= source_page")
    source_sha = _normalize_sha256(source.get("source_sha256"), field_name="source.source_sha256")
    source_byte_size = source.get("source_byte_size")
    if type(source_byte_size) is not int or source_byte_size < 1:
        raise ValueError("source requires positive integer source_byte_size")
    period_start = str(source["period_start"])
    period_end = str(source["period_end"])
    date.fromisoformat(period_start)
    date.fromisoformat(period_end)

    parsed_witnesses: list[ParsedWitnessPage] = []
    seen_labels: set[str] = set()
    for item in witnesses:
        wlabel = str(item["label"])
        if wlabel in seen_labels:
            raise ValueError(f"Duplicate OCR witness label {wlabel!r}")
        seen_labels.add(wlabel)
        if "capture_bytes" in item and item["capture_bytes"] is not None:
            raw_bytes = bytes(item["capture_bytes"])
        elif "capture_pin" in item and isinstance(item["capture_pin"], dict):
            raw_bytes = verify_pin(item["capture_pin"]).read_bytes()
        else:
            raise ValueError(f"Witness {wlabel!r} requires capture_bytes or capture_pin")
        parsed_witnesses.append(
            parse_witness_capture(
                wlabel,
                raw_bytes,
                part_number=int(item.get("part_number", 1)),
                capture_kind=str(item.get("capture_kind", "full_page")),
                balance_tolerance=thresholds.balance_tolerance,
            )
        )

    witness_digests = {w.label: w.capture_sha256 for w in parsed_witnesses}
    n_rows = max((len(w.rows) for w in parsed_witnesses), default=0)

    # Validate ALL declared overrides and GPO print-blank attestations up front (refuse unused/tampered).
    verified_overrides: dict[int, dict[str, Any]] = {}
    for raw_ov in overrides:
        ordinal = raw_ov.get("row_ordinal")
        if type(ordinal) is not int or not 0 <= ordinal < n_rows:
            raise ValueError(f"Visual override row_ordinal {ordinal!r} is outside parsed page rows (n_rows={n_rows})")
        if ordinal in verified_overrides:
            raise ValueError(f"Duplicate visual override for row_ordinal={ordinal}")
        primary_row = next((w.rows[ordinal] for w in parsed_witnesses if ordinal < len(w.rows)), None)
        assert primary_row is not None
        verified_overrides[ordinal] = verify_visual_override(
            raw_ov,
            source_sha256=source_sha,
            source_page=source_page,
            printed_page=printed_page,
            witness_digests=witness_digests,
            primary_row_values=primary_row.values,
            max_row_ordinal=n_rows,
            balance_tolerance=thresholds.balance_tolerance,
        )

    verified_print_blanks: dict[int, dict[str, Any]] = {}
    for raw_pb in gpo_print_blanks:
        ordinal = raw_pb.get("row_ordinal")
        if type(ordinal) is not int or not 0 <= ordinal < n_rows:
            raise ValueError(f"GPO print-blank row_ordinal {ordinal!r} is outside parsed page rows (n_rows={n_rows})")
        if ordinal in verified_print_blanks:
            raise ValueError(f"Duplicate GPO print-blank attestation for row_ordinal={ordinal}")
        if ordinal in verified_overrides:
            raise ValueError(f"Row {ordinal} cannot declare both a visual override and a standalone print-blank")
        wrows_at_ordinal = [(w.label, w.rows[ordinal]) for w in parsed_witnesses if ordinal < len(w.rows)]
        verified_print_blanks[ordinal] = verify_gpo_print_blank_attestation(
            raw_pb,
            source_sha256=source_sha,
            source_page=source_page,
            printed_page=printed_page,
            witness_digests=witness_digests,
            witness_rows=wrows_at_ordinal,
            max_row_ordinal=n_rows,
        )

    summary_start, summary_end, header_issues = _resolve_header_period(
        parsed_witnesses, report_period_start=period_start, report_period_end=period_end
    )

    page_issues: list[str] = list(header_issues)
    for w in parsed_witnesses:
        if w.duplicate_table_detected and "duplicate_table_witness_excluded" not in page_issues:
            page_issues.append("duplicate_table_witness_excluded")
        if w.detached_monetary_lines and "detached_monetary_overflow_in_witness" not in page_issues:
            page_issues.append("detached_monetary_overflow_in_witness")

    # Reconcile every row across all witnesses.
    reconciled_records: list[dict[str, Any]] = []
    quarantined_rows: list[dict[str, Any]] = []
    row_outcomes: list[dict[str, Any]] = []
    status_counts: Counter[str] = Counter()
    last_emitted_row_index = -1

    def _canonical_row_index(primary_row: ParsedWitnessRow) -> int:
        nonlocal last_emitted_row_index
        candidate = primary_row.row_index
        if candidate <= last_emitted_row_index:
            candidate = last_emitted_row_index + 1
        last_emitted_row_index = candidate
        return candidate

    for ordinal in range(n_rows):
        available = [(w, w.rows[ordinal]) for w in parsed_witnesses if ordinal < len(w.rows)]
        primary_w, primary_r = available[0]
        witness_row_indices = {w.label: r.row_index for w, r in available}

        if ordinal in verified_overrides:
            ov = verified_overrides[ordinal]
            title, number, fy, label_out, row_kind, meta_diffs = _select_context_metadata(
                available, preferred_witness=primary_w, preferred_row=primary_r, thresholds=thresholds
            )
            row_issues = ["reviewed_visual_override"]
            if ov["gpo_print_blank"]:
                row_issues.append("gpo_print_blank")
            if meta_diffs:
                row_issues.append("witness_metadata_disagreement_resolved")
            rec_status = "visually_verified_override"
            status_counts[rec_status] += 1
            canonical_row = _canonical_row_index(primary_r)
            record = {
                "table": 0,
                "row": canonical_row,
                "grid_kind": "appropriation_summary",
                "row_kind": row_kind,
                "appropriation_title": title,
                "appropriation_number": number,
                "funding_year_literal": fy,
                "label": label_out,
                "period_start": summary_start,
                "period_end": summary_end,
                "values": dict(ov["resolved_values"]),
                "raw_fields": dict(ov["raw_fields"]),
                "source_origin": {
                    "method": READING_METHOD,
                    "reconciliation_status": rec_status,
                    "row_ordinal": ordinal,
                    "table": 0,
                    "row": canonical_row,
                    "witness_row_indices": witness_row_indices,
                    "selected_witnesses": list(ov["witness_sha256s"].keys()),
                    "witness_raw_fields": {w.label: dict(r.raw_fields) for w, r in available},
                    "witness_values": {w.label: dict(r.values) for w, r in available},
                    "visual_override": ov,
                    "metadata_disagreement": meta_diffs or None,
                    "box": None,
                },
                "issues": row_issues,
            }
            reconciled_records.append(record)
            row_outcomes.append(
                {
                    "row_ordinal": ordinal,
                    "status": rec_status,
                    "appropriation_number": number,
                    "funding_year_literal": fy,
                    "balanced": True,
                }
            )
            continue

        # Collect balanced witnesses.
        balanced_candidates = [(w, r) for w, r in available if r.balanced]
        if balanced_candidates:
            by_vt: dict[tuple[tuple[str, str | None], ...], list[tuple[ParsedWitnessPage, ParsedWitnessRow]]] = {}
            for w, r in balanced_candidates:
                by_vt.setdefault(r.value_tuple(), []).append((w, r))

            chosen_vt: tuple[tuple[str, str | None], ...] | None = None
            row_issues = []
            disagreement_detail: dict[str, Any] | None = None

            if len(by_vt) == 1:
                chosen_vt = next(iter(by_vt))
                winners = by_vt[chosen_vt]
                parts = {w.part_number for w, _ in winners}
                kinds = {w.capture_kind for w, _ in winners}
                if parts == {1, 2}:
                    rec_status = "dual_witness_exact"
                elif kinds == {"tight_crop"}:
                    rec_status = "tight_crop_balanced"
                else:
                    rec_status = "single_witness_balanced"
            else:
                # Multiple distinct balanced value tuples (e.g., zero-activity double digit misread on a noisy witness).
                disagreement_detail = {
                    w.label: {"p05_logprob": w.p05_logprob, "values": dict(r.values)} for w, r in balanced_candidates
                }
                high_conf = [(w, r) for w, r in balanced_candidates if _passes_confidence(w, thresholds)]
                hc_by_vt: dict[
                    tuple[tuple[str, str | None], ...], list[tuple[ParsedWitnessPage, ParsedWitnessRow]]
                ] = {}
                for w, r in high_conf:
                    hc_by_vt.setdefault(r.value_tuple(), []).append((w, r))

                if len(hc_by_vt) == 1:
                    chosen_vt = next(iter(hc_by_vt))
                    rec_status = "high_confidence_consensus"
                    row_issues.append("low_confidence_witness_overruled")
                else:
                    pool_map = hc_by_vt if hc_by_vt else by_vt
                    ranked = sorted(
                        pool_map.items(),
                        key=lambda kv: (
                            len(kv[1]),
                            max((w.p05_logprob if w.p05_logprob is not None else -1.0) for w, _ in kv[1]),
                            sum(1 for w, _ in kv[1] if w.capture_kind == "full_page"),
                            1 if any(w.part_number == 1 for w, _ in kv[1]) else 0,
                        ),
                        reverse=True,
                    )
                    top_votes = len(ranked[0][1])
                    second_votes = len(ranked[1][1]) if len(ranked) > 1 else 0
                    if top_votes > second_votes:
                        chosen_vt = ranked[0][0]
                        rec_status = "majority_consensus"
                        row_issues.append("balanced_witness_majority_selected")
                    elif thresholds.strict_conflict_quarantine:
                        rec_status = "quarantined_witness_conflict"
                        chosen_vt = None
                    else:
                        chosen_vt = ranked[0][0]
                        rec_status = "confidence_tiebreak_consensus"
                        row_issues.append("balanced_witness_conflict_resolved")

            if chosen_vt is not None:
                winners = by_vt[chosen_vt]
                # Prefer highest-confidence full-page Part 1 witness for verbatim raw_fields formatting.
                winners_sorted = sorted(
                    winners,
                    key=lambda wr: (
                        wr[0].p05_logprob if wr[0].p05_logprob is not None else -1.0,
                        1 if wr[0].capture_kind == "full_page" else 0,
                        1 if wr[0].part_number == 1 else 0,
                    ),
                    reverse=True,
                )
                best_w, best_r = winners_sorted[0]
                title, number, fy, label_out, row_kind, meta_diffs = _select_context_metadata(
                    available, preferred_witness=best_w, preferred_row=best_r, thresholds=thresholds
                )
                if best_r.col7_shifted:
                    row_issues.append("col7_shifted_unexpended_balance_normalized")
                if meta_diffs:
                    row_issues.append("witness_metadata_disagreement_resolved")

                status_counts[rec_status] += 1
                canonical_row = _canonical_row_index(primary_r)
                record = {
                    "table": 0,
                    "row": canonical_row,
                    "grid_kind": "appropriation_summary",
                    "row_kind": row_kind,
                    "appropriation_title": title,
                    "appropriation_number": number,
                    "funding_year_literal": fy,
                    "label": label_out,
                    "period_start": summary_start,
                    "period_end": summary_end,
                    "values": dict(best_r.values),
                    "raw_fields": dict(best_r.raw_fields),
                    "source_origin": {
                        "method": READING_METHOD,
                        "reconciliation_status": rec_status,
                        "row_ordinal": ordinal,
                        "table": 0,
                        "row": canonical_row,
                        "witness_row_indices": witness_row_indices,
                        "primary_witness": best_w.label,
                        "selected_witnesses": [w.label for w, _ in winners_sorted],
                        "normalizations": [dict(item) for item in best_r.normalizations],
                        "witness_disagreement": disagreement_detail,
                        "metadata_disagreement": meta_diffs or None,
                        "box": None,
                    },
                    "issues": row_issues,
                }
                reconciled_records.append(record)
                row_outcomes.append(
                    {
                        "row_ordinal": ordinal,
                        "status": rec_status,
                        "appropriation_number": number,
                        "funding_year_literal": fy,
                        "balanced": True,
                    }
                )
                continue

            # Strict conflict quarantine path.
            status_counts["quarantined_witness_conflict"] += 1
            quarantined_rows.append(
                {
                    "row_ordinal": ordinal,
                    "status": "quarantined_witness_conflict",
                    "reason": "Tied high-confidence balanced witnesses disagree without visually verified override",
                    "witnesses": disagreement_detail,
                }
            )
            row_outcomes.append(
                {
                    "row_ordinal": ordinal,
                    "status": "quarantined_witness_conflict",
                    "appropriation_number": primary_r.appropriation_number,
                    "funding_year_literal": primary_r.funding_year_literal,
                    "balanced": False,
                }
            )
            continue

        # Check verified GPO print-blank attestation.
        if ordinal in verified_print_blanks:
            pb = verified_print_blanks[ordinal]
            # Pick highest-confidence witness for the 5-6 non-blank columns, flagging any disagreement.
            ranked_w = sorted(
                available,
                key=lambda wr: (
                    wr[0].p05_logprob if wr[0].p05_logprob is not None else -1.0,
                    1 if wr[0].capture_kind == "full_page" else 0,
                    1 if wr[0].part_number == 1 else 0,
                ),
                reverse=True,
            )
            best_w, best_r = ranked_w[0]
            distinct_nonblank = {r.value_tuple() for _, r in available}
            row_issues = ["gpo_print_blank"]
            disagreement_detail = None
            if len(distinct_nonblank) > 1:
                row_issues.append("gpo_print_blank_witness_disagreement")
                disagreement_detail = {
                    w.label: {"p05_logprob": w.p05_logprob, "values": dict(r.values)} for w, r in available
                }
            title, number, fy, label_out, row_kind, meta_diffs = _select_context_metadata(
                available, preferred_witness=best_w, preferred_row=best_r, thresholds=thresholds
            )
            if meta_diffs:
                row_issues.append("witness_metadata_disagreement_resolved")

            rec_status = "gpo_print_blank"
            status_counts[rec_status] += 1
            canonical_row = _canonical_row_index(primary_r)
            record = {
                "table": 0,
                "row": canonical_row,
                "grid_kind": "appropriation_summary",
                "row_kind": row_kind,
                "appropriation_title": title,
                "appropriation_number": number,
                "funding_year_literal": fy,
                "label": label_out,
                "period_start": summary_start,
                "period_end": summary_end,
                "values": {**best_r.values, "unexpended_balance": None},
                "raw_fields": {**best_r.raw_fields, "unexpended_balance": ""},
                "source_origin": {
                    "method": READING_METHOD,
                    "reconciliation_status": rec_status,
                    "row_ordinal": ordinal,
                    "table": 0,
                    "row": canonical_row,
                    "witness_row_indices": witness_row_indices,
                    "primary_witness": best_w.label,
                    "selected_witnesses": [w.label for w, _ in available],
                    "gpo_print_blank_attestation": pb,
                    "witness_disagreement": disagreement_detail,
                    "metadata_disagreement": meta_diffs or None,
                    "box": None,
                },
                "issues": row_issues,
            }
            reconciled_records.append(record)
            row_outcomes.append(
                {
                    "row_ordinal": ordinal,
                    "status": rec_status,
                    "appropriation_number": number,
                    "funding_year_literal": fy,
                    "balanced": False,
                }
            )
            continue

        # Unbalanced row with no override or verified print-blank -> honest quarantine!
        all_blank_unexp = all(r.money_cells["unexpended_balance"].is_blank for _, r in available)
        if all_blank_unexp and scan_class == "crisp_recoverable":
            q_status = "quarantined_unverified_blank"
            q_reason = (
                "All witnesses observed blank unexpended_balance without a tamper-evident GPO print-blank attestation"
            )
        elif scan_class == "source_overinked_1bit_jbig2":
            q_status = "quarantined_jbig2"
            q_reason = "Over-inked 1-bit JBIG2 scan row failed horizontal balance across all OCR witnesses"
        else:
            q_status = "quarantined_imbalanced"
            q_reason = "Row failed horizontal accounting balance across all OCR witnesses without verified override"

        status_counts[q_status] += 1
        quarantined_rows.append(
            {
                "row_ordinal": ordinal,
                "status": q_status,
                "reason": q_reason,
                "appropriation_title": primary_r.appropriation_title,
                "appropriation_number": primary_r.appropriation_number,
                "funding_year_literal": primary_r.funding_year_literal,
                "witnesses": {
                    w.label: {
                        "values": dict(r.values),
                        "raw_fields": dict(r.raw_fields),
                        "balance_delta": _fmt_decimal(r.balance_delta) if r.balance_delta is not None else None,
                        "issues": list(r.issues),
                    }
                    for w, r in available
                },
            }
        )
        row_outcomes.append(
            {
                "row_ordinal": ordinal,
                "status": q_status,
                "appropriation_number": primary_r.appropriation_number,
                "funding_year_literal": primary_r.funding_year_literal,
                "balanced": False,
            }
        )

    # Determine honest page-level disposition.
    any_high_conf_witness = any(_passes_confidence(w, thresholds) for w in parsed_witnesses)
    has_reviewed_adjustments = bool(verified_overrides or verified_print_blanks)

    if n_rows == 0:
        page_status = "ocr_quarantined_illegible_source"
        page_issues.extend(["ocr_quarantined_illegible_source", "zero_parsed_tables_or_rows"])
        if not any_high_conf_witness:
            page_issues.append("ocr_low_confidence")
        emitted_records: list[dict[str, Any]] = []
        retained_quarantined_rows = quarantined_rows
        retained_candidate_rows: list[dict[str, Any]] = []
    elif scan_class == "source_overinked_1bit_jbig2" and (
        quarantined_rows or not any_high_conf_witness or status_counts["dual_witness_exact"] == 0
    ):
        page_status = "ocr_quarantined_jbig2"
        page_issues.append("ocr_quarantined_jbig2")
        if quarantined_rows:
            page_issues.append("horizontal_balance_failed")
        if not any_high_conf_witness:
            page_issues.append("ocr_low_confidence")
        # Never leak partial-period or degraded JBIG2 rows into typed value tables.
        emitted_records = []
        retained_quarantined_rows = quarantined_rows
        retained_candidate_rows = reconciled_records
    elif quarantined_rows:
        page_status = "ocr_quarantined_imbalanced"
        page_issues.append("ocr_quarantined_imbalanced")
        if any(row["status"] == "quarantined_unverified_blank" for row in quarantined_rows):
            page_issues.append("unverified_blank_unexpended_balance")
        if any(row["status"] == "quarantined_witness_conflict" for row in quarantined_rows):
            page_issues.append("balanced_witness_conflict")
        else:
            page_issues.append("horizontal_balance_failed")
        emitted_records = []
        retained_quarantined_rows = quarantined_rows
        retained_candidate_rows = reconciled_records
    else:
        page_status = (
            "summary_read_from_local_ocr_with_reviewed_overrides"
            if has_reviewed_adjustments
            else "summary_read_from_local_ocr"
        )
        if verified_print_blanks:
            page_issues.append("gpo_print_blank")
        if verified_overrides:
            page_issues.append("reviewed_visual_override_applied")
        emitted_records = reconciled_records
        retained_quarantined_rows = []
        retained_candidate_rows = []

    page_issues = list(dict.fromkeys(page_issues))

    # Build canonical grids metadata (aligned with senate_disbursement_summaries.py shape).
    primary_headers = next((w.headers for w in parsed_witnesses if w.headers), ())
    grids = (
        [
            {
                "table": 0,
                "grid_kind": "appropriation_summary",
                "period_start": summary_start,
                "period_end": summary_end,
                "coordinate_basis": "local fast-ocr HTML/GFM table row order; cross-witness reconciled",
                "headers": {
                    role: {"label": primary_headers[idx] if idx < len(primary_headers) else label_txt, "column": idx}
                    for idx, (role, label_txt) in enumerate(
                        zip(
                            ("appropriation_title", "appropriation_number", *APPROPRIATION_MONEY_ROLES),
                            APPROPRIATION_COLUMN_LABELS,
                            strict=True,
                        )
                    )
                },
            }
        ]
        if emitted_records
        else []
    )

    ocr_reconciliation = {
        "schema": "senate-local-ocr-page-reconciliation/1",
        "scan_class": scan_class,
        "thresholds": thresholds.to_dict(),
        "parsed_row_count": n_rows,
        "emitted_record_count": len(emitted_records),
        "auto_balanced_row_count": sum(
            status_counts[k]
            for k in (
                "dual_witness_exact",
                "single_witness_balanced",
                "tight_crop_balanced",
                "high_confidence_consensus",
                "majority_consensus",
                "confidence_tiebreak_consensus",
            )
        ),
        "dual_witness_exact_row_count": status_counts["dual_witness_exact"],
        "gpo_print_blank_row_count": status_counts["gpo_print_blank"],
        "reviewed_override_row_count": status_counts["visually_verified_override"],
        "quarantined_row_count": len(retained_quarantined_rows),
        "status_counts": dict(sorted(status_counts.items())),
        "witnesses": [
            {
                "label": w.label,
                "part_number": w.part_number,
                "capture_kind": w.capture_kind,
                "capture_sha256": w.capture_sha256,
                "capture_bytes": w.capture_bytes,
                "table_count": w.table_count,
                "parsed_rows": len(w.rows),
                "balanced_rows": sum(1 for r in w.rows if r.balanced),
                "duplicate_table_detected": w.duplicate_table_detected,
                "detached_monetary_line_count": len(w.detached_monetary_lines),
                "p05_logprob": w.p05_logprob,
                "min_window_logprob": w.min_window_logprob,
                "low_conf_frac": w.low_conf_frac,
                "heading_unit": w.heading_unit,
                "header_period_start": w.header_period_start,
                "header_period_end": w.header_period_end,
                "parse_issues": list(w.parse_issues),
            }
            for w in parsed_witnesses
        ],
        "row_outcomes": row_outcomes,
        "verified_overrides": [verified_overrides[k] for k in sorted(verified_overrides)],
        "verified_gpo_print_blanks": [verified_print_blanks[k] for k in sorted(verified_print_blanks)],
        "quarantined_candidate_balanced_rows": len(retained_candidate_rows),
    }

    reconciliation_digest = _sha256_bytes(
        _canonical_json_bytes(
            {
                "source_sha256": source_sha,
                "source_page": source_page,
                "printed_page": printed_page,
                "status": page_status,
                "records": emitted_records,
                "quarantined_rows": retained_quarantined_rows,
                "ocr_reconciliation": ocr_reconciliation,
            }
        )
    )

    return {
        "rule": RULE,
        "reading_method": READING_METHOD,
        "source_sha256": source_sha,
        "source_byte_size": source_byte_size,
        "page": source_page,
        "source_page": source_page,
        "physical_pages": physical_pages,
        "printed_page": printed_page,
        "context": {},
        "context_basis": None,
        "context_origin": None,
        "grids": grids,
        "records": emitted_records,
        "quarantined_rows": retained_quarantined_rows,
        "issues": page_issues,
        "unrecognized_tables": [],
        "status": page_status,
        "ocr_reconciliation": ocr_reconciliation,
        "reconciliation_sha256": reconciliation_digest,
    }


def validate_local_ocr_senate_summary_page(page: Mapping[str, Any]) -> None:
    """Independently verify accounting, blank/zero, quarantine, and digest invariants."""
    if page.get("rule") != RULE or page.get("reading_method") != READING_METHOD:
        raise ValueError("Unsupported local-OCR Senate summary rule or reading_method")
    status = page.get("status")
    if status not in ALLOWED_PAGE_STATUSES:
        raise ValueError(f"Unsupported local-OCR Senate summary page_status: {status!r}")

    required_keys = {
        "rule",
        "reading_method",
        "source_sha256",
        "source_byte_size",
        "page",
        "source_page",
        "physical_pages",
        "printed_page",
        "context",
        "context_basis",
        "context_origin",
        "grids",
        "records",
        "quarantined_rows",
        "issues",
        "unrecognized_tables",
        "status",
        "ocr_reconciliation",
        "reconciliation_sha256",
    }
    if set(page.keys()) != required_keys:
        raise ValueError("Local-OCR Senate summary page has unexpected or missing top-level fields")

    if page["page"] != page["source_page"] or type(page["source_page"]) is not int or page["source_page"] < 1:
        raise ValueError("Local-OCR Senate summary page number is invalid")
    if type(page["physical_pages"]) is not int or page["physical_pages"] < page["source_page"]:
        raise ValueError("Local-OCR Senate summary physical_pages is invalid")

    expected_digest = _sha256_bytes(
        _canonical_json_bytes(
            {
                "source_sha256": page["source_sha256"],
                "source_page": page["source_page"],
                "printed_page": page["printed_page"],
                "status": page["status"],
                "records": page["records"],
                "quarantined_rows": page["quarantined_rows"],
                "ocr_reconciliation": page["ocr_reconciliation"],
            }
        )
    )
    if page["reconciliation_sha256"] != expected_digest:
        raise ValueError("Local-OCR Senate summary page digest differs from its reconciled content")

    records = page["records"]
    if status in QUARANTINED_PAGE_STATUSES:
        if records:
            raise ValueError("Quarantined local-OCR Senate summary page must not emit financial records")
        return

    if not records:
        raise ValueError("Qualified local-OCR Senate summary page must contain at least one financial record")

    reconciliation = page["ocr_reconciliation"]
    attested_blank_ordinals = {item["row_ordinal"] for item in reconciliation.get("verified_gpo_print_blanks", [])} | {
        item["row_ordinal"] for item in reconciliation.get("verified_overrides", []) if item.get("gpo_print_blank")
    }

    seen_rows: list[int] = []
    for rec in records:
        if rec.get("grid_kind") != "appropriation_summary":
            raise ValueError("Local-OCR Senate summary record requires grid_kind='appropriation_summary'")
        if rec.get("row_kind") not in {"appropriation_funding_period", "report_total"}:
            raise ValueError(f"Unsupported Senate summary row_kind: {rec.get('row_kind')!r}")
        row_idx = rec.get("row")
        if type(row_idx) is not int or row_idx < 0:
            raise ValueError("Local-OCR Senate summary record requires non-negative integer row index")
        seen_rows.append(row_idx)

        values = rec.get("values")
        raw_fields = rec.get("raw_fields")
        if not isinstance(values, dict) or tuple(values.keys()) != APPROPRIATION_MONEY_ROLES:
            raise ValueError("Local-OCR Senate summary record values must match exact 7-column order")
        if not isinstance(raw_fields, dict) or tuple(raw_fields.keys()) != APPROPRIATION_MONEY_ROLES:
            raise ValueError("Local-OCR Senate summary record raw_fields must match exact 7-column order")

        # Strict blank-vs-zero integrity check on every cell.
        for role in APPROPRIATION_MONEY_ROLES:
            val = values[role]
            raw = raw_fields[role]
            if not isinstance(raw, str):
                raise ValueError(f"Record raw_fields[{role!r}] must be a string")
            if val is None:
                if raw.strip():
                    raise ValueError(f"Record conflates null value with nonblank raw literal {raw!r} on {role!r}")
            else:
                parsed_val = _parse_exact_two_decimal(val, field_name=f"values[{role!r}]")
                parsed_raw = parse_money_literal(raw)
                if parsed_raw.is_blank or not parsed_raw.is_valid or parsed_raw.amount != parsed_val:
                    raise ValueError(
                        f"Record conflates blank/corrupted raw literal {raw!r} with decimal value {val!r} on {role!r}"
                    )

        origin = rec.get("source_origin") or {}
        row_ordinal = origin.get("row_ordinal")
        is_print_blank = "gpo_print_blank" in rec.get("issues", [])
        if is_print_blank and row_ordinal not in attested_blank_ordinals:
            raise ValueError("Record claims gpo_print_blank without a verified GPO print-blank attestation")

        balanced, delta = _check_horizontal_balance(
            values, allow_blank_unexpended=is_print_blank, tolerance=Decimal("0.00")
        )
        if not balanced:
            raise ValueError(f"Local-OCR Senate summary record fails horizontal balance (delta={delta})")

    if seen_rows != sorted(set(seen_rows)):
        raise ValueError("Local-OCR Senate summary repeats or reorders source rows")


def read_retained_local_ocr_senate_summary(item: Mapping[str, Any]) -> dict[str, Any]:
    """Replay a pinned local-OCR Senate summary observation inside ``disbursement_page_profiles``."""
    qualification = json.loads(verify_pin(item["qualification"]).read_text(encoding="utf-8"))
    if qualification.get("schema") != QUALIFICATION_SCHEMA:
        raise ValueError(f"Local-OCR Senate summary requires qualification schema {QUALIFICATION_SCHEMA!r}")
    if not qualification.get("review_evidence"):
        raise ValueError("Local-OCR Senate summary qualification omits review_evidence")
    for review_pin in qualification["review_evidence"]:
        verify_pin(review_pin)

    witness_entries = item.get("local_ocr_witnesses")
    if not isinstance(witness_entries, list) or not witness_entries:
        raise ValueError("Local-OCR Senate summary observation requires non-empty local_ocr_witnesses")

    witnesses_payload: list[dict[str, Any]] = []
    declared_witness_pins = qualification.get("witnesses", {})
    if len(declared_witness_pins) != len(witness_entries):
        raise ValueError("Local-OCR Senate summary witness membership differs from qualification")
    for w_entry in witness_entries:
        w_label = w_entry["label"]
        w_pin = w_entry["capture"]
        verify_pin(w_pin)
        expected_pin = declared_witness_pins.get(w_label)
        if expected_pin != {k: w_pin[k] for k in ("sha256", "bytes")}:
            raise ValueError(f"Local-OCR witness {w_label!r} differs from qualified digest")
        if "image" in w_entry and w_entry["image"] is not None:
            verify_pin(w_entry["image"])
        witnesses_payload.append(
            {
                "label": w_label,
                "part_number": w_entry.get("part_number", 1),
                "capture_kind": w_entry.get("capture_kind", "full_page"),
                "capture_pin": w_pin,
            }
        )

    thresholds_cfg = qualification.get("thresholds") or {}
    thresholds = LocalOcrQaThresholds(
        p05_logprob_quarantine=float(thresholds_cfg.get("p05_logprob_quarantine", -0.003)),
        balance_tolerance=Decimal(str(thresholds_cfg.get("balance_tolerance", "0.00"))),
        strict_conflict_quarantine=bool(thresholds_cfg.get("strict_conflict_quarantine", False)),
    )

    page = reconcile_senate_summary_page(
        source={
            "source_sha256": qualification["source_sha256"],
            "source_byte_size": qualification["source_byte_size"],
            "physical_page_count": qualification["physical_pages"],
            "period_start": qualification["report_period_start"],
            "period_end": qualification["report_period_end"],
        },
        source_page=qualification["page"],
        printed_page=qualification["printed_page"],
        witnesses=witnesses_payload,
        overrides=qualification.get("visual_overrides", ()),
        gpo_print_blanks=qualification.get("gpo_print_blanks", ()),
        scan_class=qualification.get("scan_class", "crisp_recoverable"),
        thresholds=thresholds,
    )
    validate_local_ocr_senate_summary_page(page)

    # Verify exact coverage counts and status match the independent qualification receipt.
    actual_counts = {
        "records": len(page["records"]),
        "amounts": sum(val is not None for row in page["records"] for val in row["values"].values()),
        "blanks": sum(val is None for row in page["records"] for val in row["values"].values()),
        "quarantined_rows": len(page["quarantined_rows"]),
        "gpo_print_blank_rows": page["ocr_reconciliation"]["gpo_print_blank_row_count"],
        "reviewed_override_rows": page["ocr_reconciliation"]["reviewed_override_row_count"],
    }
    if actual_counts != qualification.get("counts"):
        raise ValueError(
            f"Local-OCR Senate summary coverage {actual_counts} differs from qualified counts {qualification.get('counts')}"
        )
    if page["status"] != qualification.get("expected_page_status"):
        raise ValueError(
            f"Local-OCR Senate summary page_status {page['status']!r} differs from "
            f"qualified {qualification.get('expected_page_status')!r}"
        )
    return page


def check_period_vertical_totals(pages: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Verify vertical column sums across all period detail rows against ``TOTALS``."""
    sums: dict[str, Decimal] = {role: Decimal("0.00") for role in APPROPRIATION_MONEY_ROLES}
    detail_rows = 0
    total_rows: list[Mapping[str, Any]] = []
    for page in pages:
        for row in page.get("records", ()):
            if row.get("row_kind") == "report_total":
                total_rows.append(row)
            elif row.get("row_kind") == "appropriation_funding_period":
                detail_rows += 1
                for role in APPROPRIATION_MONEY_ROLES:
                    val = row["values"].get(role)
                    if val is not None:
                        sums[role] += Decimal(val)

    if len(total_rows) != 1:
        return {
            "detail_row_count": detail_rows,
            "total_row_count": len(total_rows),
            "status": "missing_total_row" if not total_rows else "multiple_total_rows",
            "all_nonblank_columns_exact": False,
            "columns": {
                role: {"computed_sum": _fmt_decimal(sums[role]), "stated_total": None, "delta": None}
                for role in APPROPRIATION_MONEY_ROLES
            },
        }

    total_row = total_rows[0]
    columns: dict[str, dict[str, Any]] = {}
    all_exact = True
    for role in APPROPRIATION_MONEY_ROLES:
        stated_str = total_row["values"].get(role)
        if stated_str is None:
            columns[role] = {
                "computed_sum": _fmt_decimal(sums[role]),
                "stated_total": None,
                "delta": None,
                "status": "gpo_print_blank_total"
                if "gpo_print_blank" in total_row.get("issues", [])
                else "blank_total",
            }
        else:
            stated = Decimal(stated_str)
            delta = sums[role] - stated
            exact = delta == Decimal("0.00")
            if not exact:
                all_exact = False
            columns[role] = {
                "computed_sum": _fmt_decimal(sums[role]),
                "stated_total": _fmt_decimal(stated),
                "delta": _fmt_decimal(delta),
                "status": "exact_zero" if exact else "mismatch",
            }

    return {
        "detail_row_count": detail_rows,
        "total_row_count": 1,
        "status": "exact_zero" if all_exact else "vertical_mismatch_detected",
        "all_nonblank_columns_exact": all_exact,
        "columns": columns,
    }


def build_externally_blocked_period_record(
    *,
    document_number: str,
    period_start: str,
    period_end: str,
    tracking_ticket: str,
    reason: str,
) -> dict[str, Any]:
    """Construct a validated explicit externally-blocked period declaration."""
    start = date.fromisoformat(period_start)
    end = date.fromisoformat(period_end)
    if start >= end:
        raise ValueError("Externally blocked period requires period_start < period_end")
    if not document_number.strip() or not tracking_ticket.strip() or not reason.strip():
        raise ValueError("Externally blocked period requires document_number, tracking_ticket, and reason")
    return {
        "schema": EXTERNALLY_BLOCKED_SCHEMA,
        "status": "externally_blocked",
        "document_number": document_number.strip(),
        "period_start": start.isoformat(),
        "period_end": end.isoformat(),
        "tracking_ticket": tracking_ticket.strip(),
        "reason": reason.strip(),
    }


def build_local_pre2011_senate_summary_proof(
    *,
    run_dir: Path,
    archive_root: Path,
    output_dir: Path,
    source_urls: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Run an end-to-end local Parquet + DuckDB readback proof from a 68-page fast-ocr run dir.

    Writes strictly to ``output_dir`` (no R2 publication, no archive mutation, no GPU calls).
    """
    import duckdb
    import pymupdf

    from spicy_regs.generations import verify_generation
    from spicy_regs.pipelines.congressional_disbursement_pages import read_pages
    from spicy_regs.pipelines.congressional_disbursement_tables import build
    from spicy_regs.schemas.disbursement_summaries import family_tables
    from spicy_regs.source_evidence import verify_evidence

    run_dir = Path(run_dir).resolve()
    archive_root = Path(archive_root).resolve()
    output_dir = Path(output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    render_manifest = json.loads((run_dir / "render_manifest.json").read_text(encoding="utf-8"))
    receipt_path = run_dir / "senate_pre2011_summaries_68pg_final_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt_pin = pin(receipt_path)

    full_dir = run_dir / "ocr_pages"
    crop_dir = run_dir / "ocr_pages_tight_crop"

    # Index audited visual overrides and GPO print-blank proofs by (document_number, printed_label, row_ordinal).
    overrides_by_page: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for entry in receipt.get("audited_crisp_resolutions", ()):
        overrides_by_page.setdefault((entry["document_number"], entry["printed_label"]), []).append(entry)

    blanks_by_page: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for entry in receipt.get("gpo_source_print_blank_cells", ()):
        blanks_by_page.setdefault((entry["document_number"], entry["printed_label"]), []).append(entry)

    # Group render_manifest entries by period/document/printed_label -> {part_number: entry}.
    by_period_page: dict[tuple[str, str, str, str], dict[int, dict[str, Any]]] = {}
    for entry in render_manifest:
        key = (entry["period_start"], entry["period_end"], entry["document_number"], entry["printed_label"])
        by_period_page.setdefault(key, {})[int(entry["part_number"])] = entry

    scan_class_by_doc = {item["document_number"]: item["scan_class"] for item in receipt.get("by_period", ())}

    # Group canonical Part I pages by source_id.
    pages_by_source: dict[str, list[tuple[tuple[str, str, str, str], dict[int, dict[str, Any]]]]] = {}
    for key in sorted(by_period_page):
        parts = by_period_page[key]
        part1 = parts[1]
        pages_by_source.setdefault(part1["source_id"], []).append((key, parts))

    qual_dir = output_dir / "qualifications"
    qual_dir.mkdir(parents=True, exist_ok=True)

    selection_files: list[dict[str, Any]] = []
    period_vertical_checks: dict[str, dict[str, Any]] = {}
    reconciled_by_doc: dict[str, list[dict[str, Any]]] = {}

    for source_id in sorted(pages_by_source):
        items = sorted(pages_by_source[source_id], key=lambda pair: int(pair[1][1]["physical_page"]))
        first_p1 = items[0][1][1]
        docno = first_p1["document_number"]
        period_start = first_p1["period_start"]
        period_end = first_p1["period_end"]
        raw_sha = _normalize_sha256(first_p1["sha256"])
        raw_path = (
            archive_root / "objects" / "sha256" / raw_sha.removeprefix("sha256:")[:2] / raw_sha.removeprefix("sha256:")
        )
        if not raw_path.is_file():
            raise FileNotFoundError(f"Retained Part I PDF missing in raw archive: {raw_path}")
        raw_bytes_size = raw_path.stat().st_size
        with pymupdf.open(raw_path) as pdf_doc:
            physical_page_count = pdf_doc.page_count

        scan_class = scan_class_by_doc.get(docno, "crisp_recoverable")
        url_map = {**RETAINED_PRE2011_SENATE_PART1_URLS, **(dict(source_urls) if source_urls else {})}
        if source_id not in url_map:
            raise ValueError(f"Missing exact retained publisher URL for source_id={source_id!r}; pass source_urls")
        url = url_map[source_id]

        structured_observations: list[dict[str, Any]] = []
        reading_pages: list[int] = []

        for (_, _, _, printed_label), parts in items:
            p1 = parts[1]
            p2 = parts.get(2)
            phys_page = int(p1["physical_page"])
            reading_pages.append(phys_page)

            witness_specs: list[dict[str, Any]] = []
            witness_for_reconcile: list[dict[str, Any]] = []
            witness_pin_summary: dict[str, dict[str, Any]] = {}
            witness_digests: dict[str, str] = {}

            candidates: list[tuple[str, int, str, Path, Path | None]] = [
                ("P1_full", 1, "full_page", full_dir / f"{p1['page_id']}.json", Path(p1["png_path"])),
            ]
            if p2 is not None:
                candidates.append(("P2_full", 2, "full_page", full_dir / f"{p2['page_id']}.json", Path(p2["png_path"])))
            p1_crop_json = crop_dir / f"{p1['page_id']}.json"
            if p1_crop_json.exists():
                p1_crop_meta = json.loads(p1_crop_json.read_text(encoding="utf-8"))
                candidates.append(("P1_tight", 1, "tight_crop", p1_crop_json, Path(p1_crop_meta["tight_crop_png"])))
            if p2 is not None:
                p2_crop_json = crop_dir / f"{p2['page_id']}.json"
                if p2_crop_json.exists():
                    p2_crop_meta = json.loads(p2_crop_json.read_text(encoding="utf-8"))
                    candidates.append(("P2_tight", 2, "tight_crop", p2_crop_json, Path(p2_crop_meta["tight_crop_png"])))

            for wlabel, pnum, ckind, json_path, img_path in candidates:
                w_pin = pin(json_path)
                img_pin = pin(img_path) if img_path is not None and img_path.is_file() else None
                witness_specs.append(
                    {
                        "label": wlabel,
                        "part_number": pnum,
                        "capture_kind": ckind,
                        "capture": w_pin,
                        "image": img_pin,
                    }
                )
                witness_for_reconcile.append(
                    {
                        "label": wlabel,
                        "part_number": pnum,
                        "capture_kind": ckind,
                        "capture_pin": w_pin,
                    }
                )
                witness_pin_summary[wlabel] = {"sha256": w_pin["sha256"], "bytes": w_pin["bytes"]}
                witness_digests[wlabel] = w_pin["sha256"]

            # Parse primary witness first so override original_witness_values and print-blank row ordinals bind accurately.
            primary_parsed = parse_witness_capture(
                "P1_full",
                (full_dir / f"{p1['page_id']}.json").read_bytes(),
                part_number=1,
                capture_kind="full_page",
            )

            visual_overrides: list[dict[str, Any]] = []
            for ov_src in overrides_by_page.get((docno, printed_label), ()):
                row_ord = int(ov_src["row_ordinal"])
                crop_path = Path(ov_src["crop_path"])
                visual_overrides.append(
                    {
                        "schema": OVERRIDE_SCHEMA,
                        "method": "manual_visual_review",
                        "source_sha256": raw_sha,
                        "source_page": phys_page,
                        "printed_page": printed_label,
                        "row_ordinal": row_ord,
                        "basis": ov_src["basis"],
                        "note": ov_src.get("note", ""),
                        "crop_pin": pin(crop_path),
                        "independent_review_sha256": receipt_pin["sha256"],
                        "independent_review_pin": receipt_pin,
                        "witness_sha256s": dict(witness_digests),
                        "original_witness_values": dict(primary_parsed.rows[row_ord].values),
                        "gpo_print_blank": bool(ov_src.get("gpo_print_blank", False)),
                        "resolved_values": {
                            role: ov_src["resolved_values"][role] for role in APPROPRIATION_MONEY_ROLES
                        },
                    }
                )

            override_print_blank_ordinals = {
                int(ov["row_ordinal"]) for ov in visual_overrides if ov.get("gpo_print_blank")
            }
            gpo_print_blanks: list[dict[str, Any]] = []
            for pb_src in blanks_by_page.get((docno, printed_label), ()):
                # Locate exact row_ordinal on this page where all witnesses have blank unexpended_balance.
                matching_ordinals = [
                    idx for idx, row in enumerate(primary_parsed.rows) if row.money_cells["unexpended_balance"].is_blank
                ]
                if len(matching_ordinals) != 1:
                    raise ValueError(
                        f"Expected exactly 1 blank unexpended_balance row on {docno} {printed_label}, found {matching_ordinals}"
                    )
                if matching_ordinals[0] in override_print_blank_ordinals:
                    continue
                gpo_print_blanks.append(
                    {
                        "schema": PRINT_BLANK_SCHEMA,
                        "method": "visual_source_print_verification",
                        "source_sha256": raw_sha,
                        "source_page": phys_page,
                        "printed_page": printed_label,
                        "row_ordinal": matching_ordinals[0],
                        "blank_column": "unexpended_balance",
                        "page_image_pin": pin(Path(pb_src.get("png_proof") or pb_src["png_path"])),
                        "independent_review_sha256": receipt_pin["sha256"],
                        "independent_review_pin": receipt_pin,
                        "witness_sha256s": dict(witness_digests),
                        "note": pb_src.get("note", ""),
                    }
                )

            reconciled_page = reconcile_senate_summary_page(
                source={
                    "source_sha256": raw_sha,
                    "source_byte_size": raw_bytes_size,
                    "physical_page_count": physical_page_count,
                    "period_start": period_start,
                    "period_end": period_end,
                },
                source_page=phys_page,
                printed_page=printed_label,
                witnesses=witness_for_reconcile,
                overrides=visual_overrides,
                gpo_print_blanks=gpo_print_blanks,
                scan_class=scan_class,
            )
            reconciled_by_doc.setdefault(docno, []).append(reconciled_page)

            counts = {
                "records": len(reconciled_page["records"]),
                "amounts": sum(val is not None for row in reconciled_page["records"] for val in row["values"].values()),
                "blanks": sum(val is None for row in reconciled_page["records"] for val in row["values"].values()),
                "quarantined_rows": len(reconciled_page["quarantined_rows"]),
                "gpo_print_blank_rows": reconciled_page["ocr_reconciliation"]["gpo_print_blank_row_count"],
                "reviewed_override_rows": reconciled_page["ocr_reconciliation"]["reviewed_override_row_count"],
            }
            qualification = {
                "schema": QUALIFICATION_SCHEMA,
                "status": (
                    "quarantined_source_scan"
                    if reconciled_page["status"] in QUARANTINED_PAGE_STATUSES
                    else "accepted_with_reviewed_overrides"
                    if (visual_overrides or gpo_print_blanks)
                    else "accepted_local_ocr"
                ),
                "expected_page_status": reconciled_page["status"],
                "source_sha256": raw_sha,
                "source_byte_size": raw_bytes_size,
                "page": phys_page,
                "physical_pages": physical_page_count,
                "printed_page": printed_label,
                "report_period_start": period_start,
                "report_period_end": period_end,
                "scan_class": scan_class,
                "thresholds": LocalOcrQaThresholds().to_dict(),
                "witnesses": witness_pin_summary,
                "visual_overrides": visual_overrides,
                "gpo_print_blanks": gpo_print_blanks,
                "counts": counts,
                "review_evidence": [receipt_pin],
            }
            q_path = qual_dir / f"{source_id}_p{phys_page}_{printed_label}.qualification.json"
            q_path.write_text(json.dumps(qualification, indent=2) + "\n", encoding="utf-8")

            structured_observations.append(
                {
                    "page": phys_page,
                    "qualification": pin(q_path),
                    "local_ocr_witnesses": witness_specs,
                    "evidence": [],
                }
            )

        selection_files.append(
            {
                "id": source_id,
                "chamber": "senate",
                "format": "pdf",
                "kind": "part",
                "url": url,
                "source_sha256": raw_sha,
                "source_byte_size": raw_bytes_size,
                "physical_page_count": physical_page_count,
                "period_start": period_start,
                "period_end": period_end,
                "reading_pages": reading_pages,
                "reading_scope": f"Pre-2011 local fast-ocr Senate Appropriation Summary pages ({docno})",
                "structured_observations": structured_observations,
            }
        )

    for docno, pages_list in sorted(reconciled_by_doc.items()):
        if any(page["records"] for page in pages_list):
            period_vertical_checks[docno] = check_period_vertical_totals(pages_list)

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
        profile="financial-summary",
    )

    tables_dir = output_dir / "tables"
    artifact, evidence_dir = build(reading_dir / "manifest.json", tables_dir)
    generation_dir = tables_dir / "generation"
    verified_gen = verify_generation(generation_dir, expected_pin=artifact.pin)
    admitted_evidence = verify_evidence(evidence_dir, archive_root=archive_root)

    # Consumer Parquet readback via DuckDB directly against generated Parquet shards.
    _, tables, _ = family_tables("senate", "financial-summary")
    rows_glob = str(generation_dir / tables[0] / "**" / "*.parquet")
    values_glob = str(generation_dir / tables[1] / "**" / "*.parquet")
    pages_glob = str(generation_dir / tables[2] / "**" / "*.parquet")

    with duckdb.connect(":memory:") as con:
        page_status_rows = con.execute(
            f"SELECT page_status, COUNT(*)::BIGINT, COALESCE(SUM(record_count), 0)::BIGINT "
            f"FROM read_parquet('{pages_glob}', hive_partitioning=true) "
            f"GROUP BY 1 ORDER BY 1"
        ).fetchall()
        period_counts = con.execute(
            f"SELECT report_period_start::VARCHAR, report_period_end::VARCHAR, "
            f"COUNT(*)::BIGINT AS pages, COALESCE(SUM(record_count), 0)::BIGINT AS rows "
            f"FROM read_parquet('{pages_glob}', hive_partitioning=true) "
            f"GROUP BY 1, 2 ORDER BY 1"
        ).fetchall()
        total_rows_tbl = con.execute(
            f"SELECT COUNT(*)::BIGINT FROM read_parquet('{rows_glob}', hive_partitioning=true)"
        ).fetchone()
        value_status_counts = con.execute(
            f"SELECT value_status, COUNT(*)::BIGINT FROM read_parquet('{values_glob}', hive_partitioning=true) "
            f"GROUP BY 1 ORDER BY 1"
        ).fetchall()
        gpo_blank_rows = con.execute(
            f"SELECT report_period_start::VARCHAR, printed_page, appropriation_number, funding_period_literal, "
            f"label, value_name, value_status, value_decimal, raw_value "
            f"FROM read_parquet('{values_glob}', hive_partitioning=true) "
            f"WHERE value_name = 'unexpended_balance' AND value_status = 'blank' "
            f"ORDER BY 1, 2, 3"
        ).fetchall()
        zero_vs_blank = con.execute(
            f"SELECT "
            f"COUNT(*) FILTER (WHERE value_status = 'parsed' AND value_decimal = 0)::BIGINT AS true_zeros, "
            f"COUNT(*) FILTER (WHERE value_status = 'blank' AND value_decimal IS NULL)::BIGINT AS true_blanks, "
            f"COUNT(*) FILTER (WHERE value_status = 'unresolved')::BIGINT AS unresolved, "
            f"COUNT(*) FILTER (WHERE value_status = 'blank' AND value_decimal IS NOT NULL)::BIGINT AS bad_blanks, "
            f"COUNT(*) FILTER (WHERE value_status = 'parsed' AND raw_value = '')::BIGINT AS bad_parsed "
            f"FROM read_parquet('{values_glob}', hive_partitioning=true)"
        ).fetchone()
        horizontal_violations = con.execute(
            f"""
            WITH pivoted AS (
                SELECT source_file_id, source_page, summary_row_index,
                    MAX(CASE WHEN value_name = 'funds_available' THEN value_decimal END) AS fa,
                    MAX(CASE WHEN value_name = 'supplementals' THEN value_decimal END) AS su,
                    MAX(CASE WHEN value_name = 'transfers' THEN value_decimal END) AS tr,
                    MAX(CASE WHEN value_name = 'rescissions_withdrawals' THEN value_decimal END) AS rw,
                    MAX(CASE WHEN value_name = 'net_expenditures' THEN value_decimal END) AS ne,
                    COALESCE(MAX(CASE WHEN value_name = 'revolving_fund_receipts' THEN value_decimal END), 0) AS rv,
                    MAX(CASE WHEN value_name = 'unexpended_balance' THEN value_decimal END) AS ub,
                    MAX(CASE WHEN value_name = 'unexpended_balance' THEN value_status END) AS ub_status
                FROM read_parquet('{values_glob}', hive_partitioning=true)
                GROUP BY 1, 2, 3
            )
            SELECT COUNT(*)::BIGINT FROM pivoted
            WHERE ub_status != 'blank' AND (fa + su + tr + rw + ne + rv) != ub
            """
        ).fetchone()

    externally_blocked = [
        build_externally_blocked_period_record(
            document_number="S. Doc. 110-15",
            period_start="2007-10-01",
            period_end="2008-03-31",
            tracking_ticket="ss-vc41",
            reason="Print-only Serial Set / interlibrary loan required; no retained PDF original in archive.",
        )
    ]

    summary: dict[str, Any] = {
        "schema": RECONCILIATION_MANIFEST_SCHEMA,
        "cost_usd": 0.0,
        "generation_logical_id": verified_gen.pin.logical_id,
        "generation_artifact_digest": verified_gen.pin.artifact_digest,
        "evidence_artifact_digest": admitted_evidence.pin.artifact_digest,
        "reading_complete": reading_manifest["complete"],
        "total_canonical_pages": reading_manifest["pages"],
        "total_emitted_rows": int(total_rows_tbl[0]) if total_rows_tbl else 0,
        "page_status_breakdown": [
            {"page_status": row[0], "pages": int(row[1]), "rows": int(row[2])} for row in page_status_rows
        ],
        "by_period_duckdb": [
            {"period_start": row[0], "period_end": row[1], "pages": int(row[2]), "rows": int(row[3])}
            for row in period_counts
        ],
        "value_status_breakdown": {row[0]: int(row[1]) for row in value_status_counts},
        "zero_vs_blank_integrity": {
            "true_zeros": int(zero_vs_blank[0]),
            "true_blanks": int(zero_vs_blank[1]),
            "unresolved": int(zero_vs_blank[2]),
            "bad_blanks": int(zero_vs_blank[3]),
            "bad_parsed": int(zero_vs_blank[4]),
        }
        if zero_vs_blank
        else {},
        "horizontal_balance_violations_in_parquet": int(horizontal_violations[0]) if horizontal_violations else -1,
        "gpo_print_blank_values_in_parquet": [
            {
                "period_start": r[0],
                "printed_page": r[1],
                "appropriation_number": r[2],
                "funding_period_literal": r[3],
                "label": r[4],
                "value_name": r[5],
                "value_status": r[6],
                "value_decimal": str(r[7]) if r[7] is not None else None,
                "raw_value": r[8],
            }
            for r in gpo_blank_rows
        ],
        "vertical_totals_checks": period_vertical_checks,
        "externally_blocked_periods": externally_blocked,
    }

    (output_dir / "proof_readback_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary
