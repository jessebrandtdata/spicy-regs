"""Cryptographically verified deterministic replay of retained OpenAI Flex OCR bundles.

Consumes retained three-file OpenAI Flex capture bundles
(``observation-*.json``, ``page-*.json``, ``response-*.json``) produced from
historical Senate and House Statement of Disbursements PDFs and projects each
verified bundle into faithful HTML/text for deterministic replay through the
exact same ``spicy_docs.reading.disbursement_ocr_tables``,
``spicy_docs.reading.disbursement_ocr_qa``, and chamber-specific ledger
consumers (:mod:`spicy_regs.pipelines.senate_pre2011_ledger_ocr` and
:mod:`spicy_regs.pipelines.house_pre2011_ledger_ocr`) used by local
``fast-ocr`` captures.

Enforces strict fail-closed invariants:
- Hard cryptographic & transport integrity checks (raising ``ValueError``):
  - 32 MiB size ceiling per artifact and strict JSON parsing rejecting
    ``NaN``/``Infinity``.
  - Exact SHA-256 and byte-size coupling across ``observation``,
    ``page_record``, and ``response`` (both against caller pins and internal
    cross-references ``observation["page"]`` / ``observation["response"]``).
  - Exact source identity coupling (``source_id``, ``source_sha256``,
    ``page``) and request-envelope coupling (``key``, ``plan_sha256``,
    ``request_sha256``).
  - HTTP ``200`` transport status, OpenAI response ``status == "completed"``,
    ``error is None``, ``incomplete_details is None``, single ``output_text``
    payload matching ``observation["text"]`` verbatim, and exact JSON equality
    with ``observation["outcome"]``.
- Fail-closed OCR quality gates (routing to quarantine with ``records=[]``):
  - Orientation verification against expected clockwise rotation (``90`` for
    sideways Senate/House ledgers, ``0`` for portrait index pages).
  - Non-empty ``observation["issues"]`` or any ``None`` / non-string table cell.
  - Any model-reported uncertainty referencing monetary values, digits, signs,
    subtotals/totals, or untranscribed/clipped/missing rows or columns.
  - Any ambiguous heading-to-table placement on multi-office House pages.
- Zero cell mutation and zero fabricated values: HTML projection preserves
  every cell literal verbatim and records every structural column-alignment or
  heading-placement normalization explicitly in ``projection_normalizations``.

Makes zero network, API, GPU/MLX, or R2 calls.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from spicy_docs.reading.disbursement_ocr_tables import HOUSE_COST_CATEGORIES
from spicy_regs.pipelines.congressional_disbursement_pages import verify_pin

CAPTURE_KIND_LOCAL_FAST_OCR = "local_fast_ocr"
CAPTURE_KIND_RETAINED_FLEX = "retained_openai_flex"
ALLOWED_CAPTURE_KINDS: frozenset[str] = frozenset({CAPTURE_KIND_LOCAL_FAST_OCR, CAPTURE_KIND_RETAINED_FLEX})

FLEX_BUNDLE_KEYS: tuple[str, ...] = ("observation", "page_record", "response")
MAX_FLEX_ARTIFACT_BYTES = 32 * 1024 * 1024
ALLOWED_ORIENTATION_DEGREES: frozenset[int] = frozenset({0, 90, 180, 270})
EXPECTED_OBSERVATION_STATUS = "observed_unqualified"

_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_ZERO_WIDTH_CHARS = "\u200b\u200c\u200d\ufeff"

_MONEY_RE = re.compile(
    r"^(?:-?\$?|\$-?)(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}$"
    r"|^\(\$?(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}\)$"
)
_SLASH_DATE_2YR_RE = re.compile(r"^\d{2}/\d{2}/\d{2}$")
_HOUSE_POSTED_DATE_RE = re.compile(r"^\d{2}[-\s]\d{2}$")
_MERGED_SOURCE_DOC_RE = re.compile(r"^([A-Z0-9]{2})\s+([A-Z0-9][A-Z0-9\-]{4,})$")
_TOTALS_LABEL_RE = re.compile(r"\bTOTALS?\s*[:.]?\s*$", re.IGNORECASE)
_OFFICE_TOTALS_LABEL_RE = re.compile(r"^OFFICE\s+TOTALS\s*[:.]?\s*$", re.IGNORECASE)
_SENATE_FUNDING_YEAR_RE = re.compile(r"^Funding\s+Year\b", re.IGNORECASE)
_SENATE_SECTION_HEADING_RE = re.compile(
    r"^(?:DETAILED\s+AND\s+SUMMARY\s+STATEMENT\s+OF\b.*|SUMMARY\s+OF\s+TRANSACTIONS\s+BY\s+APPROPRIATIONS\b.*)$",
    re.IGNORECASE,
)
_HOUSE_OFFICE_HEADING_RE = re.compile(r"^(?:FISCAL\s+YEAR\s+)?(?:19|20)\d{2}\s+.+$")
_DASH_CON_SUFFIX_RE = re.compile(r"\s*[—–\-]+\s*Con[.:]?\s*$")
_TRAILING_DASH_RE = re.compile(r"\s*[—–]+\s*$")
_CLEAN_PUNCT_RE = re.compile(r"[^A-Z0-9]+")

_HOUSE_CANON_ORG_GROUPS: frozenset[str] = frozenset(
    {
        "HOUSE LEADERSHIP",
        "HOUSE LEADERSHIP OFFICES",
        "MEMBERS REPRESENTATION ALLOW",
        "MEMBERS REPRESENTATIONAL ALLOW",
        "MEMBERS REPRESENTATIONAL ALLOWANCE",
        "SALARIES OFFICERS EMPLOYEES",
        "SALARIES OFFICERS & EMPLOYEES",
        "ALLOWANCES EXPENSES",
        "ALLOWANCES & EXPENSES",
        "STANDING COMMITTEES SPECIAL AND SELECT",
        "COMMITTEE ON APPROPRIATIONS",
        "JOINT ITEMS",
        "OTHER AUTHORIZED EMPLOYEES",
        "GOVERNMENT CONTRIBUTIONS",
        "MISCELLANEOUS ITEMS",
    }
)
_HOUSE_CANON_COST_CATEGORIES: frozenset[str] = frozenset(
    _CLEAN_PUNCT_RE.sub(" ", cat.upper()).strip() for cat in HOUSE_COST_CATEGORIES
)

_CANON_HOUSE_HDR_8: tuple[str, ...] = (
    "DATE",
    "SOURCE",
    "VOUCHER",
    "PAYEE",
    "SERVICE START",
    "SERVICE END",
    "DESCRIPTION",
    "QUARTERLY AMOUNT",
)
_CANON_HOUSE_HDR_9: tuple[str, ...] = (
    "DATE",
    "SOURCE",
    "VOUCHER",
    "PAYEE",
    "SERVICE START",
    "SERVICE END",
    "DESCRIPTION",
    "YTD AMOUNT",
    "QUARTERLY AMOUNT",
)

# Conservative fail-closed uncertainty gates:
# Any model-reported uncertainty mentioning monetary amounts, digits, signs,
# totals, or untranscribed/clipped/dropped row or column data quarantines the page.
_MONEY_UNCERTAINTY_RE = re.compile(
    r"\b(?:amount|amounts|dollar|dollars|cent|cents|subtotal|subtotals|total|totals|sum|sums|"
    r"digit|digits|numeral|numerals|minus|negative|credit|credits|sign|signs|decimal|decimals|"
    r"figure|figures|ytd|qtd|balance|balances|expenditure|expenditures|cost|costs|salary|salaries|"
    r"payment|payments|pay|numeric|number|numbers|value|values|price|prices|currency|money|"
    r"monetary|cash|fee|fees|rate|rates|fund|funds|funding|disbursement|disbursements)\b"
    r"|\$|\d+\.\d{2}",
    re.IGNORECASE,
)
_DROPPED_CONTENT_UNCERTAINTY_RE = re.compile(
    r"\b(?:cannot\s+be\s+(?:reliably\s+)?(?:transcribed|read)|illegible|unreadable|omitted|dropped|"
    r"missing\s+(?:row|rows|entry|entries|line|lines|value|values|digit|digits|amount|amounts|cell|cells)|"
    r"(?:row|rows|entry|entries|line|lines|amount|amounts|column|columns)\s+(?:is|are|was|were)\s+"
    r"(?:partially\s+)?(?:clipped|cropped|cut\s*off|obscured|illegible|unreadable|missing))\b",
    re.IGNORECASE,
)


def _reject_non_finite(token: str) -> Any:
    raise ValueError(f"Refusing non-finite JSON numeric constant in retained Flex bundle: {token!r}")


def _loads_strict_json(raw_text: str) -> Any:
    return json.loads(raw_text, parse_constant=_reject_non_finite)


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _sha256_bytes(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _normalize_sha256(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a SHA-256 string")
    raw = value.strip().lower()
    if _SHA256_RE.fullmatch(raw):
        return raw
    if _HEX64_RE.fullmatch(raw):
        return "sha256:" + raw
    raise ValueError(f"{field_name} must be a valid sha256:<64-hex> digest, got {value!r}")


def _collapse(text: str) -> str:
    return " ".join(text.strip(_ZERO_WIDTH_CHARS + " \t\r\n").split())


def _norm_key(text: str) -> str:
    return _CLEAN_PUNCT_RE.sub(" ", text.upper()).strip()


def _is_house_org_group(text: str) -> bool:
    cleaned = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", _collapse(text))).strip()
    cleaned_bare = re.sub(r"\s+Con[.:]?\s*$", "", cleaned)
    return _norm_key(cleaned) in _HOUSE_CANON_ORG_GROUPS or _norm_key(cleaned_bare) in _HOUSE_CANON_ORG_GROUPS


def _is_house_cost_category(text: str) -> bool:
    stripped = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", _collapse(text))).strip()
    return _norm_key(stripped) in _HOUSE_CANON_COST_CATEGORIES


def _is_house_office_heading(text: str) -> bool:
    stripped = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", _collapse(text))).strip()
    return _HOUSE_OFFICE_HEADING_RE.fullmatch(stripped) is not None


def flex_bundle_digest(
    *,
    observation_sha256: str,
    observation_bytes: int,
    page_record_sha256: str,
    page_record_bytes: int,
    response_sha256: str,
    response_bytes: int,
) -> tuple[str, int]:
    """Compute canonical combined digest and total byte size for a 3-file retained Flex bundle."""
    for name, size in (
        ("observation_bytes", observation_bytes),
        ("page_record_bytes", page_record_bytes),
        ("response_bytes", response_bytes),
    ):
        if type(size) is not int or size < 1:
            raise ValueError(f"{name} must be a positive integer, got {size!r}")
    payload = {
        "observation": {
            "sha256": _normalize_sha256(observation_sha256, field_name="observation_sha256"),
            "bytes": observation_bytes,
        },
        "page_record": {
            "sha256": _normalize_sha256(page_record_sha256, field_name="page_record_sha256"),
            "bytes": page_record_bytes,
        },
        "response": {
            "sha256": _normalize_sha256(response_sha256, field_name="response_sha256"),
            "bytes": response_bytes,
        },
    }
    return _sha256_bytes(_canonical_json_bytes(payload)), (observation_bytes + page_record_bytes + response_bytes)


def verify_bounded_pin(
    pin_dict: Mapping[str, Any],
    *,
    max_bytes: int = MAX_FLEX_ARTIFACT_BYTES,
    label: str = "artifact",
) -> Any:
    """Enforce the bounded file-size ceiling BEFORE hashing the file via ``verify_pin``."""
    from pathlib import Path

    if not isinstance(pin_dict, Mapping):
        raise ValueError(f"{label} pin must be a mapping")
    declared_bytes = pin_dict.get("bytes")
    if type(declared_bytes) is not int or declared_bytes < 0 or declared_bytes > max_bytes:
        raise ValueError(f"{label} declared byte size {declared_bytes!r} exceeds bound {max_bytes}")
    raw_path = pin_dict.get("path")
    if not isinstance(raw_path, str) or not raw_path:
        raise ValueError(f"{label} pin requires non-empty path")
    disk_size = Path(raw_path).stat().st_size
    if disk_size > max_bytes:
        raise ValueError(f"{label} on-disk size {disk_size} exceeds bound {max_bytes}")
    return verify_pin(dict(pin_dict))


def flex_capture_digest_summary(flex_pins: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Return the exact qualification-side ``{key: {sha256, bytes}}`` summary for a 3-pin Flex bundle."""
    if not isinstance(flex_pins, Mapping) or set(flex_pins.keys()) != set(FLEX_BUNDLE_KEYS):
        raise ValueError(f"Retained Flex capture pins must contain exact keys {FLEX_BUNDLE_KEYS}")
    return {key: {"sha256": flex_pins[key]["sha256"], "bytes": flex_pins[key]["bytes"]} for key in FLEX_BUNDLE_KEYS}


def verify_flex_capture_pins(
    item_flex: Mapping[str, Any],
    declared_flex: Mapping[str, Any],
    *,
    label: str = "flex_capture",
) -> list[dict[str, Any]]:
    """Verify exact 3-file pin coupling and bounded on-disk digests for a retained Flex bundle."""
    if not isinstance(item_flex, Mapping) or set(item_flex.keys()) != set(FLEX_BUNDLE_KEYS):
        raise ValueError(f"{label} item must contain exact keys {FLEX_BUNDLE_KEYS}")
    if not isinstance(declared_flex, Mapping) or set(declared_flex.keys()) != set(FLEX_BUNDLE_KEYS):
        raise ValueError(f"{label} qualification declaration must contain exact keys {FLEX_BUNDLE_KEYS}")
    artifacts: list[dict[str, Any]] = []
    for key in FLEX_BUNDLE_KEYS:
        item_pin = item_flex[key]
        decl_pin = declared_flex[key]
        if not isinstance(item_pin, Mapping) or not isinstance(decl_pin, Mapping):
            raise ValueError(f"{label}.{key} pin and declaration must be mappings")
        if decl_pin != {field: item_pin.get(field) for field in ("sha256", "bytes")}:
            raise ValueError(f"{label}.{key} pin differs from qualification declaration")
        verify_bounded_pin(item_pin, max_bytes=MAX_FLEX_ARTIFACT_BYTES, label=f"{label}.{key}")
        artifacts.append(dict(item_pin))
    return artifacts


def load_flex_capture_bytes(item_flex: Mapping[str, Any], *, label: str = "flex_capture") -> dict[str, bytes]:
    """Enforce 32 MiB ceiling before hashing, verify pins on disk, and load all 3 retained Flex files."""
    if not isinstance(item_flex, Mapping) or set(item_flex.keys()) != set(FLEX_BUNDLE_KEYS):
        raise ValueError(f"{label} must contain exact keys {FLEX_BUNDLE_KEYS}")
    loaded: dict[str, bytes] = {}
    for key in FLEX_BUNDLE_KEYS:
        path = verify_bounded_pin(item_flex[key], max_bytes=MAX_FLEX_ARTIFACT_BYTES, label=f"{label}.{key}")
        loaded[key] = path.read_bytes()
    return loaded


def validate_flex_audit_mapping(
    flex_audit: Any,
    *,
    expected_witness_sha256: str | None = None,
    expected_witness_bytes: int | None = None,
    expected_clockwise_degrees: int | None = None,
    require_no_disqualifying_uncertainties: bool = False,
) -> None:
    """Validate the persisted ``flex_audit`` metadata block and its digest/uncertainty invariants."""
    if not isinstance(flex_audit, Mapping):
        raise ValueError("Retained Flex page requires a flex_audit mapping")
    required = {
        "model",
        "response_id",
        "observation_sha256",
        "observation_bytes",
        "page_record_sha256",
        "page_record_bytes",
        "response_sha256",
        "response_bytes",
        "orientation_clockwise_degrees",
        "uncertainties",
        "projection_normalizations",
    }
    if set(flex_audit.keys()) != required:
        raise ValueError("Retained Flex flex_audit has missing or unexpected fields")
    if not isinstance(flex_audit["model"], str) or not flex_audit["model"].strip():
        raise ValueError("Retained Flex flex_audit requires non-empty model")
    if not isinstance(flex_audit["response_id"], str) or not flex_audit["response_id"].strip():
        raise ValueError("Retained Flex flex_audit requires non-empty response_id")
    for key in ("observation", "page_record", "response"):
        _normalize_sha256(flex_audit[f"{key}_sha256"], field_name=f"flex_audit.{key}_sha256")
        size = flex_audit[f"{key}_bytes"]
        if type(size) is not int or size < 1:
            raise ValueError(f"flex_audit.{key}_bytes must be a positive integer")
    deg = flex_audit["orientation_clockwise_degrees"]
    if type(deg) is not int or deg not in ALLOWED_ORIENTATION_DEGREES:
        raise ValueError(f"flex_audit.orientation_clockwise_degrees invalid: {deg!r}")
    if expected_clockwise_degrees is not None and deg != expected_clockwise_degrees:
        raise ValueError(
            f"flex_audit.orientation_clockwise_degrees {deg!r} differs from required {expected_clockwise_degrees!r}"
        )
    if not isinstance(flex_audit["uncertainties"], list) or any(
        not isinstance(u, str) for u in flex_audit["uncertainties"]
    ):
        raise ValueError("flex_audit.uncertainties must be a list of strings")
    if require_no_disqualifying_uncertainties:
        for unc in flex_audit["uncertainties"]:
            if _MONEY_UNCERTAINTY_RE.search(unc) is not None or _DROPPED_CONTENT_UNCERTAINTY_RE.search(unc) is not None:
                raise ValueError(
                    "Accepted retained Flex page flex_audit contains a disqualifying financial/dropped uncertainty"
                )
    norms = flex_audit["projection_normalizations"]
    if not isinstance(norms, list) or any(
        not isinstance(entry, Mapping) or not isinstance(entry.get("rule"), str) or not entry["rule"].strip()
        for entry in norms
    ):
        raise ValueError("flex_audit.projection_normalizations must be a list of mappings with non-empty 'rule'")

    computed_sha, computed_bytes = flex_bundle_digest(
        observation_sha256=flex_audit["observation_sha256"],
        observation_bytes=flex_audit["observation_bytes"],
        page_record_sha256=flex_audit["page_record_sha256"],
        page_record_bytes=flex_audit["page_record_bytes"],
        response_sha256=flex_audit["response_sha256"],
        response_bytes=flex_audit["response_bytes"],
    )
    if expected_witness_sha256 is not None and computed_sha != expected_witness_sha256:
        raise ValueError("Retained Flex ocr_audit.witness_sha256 differs from flex_bundle_digest(flex_audit)")
    if expected_witness_bytes is not None and (
        type(expected_witness_bytes) is not int or computed_bytes != expected_witness_bytes
    ):
        raise ValueError("Retained Flex ocr_audit.witness_bytes differs from flex_bundle_digest(flex_audit)")


def _extract_single_output_text(response_body: Mapping[str, Any]) -> str:
    output = response_body.get("output")
    if not isinstance(output, list):
        raise ValueError("Retained Flex response.response.output must be a list")
    chunks: list[str] = []
    for item in output:
        if not isinstance(item, Mapping) or item.get("type") != "message":
            continue
        msg_status = item.get("status")
        if msg_status is not None and msg_status != "completed":
            raise ValueError(f"Retained Flex message status must be 'completed', got {msg_status!r}")
        content = item.get("content")
        if not isinstance(content, list):
            raise ValueError("Retained Flex message output content must be a list")
        for part in content:
            if not isinstance(part, Mapping):
                continue
            part_type = part.get("type")
            if part_type == "refusal":
                raise ValueError("Retained Flex response contains a model refusal content part")
            if part_type == "output_text":
                text = part.get("text")
                if not isinstance(text, str):
                    raise ValueError("Retained Flex output_text.text must be a string")
                chunks.append(text)
    if len(chunks) != 1:
        raise ValueError(f"Retained Flex response must contain exactly 1 output_text chunk, found {len(chunks)}")
    return chunks[0]


@dataclass(frozen=True)
class VerifiedRetainedFlexBundle:
    """Cryptographically verified retained OpenAI Flex capture bundle ready for deterministic projection."""

    witness_sha256: str
    witness_bytes: int
    outcome: dict[str, Any]
    model: str
    response_id: str
    orientation_clockwise_degrees: int
    uncertainties: tuple[str, ...]
    quarantine_reasons: tuple[str, ...]
    warning_codes: tuple[str, ...]
    flex_audit_base: dict[str, Any]

    def build_flex_audit(self, projection_normalizations: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        return {
            **self.flex_audit_base,
            "projection_normalizations": [dict(norm) for norm in projection_normalizations],
        }


def verify_and_decode_retained_flex_bundle(
    *,
    observation_bytes: bytes,
    page_record_bytes: bytes,
    response_bytes: bytes,
    source_sha256: str,
    source_page: int,
    source_id: str | None = None,
    expected_clockwise_degrees: int | None = None,
) -> VerifiedRetainedFlexBundle:
    """Cryptographically verify a 3-file retained OpenAI Flex capture bundle and audit OCR quality gates."""
    for name, buf in (
        ("observation", observation_bytes),
        ("page_record", page_record_bytes),
        ("response", response_bytes),
    ):
        if not isinstance(buf, (bytes, bytearray)):
            raise ValueError(f"Retained Flex {name}_bytes must be bytes")
        if len(buf) > MAX_FLEX_ARTIFACT_BYTES:
            raise ValueError(f"Retained Flex {name}_bytes exceeds 32 MiB bound")

    expected_src_sha = _normalize_sha256(source_sha256, field_name="source_sha256")
    if type(source_page) is not int or source_page < 1:
        raise ValueError(f"source_page must be a positive integer, got {source_page!r}")
    if expected_clockwise_degrees is not None and (
        type(expected_clockwise_degrees) is not int or expected_clockwise_degrees not in ALLOWED_ORIENTATION_DEGREES
    ):
        raise ValueError(f"expected_clockwise_degrees must be in {sorted(ALLOWED_ORIENTATION_DEGREES)}")

    obs_sha = _sha256_bytes(observation_bytes)
    page_sha = _sha256_bytes(page_record_bytes)
    resp_sha = _sha256_bytes(response_bytes)

    obs = _loads_strict_json(observation_bytes.decode("utf-8"))
    page_rec = _loads_strict_json(page_record_bytes.decode("utf-8"))
    resp = _loads_strict_json(response_bytes.decode("utf-8"))
    if not isinstance(obs, Mapping) or not isinstance(page_rec, Mapping) or not isinstance(resp, Mapping):
        raise ValueError("Retained Flex observation, page_record, and response must all be JSON objects")

    # 1. Cross-file cryptographic digest coupling inside observation.
    obs_page_ref = obs.get("page")
    obs_resp_ref = obs.get("response")
    if not isinstance(obs_page_ref, Mapping) or not isinstance(obs_resp_ref, Mapping):
        raise ValueError("Retained Flex observation must contain 'page' and 'response' digest references")
    if (
        _normalize_sha256(obs_page_ref.get("sha256"), field_name="observation.page.sha256") != page_sha
        or type(obs_page_ref.get("bytes")) is not int
        or obs_page_ref["bytes"] != len(page_record_bytes)
    ):
        raise ValueError("Retained Flex observation.page digest/size differs from pinned page_record bytes")
    if (
        _normalize_sha256(obs_resp_ref.get("sha256"), field_name="observation.response.sha256") != resp_sha
        or type(obs_resp_ref.get("bytes")) is not int
        or obs_resp_ref["bytes"] != len(response_bytes)
    ):
        raise ValueError("Retained Flex observation.response digest/size differs from pinned response bytes")

    # 2. Source PDF and physical-page identity coupling inside page_record.
    rec_sha = _normalize_sha256(page_rec.get("source_sha256"), field_name="page_record.source_sha256")
    if rec_sha != expected_src_sha:
        raise ValueError("Retained Flex page_record.source_sha256 differs from selected original PDF")
    if type(page_rec.get("page")) is not int or page_rec["page"] != source_page:
        raise ValueError("Retained Flex page_record.page differs from selected physical page")
    rec_source_id = page_rec.get("source_id")
    if not isinstance(rec_source_id, str) or not rec_source_id.strip():
        raise ValueError("Retained Flex page_record requires non-empty source_id")
    if source_id is not None and source_id.strip() and rec_source_id != source_id:
        raise ValueError(
            f"Retained Flex page_record.source_id {rec_source_id!r} differs from selected source_id {source_id!r}"
        )

    # 3. Request envelope binding between page_record and response.
    expected_req = {}
    for req_key in ("key", "plan_sha256", "request_sha256"):
        val = page_rec.get(req_key)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"Retained Flex page_record missing non-empty {req_key!r}")
        expected_req[req_key] = val
    resp_req = resp.get("request")
    if not isinstance(resp_req, Mapping) or dict(resp_req) != expected_req:
        raise ValueError("Retained Flex response.request envelope differs from page_record")

    # 4. Raw HTTP transport + OpenAI response completion + verbatim text/outcome match.
    transport = resp.get("transport")
    if not isinstance(transport, Mapping) or type(transport.get("status_code")) is not int:
        raise ValueError("Retained Flex response.transport requires integer status_code")
    if transport["status_code"] != 200:
        raise ValueError(f"Retained Flex response HTTP status_code must be 200, got {transport['status_code']!r}")

    resp_body = resp.get("response")
    if not isinstance(resp_body, Mapping):
        raise ValueError("Retained Flex response.response must be a JSON object")
    if resp_body.get("status") != "completed":
        raise ValueError(f"Retained Flex response status must be 'completed', got {resp_body.get('status')!r}")
    if resp_body.get("error") is not None or resp_body.get("incomplete_details") is not None:
        raise ValueError("Retained Flex response carries non-null error or incomplete_details")
    model = resp_body.get("model")
    response_id = resp_body.get("id")
    if not isinstance(model, str) or not model.strip() or not isinstance(response_id, str) or not response_id.strip():
        raise ValueError("Retained Flex response requires non-empty model and id")

    output_text = _extract_single_output_text(resp_body)
    if obs.get("text") != output_text:
        raise ValueError("Retained Flex observation.text differs from raw response output_text")
    if obs.get("status") != EXPECTED_OBSERVATION_STATUS:
        raise ValueError(
            f"Retained Flex observation.status must be {EXPECTED_OBSERVATION_STATUS!r}, got {obs.get('status')!r}"
        )

    parsed_output = _loads_strict_json(output_text)
    outcome = obs.get("outcome")
    if not isinstance(outcome, Mapping) or parsed_output != dict(outcome):
        raise ValueError("Retained Flex observation.outcome differs from parsed raw response output_text")

    # 5. Orientation + structural schema + OCR quality quarantine gates.
    orientation = page_rec.get("orientation")
    if not isinstance(orientation, Mapping):
        raise ValueError("Retained Flex page_record requires an orientation mapping")
    clockwise = orientation.get("clockwise_degrees")
    if type(clockwise) is not int or clockwise not in ALLOWED_ORIENTATION_DEGREES:
        raise ValueError(f"Retained Flex page_record orientation.clockwise_degrees invalid: {clockwise!r}")

    quarantine_reasons: list[str] = []
    warning_codes: list[str] = []

    if expected_clockwise_degrees is not None and clockwise != expected_clockwise_degrees:
        quarantine_reasons.append("retained_flex_orientation_mismatch")

    obs_issues = obs.get("issues")
    if not isinstance(obs_issues, list):
        raise ValueError("Retained Flex observation.issues must be a list")
    if obs_issues:
        quarantine_reasons.append("retained_flex_observation_issues")

    for req_field in ("headings", "tables", "other_text", "uncertainties"):
        if not isinstance(outcome.get(req_field), list):
            raise ValueError(f"Retained Flex outcome.{req_field} must be a list")
    page_label = outcome.get("page_label")
    if page_label is not None and not isinstance(page_label, str):
        raise ValueError("Retained Flex outcome.page_label must be a string or None")

    # Inspect every heading, other_text, uncertainty, and table cell strictly.
    for h in outcome["headings"]:
        if not isinstance(h, str):
            raise ValueError("Retained Flex outcome.headings entries must be strings")
    for o in outcome["other_text"]:
        if not isinstance(o, str):
            raise ValueError("Retained Flex outcome.other_text entries must be strings")

    uncertainties: list[str] = []
    has_disqualifying_uncertainty = False
    for raw_u in outcome["uncertainties"]:
        if not isinstance(raw_u, str):
            raise ValueError("Retained Flex outcome.uncertainties entries must be strings")
        unc = raw_u.strip()
        if not unc:
            continue
        uncertainties.append(unc)
        if _MONEY_UNCERTAINTY_RE.search(unc) is not None or _DROPPED_CONTENT_UNCERTAINTY_RE.search(unc) is not None:
            has_disqualifying_uncertainty = True

    if has_disqualifying_uncertainty:
        quarantine_reasons.append("retained_flex_financial_or_dropped_uncertainty")
    elif uncertainties:
        warning_codes.append("retained_flex_prose_uncertainty_noted")

    has_bad_cell = False
    for tbl in outcome["tables"]:
        if not isinstance(tbl, Mapping) or not isinstance(tbl.get("rows"), list):
            raise ValueError("Retained Flex outcome.tables entries must be mappings with list 'rows'")
        tbl_title = tbl.get("title")
        if tbl_title is not None and not isinstance(tbl_title, str):
            raise ValueError("Retained Flex table.title must be a string or None")
        cols = tbl.get("columns")
        if cols is not None and (not isinstance(cols, list) or any(not isinstance(c, str) for c in cols)):
            raise ValueError("Retained Flex table.columns must be a list of strings when present")
        for row in tbl["rows"]:
            if not isinstance(row, Mapping) or not isinstance(row.get("cells"), list):
                raise ValueError("Retained Flex table row must be a mapping with list 'cells'")
            row_ctx = row.get("context")
            if row_ctx is not None and not isinstance(row_ctx, str):
                raise ValueError("Retained Flex table row.context must be a string or None")
            for cell in row["cells"]:
                if not isinstance(cell, str):
                    has_bad_cell = True

    if has_bad_cell:
        quarantine_reasons.append("retained_flex_null_or_non_string_cell")

    witness_sha, witness_bytes = flex_bundle_digest(
        observation_sha256=obs_sha,
        observation_bytes=len(observation_bytes),
        page_record_sha256=page_sha,
        page_record_bytes=len(page_record_bytes),
        response_sha256=resp_sha,
        response_bytes=len(response_bytes),
    )
    flex_audit_base = {
        "model": model,
        "response_id": response_id,
        "observation_sha256": obs_sha,
        "observation_bytes": len(observation_bytes),
        "page_record_sha256": page_sha,
        "page_record_bytes": len(page_record_bytes),
        "response_sha256": resp_sha,
        "response_bytes": len(response_bytes),
        "orientation_clockwise_degrees": clockwise,
        "uncertainties": list(uncertainties),
    }
    return VerifiedRetainedFlexBundle(
        witness_sha256=witness_sha,
        witness_bytes=witness_bytes,
        outcome=dict(outcome),
        model=model,
        response_id=response_id,
        orientation_clockwise_degrees=clockwise,
        uncertainties=tuple(uncertainties),
        quarantine_reasons=tuple(dict.fromkeys(quarantine_reasons)),
        warning_codes=tuple(dict.fromkeys(warning_codes)),
        flex_audit_base=flex_audit_base,
    )


def _render_html_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    lines = ["<table>"]
    if headers and any(_collapse(h) for h in headers):
        lines.append("<tr>" + "".join(f"<th>{html.escape(h)}</th>" for h in headers) + "</tr>")
    for row in rows:
        lines.append("<tr>" + "".join(f"<td>{html.escape(cell)}</td>" for cell in row) + "</tr>")
    lines.append("</table>")
    return "\n".join(lines)


def project_senate_flex_outcome_to_html(
    outcome: Mapping[str, Any],
) -> tuple[str, list[dict[str, Any]], list[str]]:
    """Deterministically project a verified Senate Flex outcome into HTML/text for ``spicy_docs`` QA.

    Never alters a single table cell string. Only normalizes the known Flex
    quirk where ``Funding Year YYYY`` is emitted in ``other_text`` instead of
    between the office and appropriation lines in ``headings``.
    """
    normalizations: list[dict[str, Any]] = []
    quarantine_reasons: list[str] = []

    parts: list[str] = []
    page_label = outcome.get("page_label")
    if isinstance(page_label, str) and _collapse(page_label):
        parts.append(_collapse(page_label))

    headings = [str(h).strip() for h in outcome.get("headings", ()) if str(h).strip()]
    other_text = [str(o).strip() for o in outcome.get("other_text", ()) if str(o).strip()]

    has_fy_in_headings = any(_SENATE_FUNDING_YEAR_RE.match(_collapse(h)) is not None for h in headings)
    fy_in_other_indices = [
        idx for idx, line in enumerate(other_text) if _SENATE_FUNDING_YEAR_RE.match(_collapse(line)) is not None
    ]
    moved_other_idx: int | None = None
    if not has_fy_in_headings and len(fy_in_other_indices) == 1 and len(headings) >= 3:
        sec_idx = next(
            (i for i, h in enumerate(headings) if _SENATE_SECTION_HEADING_RE.match(_collapse(h)) is not None),
            None,
        )
        if sec_idx is not None and sec_idx + 2 < len(headings):
            # Insert immediately before the trailing appropriation title line so multi-line
            # office names between sec_idx and the appropriation title stay intact.
            insert_at = len(headings) - 1
            moved_other_idx = fy_in_other_indices[0]
            fy_line = other_text[moved_other_idx]
            headings = [*headings[:insert_at], fy_line, *headings[insert_at:]]
            normalizations.append(
                {
                    "rule": "senate-flex-funding-year-from-other-text",
                    "line": fy_line,
                }
            )

    parts.extend(headings)
    emitted_heading_u = {_collapse(h).upper() for h in headings}

    for tbl_idx, tbl in enumerate(outcome.get("tables", ())):
        title = tbl.get("title")
        if isinstance(title, str) and _collapse(title):
            cleaned_title = _collapse(title)
            # Never emit a stray non-heading title right before Table 0 where Senate header
            # extraction would fold it into appropriation_title.
            if tbl_idx > 0 and cleaned_title.upper() not in emitted_heading_u:
                parts.append(cleaned_title)
        cols = [str(c) for c in (tbl.get("columns") or ())]
        rows = [["" if c is None else str(c) for c in rw.get("cells", ())] for rw in tbl.get("rows", ())]
        parts.append(_render_html_table(cols, rows))

    for idx, line in enumerate(other_text):
        if idx == moved_other_idx:
            continue
        parts.append(line)

    return "\n\n".join(parts), normalizations, quarantine_reasons


def _split_flex_compound_context(text: str) -> list[str]:
    """Split Flex compound context/title strings on explicit ' / ', '; ', ' | ', ' > ', or ' — ' delimiters.

    Preserves continuation markers such as ``—Con.`` / ``— Con.`` / ``—Con:`` on
    the preceding office or group heading while stripping stray dangling dashes.
    """
    raw = _collapse(text)
    if not raw:
        return []
    out: list[str] = []
    for part in re.split(r"\s*(?:;\s+|\s+/\s+|\s*\|\s*|\s*>\s*|\s+[—–]\s+(?!Con\b))", raw):
        cleaned = _collapse(part).strip("|>").strip()
        if not _DASH_CON_SUFFIX_RE.search(cleaned):
            cleaned = _TRAILING_DASH_RE.sub("", cleaned).strip()
        if cleaned:
            out.append(cleaned)
    return out


def _extract_office_from_context(text: str) -> str | None:
    for seg in _split_flex_compound_context(text):
        if _is_house_office_heading(seg):
            stripped = _DASH_CON_SUFFIX_RE.sub("", seg).strip()
            return _TRAILING_DASH_RE.sub("", stripped).strip().upper()
    return None


def _row_has_financial_or_totals_content(cells: Sequence[str]) -> bool:
    for cell in cells:
        c = _collapse(cell)
        if not c:
            continue
        if _MONEY_RE.fullmatch(c) is not None or _TOTALS_LABEL_RE.search(c) is not None:
            return True
    return False


def _row_is_detail_office_totals(cells: Sequence[str]) -> bool:
    non_empty = [_collapse(c) for c in cells if _collapse(c)]
    if len(non_empty) < 2:
        return False
    money_vals = [c for c in non_empty if _MONEY_RE.fullmatch(c) is not None]
    text_vals = [c for c in non_empty if _MONEY_RE.fullmatch(c) is None]
    if len(money_vals) != 1 or len(text_vals) != 1:
        return False
    return _OFFICE_TOTALS_LABEL_RE.fullmatch(text_vals[0]) is not None


def _subtable_ends_with_detail_office_totals(rows: Sequence[Mapping[str, Any]]) -> bool:
    for rw in reversed(rows):
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        if any(_collapse(c) for c in cells):
            return _row_is_detail_office_totals(cells)
    return False


def _split_house_flex_table_at_office_transitions(
    tbl: Mapping[str, Any],
    *,
    orig_table_index: int,
    normalizations: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Split one Flex House table strictly at explicit mid-table office transitions.

    Never injects a synthetic heading before Row 0 (preserving continuation-page
    semantics for ``disbursement_ocr_qa``). Splits when row ``i > 0`` introduces
    an office heading in ``row["context"]`` (not already printed inside the row's
    own cells) that EITHER differs from an earlier ``active_office`` OR appears
    after prior financial/totals rows belonging to an unnamed continuation office.
    """
    rows = list(tbl.get("rows", ()))
    cols = [str(c) for c in (tbl.get("columns") or ())]
    title = _collapse(str(tbl.get("title") or ""))

    if len(rows) <= 1:
        return [{"title": title, "columns": cols, "rows": rows, "gap_headings": [], "orig_index": orig_table_index}]

    subtables: list[dict[str, Any]] = []
    cur_rows: list[Mapping[str, Any]] = []
    cur_gap: list[str] = []
    cur_title = title
    active_office: str | None = _extract_office_from_context(title)
    seen_financial_or_totals = False

    for row_idx, rw in enumerate(rows):
        ctx_str = str(rw.get("context") or "")
        row_office = _extract_office_from_context(ctx_str)
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        cells_joined_u = _collapse(" ".join(cells)).upper()

        office_switched = (active_office is not None and row_office != active_office) or (
            active_office is None and seen_financial_or_totals
        )
        if row_idx > 0 and row_office is not None and office_switched and row_office not in cells_joined_u and cur_rows:
            subtables.append(
                {
                    "title": cur_title,
                    "columns": cols,
                    "rows": cur_rows,
                    "gap_headings": cur_gap,
                    "orig_index": orig_table_index,
                }
            )
            cur_rows = [rw]
            cur_title = ""
            cur_gap = _split_flex_compound_context(ctx_str)
            active_office = row_office
            seen_financial_or_totals = _row_has_financial_or_totals_content(cells)
            normalizations.append(
                {
                    "rule": "house-flex-split-midtable-office-transition",
                    "orig_table_index": orig_table_index,
                    "split_row_index": row_idx,
                    "new_office": row_office,
                }
            )
            continue

        cur_rows.append(rw)
        if row_office is not None:
            active_office = row_office
        if _row_has_financial_or_totals_content(cells):
            seen_financial_or_totals = True

    if cur_rows:
        subtables.append(
            {
                "title": cur_title,
                "columns": cols,
                "rows": cur_rows,
                "gap_headings": cur_gap,
                "orig_index": orig_table_index,
            }
        )
    return subtables


def _project_house_subtable_html(
    sub: Mapping[str, Any],
    *,
    subtable_index: int,
    normalizations: list[dict[str, Any]],
) -> str:
    """Project one House Flex sub-table into canonical HTML without mutating any cell literal."""
    raw_rows = [["" if c is None else str(c) for c in rw.get("cells", ())] for rw in sub["rows"]]
    raw_cols = [str(c) for c in sub["columns"]]
    has_nonblank_cols = any(_collapse(c) for c in raw_cols)
    non_empty_rows = [r for r in raw_rows if any(_collapse(c) for c in r)]
    widths = {len(r) for r in non_empty_rows}

    # 1. Pure 5-column House payroll table:
    #    [PAYEE, MM/DD/YY, MM/DD/YY, TITLE/DESC, MONEY] + optional TOTALS / pure heading rows.
    if widths == {5} and non_empty_rows:
        ok = True
        seen_payroll = False
        for r in non_empty_rows:
            cs = [_collapse(c) for c in r]
            if (
                _SLASH_DATE_2YR_RE.fullmatch(cs[1])
                and _SLASH_DATE_2YR_RE.fullmatch(cs[2])
                and _MONEY_RE.fullmatch(cs[4])
            ):
                seen_payroll = True
                continue
            if not cs[0] and not cs[1] and not cs[2] and _TOTALS_LABEL_RE.search(cs[3]) and _MONEY_RE.fullmatch(cs[4]):
                continue
            if cs[0] and not any(cs[1:]) and not _MONEY_RE.fullmatch(cs[0]):
                continue
            if not cs[0] and not cs[1] and not cs[2] and cs[3] and not cs[4] and not _MONEY_RE.fullmatch(cs[3]):
                continue
            ok = False
            break
        if ok and seen_payroll:
            normalizations.append({"rule": "house-flex-5col-payroll", "table_index": subtable_index})
            aligned = [
                (
                    [r[0], "", "", "", "", "", "", ""]
                    if (_collapse(r[0]) and not any(_collapse(c) for c in r[1:]))
                    else ["", "", "", *r]
                )
                if len(r) == 5
                else r
                for r in raw_rows
            ]
            return _render_html_table(_CANON_HOUSE_HDR_8, aligned)

    # 2. Pure headerless 8-column payroll table (canonical cols 3..7 OR 1-col-left indented cols 2..5 + 7).
    if widths == {8} and non_empty_rows and not has_nonblank_cols:
        ok = True
        seen_payroll = False
        indented_mode = False
        for r in non_empty_rows:
            cs = [_collapse(c) for c in r]
            if (
                not cs[0]
                and not cs[1]
                and not cs[2]
                and _SLASH_DATE_2YR_RE.fullmatch(cs[4])
                and _SLASH_DATE_2YR_RE.fullmatch(cs[5])
                and _MONEY_RE.fullmatch(cs[7])
            ):
                seen_payroll = True
                continue
            if (
                not cs[0]
                and not cs[1]
                and cs[2]
                and _SLASH_DATE_2YR_RE.fullmatch(cs[3])
                and _SLASH_DATE_2YR_RE.fullmatch(cs[4])
                and not cs[6]
                and _MONEY_RE.fullmatch(cs[7])
            ):
                seen_payroll = True
                indented_mode = True
                continue
            if not cs[0] and _TOTALS_LABEL_RE.search(" ".join(c for c in cs[:7] if c)) and _MONEY_RE.fullmatch(cs[7]):
                continue
            if cs[0] and not any(cs[1:]) and not _MONEY_RE.fullmatch(cs[0]):
                continue
            ok = False
            break
        if ok and seen_payroll:
            normalizations.append(
                {
                    "rule": "house-flex-8col-indented-payroll"
                    if indented_mode
                    else "house-flex-8col-headerless-payroll",
                    "table_index": subtable_index,
                }
            )
            aligned = []
            for r in raw_rows:
                cs = [_collapse(c) for c in r]
                if (
                    len(r) == 8
                    and not cs[0]
                    and not cs[1]
                    and cs[2]
                    and _SLASH_DATE_2YR_RE.fullmatch(cs[3])
                    and _SLASH_DATE_2YR_RE.fullmatch(cs[4])
                    and not cs[6]
                    and _MONEY_RE.fullmatch(cs[7])
                ):
                    aligned.append(["", "", "", r[2], r[3], r[4], r[5], r[7]])
                else:
                    aligned.append(r)
            return _render_html_table(_CANON_HOUSE_HDR_8, aligned)

    # 3. Pure 2-column or 3-column trailing totals-only table (continuation-page closing totals).
    if widths <= {2, 3} and non_empty_rows and not has_nonblank_cols:
        ok = True
        seen_total = False
        has_ytd = False
        for r in non_empty_rows:
            cs = [_collapse(c) for c in r]
            non_empty = [c for c in cs if c]
            if len(cs) == 2 and _TOTALS_LABEL_RE.search(cs[0]) and _MONEY_RE.fullmatch(cs[1]):
                seen_total = True
                continue
            if (
                len(cs) == 3
                and _TOTALS_LABEL_RE.search(cs[0])
                and (not cs[1] or _MONEY_RE.fullmatch(cs[1]))
                and _MONEY_RE.fullmatch(cs[2])
            ):
                seen_total = True
                if cs[1]:
                    has_ytd = True
                continue
            if (
                len(non_empty) == 1
                and not _MONEY_RE.fullmatch(non_empty[0])
                and not any(ch.isdigit() for ch in non_empty[0])
            ):
                continue
            ok = False
            break
        if ok and seen_total:
            normalizations.append(
                {
                    "rule": "house-flex-3col-totals" if has_ytd else "house-flex-2col-totals",
                    "table_index": subtable_index,
                }
            )
            aligned = []
            for r in raw_rows:
                cs = [_collapse(c) for c in r]
                if len(r) == 2 and _TOTALS_LABEL_RE.search(cs[0]) and _MONEY_RE.fullmatch(cs[1]):
                    aligned.append(
                        ["", "", "", "", "", "", r[0], "", r[1]] if has_ytd else ["", "", "", "", "", "", r[0], r[1]]
                    )
                elif len(r) == 3 and _TOTALS_LABEL_RE.search(cs[0]) and _MONEY_RE.fullmatch(cs[2]):
                    aligned.append(
                        ["", "", "", "", "", "", r[0], r[1], r[2]] if has_ytd else ["", "", "", "", "", "", r[0], r[2]]
                    )
                else:
                    lbl = next((c for c in r if _collapse(c)), "")
                    aligned.append([lbl] + [""] * (8 if has_ytd else 7))
            return _render_html_table(_CANON_HOUSE_HDR_9 if has_ytd else _CANON_HOUSE_HDR_8, aligned)

    # 4. Pure 3-column summary table (including 1-row summary blocks like ["FRANKED MAIL", ytd, qtd]).
    if widths == {3} and non_empty_rows:
        cols_ok = (not has_nonblank_cols) or (
            len(raw_cols) == 3
            and "YTD" in _collapse(raw_cols[1]).upper()
            and "QUARTERLY" in _collapse(raw_cols[2]).upper()
        )
        if cols_ok:
            ok = True
            seen_summary = False
            for r in non_empty_rows:
                cs = [_collapse(c) for c in r]
                if (
                    (_is_house_cost_category(cs[0]) or _TOTALS_LABEL_RE.search(cs[0]))
                    and _MONEY_RE.fullmatch(cs[1])
                    and _MONEY_RE.fullmatch(cs[2])
                ):
                    seen_summary = True
                    continue
                if cs[0] and not cs[1] and not cs[2] and not _MONEY_RE.fullmatch(cs[0]):
                    continue
                ok = False
                break
            if ok and seen_summary:
                normalizations.append({"rule": "house-flex-3col-summary", "table_index": subtable_index})
                aligned = []
                for r in raw_rows:
                    if len(r) != 3:
                        aligned.append(r)
                        continue
                    cs = [_collapse(c) for c in r]
                    if cs[0] and _MONEY_RE.fullmatch(cs[1]) and _MONEY_RE.fullmatch(cs[2]):
                        aligned.append(["", "", "", "", "", "", r[0], r[1], r[2]])
                    else:
                        aligned.append([r[0], "", "", "", "", "", "", "", ""])
                return _render_html_table(_CANON_HOUSE_HDR_9, aligned)

    # 5. Strict 8-column House ledger with merged `CODE VOUCHER` in col 1 (including blank-payee
    #    internal GPO `(TRANSFER)` rows where col 2 is empty and col 3..4 hold service dates):
    #    expand deterministically to canonical 9-column layout without altering any text/amount.
    if widths == {8} and non_empty_rows:
        has_merged_date_row = False
        has_unmerged_standard_row = False
        all_dated_compatible = True
        for r in non_empty_rows:
            cs = [_collapse(c) for c in r]
            if not _HOUSE_POSTED_DATE_RE.fullmatch(cs[0]):
                continue
            if _SLASH_DATE_2YR_RE.fullmatch(cs[4]) and _SLASH_DATE_2YR_RE.fullmatch(cs[5]):
                has_unmerged_standard_row = True
                break
            m_src = _MERGED_SOURCE_DOC_RE.fullmatch(cs[1])
            if (
                m_src is not None
                and _SLASH_DATE_2YR_RE.fullmatch(cs[3])
                and _SLASH_DATE_2YR_RE.fullmatch(cs[4])
                and not cs[6]
                and _MONEY_RE.fullmatch(cs[7])
            ):
                has_merged_date_row = True
            elif (
                m_src is not None
                and not cs[2]
                and not cs[3]
                and not cs[4]
                and not cs[5]
                and not cs[6]
                and _MONEY_RE.fullmatch(cs[7])
            ):
                has_merged_date_row = True
            else:
                all_dated_compatible = False
                break
        if has_merged_date_row and not has_unmerged_standard_row and all_dated_compatible:
            normalizations.append({"rule": "house-flex-8col-merged-voucher-to-9col", "table_index": subtable_index})
            aligned = []
            for r in raw_rows:
                if len(r) != 8:
                    aligned.append(r)
                    continue
                cs = [_collapse(c) for c in r]
                m_src = _MERGED_SOURCE_DOC_RE.fullmatch(cs[1]) if _HOUSE_POSTED_DATE_RE.fullmatch(cs[0]) else None
                if m_src is not None:
                    aligned.append([r[0], m_src.group(1), m_src.group(2), r[2], r[3], r[4], r[5], r[6], r[7]])
                elif cs[0] and not any(cs[1:]):
                    aligned.append([r[0], "", "", "", "", "", "", "", ""])
                else:
                    # Indented payroll / subtotal / summary row: col 0 stays col 0, cols 1..7 shift right by 1.
                    aligned.append([r[0], "", r[1], r[2], r[3], r[4], r[5], r[6], r[7]])
            return _render_html_table(_CANON_HOUSE_HDR_9, aligned)

    # Verbatim fallback (never alters cells; unknown shapes fail closed in spicy_docs QA!).
    return _render_html_table(raw_cols if has_nonblank_cols else (), raw_rows)


def _extract_house_prog_and_cat_from_context(text: str) -> tuple[str | None, str | None]:
    """Extract optional (program, cost_category) headings from one Flex row context string."""
    prog: str | None = None
    cat: str | None = None
    for seg in _split_flex_compound_context(text):
        cleaned = _collapse(seg)
        if not cleaned or "STATEMENT OF DISBURSEMENTS" in cleaned.upper():
            continue
        if _is_house_org_group(cleaned) or _is_house_office_heading(cleaned):
            continue
        if _TOTALS_LABEL_RE.search(cleaned) or _MONEY_RE.fullmatch(cleaned):
            continue
        if _is_house_cost_category(cleaned):
            cat = cleaned
        elif re.search(r"[A-Za-z]{3,}", cleaned) and "TOTALS" not in cleaned.upper():
            prog = cleaned
    return prog, cat


def _inject_house_context_section_headings(
    sub: Mapping[str, Any],
    *,
    gap_lines: Sequence[str],
    subtable_index: int,
    normalizations: list[dict[str, Any]],
) -> dict[str, Any]:
    """Inject audited in-table heading rows at ``row_idx > 0`` when ``row['context']`` shifts program/category.

    Never injects before Row 0 (preserving continuation-page semantics), never injects
    before closing subtotal/total rows, and never injects cost-category heading rows
    inside 2-amount summary blocks.
    """
    rows = list(sub["rows"])
    if len(rows) <= 1:
        return dict(sub)

    active_prog: str | None = None
    active_cat: str | None = None
    for gl in gap_lines:
        gp, gc = _extract_house_prog_and_cat_from_context(gl)
        if gp is not None:
            active_prog = gp
            active_cat = None
        if gc is not None:
            active_cat = gc

    new_rows: list[Mapping[str, Any]] = []
    seen_first_financial = False
    for ri, rw in enumerate(rows):
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        ctx_str = str(rw.get("context") or "")
        row_prog, row_cat = _extract_house_prog_and_cat_from_context(ctx_str)

        money_cells = [c for c in cells if _MONEY_RE.fullmatch(_collapse(c)) is not None]
        is_total_row = any(_TOTALS_LABEL_RE.search(_collapse(c)) for c in cells)
        if is_total_row:
            seen_first_financial = True
            new_rows.append(rw)
            if len(money_cells) >= 2:
                # Summary program subtotal or summary OFFICE TOTALS closes active program/category.
                active_prog = None
                active_cat = None
            else:
                # Detail subtotal closes active cost category.
                active_cat = None
            continue

        if not _row_has_financial_or_totals_content(cells):
            # Already an in-table heading/blank row: update active state from cells + context.
            for cell_txt in cells:
                cp, cc = _extract_house_prog_and_cat_from_context(cell_txt)
                if cp is not None:
                    active_prog = cp
                    active_cat = None
                if cc is not None:
                    active_cat = cc
            if row_prog is not None:
                active_prog = row_prog
            if row_cat is not None:
                active_cat = row_cat
            new_rows.append(rw)
            continue

        # Never inject a synthetic fresh section heading before the sub-table's very first
        # financial row (which may be a continuation even when leading heading rows precede it!).
        if not seen_first_financial:
            seen_first_financial = True
            if row_prog is not None:
                active_prog = row_prog
            if row_cat is not None:
                active_cat = row_cat
            new_rows.append(rw)
            continue

        # Real subsequent financial row (transaction or summary).
        is_summary_row = len(money_cells) >= 2
        emit_lines: list[str] = []
        if row_prog is not None and _norm_key(row_prog) != _norm_key(active_prog or ""):
            emit_lines.append(row_prog)
            active_prog = row_prog
            active_cat = None
        if not is_summary_row and row_cat is not None and _norm_key(row_cat) != _norm_key(active_cat or ""):
            emit_lines.append(row_cat)
            active_cat = row_cat

        if emit_lines and len(cells) >= 2:
            width = len(cells)
            for heading_line in emit_lines:
                new_rows.append({"cells": [heading_line, *([""] * (width - 1))], "context": ""})
                normalizations.append(
                    {
                        "rule": "house-flex-context-section-heading",
                        "table_index": subtable_index,
                        "row_index": ri,
                        "heading": heading_line,
                    }
                )
        new_rows.append(rw)

    return {**sub, "rows": new_rows}


def _norm_heading_segment(text: str) -> str:
    """Normalize one atomic House heading segment (stripping Con/trailing dashes) for exact equality matching."""
    cleaned = _collapse(text)
    stripped = _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", cleaned)).strip()
    stripped = _TRAILING_DASH_RE.sub("", re.sub(r"\s+Con[.:]?\s*$", "", stripped)).strip()
    return _norm_key(stripped)


def _extract_segments_norm_set(texts: Sequence[str]) -> frozenset[str]:
    """Split compound heading/context strings and return exact normalized atomic segments."""
    out: set[str] = set()
    for t in texts:
        for seg in _split_flex_compound_context(t):
            nk = _norm_heading_segment(seg)
            if nk:
                out.add(nk)
            # Also split fused "<YEAR OFFICE> OFFICIAL EXPENSES OF MEMBERS" without delimiter.
            m_oem = re.search(r"\s+(OFFICIAL\s+EXPENSES\s+OF\s+MEMBERS)$", seg)
            if m_oem is not None and m_oem.start() > 0:
                left_nk = _norm_heading_segment(seg[: m_oem.start()])
                if left_nk:
                    out.add(left_nk)
                out.add(_norm_heading_segment(m_oem.group(1)))
    return frozenset(out)


def _extract_heading_row_segments_norm(cells: Sequence[Any]) -> frozenset[str]:
    """Return normalized heading segments ONLY when ``cells`` is a pure single-cell heading row."""
    non_empty = [_collapse("" if c is None else str(c)) for c in cells if _collapse("" if c is None else str(c))]
    if len(non_empty) != 1:
        return frozenset()
    cell = non_empty[0]
    if (
        _MONEY_RE.fullmatch(cell)
        or _TOTALS_LABEL_RE.search(cell)
        or _SLASH_DATE_2YR_RE.fullmatch(cell)
        or _HOUSE_POSTED_DATE_RE.fullmatch(cell)
    ):
        return frozenset()
    return _extract_segments_norm_set([cell])


def _subtable_has_internal_detail_office_totals_followed_by_rows(rows: Sequence[Mapping[str, Any]]) -> bool:
    """Return True if a sub-table has detail OFFICE TOTALS: followed by financial rows without an in-table office heading."""
    seen_detail_ot = False
    for rw in rows:
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        if not any(_collapse(c) for c in cells):
            continue
        if _row_is_detail_office_totals(cells):
            seen_detail_ot = True
            continue
        if seen_detail_ot:
            if any(_is_house_office_heading(c) for c in cells if _collapse(c)):
                seen_detail_ot = False
                continue
            if _row_has_financial_or_totals_content(cells):
                return True
    return False


def _subtable_is_totals_only(rows: Sequence[Mapping[str, Any]]) -> bool:
    """Return True if every financial/totals row in a sub-table is a TOTALS row."""
    seen_any = False
    for rw in rows:
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        if not any(_collapse(c) for c in cells) or not _row_has_financial_or_totals_content(cells):
            continue
        seen_any = True
        if not any(_TOTALS_LABEL_RE.search(_collapse(c)) for c in cells):
            return False
    return seen_any


def _subtable_ends_with_summary_office_totals(rows: Sequence[Mapping[str, Any]]) -> bool:
    """Return True if the last non-empty row of a sub-table is a 2-amount summary OFFICE TOTALS: row."""
    for rw in reversed(rows):
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        non_empty = [_collapse(c) for c in cells if _collapse(c)]
        if not non_empty:
            continue
        money_vals = [c for c in non_empty if _MONEY_RE.fullmatch(c) is not None]
        text_vals = [c for c in non_empty if _MONEY_RE.fullmatch(c) is None]
        return (
            len(money_vals) == 2 and len(text_vals) == 1 and _OFFICE_TOTALS_LABEL_RE.fullmatch(text_vals[0]) is not None
        )
    return False


def _subtable_ending_program_subtotal_norm(rows: Sequence[Mapping[str, Any]]) -> str | None:
    """If a sub-table ends with a program-level TOTALS row (not OFFICE or cost category), return its normalized name."""
    for rw in reversed(rows):
        cells = ["" if c is None else str(c) for c in rw.get("cells", ())]
        if not any(_collapse(c) for c in cells):
            continue
        for c in cells:
            cleaned = _collapse(c)
            if _TOTALS_LABEL_RE.search(cleaned):
                base = _TOTALS_LABEL_RE.sub("", cleaned).strip()
                if base and base.upper() != "OFFICE" and not _is_house_cost_category(base):
                    return _norm_heading_segment(base)
        return None
    return None


def project_house_flex_outcome_to_html(
    outcome: Mapping[str, Any],
) -> tuple[str, list[dict[str, Any]], list[str]]:
    """Deterministically project a verified House Flex outcome into HTML/text for ``spicy_docs`` QA.

    Preserves exact cell text, splits multi-office tables cleanly at explicit
    ``row["context"]`` office boundaries, anchors ``outcome["headings"]`` to
    their exact sub-table gaps (failing closed on ambiguous placement), and
    applies only strict 100%-row-verified canonical table-shape projections.
    """
    normalizations: list[dict[str, Any]] = []
    quarantine_reasons: list[str] = []

    raw_tables = list(outcome.get("tables", ()))
    subtables: list[dict[str, Any]] = []
    for orig_idx, tbl in enumerate(raw_tables):
        subtables.extend(
            _split_house_flex_table_at_office_transitions(tbl, orig_table_index=orig_idx, normalizations=normalizations)
        )

    headings: list[str] = []
    for raw_h in outcome.get("headings", ()):
        collapsed_h = _collapse(str(raw_h))
        if not collapsed_h:
            continue
        if (
            "|" in collapsed_h
            or ">" in collapsed_h
            or "; " in collapsed_h
            or " / " in collapsed_h
            or re.search(r"\s+[—–]\s+(?!Con\b)", collapsed_h) is not None
        ):
            headings.extend(_split_flex_compound_context(collapsed_h))
        else:
            if not _DASH_CON_SUFFIX_RE.search(collapsed_h):
                collapsed_h = _TRAILING_DASH_RE.sub("", collapsed_h).strip()
            if collapsed_h:
                headings.append(collapsed_h)
    other_text = [str(o).strip() for o in outcome.get("other_text", ()) if str(o).strip()]

    # Determine deterministic anchor sub-table index for each heading in outcome["headings"].
    gap_lines_by_subtable: list[list[str]] = [[] for _ in range(max(1, len(subtables)))]
    if subtables:
        # Precompute exact normalized atomic segment sets per sub-table (never loose substring matching!):
        # (title+gap_segs, row0_ctx_segs, row0_heading_cell_segs, later_heading_cell_segs, later_ctx_segs, ends_detail_ot)
        sub_meta: list[tuple[frozenset[str], frozenset[str], frozenset[str], frozenset[str], frozenset[str], bool]] = []
        for sub in subtables:
            tg_segs = _extract_segments_norm_set([sub["title"], *sub["gap_headings"]])
            r0_ctx_segs = (
                _extract_segments_norm_set([str(sub["rows"][0].get("context") or "")]) if sub["rows"] else frozenset()
            )
            r0_heading_segs = (
                _extract_heading_row_segments_norm(sub["rows"][0].get("cells", ())) if sub["rows"] else frozenset()
            )
            later_heading_segs: set[str] = set()
            later_ctx_segs: set[str] = set()
            for rw in sub["rows"][1:]:
                later_heading_segs.update(_extract_heading_row_segments_norm(rw.get("cells", ())))
                later_ctx_segs.update(_extract_segments_norm_set([str(rw.get("context") or "")]))
            ends_detail_ot = _subtable_ends_with_detail_office_totals(sub["rows"])
            sub_meta.append(
                (
                    tg_segs,
                    r0_ctx_segs,
                    r0_heading_segs,
                    frozenset(later_heading_segs),
                    frozenset(later_ctx_segs),
                    ends_detail_ot,
                )
            )

        # Detail-OFFICE-TOTALS boundaries strictly before the last sub-table.
        post_ot_boundaries = [ti + 1 for ti in range(len(subtables) - 1) if sub_meta[ti][5]]

        # First pass: locate explicit Row-0 / title / gap anchors by EXACT normalized segment match.
        # NEVER hoist an office/program/category heading that belongs to later rows (row_idx > 0) above Row 0!
        anchors: list[int | None] = []
        in_table_later_indices: set[int] = set()
        unmatched_office_indices: list[int] = []
        for hi, h in enumerate(headings):
            hu = h.upper()
            h_norm = _norm_heading_segment(h)
            found_ti: int | None = None
            if h_norm:
                for ti, (tg_segs, r0_ctx_segs, r0_heading_segs, _, _, _) in enumerate(sub_meta):
                    if h_norm in tg_segs or h_norm in r0_ctx_segs or h_norm in r0_heading_segs:
                        found_ti = ti
                        break
            if found_ti is None and _is_house_office_heading(h):
                # Check if this office heading is ALREADY printed as an in-table heading cell at row_idx > 0.
                in_later_cell_ti = next(
                    (
                        ti
                        for ti, (_, _, _, later_heading_segs, _, _) in enumerate(sub_meta)
                        if h_norm and h_norm in later_heading_segs
                    ),
                    None,
                )
                if in_later_cell_ti is not None:
                    # Leave it strictly in-table where it is printed; NEVER hoist above Row 0!
                    in_table_later_indices.add(hi)
                    found_ti = in_later_cell_ti
                else:
                    # If it appears ONLY in a later row's context (not cells, not split), fail closed!
                    in_later_ctx = any(
                        h_norm and h_norm in later_ctx_segs for _, _, _, _, later_ctx_segs, _ in sub_meta
                    )
                    if in_later_ctx:
                        quarantine_reasons.append("retained_flex_ambiguous_heading_placement")
                    else:
                        unmatched_office_indices.append(hi)
            elif found_ti is None and not _is_house_org_group(h) and "STATEMENT OF DISBURSEMENTS" not in hu:
                # NEVER hoist a mid-table program or cost-category heading above Row 0 when it
                # belongs to later rows (row_idx > 0); _inject_house_context_section_headings
                # emits it at the exact row transition instead!
                in_later_ti = next(
                    (
                        ti
                        for ti, (_, _, _, later_heading_segs, later_ctx_segs, _) in enumerate(sub_meta)
                        if h_norm and (h_norm in later_heading_segs or h_norm in later_ctx_segs)
                    ),
                    None,
                )
                if in_later_ti is not None:
                    in_table_later_indices.add(hi)
                    found_ti = in_later_ti
            anchors.append(found_ti)

        # Resolve unmatched office headings deterministically (or fail closed if ambiguous!).
        if unmatched_office_indices:
            # A sub-table already has a claimed office if an anchored heading OR its own
            # split gap_headings / title already declares an office heading.
            claimed_office_tis = {
                anchors[i]
                for i, h in enumerate(headings)
                if _is_house_office_heading(h) and anchors[i] is not None and i not in in_table_later_indices
            }
            for ti, sub in enumerate(subtables):
                if (
                    any(_is_house_office_heading(gh) for gh in sub["gap_headings"])
                    or _extract_office_from_context(sub["title"]) is not None
                ):
                    claimed_office_tis.add(ti)

            # A continuation office heading (—Con.) belongs exclusively at top-of-page (ti == 0).
            remaining_unmatched: list[int] = []
            for hi in unmatched_office_indices:
                h_txt = headings[hi]
                is_con_office = bool(_DASH_CON_SUFFIX_RE.search(h_txt) or re.search(r"\s+Con[.:]?\s*$", h_txt))
                if is_con_office and 0 not in claimed_office_tis:
                    anchors[hi] = 0
                    claimed_office_tis.add(0)
                else:
                    remaining_unmatched.append(hi)

            if remaining_unmatched:
                t0_has_internal_ot = _subtable_has_internal_detail_office_totals_followed_by_rows(subtables[0]["rows"])
                if not post_ot_boundaries:
                    if len(remaining_unmatched) == 1 and 0 not in claimed_office_tis and not t0_has_internal_ot:
                        anchors[remaining_unmatched[0]] = 0
                    else:
                        # Multiple unmatched offices OR internal detail OFFICE TOTALS: without split -> ambiguous!
                        quarantine_reasons.append("retained_flex_ambiguous_heading_placement")
                else:
                    free_boundaries = [b for b in post_ot_boundaries if b not in claimed_office_tis]
                    if len(remaining_unmatched) == 1 and len(free_boundaries) == 1:
                        anchors[remaining_unmatched[0]] = free_boundaries[0]
                        normalizations.append(
                            {
                                "rule": "house-flex-anchor-office-after-detail-totals",
                                "heading": headings[remaining_unmatched[0]],
                                "table_index": free_boundaries[0],
                            }
                        )
                    elif (
                        len(remaining_unmatched) == 1
                        and len(free_boundaries) == 0
                        and 0 not in claimed_office_tis
                        and not t0_has_internal_ot
                    ):
                        # All post-OT boundaries are already claimed by later offices -> this one is top-of-page!
                        anchors[remaining_unmatched[0]] = 0
                    else:
                        quarantine_reasons.append("retained_flex_ambiguous_heading_placement")

        # Second pass: anchor non-office headings (org_group binds to the immediately following
        # office heading if one exists; program/category binds to the active preceding office
        # heading or top-of-page 0). Skip office/program/category headings already anchored to row > 0!
        last_anchor: int = 0
        for hi, h in enumerate(headings):
            if hi in in_table_later_indices:
                later_ti = anchors[hi]
                if later_ti is not None:
                    last_anchor = later_ti
                continue
            ti = anchors[hi]
            if ti is None:
                if _is_house_org_group(h):
                    # Bind forward to the next office heading if present right after this group line.
                    next_office_ti = next(
                        (
                            anchors[j]
                            for j in range(hi + 1, len(headings))
                            if _is_house_office_heading(headings[j])
                            and anchors[j] is not None
                            and j not in in_table_later_indices
                        ),
                        None,
                    )
                    ti = next_office_ti if next_office_ti is not None else last_anchor
                else:
                    cand_ti = last_anchor
                    if cand_ti < len(subtables) - 1 and _subtable_is_totals_only(subtables[cand_ti]["rows"]):
                        # Never hoist a new program/category heading onto a prior office's trailing totals table!
                        cand_ti += 1
                    elif (
                        cand_ti == 0
                        and len(subtables) > 1
                        and not _is_house_cost_category(h)
                        and "STATEMENT OF DISBURSEMENTS" not in h.upper()
                    ):
                        # If subtables[0] is an unnamed continuation table ending in a DIFFERENT program's
                        # subtotal (e.g. PERSONNEL TOTALS: before NONPERSONNEL), anchor to subtables[1]!
                        t0_has_office = any(
                            _is_house_office_heading(x)
                            for x in (*gap_lines_by_subtable[0], *subtables[0]["gap_headings"])
                        ) or (_extract_office_from_context(subtables[0]["title"]) is not None)
                        t0_end_prog = _subtable_ending_program_subtotal_norm(subtables[0]["rows"])
                        if not t0_has_office and (
                            (t0_end_prog is not None and t0_end_prog != _norm_heading_segment(h))
                            or _subtable_ends_with_summary_office_totals(subtables[0]["rows"])
                        ):
                            cand_ti = 1
                    ti = cand_ti
                anchors[hi] = ti
            last_anchor = ti
            gap_lines_by_subtable[ti].append(h)

        # Third pass: when Flex lists multiple mid-table programs or cost categories for the
        # same sub-table in outcome["headings"], emit ONLY the leading one (preferring the
        # exact normalized match in subtable.title / rows[0].context, else the first in order) so
        # later mid-table categories/programs never overwrite Row 0's attribution!
        for ti, sub in enumerate(subtables):
            r0_anchor_segs = sub_meta[ti][0] | sub_meta[ti][1]

            def _is_non_office_prog(line: str) -> bool:
                return (
                    not _is_house_org_group(line)
                    and not _is_house_office_heading(line)
                    and not _is_house_cost_category(line)
                    and "STATEMENT OF DISBURSEMENTS" not in line.upper()
                )

            gap_list = gap_lines_by_subtable[ti]
            cats = [ln for ln in gap_list if _is_house_cost_category(ln)]
            progs = [ln for ln in gap_list if _is_non_office_prog(ln)]
            keep_cat: str | None = None
            if cats:
                keep_cat = next((c for c in cats if _norm_heading_segment(c) in r0_anchor_segs), cats[0])
            keep_prog: str | None = None
            if progs:
                keep_prog = next((p for p in progs if _norm_heading_segment(p) in r0_anchor_segs), progs[0])
            filtered: list[str] = []
            for ln in gap_list:
                if _is_house_cost_category(ln):
                    if ln == keep_cat:
                        filtered.append(ln)
                        keep_cat = None
                elif _is_non_office_prog(ln):
                    if ln == keep_prog:
                        filtered.append(ln)
                        keep_prog = None
                else:
                    filtered.append(ln)
            gap_lines_by_subtable[ti] = filtered
    else:
        gap_lines_by_subtable[0].extend(headings)

    parts: list[str] = []
    page_label = outcome.get("page_label")
    if isinstance(page_label, str) and _collapse(page_label):
        parts.append(_collapse(page_label))

    if not subtables:
        parts.extend(gap_lines_by_subtable[0])
    else:
        for ti, sub in enumerate(subtables):
            gap_lines: list[str] = []
            seen_u: set[str] = set()
            for candidate in (
                *gap_lines_by_subtable[ti],
                *sub["gap_headings"],
                *_split_flex_compound_context(sub["title"]),
            ):
                cleaned = _collapse(candidate)
                if not cleaned:
                    continue
                cu = cleaned.upper()
                if cu not in seen_u:
                    seen_u.add(cu)
                    gap_lines.append(cleaned)

            # Fail closed if >1 distinct office heading lands in the same pre-table gap!
            distinct_gap_offices = {
                _TRAILING_DASH_RE.sub("", _DASH_CON_SUFFIX_RE.sub("", ln).strip()).strip().upper()
                for ln in gap_lines
                if _is_house_office_heading(ln)
            }
            if len(distinct_gap_offices) > 1:
                quarantine_reasons.append("retained_flex_ambiguous_heading_placement")

            def _house_gap_rank(line: str) -> int:
                if "STATEMENT OF DISBURSEMENTS" in line.upper():
                    return 0
                if _is_house_org_group(line):
                    return 1
                if _is_house_office_heading(line):
                    return 2
                if _is_house_cost_category(line):
                    return 4
                return 3

            gap_lines.sort(key=_house_gap_rank)
            # If sub["title"] matches a canonical cost category (e.g. a program named "SUPPLIES AND MATERIALS")
            # while Row 0's explicit context specifies a DIFFERENT canonical cost category (e.g. "FRANKED MAIL"),
            # append Row 0's explicit category after gap_lines so title never shadows Row 0's true category.
            if sub["rows"] and _is_house_cost_category(sub["title"]):
                r0_cells = ["" if c is None else str(c) for c in sub["rows"][0].get("cells", ())]
                r0_moneys = [c for c in r0_cells if _MONEY_RE.fullmatch(_collapse(c)) is not None]
                r0_is_total = any(_TOTALS_LABEL_RE.search(_collapse(c)) for c in r0_cells)
                if len(r0_moneys) == 1 and not r0_is_total:
                    _, r0_cat = _extract_house_prog_and_cat_from_context(str(sub["rows"][0].get("context") or ""))
                    if r0_cat is not None and _norm_heading_segment(r0_cat) != _norm_heading_segment(sub["title"]):
                        if _norm_heading_segment(r0_cat) not in {_norm_heading_segment(gl) for gl in gap_lines}:
                            gap_lines.append(r0_cat)
                            normalizations.append(
                                {
                                    "rule": "house-flex-row0-context-category-after-title",
                                    "table_index": ti,
                                    "heading": r0_cat,
                                }
                            )
            parts.extend(gap_lines)
            enriched_sub = _inject_house_context_section_headings(
                sub,
                gap_lines=gap_lines,
                subtable_index=ti,
                normalizations=normalizations,
            )
            parts.append(_project_house_subtable_html(enriched_sub, subtable_index=ti, normalizations=normalizations))

    parts.extend(other_text)
    return "\n\n".join(parts), normalizations, list(dict.fromkeys(quarantine_reasons))
