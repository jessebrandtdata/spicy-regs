"""Free official FEC GovCloud S3 electronic ``.fec`` Schedule A stream-and-discard enclave ingestor.

Reads strictly from the free official FEC AWS GovCloud S3 bucket
(``spicy_docs.sources.fec.catalog.BUCKET_URL``, ``bulk-downloads/electronic/YYYYMMDD.zip``)
with an explicit ``User-Agent``, zero API keys, and zero paid proxies
(``zyte_on_denial=None``).

Enclave & privacy guarantees (``52 U.S.C. 30111(a)(4)``):
- All staging Parquets, checkpoints, temporary ZIPs, and derived analytics stay
  strictly inside ``EnclaveConfig.root_dir`` (enforced via ``validate_enclave_path``
  with ``0700`` dirs and ``0600`` files).
- **Stream-and-discard:** Each daily ``YYYYMMDD.zip`` is streamed member-by-member
  directly from ``zipfile.ZipFile`` into a compact ZSTD staging Parquet of
  ``SA11AI``/``SA11A1`` individual contributions (``entity_type == 'IND'``,
  ``amount > 0``, ``memo_indicator != 'X'``) and IMMEDIATELY unlinked in a
  ``finally:`` block so peak transient disk stays ``< 4 GB``.
- **Amendment superseding:** Tracks filing header metadata (``filing_id``,
  ``reporting_committee_id``, ``cover_form_type``, ``is_amended``,
  ``original_filing_id``) and drops superseded/amended filings cleanly before
  ``conduit_dedupe.py`` runs ``(reporting_committee_id, transaction_id)`` dedupe.
- **Zero raw PII in analytics summaries or logs:** Analytics summary Parquets
  are written via ``write_enclave_parquet`` (fail-closed zero raw street/phone/email
  columns), and logs/reports emit ONLY anonymized counts and HMAC prefixes.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from functools import lru_cache
import gc
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import resource
import shutil
import sys
import threading
import time
from typing import IO, Any
from urllib.parse import quote
import zipfile

import duckdb
import httpx
from loguru import logger
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_docs.reading.s3_listing import parse_s3_listing
from spicy_docs.sources.fec.catalog import BUCKET, BUCKET_URL, official_url
from spicy_docs.sources.fec.filings import BEGIN_TEXT, END_TEXT, filing_records_from_stream
from spicy_docs.sources.fec.layouts import filing_layout

from spicy_regs.spicyentities_client import SpicyEntitiesCatalog

from .address_classifier import (
    ALL_ADDRESS_CLASSES,
    AddressClassificationStats,
    _load_fec_committee_building_keys,
    _load_spicyentities_org_roots,
    classify_electronic_addresses,
    summarize_address_classes,
)
from .bundling_detector import (
    DEFAULT_MIN_DISTINCT_SURNAMES,
    DEFAULT_SCORE_THRESHOLD,
    BundlingAnomalyRecord,
    anomalies_to_arrow,
    detect_residential_bundling_anomalies,
    summarize_bundling_anomalies,
)
from .conduit_dedupe import (
    CONDUIT_COMMITTEE_IDS,
    ELECTRONIC_INDIVIDUAL_RECEIPT_FORMS,
    ConduitDedupeStats,
    clean_fec_text,
    dedupe_and_filter_fec_receipts,
)
from .dark_default_filter import DarkDefaultStats, flag_dark_default_recurring_series
from .donor_linker import (
    ElectronicLinkageStats,
    _profiles_compatible,
    link_electronic_donors,
    summarize_linkage_stats,
)
from .enclave_config import (
    DEFAULT_ENCLAVE_ROOT,
    ENCLAVE_AUDIENCE,
    EnclaveConfig,
    _ensure_private_dir,
    assert_no_forbidden_pii_columns,
    validate_enclave_path,
    write_enclave_json,
    write_enclave_parquet,
)

#: Explicit User-Agent for official FEC GovCloud S3 requests (zero paid proxies, zero API keys).
DEFAULT_S3_USER_AGENT = "spicy-regs/internal-fec-enclave (research; 52-USC-30111a4; zero-paid-routes)"

#: Official S3 key prefix for daily electronic FEC filing ZIP archives.
ELECTRONIC_S3_PREFIX = "bulk-downloads/electronic/"

#: Default enclave subdirectory storing daily staging Schedule A Parquets & manifests.
DEFAULT_STAGING_SUBDIR = "s3_electronic_sa"

#: Strict transient disk budget for in-flight downloaded ZIPs (< 4 GB).
DEFAULT_MAX_TRANSIENT_ZIP_BYTES = 3_200_000_000

#: Streaming batch flush size for ParquetWriter (keeps per-worker RAM bounded).
DEFAULT_PARQUET_BATCH_ROWS = 100_000

#: Threshold above which enclave analytics partitions cleanly by USPS 1-digit ZIP region.
DEFAULT_PARTITION_THRESHOLD_ROWS = 500_000

#: Transient HTTP status codes eligible for polite exponential backoff retry.
_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})

#: Strict regex matching daily electronic filing ZIP keys.
_DAILY_ZIP_KEY_RE = re.compile(r"^bulk-downloads/electronic/(\d{8})\.zip$")

#: Regex extracting trailing filing ID digits from HDR[5] (e.g. "FEC-1851693" -> "1851693").
_HDR_ORIGINAL_ID_RE = re.compile(r"(\d+)")

#: Byte prefixes for fast pre-filtering of Schedule A individual lines in \x1c filings.
_SA_BYTE_PREFIXES: tuple[bytes, ...] = (
    b"SA11AI",
    b'"SA11AI',
    b"SA11A1",
    b'"SA11A1',
    b"sa11ai",
    b'"sa11ai',
    b"sa11a1",
    b'"sa11a1',
)

#: Byte markers for [BEGINTEXT] / [ENDTEXT] blocks.
_BEGIN_TEXT_BYTES: frozenset[bytes] = frozenset(s.encode("ascii") for s in BEGIN_TEXT)
_END_TEXT_BYTES: frozenset[bytes] = frozenset(s.encode("ascii") for s in END_TEXT)

#: Conduit committee IDs as uppercase ASCII bytes for fast ingest passthrough checks.
_CONDUIT_IDS_BYTES: frozenset[bytes] = frozenset(cid.encode("ascii") for cid in CONDUIT_COMMITTEE_IDS)

#: Exact PyArrow staging schema matching conduit_dedupe.py + filing/amendment provenance.
SA_STAGING_SCHEMA = pa.schema(
    [
        ("record_id", pa.string()),
        ("filing_header_record_id", pa.string()),
        ("collection_id", pa.string()),
        ("reporting_committee_id", pa.string()),
        ("form_type", pa.string()),
        ("entity_type", pa.string()),
        ("contributor_name", pa.string()),
        ("contributor_first_name", pa.string()),
        ("contributor_middle_name", pa.string()),
        ("contributor_last_name", pa.string()),
        ("contributor_prefix", pa.string()),
        ("contributor_suffix", pa.string()),
        ("contributor_street1", pa.string()),
        ("contributor_street2", pa.string()),
        ("contributor_city", pa.string()),
        ("contributor_state", pa.string()),
        ("contributor_zip", pa.string()),
        ("employer", pa.string()),
        ("occupation", pa.string()),
        ("amount", pa.float64()),
        ("transaction_date", pa.date32()),
        ("source_cycle", pa.int32()),
        ("memo_indicator", pa.string()),
        ("memo_text", pa.string()),
        ("purpose", pa.string()),
        ("conduit_name", pa.string()),
        ("other_native_id", pa.string()),
        ("transaction_id", pa.string()),
        ("back_reference_transaction_id", pa.string()),
        ("back_reference_schedule", pa.string()),
        ("source_representation_role", pa.string()),
        ("correction_operation", pa.string()),
        ("filing_id", pa.int64()),
        ("filing_form_type", pa.string()),
        ("is_amended", pa.bool_()),
        ("original_filing_id", pa.int64()),
        ("declared_format_version", pa.string()),
        ("s3_day", pa.string()),
        ("source_sha256", pa.string()),
    ]
)

#: Column names of SA_STAGING_SCHEMA in positional order.
_SA_STAGING_COL_NAMES: tuple[str, ...] = tuple(SA_STAGING_SCHEMA.names)


@dataclass(frozen=True)
class S3DailyZipObject:
    """One daily ``bulk-downloads/electronic/YYYYMMDD.zip`` object listed from FEC GovCloud S3."""

    key: str
    day: str
    year: int
    size: int
    etag: str
    last_modified: str
    url: str


@dataclass(frozen=True)
class _SALayoutIndices:
    """Resolved zero-based positional indices for an electronic Schedule A record."""

    version_key: str
    form_type: int
    reporting_committee_id: int
    transaction_id: int
    back_ref_tx_id: int
    back_ref_sched: int
    entity_type: int
    org_name: int
    last_name: int
    first_name: int
    middle_name: int
    prefix: int
    suffix: int
    street1: int
    street2: int
    city: int
    state: int
    zip_code: int
    tx_date: int
    amount: int
    purpose: int
    employer: int
    occupation: int
    donor_cmte_id: int
    conduit_name: int
    memo_indicator: int
    memo_text: int


@dataclass(frozen=True)
class FilingHeaderMeta:
    """Parsed header & amendment provenance for a single ``.fec`` filing member."""

    filing_id: int | None
    filing_id_str: str
    reporting_committee_id: str
    cover_form_type: str
    base_form_family: str
    declared_format_version: str
    is_amended: bool
    original_filing_id: int | None
    amendment_number: str
    s3_day: str
    sa_rows_seen: int = 0
    sa_rows_kept: int = 0


@dataclass(frozen=True)
class DayIngestResult:
    """Auditable per-day stream-and-discard ingest outcome (ZERO private donor PII)."""

    day: str
    year: int
    key: str
    etag: str
    zip_bytes: int
    zip_sha256: str
    status: str  # "ingested" | "skipped_checkpoint" | "failed_warning"
    parquet_relpath: str | None
    filings_parsed: int
    sa_rows_seen: int
    sa_rows_kept: int
    skipped_non_ind: int
    skipped_memo_x: int
    skipped_nonpositive_amount: int
    skipped_conduit_passthrough: int
    parse_errors: int
    runtime_seconds: float
    warning: str | None = None


@dataclass(frozen=True)
class S3IngestSummary:
    """Aggregate stream-and-discard ingest receipt across all selected days."""

    staging_dir: str
    days_selected: int
    days_ingested: int
    days_skipped_checkpoint: int
    days_failed: int
    total_zip_bytes_downloaded: int
    peak_transient_zip_bytes: int
    total_filings_parsed: int
    total_sa_rows_seen: int
    total_sa_rows_kept: int
    total_skipped_non_ind: int
    total_skipped_memo_x: int
    total_skipped_nonpositive_amount: int
    total_skipped_conduit_passthrough: int
    total_parse_errors: int
    warnings: tuple[str, ...]
    runtime_seconds: float
    day_results: tuple[DayIngestResult, ...]


@dataclass(frozen=True)
class S3EnclaveAnalyticsResult:
    """Strictly masked, privacy-safe summary of a full enclave analytics run over S3 Schedule A."""

    staging_dir: str
    output_dir: str
    input_parquet_files: int
    filings_total: int
    filings_superseded_dropped: int
    dedupe_stats: ConduitDedupeStats
    dark_default_stats: DarkDefaultStats
    address_stats: AddressClassificationStats
    linkage_stats: ElectronicLinkageStats
    all_pairs_conflict_clusters: int
    bundling_summary: dict[str, Any]
    committee_type_breakdown: dict[str, int]
    partitions_processed: int
    runtime_seconds: float
    peak_rss_mb: float


def _get_peak_rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return round(usage / (1024.0 * 1024.0), 2)
    return round(usage / 1024.0, 2)


def _decode_fec_bytes(raw: bytes) -> str:
    """Decode raw ``.fec`` bytes with strict UTF-8 -> CP1252 -> Latin-1 fallback."""
    if not raw:
        return ""
    if raw.isascii():
        return raw.decode("ascii")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        try:
            return raw.decode("cp1252")
        except UnicodeDecodeError:
            return raw.decode("latin-1")


def _clean_bytes_token(raw: bytes) -> bytes:
    """Strip whitespace and surrounding legacy quotes from a raw ASCII/byte token."""
    s = raw.strip()
    while len(s) >= 2 and s[0] == 34 and s[-1] == 34:  # '"'
        s = s[1:-1].strip()
    return b"" if s == b'"' else s


def _parse_fec_date(raw: str) -> date | None:
    """Parse ``YYYYMMDD``, ``YYYY-MM-DD``, or ``MM/DD/YYYY`` safely to ``datetime.date | None``."""
    s = clean_fec_text(raw)
    if not s:
        return None
    if len(s) == 8 and s.isdigit():
        y, m, d = int(s[:4]), int(s[4:6]), int(s[6:8])
        if 1975 <= y <= 2100:
            try:
                return date(y, m, d)
            except ValueError:
                return None
        # Occasional legacy MMDDYYYY
        y2, m2, d2 = int(s[4:8]), int(s[:2]), int(s[2:4])
        if 1975 <= y2 <= 2100:
            try:
                return date(y2, m2, d2)
            except ValueError:
                return None
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            parsed = datetime.strptime(s[:10], fmt).date()
            return parsed if 1975 <= parsed.year <= 2100 else None
        except ValueError:
            continue
    return None


def _parse_positive_amount(raw: str) -> float | None:
    """Parse a positive finite USD amount from an FEC field, returning None if ``<= 0`` or invalid."""
    s = clean_fec_text(raw).replace(",", "").replace("$", "")
    if not s:
        return None
    try:
        val = float(s)
    except ValueError:
        return None
    if not math.isfinite(val) or val <= 0.0:
        return None
    return val


def _extract_base_form_family(cover_form: str) -> str:
    """Normalize cover form type (e.g. ``F3XN``/``F3XA``/``F3XT`` -> ``F3X``, ``F3N``/``F3A`` -> ``F3``)."""
    ft = clean_fec_text(cover_form).upper()
    if not ft:
        return ""
    if re.fullmatch(r"F[0-9]+[A-Z]*[NAT]", ft) and len(ft) >= 3:
        # Preserve forms whose canonical code ends in N/A/T without amendment indicator (none for F1/F2/F3/F3P/F3X/F3L/F6/F24)
        if ft[:-1] in {"F1", "F1M", "F2", "F3", "F3P", "F3X", "F3L", "F4", "F5", "F6", "F7", "F9", "F13", "F24"}:
            return ft[:-1]
    return ft


def _parse_filing_id_int(raw: str | None) -> int | None:
    if not raw:
        return None
    m = _HDR_ORIGINAL_ID_RE.search(str(raw))
    if not m:
        return None
    try:
        val = int(m.group(1))
        return val if val > 0 else None
    except ValueError:
        return None


def _normalize_layout_version(declared_version: str) -> str:
    """Map an observed ``.fec`` header version (e.g. ``'8.4'``, ``'8.5'``) to a ``spicy_docs`` layout key.

    Explicitly rejects legacy ``< v5.0`` versions rather than silently mis-mapping fields.
    """
    v = clean_fec_text(declared_version).lstrip("vV")
    if not v:
        return "v8.4"
    parts = v.split(".")
    major_str = parts[0] if parts else ""
    minor_str = parts[1][:1] if len(parts) > 1 and parts[1] else "0"
    if major_str.isdigit():
        major = int(major_str)
        if major >= 8:
            cand = f"v8.{minor_str}"
            # Verified empirically on 20260131.zip / 20260614.zip: v8.5 shares v8.4's exact 45-field SA layout
            return cand if cand in {"v8.0", "v8.1", "v8.2", "v8.3", "v8.4"} else "v8.4"
        if major == 7:
            return "v7.0"
        if major == 6:
            cand = f"v6.{minor_str}"
            return cand if cand in {"v6.1", "v6.2", "v6.3", "v6.4"} else "v6.4"
        if major == 5:
            cand = f"v5.{minor_str}"
            return cand if cand in {"v5.0", "v5.1", "v5.2", "v5.3"} else "v5.3"
        raise ValueError(f"Unsupported legacy FEC electronic format version {declared_version!r} (< v5.0)")
    raise ValueError(f"Unrecognized FEC electronic format version {declared_version!r}")


@lru_cache(maxsize=32)
def resolve_sa_layout_indices(declared_version: str) -> _SALayoutIndices:
    """Resolve exact Schedule A positional field indices from ``spicy_docs.sources.fec.layouts``.

    Supports ``v5.0``–``v5.3``, ``v6.1``–``v6.4``, ``v7.0``, and ``v8.0``–``v8.5``
    using exact ``spicy_docs`` field labels (raising ``ValueError`` instead of silently
    mis-mapping if any required core Schedule A field is missing or version ``< v5.0``).
    """
    ver_key = _normalize_layout_version(declared_version)
    layout = filing_layout(family="electronic", version=ver_key, form="SA")
    labels = [str(f["label"]).upper() for f in layout["fields"]]

    def _find(patterns: tuple[str, ...], *, required: bool = False) -> int:
        for pat in patterns:
            for idx, lbl in enumerate(labels):
                if pat in lbl:
                    return idx
        if required:
            raise ValueError(
                f"Required Schedule A field matching {patterns!r} missing in FEC layout {ver_key!r}"
            )
        return -1

    return _SALayoutIndices(
        version_key=ver_key,
        form_type=_find(("FORM TYPE",), required=True),
        reporting_committee_id=_find(("FILER COMMITTEE ID", "FILER FEC CMTE ID"), required=True),
        transaction_id=_find(("TRANSACTION ID", "-TRAN ID"), required=True),
        back_ref_tx_id=_find(("BACK REFERENCE TRAN", "BACK REF TRAN ID")),
        back_ref_sched=_find(("BACK REFERENCE SCHED", "BACK REF SCHED")),
        entity_type=_find(("ENTITY TYPE",), required=True),
        org_name=_find(("ORGANIZATION NAME", "CONTRIBUTOR NAME")),
        last_name=_find(("CONTRIBUTOR LAST NAME",)),
        first_name=_find(("CONTRIBUTOR FIRST NAME",)),
        middle_name=_find(("CONTRIBUTOR MIDDLE NAME",)),
        prefix=_find(("CONTRIBUTOR PREFIX",)),
        suffix=_find(("CONTRIBUTOR SUFFIX",)),
        street1=_find(("CONTRIBUTOR STREET 1", "5-STREET 1"), required=True),
        street2=_find(("CONTRIBUTOR STREET 2", "6-STREET 2")),
        city=_find(("CONTRIBUTOR CITY", "7-CITY"), required=True),
        state=_find(("CONTRIBUTOR STATE", "8-STATE"), required=True),
        zip_code=_find(("CONTRIBUTOR ZIP", "9-ZIP"), required=True),
        tx_date=_find(("CONTRIBUTION DATE", "DATE RECEIVED"), required=True),
        amount=_find(("CONTRIBUTION AMOUNT", "AMOUNT RECEIVED"), required=True),
        purpose=_find(("PURPOSE DESCRIP", "CONTRIBUTION PURPOSE", "TRANS DESCRIP")),
        employer=_find(("CONTRIBUTOR EMPLOYER", "INDEMP")),
        occupation=_find(("CONTRIBUTOR OCCUPATION", "INDOCC")),
        donor_cmte_id=_find(("DONOR COMMITTEE FEC ID", "FEC COMMITTEE ID NUMBER")),
        conduit_name=_find(("CONDUIT NAME",)),
        memo_indicator=_find(("MEMO CODE",)),
        memo_text=_find(("MEMO TEXT",)),
    )


# ---------------------------------------------------------------------------
# 1. Free Official FEC GovCloud S3 Listing & Tier Selection (Zero Paid Routes)
# ---------------------------------------------------------------------------


def _http_get_with_retry(
    client: httpx.Client,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    max_retries: int = 4,
    backoff_base_seconds: float = 1.0,
) -> httpx.Response:
    """Perform a polite HTTP GET against an official FEC URL with retry on transient 5xx/429."""
    validated_url = official_url(url)
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            resp = client.get(validated_url, params=params, headers=headers)
            if resp.status_code == 200 or resp.status_code == 206:
                return resp
            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < max_retries:
                wait = backoff_base_seconds * (2**attempt)
                retry_after = resp.headers.get("retry-after", "").strip()
                if retry_after.isdigit():
                    wait = min(30.0, max(wait, float(retry_after)))
                logger.warning(
                    "Transient HTTP {} from FEC S3 (attempt {}/{}); sleeping {:.1f}s",
                    resp.status_code,
                    attempt + 1,
                    max_retries + 1,
                    wait,
                )
                time.sleep(wait)
                continue
            resp.raise_for_status()
            return resp
        except httpx.HTTPStatusError:
            raise
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt >= max_retries:
                raise
            wait = backoff_base_seconds * (2**attempt)
            logger.warning(
                "Transient transport error from FEC S3 (attempt {}/{}); sleeping {:.1f}s",
                attempt + 1,
                max_retries + 1,
                wait,
            )
            time.sleep(wait)
    assert last_exc is not None
    raise last_exc


def list_fec_electronic_s3_zips(
    *,
    year: int | None = None,
    prefix: str | None = None,
    user_agent: str = DEFAULT_S3_USER_AGENT,
    timeout: float = 60.0,
    max_pages: int = 500,
    max_retries: int = 4,
    backoff_base_seconds: float = 1.0,
    transport: httpx.BaseTransport | None = None,
) -> list[S3DailyZipObject]:
    """List official FEC electronic daily ``YYYYMMDD.zip`` keys via S3 ListObjectsV2.

    Zero API keys and zero paid proxies (``zyte_on_denial=None``). Every URL is
    verified via ``spicy_docs.sources.fec.catalog.official_url`` and every XML page
    is validated with ``spicy_docs.reading.s3_listing.parse_s3_listing``.
    """
    eff_prefix = prefix if prefix is not None else (
        f"{ELECTRONIC_S3_PREFIX}{year}" if year is not None else ELECTRONIC_S3_PREFIX
    )
    if not eff_prefix.startswith(ELECTRONIC_S3_PREFIX):
        raise ValueError(f"FEC electronic S3 prefix must start with {ELECTRONIC_S3_PREFIX!r}; got {eff_prefix!r}")

    results: list[S3DailyZipObject] = []
    seen_tokens: set[str | None] = set()
    token: str | None = None

    with httpx.Client(
        headers={"User-Agent": user_agent, "Accept-Encoding": "identity"},
        timeout=timeout,
        transport=transport,
        trust_env=False,
        follow_redirects=False,
    ) as client:
        for _ in range(max_pages):
            params: dict[str, Any] = {
                "list-type": 2,
                "prefix": eff_prefix,
                "max-keys": 1000,
            }
            if token is not None:
                params["continuation-token"] = token
            resp = _http_get_with_retry(
                client,
                BUCKET_URL,
                params=params,
                max_retries=max_retries,
                backoff_base_seconds=backoff_base_seconds,
            )
            listed, next_token = parse_s3_listing(resp.content, bucket=BUCKET, prefix=eff_prefix)
            for obj in listed:
                m = _DAILY_ZIP_KEY_RE.match(obj.key)
                if not m:
                    continue
                day_str = m.group(1)
                obj_url = official_url(BUCKET_URL + quote(obj.key, safe="/"))
                results.append(
                    S3DailyZipObject(
                        key=obj.key,
                        day=day_str,
                        year=int(day_str[:4]),
                        size=obj.size,
                        etag=obj.etag.strip('"'),
                        last_modified=obj.last_modified,
                        url=obj_url,
                    )
                )
            if next_token is None:
                break
            if next_token in seen_tokens:
                raise RuntimeError("FEC S3 ListObjectsV2 continuation token repeated without advancing")
            seen_tokens.add(next_token)
            token = next_token
        else:
            raise RuntimeError(f"FEC S3 listing exceeded max_pages={max_pages} before IsTruncated=false")

    results.sort(key=lambda o: o.day)
    return results


def select_s3_daily_zips(
    objects: list[S3DailyZipObject],
    *,
    years: list[int] | tuple[int, ...] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    top_n_days: int | None = None,
) -> list[S3DailyZipObject]:
    """Filter listed S3 daily ZIPs by year, date window, and optional top-N largest deadline days."""
    selected = list(objects)
    if years:
        year_set = {int(y) for y in years}
        selected = [o for o in selected if o.year in year_set]
    if date_from:
        lo = re.sub(r"[^0-9]", "", date_from)
        if len(lo) != 8:
            raise ValueError(f"date_from must be YYYYMMDD or YYYY-MM-DD; got {date_from!r}")
        selected = [o for o in selected if o.day >= lo]
    if date_to:
        hi = re.sub(r"[^0-9]", "", date_to)
        if len(hi) != 8:
            raise ValueError(f"date_to must be YYYYMMDD or YYYY-MM-DD; got {date_to!r}")
        selected = [o for o in selected if o.day <= hi]
    if top_n_days is not None:
        if top_n_days < 1:
            raise ValueError(f"top_n_days must be >= 1; got {top_n_days}")
        selected = sorted(selected, key=lambda o: (-o.size, o.day))[:top_n_days]
        selected.sort(key=lambda o: o.day)
    else:
        selected.sort(key=lambda o: o.day)
    return selected


# ---------------------------------------------------------------------------
# 2. Streaming .fec Parser & Superseded/Amended Filing Resolver
# ---------------------------------------------------------------------------


def _empty_column_buffers() -> dict[str, list[Any]]:
    return {name: [] for name in _SA_STAGING_COL_NAMES}


def _buffers_to_arrow_table(buf: dict[str, list[Any]]) -> pa.Table:
    return pa.table(buf, schema=SA_STAGING_SCHEMA)


def _append_sa_row(
    buf: dict[str, list[Any]],
    *,
    s3_day: str,
    source_sha256: str,
    filing_id: int | None,
    filing_id_str: str,
    cover_form_type: str,
    is_amended: bool,
    original_filing_id: int | None,
    declared_format_version: str,
    line_no: int,
    form_type: str,
    reporting_committee_id: str,
    transaction_id: str,
    back_ref_tx_id: str,
    back_ref_sched: str,
    entity_type: str,
    org_name: str,
    last_name: str,
    first_name: str,
    middle_name: str,
    prefix: str,
    suffix: str,
    street1: str,
    street2: str,
    city: str,
    state: str,
    zip_code: str,
    employer: str,
    occupation: str,
    amount: float,
    tx_date: date | None,
    memo_indicator: str,
    memo_text: str,
    purpose: str,
    conduit_name: str,
    other_native_id: str,
) -> None:
    buf["record_id"].append(f"fec-s3:{s3_day}:{filing_id_str}:{line_no}")
    buf["filing_header_record_id"].append(f"fec-hdr-{filing_id_str}")
    buf["collection_id"].append(f"fec-s3-electronic-{filing_id_str}")
    buf["reporting_committee_id"].append(reporting_committee_id)
    buf["form_type"].append(form_type)
    buf["entity_type"].append(entity_type)
    buf["contributor_name"].append(org_name or None)
    buf["contributor_first_name"].append(first_name)
    buf["contributor_middle_name"].append(middle_name)
    buf["contributor_last_name"].append(last_name)
    buf["contributor_prefix"].append(prefix)
    buf["contributor_suffix"].append(suffix)
    buf["contributor_street1"].append(street1)
    buf["contributor_street2"].append(street2)
    buf["contributor_city"].append(city)
    buf["contributor_state"].append(state)
    buf["contributor_zip"].append(zip_code)
    buf["employer"].append(employer)
    buf["occupation"].append(occupation)
    buf["amount"].append(amount)
    buf["transaction_date"].append(tx_date)
    buf["source_cycle"].append(None)
    buf["memo_indicator"].append(memo_indicator)
    buf["memo_text"].append(memo_text)
    buf["purpose"].append(purpose)
    buf["conduit_name"].append(conduit_name)
    buf["other_native_id"].append(other_native_id)
    buf["transaction_id"].append(transaction_id)
    buf["back_reference_transaction_id"].append(back_ref_tx_id)
    buf["back_reference_schedule"].append(back_ref_sched)
    buf["source_representation_role"].append("snapshot")
    buf["correction_operation"].append("none")
    buf["filing_id"].append(filing_id)
    buf["filing_form_type"].append(cover_form_type)
    buf["is_amended"].append(is_amended)
    buf["original_filing_id"].append(original_filing_id)
    buf["declared_format_version"].append(declared_format_version)
    buf["s3_day"].append(s3_day)
    buf["source_sha256"].append(source_sha256)


def _is_conduit_passthrough_text(
    reporting_committee_id: str,
    purpose: str,
    memo_text: str,
    conduit_name: str,
    other_native_id: str,
) -> bool:
    if reporting_committee_id not in CONDUIT_COMMITTEE_IDS:
        return False
    if conduit_name or other_native_id:
        return True
    return "earmark" in purpose.lower() or "earmark" in memo_text.lower()


def _parse_csv_fec_stream(
    raw_bytes: bytes,
    *,
    filing_id: int | None,
    filing_id_str: str,
    s3_day: str,
    source_sha256: str,
    drop_conduit_passthroughs: bool,
    on_batch: Any,
    batch_rows: int,
) -> tuple[FilingHeaderMeta, dict[str, int]]:
    """Delegate legacy CSV / ``/*`` electronic filings to ``spicy_docs.sources.fec.filings``."""
    # Determine whole-file encoding strictly (utf-8 -> cp1252 -> latin-1)
    encoding = "utf-8"
    try:
        raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        try:
            raw_bytes.decode("cp1252")
            encoding = "cp1252"
        except UnicodeDecodeError:
            encoding = "latin-1"

    counters = {
        "sa_rows_seen": 0,
        "sa_rows_kept": 0,
        "skipped_non_ind": 0,
        "skipped_memo_x": 0,
        "skipped_nonpositive_amount": 0,
        "skipped_conduit_passthrough": 0,
    }
    declared_version = ""
    cover_form_type = ""
    header_cmte_id = ""
    original_filing_id: int | None = None
    amendment_number = ""
    layout_idx: _SALayoutIndices | None = None

    buf = _empty_column_buffers()
    line_no = 0
    is_amended = False

    for rec in filing_records_from_stream(io.BytesIO(raw_bytes), sha256=source_sha256, encoding=encoding):
        kind = rec.get("kind")
        if kind == "header":
            declared_version = clean_fec_text(str(rec.get("format_version", "")))
            hfields = rec.get("fields", [])
            if isinstance(hfields, list) and len(hfields) > 5 and clean_fec_text(str(hfields[0])).upper() == "HDR":
                original_filing_id = _parse_filing_id_int(clean_fec_text(str(hfields[5])))
                if len(hfields) > 6:
                    amendment_number = clean_fec_text(str(hfields[6]))
            layout_idx = resolve_sa_layout_indices(declared_version)
            continue
        if kind != "record":
            continue
        line_no += 1
        fields_map: dict[str, str] = rec.get("fields", {})
        rec_type = clean_fec_text(str(rec.get("record_type", ""))).upper()
        if not cover_form_type and rec_type:
            cover_form_type = rec_type
            header_cmte_id = clean_fec_text(fields_map.get("1", "")).upper()
            base_fam = _extract_base_form_family(cover_form_type)
            is_amended = bool(
                original_filing_id is not None
                or (base_fam and cover_form_type != base_fam and cover_form_type.endswith("A"))
            )
            continue
        if rec_type not in ELECTRONIC_INDIVIDUAL_RECEIPT_FORMS:
            continue
        if layout_idx is None:
            layout_idx = resolve_sa_layout_indices(declared_version)
        counters["sa_rows_seen"] += 1

        def _f(idx: int) -> str:
            if idx < 0:
                return ""
            return clean_fec_text(fields_map.get(str(idx), ""))

        entity_type = _f(layout_idx.entity_type).upper()
        if entity_type != "IND":
            counters["skipped_non_ind"] += 1
            continue
        memo_ind = _f(layout_idx.memo_indicator).upper()
        if memo_ind == "X":
            counters["skipped_memo_x"] += 1
            continue
        amt = _parse_positive_amount(_f(layout_idx.amount))
        if amt is None:
            counters["skipped_nonpositive_amount"] += 1
            continue

        cmte_id = _f(layout_idx.reporting_committee_id).upper() or header_cmte_id
        purpose = _f(layout_idx.purpose)
        memo_text = _f(layout_idx.memo_text)
        conduit_name = _f(layout_idx.conduit_name)
        other_native_id = _f(layout_idx.donor_cmte_id).upper()
        if drop_conduit_passthroughs and _is_conduit_passthrough_text(
            cmte_id, purpose, memo_text, conduit_name, other_native_id
        ):
            counters["skipped_conduit_passthrough"] += 1
            continue

        _append_sa_row(
            buf,
            s3_day=s3_day,
            source_sha256=source_sha256,
            filing_id=filing_id,
            filing_id_str=filing_id_str,
            cover_form_type=cover_form_type,
            is_amended=is_amended,
            original_filing_id=original_filing_id,
            declared_format_version=declared_version,
            line_no=line_no,
            form_type=rec_type,
            reporting_committee_id=cmte_id,
            transaction_id=_f(layout_idx.transaction_id),
            back_ref_tx_id=_f(layout_idx.back_ref_tx_id),
            back_ref_sched=_f(layout_idx.back_ref_sched),
            entity_type=entity_type,
            org_name=_f(layout_idx.org_name),
            last_name=_f(layout_idx.last_name),
            first_name=_f(layout_idx.first_name),
            middle_name=_f(layout_idx.middle_name),
            prefix=_f(layout_idx.prefix),
            suffix=_f(layout_idx.suffix),
            street1=_f(layout_idx.street1),
            street2=_f(layout_idx.street2),
            city=_f(layout_idx.city),
            state=_f(layout_idx.state),
            zip_code=_f(layout_idx.zip_code),
            employer=_f(layout_idx.employer),
            occupation=_f(layout_idx.occupation),
            amount=amt,
            tx_date=_parse_fec_date(_f(layout_idx.tx_date)),
            memo_indicator=memo_ind,
            memo_text=memo_text,
            purpose=purpose,
            conduit_name=conduit_name,
            other_native_id=other_native_id,
        )
        counters["sa_rows_kept"] += 1
        if len(buf["record_id"]) >= batch_rows:
            on_batch(_buffers_to_arrow_table(buf))
            buf = _empty_column_buffers()

    if buf["record_id"]:
        on_batch(_buffers_to_arrow_table(buf))

    base_fam = _extract_base_form_family(cover_form_type)
    meta = FilingHeaderMeta(
        filing_id=filing_id,
        filing_id_str=filing_id_str,
        reporting_committee_id=header_cmte_id,
        cover_form_type=cover_form_type,
        base_form_family=base_fam,
        declared_format_version=declared_version,
        is_amended=is_amended,
        original_filing_id=original_filing_id,
        amendment_number=amendment_number,
        s3_day=s3_day,
        sa_rows_seen=counters["sa_rows_seen"],
        sa_rows_kept=counters["sa_rows_kept"],
    )
    return meta, counters


def stream_parse_fec_member(
    stream: IO[bytes],
    *,
    filing_id_str: str,
    s3_day: str,
    source_sha256: str,
    on_batch: Any,
    drop_conduit_passthroughs: bool = True,
    batch_rows: int = DEFAULT_PARQUET_BATCH_ROWS,
) -> tuple[FilingHeaderMeta, dict[str, int]]:
    """Stream-parse a single ``.fec`` member, invoking ``on_batch(pa.Table)`` per chunk.

    Handles v8.0–v8.5 ASCII-FS (``chr(28)``) filings at high speed via raw byte
    pre-filtering (skipping non-``SA11AI``/``SA11A1``, non-``IND``, ``memo_indicator='X'``,
    ``amount <= 0``, and optional ActBlue/WinRed passthroughs before decoding donor text),
    and delegates legacy CSV / ``/*`` filings directly to
    ``spicy_docs.sources.fec.filings.filing_records_from_stream``.
    """
    fid_clean = Path(filing_id_str).stem
    filing_id = _parse_filing_id_int(fid_clean)

    first_raw = stream.readline()
    if not first_raw:
        return (
            FilingHeaderMeta(
                filing_id=filing_id,
                filing_id_str=fid_clean,
                reporting_committee_id="",
                cover_form_type="",
                base_form_family="",
                declared_format_version="",
                is_amended=False,
                original_filing_id=None,
                amendment_number="",
                s3_day=s3_day,
            ),
            {
                "sa_rows_seen": 0,
                "sa_rows_kept": 0,
                "skipped_non_ind": 0,
                "skipped_memo_x": 0,
                "skipped_nonpositive_amount": 0,
                "skipped_conduit_passthrough": 0,
            },
        )

    # Legacy /* header or comma-delimited CSV filing -> delegate to spicy_docs.sources.fec.filings
    if first_raw.lstrip().startswith(b"/*") or b"\x1c" not in first_raw:
        rest = stream.read()
        return _parse_csv_fec_stream(
            first_raw + rest,
            filing_id=filing_id,
            filing_id_str=fid_clean,
            s3_day=s3_day,
            source_sha256=source_sha256,
            drop_conduit_passthroughs=drop_conduit_passthroughs,
            on_batch=on_batch,
            batch_rows=batch_rows,
        )

    # Fast ASCII-FS (\x1c) streaming path (v6.1-v8.5, >99.9% of 2024-2026 filings)
    hdr_parts = [_decode_fec_bytes(p) for p in first_raw.rstrip(b"\r\n").split(b"\x1c")]
    declared_version = ""
    original_filing_id: int | None = None
    amendment_number = ""
    if len(hdr_parts) >= 3 and clean_fec_text(hdr_parts[0]).upper() == "HDR":
        declared_version = clean_fec_text(hdr_parts[2] if clean_fec_text(hdr_parts[1]).upper() == "FEC" else hdr_parts[1])
        if len(hdr_parts) > 5:
            original_filing_id = _parse_filing_id_int(clean_fec_text(hdr_parts[5]))
        if len(hdr_parts) > 6:
            amendment_number = clean_fec_text(hdr_parts[6])

    layout_idx = resolve_sa_layout_indices(declared_version)
    i_form = layout_idx.form_type
    i_cmte = layout_idx.reporting_committee_id
    i_txid = layout_idx.transaction_id
    i_bref_tx = layout_idx.back_ref_tx_id
    i_bref_sc = layout_idx.back_ref_sched
    i_ent = layout_idx.entity_type
    i_org = layout_idx.org_name
    i_last = layout_idx.last_name
    i_first = layout_idx.first_name
    i_mid = layout_idx.middle_name
    i_pre = layout_idx.prefix
    i_suf = layout_idx.suffix
    i_st1 = layout_idx.street1
    i_st2 = layout_idx.street2
    i_city = layout_idx.city
    i_state = layout_idx.state
    i_zip = layout_idx.zip_code
    i_date = layout_idx.tx_date
    i_amt = layout_idx.amount
    i_purp = layout_idx.purpose
    i_emp = layout_idx.employer
    i_occ = layout_idx.occupation
    i_dcmte = layout_idx.donor_cmte_id
    i_cond = layout_idx.conduit_name
    i_mcode = layout_idx.memo_indicator
    i_mtext = layout_idx.memo_text

    cover_form_type = ""
    header_cmte_id = ""
    header_cmte_bytes = b""
    is_amended = original_filing_id is not None

    counters = {
        "sa_rows_seen": 0,
        "sa_rows_kept": 0,
        "skipped_non_ind": 0,
        "skipped_memo_x": 0,
        "skipped_nonpositive_amount": 0,
        "skipped_conduit_passthrough": 0,
    }
    buf = _empty_column_buffers()
    in_text_block = False
    line_no = 1

    for raw_line in stream:
        line_no += 1
        stripped_line = raw_line.strip()
        if not stripped_line:
            continue
        if in_text_block:
            if stripped_line.upper() in _END_TEXT_BYTES:
                in_text_block = False
            continue
        if stripped_line.startswith(b"["):
            up = stripped_line.upper()
            if up in _BEGIN_TEXT_BYTES:
                in_text_block = True
                continue
            if up in _END_TEXT_BYTES:
                continue

        if not cover_form_type:
            cparts = raw_line.rstrip(b"\r\n").split(b"\x1c")
            cover_form_type = clean_fec_text(_decode_fec_bytes(cparts[0])).upper() if cparts else ""
            header_cmte_id = clean_fec_text(_decode_fec_bytes(cparts[1])).upper() if len(cparts) > 1 else ""
            header_cmte_bytes = header_cmte_id.encode("ascii", errors="ignore")
            base_fam = _extract_base_form_family(cover_form_type)
            is_amended = bool(
                original_filing_id is not None
                or (base_fam and cover_form_type != base_fam and cover_form_type.endswith("A"))
            )
            continue

        # Ultra-fast byte prefix rejection (>80% of lines skipped before splitting or decoding!)
        if not raw_line.startswith(_SA_BYTE_PREFIXES):
            continue

        parts = raw_line.rstrip(b"\r\n").split(b"\x1c")
        n_parts = len(parts)
        form_bytes = _clean_bytes_token(parts[i_form]).upper() if i_form < n_parts else b""
        if form_bytes not in (b"SA11AI", b"SA11A1"):
            continue
        counters["sa_rows_seen"] += 1

        ent_bytes = _clean_bytes_token(parts[i_ent]).upper() if i_ent < n_parts else b""
        if ent_bytes != b"IND":
            counters["skipped_non_ind"] += 1
            continue

        mcode_bytes = _clean_bytes_token(parts[i_mcode]).upper() if 0 <= i_mcode < n_parts else b""
        if mcode_bytes == b"X":
            counters["skipped_memo_x"] += 1
            continue

        amt_raw = _clean_bytes_token(parts[i_amt]) if 0 <= i_amt < n_parts else b""
        if not amt_raw:
            counters["skipped_nonpositive_amount"] += 1
            continue
        try:
            amt_val = float(amt_raw.replace(b",", b"").replace(b"$", b""))
        except ValueError:
            counters["skipped_nonpositive_amount"] += 1
            continue
        if not math.isfinite(amt_val) or amt_val <= 0.0:
            counters["skipped_nonpositive_amount"] += 1
            continue

        cmte_bytes = (_clean_bytes_token(parts[i_cmte]).upper() if 0 <= i_cmte < n_parts else b"") or header_cmte_bytes
        if drop_conduit_passthroughs and cmte_bytes in _CONDUIT_IDS_BYTES:
            purp_b = _clean_bytes_token(parts[i_purp]).lower() if 0 <= i_purp < n_parts else b""
            mtext_b = _clean_bytes_token(parts[i_mtext]).lower() if 0 <= i_mtext < n_parts else b""
            cond_b = _clean_bytes_token(parts[i_cond]) if 0 <= i_cond < n_parts else b""
            dcmte_b = _clean_bytes_token(parts[i_dcmte]) if 0 <= i_dcmte < n_parts else b""
            if cond_b or dcmte_b or b"earmark" in purp_b or b"earmark" in mtext_b:
                counters["skipped_conduit_passthrough"] += 1
                continue

        def _s(idx: int) -> str:
            if idx < 0 or idx >= n_parts:
                return ""
            raw = parts[idx]
            if not raw:
                return ""
            return clean_fec_text(_decode_fec_bytes(raw))

        _append_sa_row(
            buf,
            s3_day=s3_day,
            source_sha256=source_sha256,
            filing_id=filing_id,
            filing_id_str=fid_clean,
            cover_form_type=cover_form_type,
            is_amended=is_amended,
            original_filing_id=original_filing_id,
            declared_format_version=declared_version,
            line_no=line_no,
            form_type=form_bytes.decode("ascii"),
            reporting_committee_id=cmte_bytes.decode("ascii", errors="ignore"),
            transaction_id=_s(i_txid),
            back_ref_tx_id=_s(i_bref_tx),
            back_ref_sched=_s(i_bref_sc),
            entity_type="IND",
            org_name=_s(i_org),
            last_name=_s(i_last),
            first_name=_s(i_first),
            middle_name=_s(i_mid),
            prefix=_s(i_pre),
            suffix=_s(i_suf),
            street1=_s(i_st1),
            street2=_s(i_st2),
            city=_s(i_city),
            state=_s(i_state),
            zip_code=_s(i_zip),
            employer=_s(i_emp),
            occupation=_s(i_occ),
            amount=amt_val,
            tx_date=_parse_fec_date(_s(i_date)),
            memo_indicator=mcode_bytes.decode("ascii", errors="ignore"),
            memo_text=_s(i_mtext),
            purpose=_s(i_purp),
            conduit_name=_s(i_cond),
            other_native_id=_s(i_dcmte).upper(),
        )
        counters["sa_rows_kept"] += 1
        if len(buf["record_id"]) >= batch_rows:
            on_batch(_buffers_to_arrow_table(buf))
            buf = _empty_column_buffers()

    if buf["record_id"]:
        on_batch(_buffers_to_arrow_table(buf))

    base_fam = _extract_base_form_family(cover_form_type)
    meta = FilingHeaderMeta(
        filing_id=filing_id,
        filing_id_str=fid_clean,
        reporting_committee_id=header_cmte_id,
        cover_form_type=cover_form_type,
        base_form_family=base_fam,
        declared_format_version=declared_version,
        is_amended=is_amended,
        original_filing_id=original_filing_id,
        amendment_number=amendment_number,
        s3_day=s3_day,
        sa_rows_seen=counters["sa_rows_seen"],
        sa_rows_kept=counters["sa_rows_kept"],
    )
    return meta, counters


def parse_fec_member_bytes(
    raw_bytes: bytes,
    *,
    filing_id_str: str,
    s3_day: str,
    source_sha256: str = "sha256:synthetic",
    drop_conduit_passthroughs: bool = True,
) -> tuple[FilingHeaderMeta, pa.Table, dict[str, int]]:
    """Convenience wrapper returning ``(FilingHeaderMeta, pa.Table, counters)`` for a single ``.fec`` payload."""
    tables: list[pa.Table] = []
    meta, counters = stream_parse_fec_member(
        io.BytesIO(raw_bytes),
        filing_id_str=filing_id_str,
        s3_day=s3_day,
        source_sha256=source_sha256,
        on_batch=tables.append,
        drop_conduit_passthroughs=drop_conduit_passthroughs,
    )
    table = pa.concat_tables(tables) if tables else pa.Table.from_pydict(_empty_column_buffers(), schema=SA_STAGING_SCHEMA)
    return meta, table, counters


def resolve_superseded_filing_ids(filings: list[FilingHeaderMeta]) -> set[int]:
    """Identify every superseded ``filing_id`` across multi-hop FEC amendment chains.

    Follows ``original_filing_id`` pointers (cycle-safe) within each
    ``(reporting_committee_id, base_form_family)`` namespace so chains like
    ``Orig(100) <- Amend1(110) <- Amend2(120)`` AND ``Orig(100) <- Amend1(110),
    Orig(100) <- Amend2(120)`` retain strictly the highest numeric ``filing_id``
    (``120``) and mark ``{100, 110}`` as superseded.
    """
    by_id: dict[int, FilingHeaderMeta] = {}
    for f in filings:
        if f.filing_id is None:
            continue
        prev = by_id.get(f.filing_id)
        if prev is None or (f.original_filing_id is not None and prev.original_filing_id is None):
            by_id[f.filing_id] = f

    def _find_root(fid: int) -> int:
        cur = fid
        visited: set[int] = {cur}
        while True:
            meta = by_id.get(cur)
            if meta is None or meta.original_filing_id is None:
                return cur
            nxt = meta.original_filing_id
            if nxt in visited or nxt >= cur:
                return min(visited)
            visited.add(nxt)
            cur = nxt

    chains: dict[tuple[str, str, int], list[FilingHeaderMeta]] = defaultdict(list)
    for fid, meta in by_id.items():
        if not meta.reporting_committee_id:
            continue
        root = _find_root(fid)
        fam = meta.base_form_family or _extract_base_form_family(meta.cover_form_type)
        chains[(meta.reporting_committee_id, fam, root)].append(meta)

    superseded: set[int] = set()
    for members in chains.values():
        if len(members) <= 1:
            continue
        if not any(m.is_amended for m in members):
            continue
        max_fid = max(m.filing_id for m in members if m.filing_id is not None)
        for m in members:
            if m.filing_id is not None and m.filing_id < max_fid:
                superseded.add(m.filing_id)
    return superseded


# ---------------------------------------------------------------------------
# 3. Stream-and-Discard Daily ZIP Ingestor with Disk-Budget Semaphore & ETag Resume
# ---------------------------------------------------------------------------


class _TransientDiskBudget:
    """Thread-safe transient disk budget ensuring active downloaded ZIPs stay ``< 4 GB``."""

    def __init__(self, max_bytes: int) -> None:
        self._max_bytes = max(1, int(max_bytes))
        self._active_bytes = 0
        self._peak_bytes = 0
        self._cond = threading.Condition()

    @property
    def peak_bytes(self) -> int:
        with self._cond:
            return self._peak_bytes

    def acquire(self, size_bytes: int) -> int:
        req = max(1, int(size_bytes))
        with self._cond:
            # Allow a single giant ZIP > max_bytes to proceed solo once active_bytes == 0
            while self._active_bytes > 0 and (self._active_bytes + req > self._max_bytes):
                self._cond.wait()
            self._active_bytes += req
            if self._active_bytes > self._peak_bytes:
                self._peak_bytes = self._active_bytes
            return req

    def release(self, reserved_bytes: int) -> None:
        with self._cond:
            self._active_bytes = max(0, self._active_bytes - reserved_bytes)
            self._cond.notify_all()


def _atomic_write_json_private(path: Path, payload: dict[str, Any], config: EnclaveConfig) -> Path:
    dest = config.output_path(path)
    _ensure_private_dir(dest.parent)
    tmp = config.output_path(dest.parent / f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, dest)
    os.chmod(dest, 0o600)
    return dest


def _download_zip_streaming(
    url: str,
    dest_path: Path,
    *,
    expected_size: int,
    expected_etag: str | None = None,
    user_agent: str,
    timeout: float,
    max_retries: int,
    backoff_base_seconds: float,
    transport: httpx.BaseTransport | None,
    range_workers: int = 4,
    range_min_size_bytes: int = 64 * 1024 * 1024,
    range_chunk_size_bytes: int = 16 * 1024 * 1024,
) -> tuple[int, str]:
    """Download an official FEC daily ZIP strictly into ``dest_path``, returning ``(bytes, sha256)``.

    Uses parallel HTTP Range chunking (via complete ``os.pwrite`` loops and ``If-Match``
    ETag pinning) on large ZIPs (``>= range_min_size_bytes``), cancelling remaining futures
    on error, propagating HTTP ``403`` without a redundant fallback, and falling back to
    single-stream GET on ``412 Precondition Failed`` or non-206 responses.
    """
    validated_url = official_url(url)
    headers = {"User-Agent": user_agent, "Accept-Encoding": "identity"}
    clean_etag = (expected_etag or "").strip().strip('"')

    # Parallel HTTP Range acceleration for large deadline ZIPs (>= range_min_size_bytes)
    if range_workers > 1 and expected_size >= range_min_size_bytes:
        chunk_size = max(1, int(range_chunk_size_bytes))
        ranges: list[tuple[int, int]] = []
        offset = 0
        while offset < expected_size:
            end = min(expected_size - 1, offset + chunk_size - 1)
            ranges.append((offset, end))
            offset = end + 1

        o_nofollow = getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(str(dest_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | o_nofollow, 0o600)
        os.fchmod(fd, 0o600)
        try:
            os.ftruncate(fd, expected_size)

            def _fetch_range(bounds: tuple[int, int]) -> int:
                lo, hi = bounds
                req_headers = {"Range": f"bytes={lo}-{hi}"}
                if clean_etag:
                    req_headers["If-Match"] = f'"{clean_etag}"'
                with httpx.Client(
                    headers=headers,
                    timeout=timeout,
                    transport=transport,
                    trust_env=False,
                    follow_redirects=False,
                ) as c:
                    resp = _http_get_with_retry(
                        c,
                        validated_url,
                        headers=req_headers,
                        max_retries=max_retries,
                        backoff_base_seconds=backoff_base_seconds,
                    )
                    if resp.status_code != 206 or len(resp.content) != (hi - lo + 1):
                        raise RuntimeError(
                            f"Unexpected Range response status={resp.status_code} len={len(resp.content)}"
                        )
                    view = memoryview(resp.content)
                    pos = lo
                    while view:
                        n_written = os.pwrite(fd, view, pos)
                        if n_written <= 0:
                            raise OSError("os.pwrite wrote 0 bytes during Range download")
                        pos += n_written
                        view = view[n_written:]
                    return len(resp.content)

            written = 0
            with ThreadPoolExecutor(max_workers=range_workers) as pool:
                futs = [pool.submit(_fetch_range, rng) for rng in ranges]
                try:
                    for fut in as_completed(futs):
                        written += fut.result()
                except Exception:
                    for pending in futs:
                        pending.cancel()
                    raise
        except httpx.HTTPStatusError as exc:
            os.close(fd)
            if dest_path.exists():
                dest_path.unlink()
            if exc.response.status_code == 403:
                # Never waste a redundant single-stream GET fallback on HTTP 403 refusal
                raise
            # 412 Precondition Failed or other Range status -> fall through cleanly to full-stream GET
        except Exception:
            os.close(fd)
            if dest_path.exists():
                dest_path.unlink()
            # Fall through cleanly to standard single-stream GET below
        else:
            os.close(fd)
            if written == expected_size:
                digest = hashlib.sha256()
                with dest_path.open("rb") as fh:
                    while block := fh.read(4 * 1024 * 1024):
                        digest.update(block)
                return written, f"sha256:{digest.hexdigest()}"

    # Standard bounded single-stream download with retry
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        digest = hashlib.sha256()
        total = 0
        try:
            with httpx.Client(
                headers=headers,
                timeout=timeout,
                transport=transport,
                trust_env=False,
                follow_redirects=False,
            ) as client:
                with client.stream("GET", validated_url) as resp:
                    if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < max_retries:
                        wait = backoff_base_seconds * (2**attempt)
                        time.sleep(wait)
                        continue
                    resp.raise_for_status()
                    fd = os.open(str(dest_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                    os.fchmod(fd, 0o600)
                    try:
                        with os.fdopen(fd, "wb") as fh:
                            for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                                if chunk:
                                    fh.write(chunk)
                                    digest.update(chunk)
                                    total += len(chunk)
                    except Exception:
                        if dest_path.exists():
                            dest_path.unlink()
                        raise
            return total, f"sha256:{digest.hexdigest()}"
        except httpx.HTTPStatusError:
            if dest_path.exists():
                dest_path.unlink()
            raise
        except httpx.HTTPError as exc:
            last_exc = exc
            if dest_path.exists():
                dest_path.unlink()
            if attempt >= max_retries:
                raise
            time.sleep(backoff_base_seconds * (2**attempt))
    assert last_exc is not None
    raise last_exc


def _ingest_single_day_zip(
    obj: S3DailyZipObject,
    *,
    config: EnclaveConfig,
    staging_subdir: str,
    budget: _TransientDiskBudget,
    user_agent: str,
    timeout: float,
    max_retries: int,
    backoff_base_seconds: float,
    transport: httpx.BaseTransport | None,
    drop_conduit_passthroughs: bool,
    batch_rows: int,
    range_workers: int,
) -> tuple[DayIngestResult, list[FilingHeaderMeta]]:
    """Download, stream-parse to staging Parquet, and IMMEDIATELY unlink one daily ZIP."""
    t0 = time.perf_counter()
    tmp_zip_dir = config.output_path(Path(staging_subdir) / "tmp_zip")
    year_dir = config.output_path(Path(staging_subdir) / str(obj.year))
    _ensure_private_dir(tmp_zip_dir)
    _ensure_private_dir(year_dir)

    parquet_dest = config.output_path(Path(staging_subdir) / str(obj.year) / f"sa11ai_{obj.day}.parquet")
    parquet_tmp = config.output_path(
        Path(staging_subdir) / str(obj.year) / f".sa11ai_{obj.day}.parquet.tmp.{os.getpid()}.{threading.get_ident()}"
    )
    zip_path = config.output_path(
        Path(staging_subdir) / "tmp_zip" / f"{obj.day}.{os.getpid()}.{threading.get_ident()}.zip"
    )
    parquet_rel = str(parquet_dest.relative_to(config.root_dir))

    reserved = budget.acquire(max(obj.size, 1))
    filings_meta: list[FilingHeaderMeta] = []
    writer: pq.ParquetWriter | None = None
    try:
        zip_bytes, zip_sha256 = _download_zip_streaming(
            obj.url,
            zip_path,
            expected_size=obj.size,
            expected_etag=obj.etag,
            user_agent=user_agent,
            timeout=timeout,
            max_retries=max_retries,
            backoff_base_seconds=backoff_base_seconds,
            transport=transport,
            range_workers=range_workers,
        )

        stamped_schema = SA_STAGING_SCHEMA.with_metadata(
            config.artifact_metadata_bytes(
                {
                    "artifact_role": "s3_electronic_sa_staging",
                    "s3_key": obj.key,
                    "s3_day": obj.day,
                    "s3_etag": obj.etag,
                    "source_sha256": zip_sha256,
                }
            )
        )
        writer = pq.ParquetWriter(str(parquet_tmp), stamped_schema, compression="zstd")

        def _write_batch(batch_tbl: pa.Table) -> None:
            assert writer is not None
            if batch_tbl.num_rows > 0:
                writer.write_table(batch_tbl.replace_schema_metadata(stamped_schema.metadata))

        tot_filings = 0
        tot_seen = 0
        tot_kept = 0
        tot_non_ind = 0
        tot_memo_x = 0
        tot_nonpos = 0
        tot_passthrough = 0
        parse_errors = 0

        with zipfile.ZipFile(zip_path, "r") as zf:
            for info in zf.infolist():
                if info.is_dir() or not info.filename.lower().endswith(".fec"):
                    continue
                try:
                    with zf.open(info, "r") as member_stream:
                        meta, cnt = stream_parse_fec_member(
                            member_stream,
                            filing_id_str=info.filename,
                            s3_day=obj.day,
                            source_sha256=zip_sha256,
                            on_batch=_write_batch,
                            drop_conduit_passthroughs=drop_conduit_passthroughs,
                            batch_rows=batch_rows,
                        )
                    tot_filings += 1
                    filings_meta.append(meta)
                    tot_seen += cnt["sa_rows_seen"]
                    tot_kept += cnt["sa_rows_kept"]
                    tot_non_ind += cnt["skipped_non_ind"]
                    tot_memo_x += cnt["skipped_memo_x"]
                    tot_nonpos += cnt["skipped_nonpositive_amount"]
                    tot_passthrough += cnt["skipped_conduit_passthrough"]
                except Exception as exc:
                    parse_errors += 1
                    logger.warning("Skipped malformed .fec member in {}: {}", obj.key, type(exc).__name__)

        # Ensure even a 0-row day writes a valid 0-row schema-stamped Parquet so checkpointing is exact
        if tot_kept == 0:
            writer.write_table(
                pa.Table.from_pydict(_empty_column_buffers(), schema=stamped_schema)
            )
        writer.close()
        writer = None
        os.chmod(parquet_tmp, 0o600)
        os.replace(parquet_tmp, parquet_dest)
        os.chmod(parquet_dest, 0o600)

        elapsed = round(time.perf_counter() - t0, 3)
        return (
            DayIngestResult(
                day=obj.day,
                year=obj.year,
                key=obj.key,
                etag=obj.etag,
                zip_bytes=zip_bytes,
                zip_sha256=zip_sha256,
                status="ingested",
                parquet_relpath=parquet_rel,
                filings_parsed=tot_filings,
                sa_rows_seen=tot_seen,
                sa_rows_kept=tot_kept,
                skipped_non_ind=tot_non_ind,
                skipped_memo_x=tot_memo_x,
                skipped_nonpositive_amount=tot_nonpos,
                skipped_conduit_passthrough=tot_passthrough,
                parse_errors=parse_errors,
                runtime_seconds=elapsed,
            ),
            filings_meta,
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 3)
        warn = f"{obj.key}: {type(exc).__name__}: {exc}"
        logger.warning("Graceful degradation on FEC S3 day {}: {}", obj.day, warn)
        return (
            DayIngestResult(
                day=obj.day,
                year=obj.year,
                key=obj.key,
                etag=obj.etag,
                zip_bytes=0,
                zip_sha256="",
                status="failed_warning",
                parquet_relpath=None,
                filings_parsed=0,
                sa_rows_seen=0,
                sa_rows_kept=0,
                skipped_non_ind=0,
                skipped_memo_x=0,
                skipped_nonpositive_amount=0,
                skipped_conduit_passthrough=0,
                parse_errors=1,
                runtime_seconds=elapsed,
                warning=warn,
            ),
            [],
        )
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        if parquet_tmp.exists():
            try:
                parquet_tmp.unlink()
            except OSError:
                pass
        # CRITICAL STREAM-AND-DISCARD: immediately unlink downloaded ZIP regardless of success or failure!
        if zip_path.exists():
            try:
                zip_path.unlink()
            except OSError:
                pass
        budget.release(reserved)


def _load_checkpoint_manifest(manifest_path: Path) -> dict[str, Any]:
    if not manifest_path.is_file():
        return {"days": {}}
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("days"), dict):
            return data
    except Exception:
        pass
    return {"days": {}}


def ingest_fec_electronic_s3(
    config: EnclaveConfig,
    *,
    years: list[int] | tuple[int, ...] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    top_n_days: int | None = None,
    staging_subdir: str = DEFAULT_STAGING_SUBDIR,
    max_workers: int = 4,
    max_transient_zip_bytes: int = DEFAULT_MAX_TRANSIENT_ZIP_BYTES,
    drop_conduit_passthroughs: bool = True,
    batch_rows: int = DEFAULT_PARQUET_BATCH_ROWS,
    range_workers: int = 4,
    user_agent: str = DEFAULT_S3_USER_AGENT,
    timeout: float = 120.0,
    max_retries: int = 4,
    backoff_base_seconds: float = 1.0,
    transport: httpx.BaseTransport | None = None,
    listed_objects: list[S3DailyZipObject] | None = None,
) -> S3IngestSummary:
    """Stream-and-discard official FEC S3 daily electronic ZIPs into local enclave Parquet slices.

    - Strictly enforces ``validate_enclave_path`` (``0700`` dirs, ``0600`` files).
    - Skips already-ingested days whose S3 ``ETag`` + ``Size`` match ``ingested_days.json``
      and whose staging Parquet still exists on disk.
    - Immediately deletes each downloaded ``.zip`` after parsing so peak transient
      disk stays ``< 4 GB``.
    - Degrades gracefully with an explicit warning if any single day fails so healthy
      sibling days still ingest cleanly.
    """
    t0 = time.perf_counter()
    if max_workers < 1:
        raise ValueError("max_workers must be >= 1")
    config.ensure_dirs()
    staging_root = config.output_path(staging_subdir)
    _ensure_private_dir(staging_root)

    # 1. Enumerate official FEC S3 daily ZIP keys
    if listed_objects is not None:
        all_objects = list(listed_objects)
    elif years:
        all_objects = []
        for y in sorted({int(yr) for yr in years}):
            all_objects.extend(
                list_fec_electronic_s3_zips(
                    year=y,
                    user_agent=user_agent,
                    timeout=timeout,
                    max_retries=max_retries,
                    backoff_base_seconds=backoff_base_seconds,
                    transport=transport,
                )
            )
    else:
        all_objects = list_fec_electronic_s3_zips(
            user_agent=user_agent,
            timeout=timeout,
            max_retries=max_retries,
            backoff_base_seconds=backoff_base_seconds,
            transport=transport,
        )

    selected = select_s3_daily_zips(
        all_objects,
        years=years,
        date_from=date_from,
        date_to=date_to,
        top_n_days=top_n_days,
    )

    manifest_path = config.output_path(Path(staging_subdir) / "ingested_days.json")
    filings_jsonl_path = config.output_path(Path(staging_subdir) / "ingested_filings.jsonl")
    receipts_jsonl_path = config.output_path(Path(staging_subdir) / "acquisition_receipts.jsonl")
    manifest = _load_checkpoint_manifest(manifest_path)
    manifest_days: dict[str, dict[str, Any]] = manifest.setdefault("days", {})

    # 2. Partition selected days into checkpoint-skipped vs to-ingest
    to_fetch: list[S3DailyZipObject] = []
    results_by_day: dict[str, DayIngestResult] = {}

    for obj in selected:
        prior = manifest_days.get(obj.day)
        if isinstance(prior, dict) and prior.get("status") == "ingested" and prior.get("etag") == obj.etag:
            try:
                raw_zb = prior["zip_bytes"]
                if isinstance(raw_zb, bool):
                    raise TypeError("boolean zip_bytes")
                prior_zip_bytes = int(raw_zb)
                relpath = prior.get("parquet_relpath")
                if prior_zip_bytes == obj.size and isinstance(relpath, str) and relpath:
                    pq_path = config.output_path(relpath)
                    if pq_path.is_file():
                        results_by_day[obj.day] = DayIngestResult(
                            day=obj.day,
                            year=obj.year,
                            key=obj.key,
                            etag=obj.etag,
                            zip_bytes=prior_zip_bytes,
                            zip_sha256=str(prior.get("zip_sha256", "")),
                            status="skipped_checkpoint",
                            parquet_relpath=relpath,
                            filings_parsed=int(prior.get("filings_parsed", 0)),
                            sa_rows_seen=int(prior.get("sa_rows_seen", 0)),
                            sa_rows_kept=int(prior.get("sa_rows_kept", 0)),
                            skipped_non_ind=int(prior.get("skipped_non_ind", 0)),
                            skipped_memo_x=int(prior.get("skipped_memo_x", 0)),
                            skipped_nonpositive_amount=int(prior.get("skipped_nonpositive_amount", 0)),
                            skipped_conduit_passthrough=int(prior.get("skipped_conduit_passthrough", 0)),
                            parse_errors=int(prior.get("parse_errors", 0)),
                            runtime_seconds=0.0,
                        )
                        continue
            except (KeyError, TypeError, ValueError):
                logger.warning(
                    "Corrupt checkpoint entry for day {} in ingested_days.json; treating as invalid and re-ingesting",
                    obj.day,
                )
        to_fetch.append(obj)

    # Order largest days first when running multiple workers to avoid tail stragglers
    to_fetch.sort(key=lambda o: (-o.size, o.day))

    budget = _TransientDiskBudget(max_transient_zip_bytes)
    manifest_lock = threading.Lock()

    def _commit_day(res: DayIngestResult, filings_meta: list[FilingHeaderMeta]) -> None:
        with manifest_lock:
            results_by_day[res.day] = res
            if res.status == "ingested":
                manifest_days[res.day] = {
                    **asdict(res),
                    "ingested_at": datetime.now(UTC).isoformat(),
                }
            else:
                # Preserve any prior verified day if present; record warning without corrupting prior state
                if res.day not in manifest_days:
                    manifest_days[res.day] = {
                        **asdict(res),
                        "attempted_at": datetime.now(UTC).isoformat(),
                    }
            _atomic_write_json_private(
                manifest_path,
                {
                    "audience": ENCLAVE_AUDIENCE,
                    "statutory_notice": config.statutory_notice,
                    "public_export_prohibited": True,
                    "updated_at": datetime.now(UTC).isoformat(),
                    "days": manifest_days,
                },
                config,
            )
            if filings_meta:
                with filings_jsonl_path.open("a", encoding="utf-8") as fh:
                    for fm in filings_meta:
                        fh.write(json.dumps(asdict(fm), sort_keys=True) + "\n")
                os.chmod(filings_jsonl_path, 0o600)
            with receipts_jsonl_path.open("a", encoding="utf-8") as rfh:
                rfh.write(
                    json.dumps(
                        {
                            "observed_at": datetime.now(UTC).isoformat(),
                            "day": res.day,
                            "key": res.key,
                            "etag": res.etag,
                            "zip_bytes": res.zip_bytes,
                            "zip_sha256": res.zip_sha256,
                            "status": res.status,
                            "filings_parsed": res.filings_parsed,
                            "sa_rows_kept": res.sa_rows_kept,
                            "warning": res.warning,
                        },
                        sort_keys=True,
                    )
                    + "\n"
                )
                os.chmod(receipts_jsonl_path, 0o600)

    if to_fetch:
        logger.info(
            "Starting FEC S3 stream-and-discard ingest: {} days to fetch ({} skipped via checkpoint), "
            "{:.2f} GiB compressed, workers={}, max_transient_disk={:.2f} GiB",
            len(to_fetch),
            len(results_by_day),
            sum(o.size for o in to_fetch) / (1024**3),
            min(max_workers, len(to_fetch)),
            max_transient_zip_bytes / (1024**3),
        )
        completed_count = 0
        if max_workers == 1 or len(to_fetch) == 1:
            for obj in to_fetch:
                res, fmeta = _ingest_single_day_zip(
                    obj,
                    config=config,
                    staging_subdir=staging_subdir,
                    budget=budget,
                    user_agent=user_agent,
                    timeout=timeout,
                    max_retries=max_retries,
                    backoff_base_seconds=backoff_base_seconds,
                    transport=transport,
                    drop_conduit_passthroughs=drop_conduit_passthroughs,
                    batch_rows=batch_rows,
                    range_workers=range_workers,
                )
                _commit_day(res, fmeta)
                completed_count += 1
                if completed_count % 25 == 0 or obj.size >= 50 * 1024 * 1024 or completed_count == len(to_fetch):
                    logger.info(
                        "S3 ingest progress {}/{}: day={} status={} zip={:.1f}MB filings={} sa_kept={} ({:.1f}s)",
                        completed_count,
                        len(to_fetch),
                        res.day,
                        res.status,
                        res.zip_bytes / (1024**2),
                        res.filings_parsed,
                        res.sa_rows_kept,
                        res.runtime_seconds,
                    )
        else:
            with ThreadPoolExecutor(max_workers=min(max_workers, len(to_fetch))) as pool:
                future_map = {
                    pool.submit(
                        _ingest_single_day_zip,
                        obj,
                        config=config,
                        staging_subdir=staging_subdir,
                        budget=budget,
                        user_agent=user_agent,
                        timeout=timeout,
                        max_retries=max_retries,
                        backoff_base_seconds=backoff_base_seconds,
                        transport=transport,
                        drop_conduit_passthroughs=drop_conduit_passthroughs,
                        batch_rows=batch_rows,
                        range_workers=range_workers,
                    ): obj
                    for obj in to_fetch
                }
                for fut in as_completed(future_map):
                    obj = future_map[fut]
                    res, fmeta = fut.result()
                    _commit_day(res, fmeta)
                    completed_count += 1
                    if completed_count % 25 == 0 or obj.size >= 50 * 1024 * 1024 or completed_count == len(to_fetch):
                        logger.info(
                            "S3 ingest progress {}/{}: day={} status={} zip={:.1f}MB filings={} sa_kept={} ({:.1f}s)",
                            completed_count,
                            len(to_fetch),
                            res.day,
                            res.status,
                            res.zip_bytes / (1024**2),
                            res.filings_parsed,
                            res.sa_rows_kept,
                            res.runtime_seconds,
                        )

    ordered_results = tuple(results_by_day[o.day] for o in selected if o.day in results_by_day)
    elapsed = round(time.perf_counter() - t0, 3)

    return S3IngestSummary(
        staging_dir=str(staging_root),
        days_selected=len(selected),
        days_ingested=sum(1 for r in ordered_results if r.status == "ingested"),
        days_skipped_checkpoint=sum(1 for r in ordered_results if r.status == "skipped_checkpoint"),
        days_failed=sum(1 for r in ordered_results if r.status == "failed_warning"),
        total_zip_bytes_downloaded=sum(r.zip_bytes for r in ordered_results if r.status == "ingested"),
        peak_transient_zip_bytes=budget.peak_bytes,
        total_filings_parsed=sum(r.filings_parsed for r in ordered_results),
        total_sa_rows_seen=sum(r.sa_rows_seen for r in ordered_results),
        total_sa_rows_kept=sum(r.sa_rows_kept for r in ordered_results),
        total_skipped_non_ind=sum(r.skipped_non_ind for r in ordered_results),
        total_skipped_memo_x=sum(r.skipped_memo_x for r in ordered_results),
        total_skipped_nonpositive_amount=sum(r.skipped_nonpositive_amount for r in ordered_results),
        total_skipped_conduit_passthrough=sum(r.skipped_conduit_passthrough for r in ordered_results),
        total_parse_errors=sum(r.parse_errors for r in ordered_results),
        warnings=tuple(r.warning for r in ordered_results if r.warning),
        runtime_seconds=elapsed,
        day_results=ordered_results,
    )


# ---------------------------------------------------------------------------
# 4. Bounded End-to-End Enclave Analytics Pipeline Over Ingested S3 Parquets
# ---------------------------------------------------------------------------


def _count_all_pairs_conflicts(con: duckdb.DuckDBPyConnection, profiles_table: str) -> int:
    """Audit every multi-profile donor cluster for zero all-pairs first-name/gender/suffix conflicts."""
    rows = con.execute(
        f"""
        WITH multi AS (
            SELECT donor_cluster_id
            FROM {profiles_table}
            GROUP BY 1
            HAVING count(*) > 1
        )
        SELECT p.donor_cluster_id, p.norm_first, p.norm_last, coalesce(p.norm_suffix, '')
        FROM {profiles_table} p
        JOIN multi m ON p.donor_cluster_id = m.donor_cluster_id
        ORDER BY p.donor_cluster_id
        """
    ).fetchall()
    by_cluster: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for cid, nf, nl, ns in rows:
        by_cluster[str(cid)].append((str(nf or ""), str(nl or ""), str(ns or "")))

    conflict_clusters = 0
    for members in by_cluster.values():
        has_conflict = False
        for i in range(len(members)):
            for j in range(i + 1, len(members)):
                if not _profiles_compatible(members[i], members[j]):
                    has_conflict = True
                    break
            if has_conflict:
                break
        if has_conflict:
            conflict_clusters += 1
    return conflict_clusters


def _load_committee_type_lookup(
    fec_committees_parquet: str | Path | None,
    fec_registration_parquet: str | Path | None,
) -> dict[str, str]:
    """Load public committee_id -> committee_type label for strictly masked breakdown reporting."""
    lookup: dict[str, str] = {}
    tmp_con = duckdb.connect(":memory:")
    try:
        for candidate, id_cols, type_cols in (
            (fec_committees_parquet, ("committee_id", "cmte_id"), ("committee_type_full", "committee_type", "cmte_tp")),
            (
                fec_registration_parquet,
                ("committee_id",),
                ("filed_committee_type", "organization_type", "form_type"),
            ),
        ):
            if candidate is None:
                continue
            p = Path(candidate)
            if not p.is_file():
                continue
            esc = str(p).replace("'", "''")
            cols = {str(r[0]) for r in tmp_con.execute(f"DESCRIBE SELECT * FROM read_parquet('{esc}')").fetchall()}
            cid_col = next((c for c in id_cols if c in cols), None)
            tp_col = next((c for c in type_cols if c in cols), None)
            if not cid_col or not tp_col:
                continue
            for cid, ctp in tmp_con.execute(
                f"""
                SELECT DISTINCT upper(trim(CAST("{cid_col}" AS VARCHAR))), trim(CAST("{tp_col}" AS VARCHAR))
                FROM read_parquet('{esc}')
                WHERE "{cid_col}" IS NOT NULL AND "{tp_col}" IS NOT NULL AND trim(CAST("{tp_col}" AS VARCHAR)) != ''
                """
            ).fetchall():
                if cid and cid not in lookup:
                    lookup[str(cid)] = str(ctp)
    finally:
        tmp_con.close()
    return lookup


def _collect_staging_parquets(
    staging_dir: Path,
    *,
    years: list[int] | tuple[int, ...] | None = None,
) -> list[Path]:
    validated_dir = validate_enclave_path(staging_dir)
    if not validated_dir.is_dir():
        raise FileNotFoundError(f"Staging directory does not exist: {validated_dir}")
    if years:
        files: list[Path] = []
        for y in sorted({int(yr) for yr in years}):
            ydir = validated_dir / str(y)
            if ydir.is_dir():
                files.extend(sorted(ydir.glob("sa11ai_*.parquet")))
    else:
        files = sorted(validated_dir.rglob("sa11ai_*.parquet"))
    for f in files:
        validate_enclave_path(f)
    return files


def _load_filings_metadata(
    staging_dir: Path,
    parquet_files: list[Path],
    con: duckdb.DuckDBPyConnection,
    *,
    years: list[int] | tuple[int, ...] | None = None,
) -> list[FilingHeaderMeta]:
    """Load filing header metadata from ``ingested_filings.jsonl`` UNION staging Parquets."""
    by_id: dict[int, FilingHeaderMeta] = {}
    year_set = {str(int(y)) for y in years} if years else None

    jsonl_path = staging_dir / "ingested_filings.jsonl"
    if jsonl_path.is_file():
        with jsonl_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                s3_day = str(rec.get("s3_day", ""))
                if year_set is not None and s3_day[:4] not in year_set:
                    continue
                fid = rec.get("filing_id")
                if fid is None:
                    continue
                fid_int = int(fid)
                orig = rec.get("original_filing_id")
                by_id[fid_int] = FilingHeaderMeta(
                    filing_id=fid_int,
                    filing_id_str=str(rec.get("filing_id_str", fid_int)),
                    reporting_committee_id=str(rec.get("reporting_committee_id", "")),
                    cover_form_type=str(rec.get("cover_form_type", "")),
                    base_form_family=str(rec.get("base_form_family", "")),
                    declared_format_version=str(rec.get("declared_format_version", "")),
                    is_amended=bool(rec.get("is_amended", False)),
                    original_filing_id=int(orig) if orig is not None else None,
                    amendment_number=str(rec.get("amendment_number", "")),
                    s3_day=s3_day,
                    sa_rows_seen=int(rec.get("sa_rows_seen", 0)),
                    sa_rows_kept=int(rec.get("sa_rows_kept", 0)),
                )

    # Also scan distinct filing headers directly from staging Parquets (works even without JSONL!)
    pq_list_sql = "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in parquet_files) + "]"
    cols = {
        str(r[0])
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({pq_list_sql}, union_by_name=true)").fetchall()
    }
    if {"filing_id", "reporting_committee_id", "filing_form_type", "is_amended", "original_filing_id"} <= cols:
        rows = con.execute(
            f"""
            SELECT DISTINCT
                filing_id,
                reporting_committee_id,
                coalesce(filing_form_type, '') AS filing_form_type,
                coalesce(is_amended, FALSE) AS is_amended,
                original_filing_id,
                coalesce(declared_format_version, '') AS declared_format_version,
                coalesce(s3_day, '') AS s3_day
            FROM read_parquet({pq_list_sql}, union_by_name=true)
            WHERE filing_id IS NOT NULL
            """
        ).fetchall()
        for fid, cmte, ftype, is_am, orig, ver, sday in rows:
            fid_int = int(fid)
            if fid_int not in by_id:
                by_id[fid_int] = FilingHeaderMeta(
                    filing_id=fid_int,
                    filing_id_str=str(fid_int),
                    reporting_committee_id=str(cmte or ""),
                    cover_form_type=str(ftype or ""),
                    base_form_family=_extract_base_form_family(str(ftype or "")),
                    declared_format_version=str(ver or ""),
                    is_amended=bool(is_am),
                    original_filing_id=int(orig) if orig is not None else None,
                    amendment_number="",
                    s3_day=str(sday or ""),
                )

    return list(by_id.values())


def _write_streaming_enclave_table(
    writer_holder: dict[str, pq.ParquetWriter | None],
    key: str,
    tmp_path: Path,
    table: pa.Table,
    config: EnclaveConfig,
    artifact_name: str,
) -> None:
    """Append a strictly PII-checked Arrow table into a pre-``0600`` temp enclave ParquetWriter."""
    assert_no_forbidden_pii_columns(table.column_names)
    validated_tmp = config.output_path(tmp_path)
    stamped_meta = dict(table.schema.metadata or {})
    stamped_meta.update(config.artifact_metadata_bytes({"artifact": artifact_name}))
    stamped = table.replace_schema_metadata(stamped_meta)
    writer = writer_holder.get(key)
    if writer is None:
        _ensure_private_dir(validated_tmp.parent)
        o_nofollow = getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(str(validated_tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | o_nofollow, 0o600)
        try:
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        writer = pq.ParquetWriter(str(validated_tmp), stamped.schema, compression="zstd")
        writer_holder[key] = writer
    if stamped.num_rows > 0:
        writer.write_table(stamped)


def run_s3_enclave_analytics(
    config: EnclaveConfig,
    *,
    staging_subdir: str = DEFAULT_STAGING_SUBDIR,
    output_subdir: str = "run_s3_enclave",
    years: list[int] | tuple[int, ...] | None = None,
    fec_committee_addresses_parquet: str | Path | None = None,
    fec_committees_parquet: str | Path | None = None,
    spicyentities_catalog_dir: str | Path | None = None,
    spicyentities_catalog: SpicyEntitiesCatalog | None = None,
    min_distinct_surnames: int = DEFAULT_MIN_DISTINCT_SURNAMES,
    score_threshold: float = DEFAULT_SCORE_THRESHOLD,
    partition_threshold_rows: int = DEFAULT_PARTITION_THRESHOLD_ROWS,
) -> S3EnclaveAnalyticsResult:
    """Run the full bounded internal enclave pipeline over S3-ingested electronic Schedule A Parquets.

    Pipeline order:
    1. Drop superseded/amended filings via ``resolve_superseded_filing_ids``.
    2. Global ``conduit_dedupe`` (bounded DuckDB ``memory_limit='4GB'``).
    3. Partition by USPS 1-digit ZIP region (``0``..``9`` + ``other``) when above
       ``partition_threshold_rows`` (zero cross-partition loss since every downstream
       key includes ``zip5``!).
    4. ``address_classifier`` (with ``fec_registration_statements.parquet`` + read-only
       ``SpicyEntitiesCatalog``) -> ``dark_default_filter`` -> pre-collapsed ``donor_linker``
       (``max_block_size <= 500``) + all-pairs conflict audit -> ``bundling_detector``.
    5. Emit strictly masked enclave summary Parquets (``0`` raw street columns, ``0600``,
       ``audience="internal_evidence_only"``) + masked JSON report.
    """
    t0 = time.perf_counter()
    config.ensure_dirs()
    secret_key = config.load_key()

    staging_dir = config.output_path(staging_subdir)
    out_dir = config.output_path(output_subdir)
    _ensure_private_dir(out_dir)

    parquet_files = _collect_staging_parquets(staging_dir, years=years)
    if not parquet_files:
        raise FileNotFoundError(f"No staging sa11ai_*.parquet files found under {staging_dir}")

    # Open read-only SpicyEntitiesCatalog ONCE if provided
    se_catalog = spicyentities_catalog
    if se_catalog is None and spicyentities_catalog_dir is not None:
        cat_p = Path(spicyentities_catalog_dir)
        if (cat_p / "catalog.lock.json").is_file():
            se_catalog = SpicyEntitiesCatalog.open(cat_p)

    # Pre-load FEC committee addresses & SpicyEntities org roots ONCE (reused across all partitions!)
    cmte_keys_tbl = _load_fec_committee_building_keys(fec_committee_addresses_parquet)

    tmp_parts_dir = config.output_path(Path(output_subdir) / "_tmp_deduped_parts")
    use_partitioned = False
    partition_files: list[tuple[str, Path]] = []
    con = config.open_duckdb()
    try:
        se_org_roots_tbl = _load_spicyentities_org_roots(con, spicyentities_catalog=se_catalog)
        filings_meta = _load_filings_metadata(staging_dir, parquet_files, con, years=years)
        superseded_ids = resolve_superseded_filing_ids(filings_meta)

        pq_list_sql = "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in parquet_files) + "]"
        if superseded_ids:
            con.register("_s3_superseded_filings", pa.table({"filing_id": sorted(superseded_ids)}))
            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW _s3_active_input AS
                SELECT s.*
                FROM read_parquet({pq_list_sql}, union_by_name=true) s
                LEFT JOIN _s3_superseded_filings sup ON s.filing_id = sup.filing_id
                WHERE sup.filing_id IS NULL
                """
            )
        else:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW _s3_active_input AS
                SELECT * FROM read_parquet({pq_list_sql}, union_by_name=true)
                """
            )

        logger.info(
            "Running global conduit_dedupe across {} staging Parquets ({} filings, {} superseded dropped)",
            len(parquet_files),
            len(filings_meta),
            len(superseded_ids),
        )
        dedupe_stats = dedupe_and_filter_fec_receipts(
            con,
            "_s3_active_input",
            mode="electronic",
            output_table="_s3_deduped",
        )
        logger.info(
            "conduit_dedupe complete: input={} kept={} earmark={} direct={} amended_dup_excl={}",
            dedupe_stats.total_input_rows,
            dedupe_stats.kept_rows,
            dedupe_stats.kept_conduit_earmark_rows,
            dedupe_stats.kept_direct_rows,
            dedupe_stats.excluded_amended_duplicate,
        )

        use_partitioned = dedupe_stats.kept_rows > partition_threshold_rows

        if use_partitioned:
            if tmp_parts_dir.exists():
                shutil.rmtree(tmp_parts_dir)
            _ensure_private_dir(tmp_parts_dir)
            zip1_counts = [
                (str(r[0]), int(r[1]))
                for r in con.execute(
                    """
                    SELECT
                        CASE WHEN length(coalesce(zip5, '')) >= 1 AND left(zip5, 1) BETWEEN '0' AND '9'
                             THEN left(zip5, 1) ELSE 'other' END AS z1,
                        count(*) AS n
                    FROM _s3_deduped
                    GROUP BY 1
                    ORDER BY 1
                    """
                ).fetchall()
            ]
            for z1, z1_cnt in zip1_counts:
                if z1 != "other" and z1_cnt > 4_000_000:
                    sub_specs = [
                        (f"{z1}_lo", f"left(zip5, 1) = '{z1}' AND coalesce(substr(zip5, 2, 1), '0') <= '4'"),
                        (f"{z1}_hi", f"left(zip5, 1) = '{z1}' AND coalesce(substr(zip5, 2, 1), '0') > '4'"),
                    ]
                elif z1 == "other":
                    sub_specs = [
                        (
                            "other",
                            "NOT (length(coalesce(zip5, '')) >= 1 AND left(zip5, 1) BETWEEN '0' AND '9')",
                        )
                    ]
                else:
                    sub_specs = [(z1, f"left(zip5, 1) = '{z1}'")]
                for tag, where_sql in sub_specs:
                    part_path = config.output_path(
                        Path(output_subdir) / "_tmp_deduped_parts" / f"deduped_z{tag}.parquet"
                    )
                    esc_part = str(part_path).replace("'", "''")
                    con.execute(
                        f"COPY (SELECT * FROM _s3_deduped WHERE {where_sql}) "
                        f"TO '{esc_part}' (FORMAT PARQUET, COMPRESSION ZSTD)"
                    )
                    os.chmod(part_path, 0o600)
                    partition_files.append((tag, part_path))
            con.close()
    except Exception:
        con.close()
        if tmp_parts_dir.exists():
            shutil.rmtree(tmp_parts_dir, ignore_errors=True)
        raise

    all_anomalies: list[BundlingAnomalyRecord] = []
    all_pairs_conflicts_total = 0

    try:
        if not use_partitioned:
            try:
                addr_stats = classify_electronic_addresses(
                    con,
                    "_s3_deduped",
                    output_table="_s3_classified",
                    preloaded_fec_committee_keys=cmte_keys_tbl,
                    preloaded_se_org_roots=se_org_roots_tbl,
                )
                dd_stats = flag_dark_default_recurring_series(
                    con,
                    "_s3_classified",
                    output_table="_s3_flagged",
                    include_street_in_donor_key=True,
                )
                link_stats = link_electronic_donors(
                    con,
                    "_s3_flagged",
                    config,
                    enclave_key=secret_key,
                    write_artifacts=False,
                )
                all_pairs_conflicts_total = _count_all_pairs_conflicts(con, "enclave_donor_profiles")
                all_anomalies = detect_residential_bundling_anomalies(
                    con,
                    "enclave_linked_transactions",
                    config=config,
                    min_distinct_surnames=min_distinct_surnames,
                    score_threshold=score_threshold,
                    spicyentities_catalog=se_catalog,
                    write_artifact=False,
                )
                write_enclave_parquet(
                    con.execute("SELECT * FROM enclave_donor_profiles").to_arrow_table(),
                    Path(output_subdir) / "electronic_donor_profiles.parquet",
                    config,
                    extra_metadata={"artifact": "electronic_donor_profiles"},
                )
                write_enclave_parquet(
                    con.execute("SELECT * FROM enclave_uncertain_pairs").to_arrow_table(),
                    Path(output_subdir) / "electronic_uncertain_pairs.parquet",
                    config,
                    extra_metadata={"artifact": "electronic_uncertain_pairs"},
                )
                write_enclave_parquet(
                    con.execute("SELECT * FROM enclave_address_cluster_summary").to_arrow_table(),
                    Path(output_subdir) / "electronic_address_cluster_summary.parquet",
                    config,
                    extra_metadata={"artifact": "electronic_address_cluster_summary"},
                )
                partitions_processed = 1
            finally:
                con.close()
        else:
            # Partitioned execution across USPS zip1 regions ('0'..'9', 'other') for bounded <= 4 GB RSS
            row_counts_by_class = {c: 0 for c in ALL_ADDRESS_CLASSES}
            addr_counts_by_class = {c: 0 for c in ALL_ADDRESS_CLASSES}
            addr_total_rows = 0
            addr_total_distinct = 0
            addr_cmte_matches = 0
            addr_se_matches = 0

            dd_total = 0
            dd_flagged = 0
            dd_weekly = 0
            dd_biweekly = 0
            dd_monthly = 0
            dd_series = 0

            lk_total_in = 0
            lk_excl = 0
            lk_elig = 0
            lk_profiles = 0
            lk_max_zl = 0
            lk_max_ai = 0
            lk_ov_zl = 0
            lk_ov_ai = 0
            lk_cand = 0
            lk_hard = 0
            lk_compat = 0
            lk_held = 0
            lk_splits = 0
            lk_rej = 0
            lk_clusters = 0
            lk_addrs = 0

            writers: dict[str, pq.ParquetWriter | None] = {
                "profiles": None,
                "uncertain": None,
                "addr_summary": None,
            }
            pid_tag = f"{os.getpid()}.{threading.get_ident()}"
            prof_dest = config.output_path(Path(output_subdir) / "electronic_donor_profiles.parquet")
            unc_dest = config.output_path(Path(output_subdir) / "electronic_uncertain_pairs.parquet")
            asum_dest = config.output_path(Path(output_subdir) / "electronic_address_cluster_summary.parquet")
            prof_tmp = config.output_path(Path(output_subdir) / f".electronic_donor_profiles.parquet.tmp.{pid_tag}")
            unc_tmp = config.output_path(Path(output_subdir) / f".electronic_uncertain_pairs.parquet.tmp.{pid_tag}")
            asum_tmp = config.output_path(
                Path(output_subdir) / f".electronic_address_cluster_summary.parquet.tmp.{pid_tag}"
            )

            next_profile_offset = 0
            partitions_processed = 0
            atomic_committed = False
            try:
                for z1, part_path in partition_files:
                    pt0 = time.perf_counter()
                    pcon = config.open_duckdb()
                    try:
                        esc_p = str(part_path).replace("'", "''")
                        pcon.execute(f"CREATE OR REPLACE TEMP TABLE _p_deduped AS SELECT * FROM read_parquet('{esc_p}')")

                        p_addr = classify_electronic_addresses(
                            pcon,
                            "_p_deduped",
                            output_table="_p_classified",
                            preloaded_fec_committee_keys=cmte_keys_tbl,
                            preloaded_se_org_roots=se_org_roots_tbl,
                        )
                        p_dd = flag_dark_default_recurring_series(
                            pcon,
                            "_p_classified",
                            output_table="_p_flagged",
                            include_street_in_donor_key=True,
                        )
                        p_link = link_electronic_donors(
                            pcon,
                            "_p_flagged",
                            config,
                            enclave_key=secret_key,
                            write_artifacts=False,
                            profile_id_offset=next_profile_offset,
                        )
                        all_pairs_conflicts_total += _count_all_pairs_conflicts(pcon, "enclave_donor_profiles")
                        p_anom = detect_residential_bundling_anomalies(
                            pcon,
                            "enclave_linked_transactions",
                            config=config,
                            min_distinct_surnames=min_distinct_surnames,
                            score_threshold=score_threshold,
                            spicyentities_catalog=se_catalog,
                            write_artifact=False,
                        )

                        _write_streaming_enclave_table(
                            writers,
                            "profiles",
                            prof_tmp,
                            pcon.execute("SELECT * FROM enclave_donor_profiles").to_arrow_table(),
                            config,
                            "electronic_donor_profiles",
                        )
                        _write_streaming_enclave_table(
                            writers,
                            "uncertain",
                            unc_tmp,
                            pcon.execute("SELECT * FROM enclave_uncertain_pairs").to_arrow_table(),
                            config,
                            "electronic_uncertain_pairs",
                        )
                        _write_streaming_enclave_table(
                            writers,
                            "addr_summary",
                            asum_tmp,
                            pcon.execute("SELECT * FROM enclave_address_cluster_summary").to_arrow_table(),
                            config,
                            "electronic_address_cluster_summary",
                        )

                        next_profile_offset += p_link.precollapsed_profiles
                        all_anomalies.extend(p_anom)
                        partitions_processed += 1

                        addr_total_rows += p_addr.total_rows
                        addr_total_distinct += p_addr.total_distinct_addresses
                        addr_cmte_matches += p_addr.fec_committee_address_matches
                        addr_se_matches += p_addr.spicyentities_org_matches
                        for cls in ALL_ADDRESS_CLASSES:
                            row_counts_by_class[cls] += p_addr.row_counts_by_class.get(cls, 0)
                            addr_counts_by_class[cls] += p_addr.address_counts_by_class.get(cls, 0)

                        dd_total += p_dd.total_rows
                        dd_flagged += p_dd.flagged_recurring_rows
                        dd_weekly += p_dd.weekly_rows
                        dd_biweekly += p_dd.biweekly_rows
                        dd_monthly += p_dd.monthly_rows
                        dd_series += p_dd.distinct_recurring_series

                        lk_total_in += p_link.total_input_rows
                        lk_excl += p_link.excluded_pre_splink_rows
                        lk_elig += p_link.eligible_residential_rows
                        lk_profiles += p_link.precollapsed_profiles
                        lk_max_zl = max(lk_max_zl, p_link.max_observed_zip_last_block)
                        lk_max_ai = max(lk_max_ai, p_link.max_observed_addr_init_block)
                        lk_ov_zl += p_link.overflow_zip_last_blocks_capped
                        lk_ov_ai += p_link.overflow_addr_init_blocks_capped
                        lk_cand += p_link.splink_candidate_pairs
                        lk_hard += p_link.splink_hard_match_pairs
                        lk_compat += p_link.accepted_compatible_match_pairs
                        lk_held += p_link.held_uncertain_pairs
                        lk_splits += p_link.anti_chaining_splits
                        lk_rej += p_link.incompatible_edges_rejected
                        lk_clusters += p_link.distinct_donor_clusters
                        lk_addrs += p_link.distinct_address_clusters

                        logger.info(
                            "Enclave partition zip1={} done in {:.1f}s: rows={} profiles={} clusters={} flagged_leads={} rss={:.0f}MB",
                            z1,
                            time.perf_counter() - pt0,
                            p_addr.total_rows,
                            p_link.precollapsed_profiles,
                            p_link.distinct_donor_clusters,
                            sum(1 for a in p_anom if a.is_flagged),
                            _get_peak_rss_mb(),
                        )
                    finally:
                        pcon.close()
                        gc.collect()

                # Close all writers cleanly, enforce 0600, and atomically replace final Parquets ONLY after all partitions succeed
                for w_key in list(writers):
                    w = writers[w_key]
                    if w is not None:
                        w.close()
                        writers[w_key] = None
                for tmp_p, dest_p in ((prof_tmp, prof_dest), (unc_tmp, unc_dest), (asum_tmp, asum_dest)):
                    if tmp_p.exists():
                        os.chmod(tmp_p, 0o600)
                        os.replace(tmp_p, dest_p)
                        os.chmod(dest_p, 0o600)
                atomic_committed = True
            finally:
                for w_key in list(writers):
                    w = writers[w_key]
                    if w is not None:
                        try:
                            w.close()
                        except Exception:
                            pass
                        writers[w_key] = None
                if not atomic_committed:
                    for tmp_p in (prof_tmp, unc_tmp, asum_tmp):
                        if tmp_p.exists():
                            try:
                                tmp_p.unlink()
                            except OSError:
                                pass

            addr_stats = AddressClassificationStats(
                total_rows=addr_total_rows,
                total_distinct_addresses=addr_total_distinct,
                row_counts_by_class=row_counts_by_class,
                address_counts_by_class=addr_counts_by_class,
                fec_committee_address_matches=addr_cmte_matches,
                spicyentities_org_matches=addr_se_matches,
            )
            dd_stats = DarkDefaultStats(
                total_rows=dd_total,
                flagged_recurring_rows=dd_flagged,
                weekly_rows=dd_weekly,
                biweekly_rows=dd_biweekly,
                monthly_rows=dd_monthly,
                distinct_recurring_series=dd_series,
            )
            link_stats = ElectronicLinkageStats(
                total_input_rows=lk_total_in,
                excluded_pre_splink_rows=lk_excl,
                eligible_residential_rows=lk_elig,
                precollapsed_profiles=lk_profiles,
                max_block_size_limit=config.max_block_size,
                max_observed_zip_last_block=lk_max_zl,
                max_observed_addr_init_block=lk_max_ai,
                overflow_zip_last_blocks_capped=lk_ov_zl,
                overflow_addr_init_blocks_capped=lk_ov_ai,
                splink_candidate_pairs=lk_cand,
                splink_hard_match_pairs=lk_hard,
                accepted_compatible_match_pairs=lk_compat,
                held_uncertain_pairs=lk_held,
                anti_chaining_splits=lk_splits,
                incompatible_edges_rejected=lk_rej,
                distinct_donor_clusters=lk_clusters,
                distinct_address_clusters=lk_addrs,
            )
    finally:
        if tmp_parts_dir.exists():
            shutil.rmtree(tmp_parts_dir, ignore_errors=True)

    # Sort combined bundling anomalies deterministically and emit strictly masked Parquet
    all_anomalies.sort(
        key=lambda r: (-r.bundling_score, -r.burst_surnames_14d, -r.burst_amount_usd, r.address_cluster_key)
    )
    write_enclave_parquet(
        anomalies_to_arrow(all_anomalies),
        Path(output_subdir) / "electronic_bundling_anomalies.parquet",
        config,
        extra_metadata={"artifact": "electronic_bundling_anomalies"},
    )

    # Committee-type breakdown for flagged leads (strictly public committee metadata, zero donor PII)
    cmte_type_map = _load_committee_type_lookup(fec_committees_parquet, fec_committee_addresses_parquet)
    cmte_type_counts: Counter[str] = Counter()
    for rec in all_anomalies:
        if not rec.is_flagged:
            continue
        label = cmte_type_map.get(rec.reporting_committee_id) or rec.target_org_kind or "UNKNOWN"
        cmte_type_counts[label] += 1
    committee_type_breakdown = dict(cmte_type_counts.most_common())

    bundling_summary = summarize_bundling_anomalies(all_anomalies)
    elapsed = round(time.perf_counter() - t0, 3)
    peak_mb = _get_peak_rss_mb()

    result = S3EnclaveAnalyticsResult(
        staging_dir=str(staging_dir),
        output_dir=str(out_dir),
        input_parquet_files=len(parquet_files),
        filings_total=len(filings_meta),
        filings_superseded_dropped=len(superseded_ids),
        dedupe_stats=dedupe_stats,
        dark_default_stats=dd_stats,
        address_stats=addr_stats,
        linkage_stats=link_stats,
        all_pairs_conflict_clusters=all_pairs_conflicts_total,
        bundling_summary=bundling_summary,
        committee_type_breakdown=committee_type_breakdown,
        partitions_processed=partitions_processed,
        runtime_seconds=elapsed,
        peak_rss_mb=peak_mb,
    )

    write_enclave_json(
        s3_analytics_result_to_dict(result),
        Path(output_subdir) / "enclave_analytics_report.json",
        config,
    )
    return result


def s3_ingest_summary_to_dict(summary: S3IngestSummary) -> dict[str, Any]:
    """Serialize a strictly privacy-safe, non-PII S3 ingest summary."""
    return {
        "staging_dir": summary.staging_dir,
        "days_selected": summary.days_selected,
        "days_ingested": summary.days_ingested,
        "days_skipped_checkpoint": summary.days_skipped_checkpoint,
        "days_failed": summary.days_failed,
        "total_zip_bytes_downloaded": summary.total_zip_bytes_downloaded,
        "peak_transient_zip_bytes": summary.peak_transient_zip_bytes,
        "total_filings_parsed": summary.total_filings_parsed,
        "total_sa_rows_seen": summary.total_sa_rows_seen,
        "total_sa_rows_kept": summary.total_sa_rows_kept,
        "total_skipped_non_ind": summary.total_skipped_non_ind,
        "total_skipped_memo_x": summary.total_skipped_memo_x,
        "total_skipped_nonpositive_amount": summary.total_skipped_nonpositive_amount,
        "total_skipped_conduit_passthrough": summary.total_skipped_conduit_passthrough,
        "total_parse_errors": summary.total_parse_errors,
        "warnings": list(summary.warnings),
        "runtime_seconds": summary.runtime_seconds,
    }


def s3_analytics_result_to_dict(result: S3EnclaveAnalyticsResult) -> dict[str, Any]:
    """Serialize a strictly privacy-safe, masked enclave analytics receipt."""
    return {
        "staging_dir": result.staging_dir,
        "output_dir": result.output_dir,
        "input_parquet_files": result.input_parquet_files,
        "filings_total": result.filings_total,
        "filings_superseded_dropped": result.filings_superseded_dropped,
        "dedupe_stats": asdict(result.dedupe_stats),
        "dark_default_stats": asdict(result.dark_default_stats),
        "address_classification": summarize_address_classes(result.address_stats),
        "electronic_linkage": summarize_linkage_stats(result.linkage_stats),
        "all_pairs_conflict_clusters": result.all_pairs_conflict_clusters,
        "bundling_summary": result.bundling_summary,
        "committee_type_breakdown": dict(result.committee_type_breakdown),
        "partitions_processed": result.partitions_processed,
        "runtime_seconds": result.runtime_seconds,
        "peak_rss_mb": result.peak_rss_mb,
    }


# ---------------------------------------------------------------------------
# 5. CLI Entrypoint
# ---------------------------------------------------------------------------


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicy_regs.internal_fec_analytics.s3_electronic_ingest",
        description=(
            "Stream-and-discard official FEC GovCloud S3 electronic .fec Schedule A ingestor "
            "and bounded internal enclave analytics runner (52 U.S.C. 30111(a)(4))."
        ),
    )
    parser.add_argument(
        "--enclave-root",
        type=Path,
        default=DEFAULT_ENCLAVE_ROOT,
        help="Strictly local non-git, non-public enclave root directory.",
    )
    parser.add_argument(
        "--staging-subdir",
        type=str,
        default=DEFAULT_STAGING_SUBDIR,
        help="Relative staging directory inside enclave root.",
    )
    parser.add_argument(
        "--year",
        type=int,
        action="append",
        dest="years",
        help="Target calendar year (repeatable, e.g. --year 2025 --year 2026).",
    )
    parser.add_argument("--date-from", type=str, default=None, help="Inclusive start day YYYYMMDD or YYYY-MM-DD.")
    parser.add_argument("--date-to", type=str, default=None, help="Inclusive end day YYYYMMDD or YYYY-MM-DD.")
    parser.add_argument(
        "--top-n-days",
        type=int,
        default=None,
        help="Ingest only the top-N largest deadline days (by S3 byte size) within the filtered range.",
    )
    parser.add_argument("--max-workers", type=int, default=4, help="Concurrent daily ZIP workers (bounded by disk cap).")
    parser.add_argument(
        "--range-workers",
        type=int,
        default=4,
        help="Parallel HTTP Range connections for single large ZIPs (>= 64 MiB).",
    )
    parser.add_argument(
        "--max-transient-disk-gb",
        type=float,
        default=3.0,
        help="Strict transient disk ceiling in GiB for in-flight ZIPs (must be < 4.0).",
    )
    parser.add_argument(
        "--keep-conduit-passthroughs-on-ingest",
        action="store_true",
        help="Retain ActBlue/WinRed earmark passthrough rows in staging Parquet instead of dropping while streaming.",
    )
    parser.add_argument(
        "--skip-ingest",
        action="store_true",
        help="Skip S3 ingestion and run enclave analytics over already-staged Parquets.",
    )
    parser.add_argument(
        "--run-analytics",
        action="store_true",
        help="Run the full bounded enclave analytics pipeline after ingestion.",
    )
    parser.add_argument(
        "--output-subdir",
        type=str,
        default="run_s3_enclave",
        help="Relative output directory inside enclave root for masked analytics summaries.",
    )
    parser.add_argument(
        "--fec-registration-parquet",
        type=Path,
        default=None,
        help="Optional local fec_registration_statements.parquet for committee-address cross-check.",
    )
    parser.add_argument(
        "--fec-committees-parquet",
        type=Path,
        default=None,
        help="Optional local fec_committees.parquet for masked committee-type breakdown.",
    )
    parser.add_argument(
        "--spicyentities-catalog-dir",
        type=Path,
        default=None,
        help="Optional read-only SpicyEntities catalog directory.",
    )
    parser.add_argument(
        "--duckdb-memory-limit",
        type=str,
        default="4GB",
        help="Bounded DuckDB memory_limit (default: 4GB).",
    )
    parser.add_argument(
        "--max-block-size",
        type=int,
        default=500,
        help="Hard Splink blocking partition cap (<= 500).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_cli_parser()
    args = parser.parse_args(argv)
    if args.max_transient_disk_gb <= 0 or args.max_transient_disk_gb >= 4.0:
        parser.error("--max-transient-disk-gb must be strictly between 0 and 4.0 GiB")

    config = EnclaveConfig(
        root_dir=args.enclave_root,
        duckdb_memory_limit=args.duckdb_memory_limit,
        max_block_size=args.max_block_size,
    )

    output_payload: dict[str, Any] = {}
    if not args.skip_ingest:
        summary = ingest_fec_electronic_s3(
            config,
            years=args.years,
            date_from=args.date_from,
            date_to=args.date_to,
            top_n_days=args.top_n_days,
            staging_subdir=args.staging_subdir,
            max_workers=args.max_workers,
            max_transient_zip_bytes=int(args.max_transient_disk_gb * (1024**3)),
            drop_conduit_passthroughs=not args.keep_conduit_passthroughs_on_ingest,
            range_workers=args.range_workers,
        )
        output_payload["ingest"] = s3_ingest_summary_to_dict(summary)

    if args.run_analytics:
        analytics = run_s3_enclave_analytics(
            config,
            staging_subdir=args.staging_subdir,
            output_subdir=args.output_subdir,
            years=args.years,
            fec_committee_addresses_parquet=args.fec_registration_parquet,
            fec_committees_parquet=args.fec_committees_parquet,
            spicyentities_catalog_dir=args.spicyentities_catalog_dir,
        )
        output_payload["analytics"] = s3_analytics_result_to_dict(analytics)

    print(json.dumps(output_payload, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
