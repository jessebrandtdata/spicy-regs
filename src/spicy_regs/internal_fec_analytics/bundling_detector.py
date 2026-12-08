"""Interpretable 2-hop temporal-window bundling & straw-donor anomaly scorer.

Follows ``GARG-AML`` / ``SMoTeF`` principles (ZERO Benford chi-squared tests,
ZERO black-box GNNs):
- Restricts scoring strictly to ``SINGLE_FAMILY_RESIDENTIAL`` non-recurring
  contributions (excluding dark-default recurring chains, same-surname households,
  PO boxes, commercial HQs, multi-unit residential buildings, and unparsed rows).
- Evaluates the interpretable 2-hop graph:
  ``address_cluster_key (HMAC-SHA256) -> distinct unlinked donor surnames & clusters -> target committee(s)``
  across tight temporal windows (``<= 7d``, ``<= 14d``, ``<= 30d``), conditioned
  on statutory cap tiers and conduit vs. direct baselines.
- Enriches target ``reporting_committee_id`` via a **strictly read-only**
  ``SpicyEntitiesCatalog.register_duckdb_views()`` join with deterministic
  ``ORDER BY i.is_primary DESC, o.org_id ASC`` (ZERO rows written to ``spicyentities``!).
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from statistics import median
from typing import Any

import duckdb
import pyarrow as pa

from spicy_regs.spicyentities_client import SpicyEntitiesCatalog

from .address_classifier import ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL
from .enclave_config import ENCLAVE_AUDIENCE, EnclaveConfig, write_enclave_parquet

#: Default minimum distinct unlinked surnames required at a single-family home for anomaly scoring.
DEFAULT_MIN_DISTINCT_SURNAMES = 3

#: Default minimum composite interpretable bundling score for flagging an anomaly.
DEFAULT_SCORE_THRESHOLD = 0.60

#: Federal statutory cap-tier reference thresholds (USD) for conditioning (not Benford).
CAP_PROXIMATE_THRESHOLD_USD = 2000.0
HIGH_DOLLAR_THRESHOLD_USD = 1000.0
MID_DOLLAR_THRESHOLD_USD = 500.0
LOW_MID_THRESHOLD_USD = 250.0


@dataclass(frozen=True)
class CommitteeEntityResolution:
    """Read-only SpicyEntities organization match for an FEC reporting committee."""

    committee_id: str
    org_id: str | None
    canonical_name: str | None
    org_kind: str | None
    spicyentities_lock_sha256: str | None


@dataclass(frozen=True)
class BundlingAnomalyRecord:
    """Strictly privacy-safe (HMAC-keyed, zero raw address) 2-hop temporal anomaly record."""

    address_cluster_key: str
    zip5: str
    reporting_committee_id: str
    target_org_id: str | None
    target_org_canonical_name: str | None
    target_org_kind: str | None
    spicyentities_lock_sha256: str | None
    distinct_surnames_total: int
    distinct_donor_clusters_total: int
    burst_surnames_7d: int
    burst_surnames_14d: int
    burst_surnames_30d: int
    burst_donor_clusters_14d: int
    min_window_days: int
    burst_window_start: date
    burst_window_end: date
    burst_transaction_count: int
    burst_amount_usd: float
    median_gift_usd: float
    cap_tier_ratio: float
    amount_uniformity_ratio: float
    conduit_share: float
    surname_breadth_score: float
    temporal_tightness_score: float
    dollar_tier_score: float
    coordination_bonus: float
    bundling_score: float
    is_flagged: bool
    audience: str = ENCLAVE_AUDIENCE


def resolve_committees_readonly(
    committee_ids: set[str],
    *,
    spicyentities_catalog_dir: str | Path | None = None,
    spicyentities_catalog: SpicyEntitiesCatalog | None = None,
) -> dict[str, CommitteeEntityResolution]:
    """Read-only join of ``reporting_committee_id`` -> canonical ``spicyentities`` ``fec_committee`` orgs.

    Uses ``SpicyEntitiesCatalog.register_duckdb_views(con, audience='publishable')``
    with deterministic ``ORDER BY i.is_primary DESC, o.org_id ASC`` and zero writes.
    """
    if not committee_ids:
        return {}
    cat = spicyentities_catalog
    if cat is None and spicyentities_catalog_dir is not None:
        p = Path(spicyentities_catalog_dir)
        if (p / "catalog.lock.json").is_file():
            cat = SpicyEntitiesCatalog.open(p)
    if cat is None:
        return {}

    con = duckdb.connect(":memory:")
    try:
        views = cat.register_duckdb_views(con, prefix="spicyentities_", audience="publishable")
        if "spicyentities_identifiers" not in views or "spicyentities_organizations" not in views:
            return {}
        id_tbl = pa.table({"committee_id": sorted(committee_ids)})
        con.register("_target_cmtes", id_tbl)
        rows = con.execute(
            """
            SELECT
                c.committee_id,
                o.org_id,
                o.canonical_name,
                o.org_kind
            FROM _target_cmtes c
            JOIN spicyentities_identifiers i
              ON i.source_system = 'fec_committee'
             AND i.source_identifier = c.committee_id
            JOIN spicyentities_organizations o
              ON o.org_id = i.org_id
            ORDER BY c.committee_id ASC, i.is_primary DESC, o.org_id ASC
            """
        ).fetchall()
    finally:
        con.close()

    resolved: dict[str, CommitteeEntityResolution] = {}
    for cmte_id, org_id, canon_name, org_kind in rows:
        cid = str(cmte_id)
        if cid not in resolved:
            resolved[cid] = CommitteeEntityResolution(
                committee_id=cid,
                org_id=str(org_id) if org_id is not None else None,
                canonical_name=str(canon_name) if canon_name is not None else None,
                org_kind=str(org_kind) if org_kind is not None else None,
                spicyentities_lock_sha256=cat.lock_sha256,
            )
    return resolved


def _max_distinct_unlinked_in_window(
    events: list[tuple[date, str, str, float, bool]],
    window_days: int,
) -> tuple[int, int, list[tuple[date, str, str, float, bool]]]:
    """Sliding two-pointer exact maximum ``(distinct_surnames, distinct_donor_clusters)`` within ``<= window_days``."""
    best_eff = 0
    best_surnames = 0
    best_clusters = 0
    best_slice: list[tuple[date, str, str, float, bool]] = []
    n = len(events)
    if n == 0:
        return 0, 0, []

    surname_counts: Counter[str] = Counter()
    cluster_counts: Counter[str] = Counter()
    left = 0
    for right in range(n):
        d_r, sn_r, dc_r, _amt_r, _ec_r = events[right]
        surname_counts[sn_r] += 1
        cluster_counts[dc_r] += 1
        while (d_r - events[left][0]).days > window_days:
            sn_l = events[left][1]
            dc_l = events[left][2]
            surname_counts[sn_l] -= 1
            if surname_counts[sn_l] == 0:
                del surname_counts[sn_l]
            cluster_counts[dc_l] -= 1
            if cluster_counts[dc_l] == 0:
                del cluster_counts[dc_l]
            left += 1
        cur_surnames = len(surname_counts)
        cur_clusters = len(cluster_counts)
        cur_eff = min(cur_surnames, cur_clusters)
        if cur_eff > best_eff or (
            cur_eff == best_eff
            and cur_eff > 0
            and sum(x[3] for x in events[left : right + 1]) > sum(x[3] for x in best_slice)
        ):
            best_eff = cur_eff
            best_surnames = cur_surnames
            best_clusters = cur_clusters
            best_slice = events[left : right + 1]
    return best_surnames, best_clusters, best_slice


def _min_span_covering_k_unlinked(
    events: list[tuple[date, str, str, float, bool]],
    k: int,
) -> int:
    """Minimum window span in days containing >= ``k`` distinct surnames AND >= ``k`` distinct donor clusters."""
    surname_counts: Counter[str] = Counter()
    cluster_counts: Counter[str] = Counter()
    left = 0
    best_span: int | None = None
    for right in range(len(events)):
        surname_counts[events[right][1]] += 1
        cluster_counts[events[right][2]] += 1
        while min(len(surname_counts), len(cluster_counts)) >= k:
            span = (events[right][0] - events[left][0]).days
            if best_span is None or span < best_span:
                best_span = span
            sn_l = events[left][1]
            dc_l = events[left][2]
            surname_counts[sn_l] -= 1
            if surname_counts[sn_l] == 0:
                del surname_counts[sn_l]
            cluster_counts[dc_l] -= 1
            if cluster_counts[dc_l] == 0:
                del cluster_counts[dc_l]
            left += 1
    return best_span if best_span is not None else 999999


def _compute_amount_uniformity(amounts: list[float]) -> float:
    """Fraction of gifts matching the modal dollar tier (within 5% tolerance)."""
    if not amounts:
        return 0.0
    rounded = [round(a, 0) for a in amounts]
    modal = Counter(rounded).most_common(1)[0][0]
    if modal <= 0:
        return 0.0
    matched = sum(1 for a in amounts if abs(a - modal) <= max(1.0, 0.05 * modal))
    return matched / len(amounts)


def _score_two_hop_window(
    *,
    effective_burst_14d: int,
    effective_burst_30d: int,
    min_window_days: int,
    primary_slice: list[tuple[date, str, str, float, bool]],
    min_distinct_surnames: int,
    score_threshold: float,
) -> tuple[float, float, float, float, float, float, float, float, float, bool]:
    """Compute transparent, interpretable 2-hop temporal-window bundling score (ZERO Benford)."""
    amounts = [e[3] for e in primary_slice]
    med_gift = float(median(amounts)) if amounts else 0.0
    cap_ratio = sum(1 for a in amounts if a >= CAP_PROXIMATE_THRESHOLD_USD) / max(1, len(amounts))
    uniformity = _compute_amount_uniformity(amounts)
    conduit_share = sum(1 for e in primary_slice if e[4]) / max(1, len(primary_slice))

    # Align effective_burst directly with primary_slice (14d window if >= min, else 30d window)
    effective_burst = (
        effective_burst_14d if effective_burst_14d >= min_distinct_surnames else effective_burst_30d
    )
    if effective_burst < min_distinct_surnames:
        surname_breadth = 0.0
    else:
        surname_breadth = min(1.0, (effective_burst - 1) / 5.0)

    # Temporal tightness (<= 3d, <= 7d, <= 14d, <= 30d)
    if min_window_days <= 3:
        temporal_tightness = 1.0
    elif min_window_days <= 7:
        temporal_tightness = 0.85
    elif min_window_days <= 14:
        temporal_tightness = 0.65
    elif min_window_days <= 30:
        temporal_tightness = 0.35
    else:
        temporal_tightness = 0.0

    # Dollar-tier score conditioned on statutory cap tiers & conduit baseline
    if cap_ratio >= 0.50 or med_gift >= HIGH_DOLLAR_THRESHOLD_USD:
        dollar_tier = 1.0
    elif med_gift >= MID_DOLLAR_THRESHOLD_USD:
        dollar_tier = 0.80
    elif med_gift >= LOW_MID_THRESHOLD_USD:
        dollar_tier = 0.55 if conduit_share < 0.75 else 0.35
    else:
        dollar_tier = 0.15 if conduit_share >= 0.50 else 0.25

    coord_bonus = (
        0.10 if (uniformity >= 0.60 and med_gift >= LOW_MID_THRESHOLD_USD and min_window_days <= 14) else 0.0
    )

    composite = min(
        1.0,
        0.40 * surname_breadth + 0.30 * temporal_tightness + 0.30 * dollar_tier + coord_bonus,
    )

    temporal_eligible = (
        effective_burst_14d >= min_distinct_surnames
        or (effective_burst_30d >= min_distinct_surnames + 1 and min_window_days <= 30)
    )
    is_flagged = bool(temporal_eligible and composite >= score_threshold)
    return (
        med_gift,
        cap_ratio,
        uniformity,
        conduit_share,
        surname_breadth,
        temporal_tightness,
        dollar_tier,
        coord_bonus,
        composite,
        is_flagged,
    )


def detect_residential_bundling_anomalies(
    con: duckdb.DuckDBPyConnection,
    linked_transactions_table: str,
    *,
    config: EnclaveConfig | None = None,
    min_distinct_surnames: int = DEFAULT_MIN_DISTINCT_SURNAMES,
    score_threshold: float = DEFAULT_SCORE_THRESHOLD,
    spicyentities_catalog_dir: str | Path | None = None,
    spicyentities_catalog: SpicyEntitiesCatalog | None = None,
    output_table: str = "enclave_bundling_anomalies",
    write_artifact: bool = False,
) -> list[BundlingAnomalyRecord]:
    """Score 2-hop temporal bundling anomalies strictly on ``SINGLE_FAMILY_RESIDENTIAL`` non-recurring rows."""
    if min_distinct_surnames < 2:
        raise ValueError("min_distinct_surnames must be >= 2")

    candidate_events = con.execute(
        f"""
        WITH eligible AS (
            SELECT
                address_cluster_key,
                coalesce(zip5, '') AS zip5,
                reporting_committee_id,
                transaction_date,
                norm_last,
                donor_cluster_id,
                amount_usd,
                is_conduit_earmark
            FROM {linked_transactions_table}
            WHERE address_class = '{ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL}'
              AND NOT coalesce(is_dark_default_recurring, FALSE)
              AND address_cluster_key IS NOT NULL
              AND transaction_date IS NOT NULL
              AND norm_last IS NOT NULL AND norm_last != ''
              AND reporting_committee_id IS NOT NULL AND reporting_committee_id != ''
              AND amount_usd > 0
        ),
        cand_pairs AS (
            SELECT
                address_cluster_key,
                reporting_committee_id
            FROM eligible
            GROUP BY 1, 2
            HAVING count(DISTINCT norm_last) >= ?
               AND count(DISTINCT donor_cluster_id) >= ?
        )
        SELECT
            e.address_cluster_key,
            e.zip5,
            e.reporting_committee_id,
            e.transaction_date,
            e.norm_last,
            e.donor_cluster_id,
            e.amount_usd,
            e.is_conduit_earmark
        FROM eligible e
        JOIN cand_pairs cp
          ON e.address_cluster_key = cp.address_cluster_key
         AND e.reporting_committee_id = cp.reporting_committee_id
        ORDER BY e.address_cluster_key, e.reporting_committee_id, e.transaction_date
        """,
        [min_distinct_surnames, min_distinct_surnames],
    ).fetchall()

    grouped: dict[tuple[str, str], list[tuple[date, str, str, float, bool]]] = defaultdict(list)
    pair_zip: dict[tuple[str, str], str] = {}
    cmte_ids: set[str] = set()

    for addr_key, z5, cmte_id, tx_date, sn, dc_id, amt, is_earmark in candidate_events:
        pair = (str(addr_key), str(cmte_id))
        grouped[pair].append((tx_date, str(sn), str(dc_id), float(amt), bool(is_earmark)))
        pair_zip[pair] = str(z5)
        cmte_ids.add(str(cmte_id))

    cmte_orgs = resolve_committees_readonly(
        cmte_ids,
        spicyentities_catalog_dir=spicyentities_catalog_dir,
        spicyentities_catalog=spicyentities_catalog,
    )

    results: list[BundlingAnomalyRecord] = []
    for (addr_key, cmte_id), events in grouped.items():
        events.sort(key=lambda x: x[0])
        total_surnames = len({e[1] for e in events})
        total_clusters = len({e[2] for e in events})
        if total_surnames < min_distinct_surnames or total_clusters < min_distinct_surnames:
            continue

        burst_7d_sn, _burst_7d_cl, _slice_7d = _max_distinct_unlinked_in_window(events, 7)
        burst_14d_sn, burst_14d_cl, slice_14d = _max_distinct_unlinked_in_window(events, 14)
        burst_30d_sn, burst_30d_cl, slice_30d = _max_distinct_unlinked_in_window(events, 30)
        eff_14d = min(burst_14d_sn, burst_14d_cl)
        eff_30d = min(burst_30d_sn, burst_30d_cl)
        min_span = _min_span_covering_k_unlinked(events, min_distinct_surnames)

        # Primary slice strictly aligned with the exact window feeding effective_burst!
        if eff_14d >= min_distinct_surnames:
            primary_slice = slice_14d
        elif eff_30d >= min_distinct_surnames:
            primary_slice = slice_30d
        else:
            primary_slice = slice_30d if slice_30d else events

        (
            med_gift,
            cap_ratio,
            uniformity,
            conduit_share,
            surname_breadth,
            temporal_tightness,
            dollar_tier,
            coord_bonus,
            composite,
            is_flagged,
        ) = _score_two_hop_window(
            effective_burst_14d=eff_14d,
            effective_burst_30d=eff_30d,
            min_window_days=min_span,
            primary_slice=primary_slice,
            min_distinct_surnames=min_distinct_surnames,
            score_threshold=score_threshold,
        )

        org = cmte_orgs.get(cmte_id)
        results.append(
            BundlingAnomalyRecord(
                address_cluster_key=addr_key,
                zip5=pair_zip[(addr_key, cmte_id)],
                reporting_committee_id=cmte_id,
                target_org_id=org.org_id if org else None,
                target_org_canonical_name=org.canonical_name if org else None,
                target_org_kind=org.org_kind if org else None,
                spicyentities_lock_sha256=org.spicyentities_lock_sha256 if org else None,
                distinct_surnames_total=total_surnames,
                distinct_donor_clusters_total=total_clusters,
                burst_surnames_7d=burst_7d_sn,
                burst_surnames_14d=burst_14d_sn,
                burst_surnames_30d=burst_30d_sn,
                burst_donor_clusters_14d=burst_14d_cl,
                min_window_days=min_span,
                burst_window_start=primary_slice[0][0],
                burst_window_end=primary_slice[-1][0],
                burst_transaction_count=len(primary_slice),
                burst_amount_usd=round(sum(e[3] for e in primary_slice), 2),
                median_gift_usd=round(med_gift, 2),
                cap_tier_ratio=round(cap_ratio, 4),
                amount_uniformity_ratio=round(uniformity, 4),
                conduit_share=round(conduit_share, 4),
                surname_breadth_score=round(surname_breadth, 4),
                temporal_tightness_score=round(temporal_tightness, 4),
                dollar_tier_score=round(dollar_tier, 4),
                coordination_bonus=round(coord_bonus, 4),
                bundling_score=round(composite, 4),
                is_flagged=is_flagged,
            )
        )

    results.sort(key=lambda r: (-r.bundling_score, -r.burst_surnames_14d, -r.burst_amount_usd, r.address_cluster_key))

    out_arrow = anomalies_to_arrow(results)
    con.register("_tmp_bundling_anomalies", out_arrow)
    con.execute(f"CREATE OR REPLACE TABLE {output_table} AS SELECT * FROM _tmp_bundling_anomalies")
    con.unregister("_tmp_bundling_anomalies")

    if write_artifact:
        if config is None:
            raise ValueError("EnclaveConfig is required when write_artifact=True")
        write_enclave_parquet(
            out_arrow,
            "electronic_bundling_anomalies.parquet",
            config,
            extra_metadata={"artifact": "electronic_bundling_anomalies"},
        )

    return results


def anomalies_to_arrow(records: list[BundlingAnomalyRecord]) -> pa.Table:
    """Convert anomaly records into a strictly HMAC-keyed PyArrow Table (ZERO raw addresses)."""
    return pa.table(
        {
            "address_cluster_key": pa.array([r.address_cluster_key for r in records], type=pa.string()),
            "zip5": pa.array([r.zip5 for r in records], type=pa.string()),
            "reporting_committee_id": pa.array([r.reporting_committee_id for r in records], type=pa.string()),
            "target_org_id": pa.array([r.target_org_id for r in records], type=pa.string()),
            "target_org_canonical_name": pa.array([r.target_org_canonical_name for r in records], type=pa.string()),
            "target_org_kind": pa.array([r.target_org_kind for r in records], type=pa.string()),
            "spicyentities_lock_sha256": pa.array([r.spicyentities_lock_sha256 for r in records], type=pa.string()),
            "distinct_surnames_total": pa.array([r.distinct_surnames_total for r in records], type=pa.int32()),
            "distinct_donor_clusters_total": pa.array([r.distinct_donor_clusters_total for r in records], type=pa.int32()),
            "burst_surnames_7d": pa.array([r.burst_surnames_7d for r in records], type=pa.int32()),
            "burst_surnames_14d": pa.array([r.burst_surnames_14d for r in records], type=pa.int32()),
            "burst_surnames_30d": pa.array([r.burst_surnames_30d for r in records], type=pa.int32()),
            "burst_donor_clusters_14d": pa.array([r.burst_donor_clusters_14d for r in records], type=pa.int32()),
            "min_window_days": pa.array([r.min_window_days for r in records], type=pa.int32()),
            "burst_window_start": pa.array([r.burst_window_start for r in records], type=pa.date32()),
            "burst_window_end": pa.array([r.burst_window_end for r in records], type=pa.date32()),
            "burst_transaction_count": pa.array([r.burst_transaction_count for r in records], type=pa.int32()),
            "burst_amount_usd": pa.array([r.burst_amount_usd for r in records], type=pa.float64()),
            "median_gift_usd": pa.array([r.median_gift_usd for r in records], type=pa.float64()),
            "cap_tier_ratio": pa.array([r.cap_tier_ratio for r in records], type=pa.float64()),
            "amount_uniformity_ratio": pa.array([r.amount_uniformity_ratio for r in records], type=pa.float64()),
            "conduit_share": pa.array([r.conduit_share for r in records], type=pa.float64()),
            "surname_breadth_score": pa.array([r.surname_breadth_score for r in records], type=pa.float64()),
            "temporal_tightness_score": pa.array([r.temporal_tightness_score for r in records], type=pa.float64()),
            "dollar_tier_score": pa.array([r.dollar_tier_score for r in records], type=pa.float64()),
            "coordination_bonus": pa.array([r.coordination_bonus for r in records], type=pa.float64()),
            "bundling_score": pa.array([r.bundling_score for r in records], type=pa.float64()),
            "is_flagged": pa.array([r.is_flagged for r in records], type=pa.bool_()),
            "audience": pa.array([r.audience for r in records], type=pa.string()),
        }
    )


def summarize_bundling_anomalies(records: list[BundlingAnomalyRecord]) -> dict[str, Any]:
    """Return a strictly privacy-safe, aggregated summary (ZERO raw residential addresses)."""
    flagged = [r for r in records if r.is_flagged]
    resolved_orgs = sum(1 for r in flagged if r.target_org_id is not None)
    return {
        "total_scored_candidates": len(records),
        "total_flagged_anomalies": len(flagged),
        "flagged_with_spicyentities_org": resolved_orgs,
        "flagged_distinct_address_keys": len({r.address_cluster_key for r in flagged}),
        "flagged_distinct_committees": len({r.reporting_committee_id for r in flagged}),
        "top_flagged_masked": [
            {
                "address_cluster_key_prefix": r.address_cluster_key[:22] + "...",
                "reporting_committee_id": r.reporting_committee_id,
                "target_org_id": r.target_org_id,
                "target_org_canonical_name": r.target_org_canonical_name,
                "burst_surnames_14d": r.burst_surnames_14d,
                "burst_donor_clusters_14d": r.burst_donor_clusters_14d,
                "min_window_days": r.min_window_days,
                "burst_amount_usd": r.burst_amount_usd,
                "bundling_score": r.bundling_score,
            }
            for r in flagged[:10]
        ],
    }
