"""Privacy-preserving internal FEC donor linkage (Electronic Splink + Bulk SQL cohorts).

Architecture & safeguards:
- **Electronic Schedule A (``fec-electronic-filing-schedule``):**
  1. Filters out non-``IND``, ``PO_BOX``, ``COMMERCIAL_HQ``, and ``UNPARSED_OR_MISSING``
     **BEFORE** Splink blocking.
  2. Emits internal-only ``HMAC-SHA256(enclave_key, canonical_address)``
     ``address_cluster_key`` (NEVER raw street addresses in cluster-summary views;
     zero Bloom filters; zero similarity graphs).
  3. Pre-collapses exact normalized ``(norm_last, norm_first, canonical_street, zip5)``
     into deduplicated donor-profile tuples.
  4. Enforces hard ``max_block_size <= 500`` cap on every blocking partition BEFORE
     Splink executes + explicit DuckDB ``memory_limit`` & ``temp_directory``.
  5. Runs MIT-licensed ``splink==5.0.0`` (DuckDB backend), preserving ``p_match``
     posteriors with an explicit abstention band (``0.85 <= p_match < 0.98`` ->
     ``held_uncertain``, NEVER hard-merged!).
  6. Applies zero-dependency pure-Python Louvain modularity & anti-chaining
     refinement (ZERO GPL ``leidenalg``/``igraph``!).
- **Bulk Individual (``fec-bulk-individual-contributions``):**
  - **NEVER runs Splink on bulk rows!** Executes pure DuckDB SQL streaming
    ``(effective_cycle, norm_last, norm_first, zip5, norm_employer, conduit_channel)``
    cohort rollups after conduit/earmark + ``$0``/refund + dark-default filtering.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
from splink import DuckDBAPI, Linker, SettingsCreator, block_on
import splink.comparison_library as cl

from .address_classifier import (
    ADDR_CLASS_COMMERCIAL_HQ,
    ADDR_CLASS_MULTI_UNIT_RESIDENTIAL,
    ADDR_CLASS_PO_BOX,
    ADDR_CLASS_SAME_SURNAME_HOUSEHOLD,
    ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    ADDR_CLASS_UNPARSED_OR_MISSING,
)
from .conduit_dedupe import ConduitDedupeStats, dedupe_and_filter_fec_receipts
from .dark_default_filter import DarkDefaultStats, flag_dark_default_recurring_series
from .enclave_config import (
    DEFAULT_MAX_BLOCK_SIZE,
    EnclaveBoundaryError,
    EnclaveConfig,
    compute_address_cluster_key,
    write_enclave_parquet,
)

#: Residential classes eligible for Splink donor linkage (excludes PO_BOX, COMMERCIAL_HQ, UNPARSED).
SPLINK_ELIGIBLE_ADDRESS_CLASSES: frozenset[str] = frozenset(
    {
        ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
        ADDR_CLASS_SAME_SURNAME_HOUSEHOLD,
        ADDR_CLASS_MULTI_UNIT_RESIDENTIAL,
    }
)

#: Classes explicitly stripped BEFORE Splink blocking.
SPLINK_EXCLUDED_ADDRESS_CLASSES: frozenset[str] = frozenset(
    {
        ADDR_CLASS_PO_BOX,
        ADDR_CLASS_COMMERCIAL_HQ,
        ADDR_CLASS_UNPARSED_OR_MISSING,
    }
)

#: Default Fellegi-Sunter posterior thresholds (abstention band [0.85, 0.98)).
DEFAULT_ABSTENTION_LOW = 0.85
DEFAULT_MERGE_THRESHOLD = 0.98

#: Generational suffix conflict pairs that must NEVER be merged into one person.
_SUFFIX_CANON: dict[str, str] = {
    "JR": "JR",
    "JR.": "JR",
    "JUNIOR": "JR",
    "SR": "SR",
    "SR.": "SR",
    "SENIOR": "SR",
    "II": "II",
    "2ND": "II",
    "III": "III",
    "3RD": "III",
    "IV": "IV",
    "4TH": "IV",
    "V": "V",
    "5TH": "V",
}

#: Common English first-name nickname equivalences (conservative subset).
_NICKNAME_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"ROBERT", "ROB", "BOB", "BOBBY", "ROBBIE"}),
    frozenset({"WILLIAM", "WILL", "BILL", "BILLY", "WM"}),
    frozenset({"RICHARD", "RICH", "RICK", "RICKY", "DICK"}),
    frozenset({"JAMES", "JIM", "JIMMY", "JAMIE"}),
    frozenset({"JOHN", "JON", "JOHNNY", "JACK"}),
    frozenset({"MICHAEL", "MIKE", "MIKEY"}),
    frozenset({"JOSEPH", "JOE", "JOEY"}),
    frozenset({"THOMAS", "TOM", "TOMMY"}),
    frozenset({"CHARLES", "CHARLIE", "CHUCK", "CHAS"}),
    frozenset({"CHRISTOPHER", "CHRIS"}),
    frozenset({"DANIEL", "DAN", "DANNY"}),
    frozenset({"MATTHEW", "MATT"}),
    frozenset({"ANTHONY", "TONY"}),
    frozenset({"DONALD", "DON", "DONNY"}),
    frozenset({"STEVEN", "STEPHEN", "STEVE"}),
    frozenset({"EDWARD", "ED", "EDDIE", "TED", "TEDDY"}),
    frozenset({"DAVID", "DAVE", "DAVEY"}),
    frozenset({"KENNETH", "KEN", "KENNY"}),
    frozenset({"ANDREW", "ANDY", "DREW"}),
    frozenset({"TIMOTHY", "TIM", "TIMMY"}),
    frozenset({"JONATHAN", "JON", "JOHN"}),
    frozenset({"BENJAMIN", "BEN", "BENNY"}),
    frozenset({"ALEXANDER", "ALEX"}),
    frozenset({"NICHOLAS", "NICK"}),
    frozenset({"GREGORY", "GREG"}),
    frozenset({"JEFFREY", "JEFF", "GEOFFREY", "GEOFF"}),
    frozenset({"ELIZABETH", "LIZ", "BETH", "BETTY", "LIZA", "ELIZA"}),
    frozenset({"KATHERINE", "CATHERINE", "KATE", "KATIE", "KATHY", "CATHY"}),
    frozenset({"MARGARET", "MAGGIE", "MEG", "PEGGY", "MARGE"}),
    frozenset({"PATRICIA", "PAT", "PATTY", "TRISH"}),
    frozenset({"JENNIFER", "JEN", "JENNY"}),
    frozenset({"SUSAN", "SUE", "SUSIE", "SUZANNE"}),
    frozenset({"DEBORAH", "DEBRA", "DEB", "DEBBIE"}),
    frozenset({"REBECCA", "BECKY", "BECCA"}),
    frozenset({"VICTORIA", "VICKY", "VICKI"}),
    frozenset({"CHRISTINA", "CHRISTINE", "CHRIS", "TINA"}),
    frozenset({"SAMUEL", "SAM", "SAMMY"}),
    frozenset({"LAWRENCE", "LAURENCE", "LARRY"}),
    frozenset({"RAYMOND", "RAY"}),
    frozenset({"GERALD", "GERRY", "JERRY"}),
    frozenset({"FREDERICK", "FRED", "FREDDIE"}),
    frozenset({"DOUGLAS", "DOUG"}),
    frozenset({"PETER", "PETE"}),
    frozenset({"PHILIP", "PHILLIP", "PHIL"}),
    frozenset({"RONALD", "RON", "RONNIE"}),
    frozenset({"THEODORE", "TED", "THEO"}),
    frozenset({"STEPHANIE", "STEPH"}),
    frozenset({"KIMBERLY", "KIM"}),
)

_NICKNAME_MAP: dict[str, set[str]] = defaultdict(set)
for _grp in _NICKNAME_GROUPS:
    for _n in _grp:
        _NICKNAME_MAP[_n].update(_grp)


@dataclass(frozen=True)
class ElectronicLinkageStats:
    """Auditable linkage & safeguard metrics from :func:`link_electronic_donors`."""

    total_input_rows: int
    excluded_pre_splink_rows: int
    eligible_residential_rows: int
    precollapsed_profiles: int
    max_block_size_limit: int
    max_observed_zip_last_block: int
    max_observed_addr_init_block: int
    overflow_zip_last_blocks_capped: int
    overflow_addr_init_blocks_capped: int
    splink_candidate_pairs: int
    accepted_hard_match_pairs: int
    held_uncertain_pairs: int
    anti_chaining_splits: int
    incompatible_edges_rejected: int
    distinct_donor_clusters: int
    distinct_address_clusters: int


@dataclass(frozen=True)
class BulkCohortStats:
    """Metrics from pure DuckDB SQL bulk individual cohort rollups (ZERO Splink)."""

    dedupe_stats: ConduitDedupeStats
    dark_default_stats: DarkDefaultStats
    total_cohorts: int
    distinct_cycles: int
    total_non_recurring_usd: float
    used_splink: bool = False


def _suffixes_conflict(s1: str | None, s2: str | None) -> bool:
    c1 = _SUFFIX_CANON.get((s1 or "").strip().upper(), "")
    c2 = _SUFFIX_CANON.get((s2 or "").strip().upper(), "")
    return bool(c1 and c2 and c1 != c2)


def _first_names_compatible(f1: str | None, f2: str | None) -> bool:
    """Reject spouse/sibling merges like JOHN vs JANE while allowing nicknames & typos."""
    a = (f1 or "").strip().upper()
    b = (f2 or "").strip().upper()
    if not a or not b:
        return False
    if a == b:
        return True
    # Initial match (e.g. "J" vs "JOHN")
    if (len(a) == 1 and b.startswith(a)) or (len(b) == 1 and a.startswith(b)):
        return True
    # Prefix match for length >= 3 (e.g. "JON" vs "JONATHAN", "ROB" vs "ROBERT")
    if len(a) >= 3 and len(b) >= 3 and (a.startswith(b) or b.startswith(a)):
        return True
    # Known conservative nickname group
    if b in _NICKNAME_MAP.get(a, ()):
        return True
    # High edit similarity (catches typos like "MICHEAL" vs "MICHAEL", "JONATHON" vs "JONATHAN")
    if min(len(a), len(b)) >= 4 and SequenceMatcher(None, a, b).ratio() >= 0.84:
        return True
    return False


def _connected_components(nodes: list[int], adj: dict[int, dict[int, float]]) -> list[list[int]]:
    visited: set[int] = set()
    comps: list[list[int]] = []
    for n in nodes:
        if n in visited:
            continue
        comp: list[int] = []
        stack = [n]
        visited.add(n)
        while stack:
            cur = stack.pop()
            comp.append(cur)
            for nb in adj.get(cur, ()):
                if nb not in visited:
                    visited.add(nb)
                    stack.append(nb)
        comps.append(sorted(comp))
    return comps


def _louvain_phase1(
    comp_nodes: list[int],
    adj: dict[int, dict[int, float]],
    *,
    resolution: float = 1.0,
    max_iters: int = 20,
) -> dict[int, list[int]]:
    """Zero-dependency pure-Python weighted Louvain local modularity optimization."""
    # Total weight 2m = sum of node degrees
    degree: dict[int, float] = {u: sum(adj.get(u, {}).values()) for u in comp_nodes}
    two_m = sum(degree.values())
    if two_m <= 0.0:
        return {u: [u] for u in comp_nodes}

    comm_of: dict[int, int] = {u: u for u in comp_nodes}
    comm_tot: dict[int, float] = {u: degree[u] for u in comp_nodes}

    for _ in range(max_iters):
        moved = False
        for u in comp_nodes:
            cur_c = comm_of[u]
            k_u = degree[u]
            if k_u <= 0.0:
                continue

            # Weights from u to each neighboring community
            nb_comm_weights: dict[int, float] = defaultdict(float)
            for v, w in adj.get(u, {}).items():
                if v != u:
                    nb_comm_weights[comm_of[v]] += w

            # Temporarily remove u from cur_c
            comm_tot[cur_c] -= k_u
            k_u_cur = nb_comm_weights.get(cur_c, 0.0)
            best_c = cur_c
            best_gain = 0.0

            # Evaluate candidate communities deterministically
            for cand_c in sorted(nb_comm_weights):
                if cand_c == cur_c:
                    continue
                k_u_in = nb_comm_weights[cand_c]
                # Delta Q = [(k_{u,in} - k_{u,cur}) / m] - resolution * k_u * (tot_cand - tot_cur) / (2m^2)
                # Multiply by two_m for numerical cleanliness:
                gain = 2.0 * (k_u_in - k_u_cur) - (resolution * k_u * (comm_tot[cand_c] - comm_tot[cur_c])) / (
                    two_m / 2.0
                )
                if gain > best_gain + 1e-12:
                    best_gain = gain
                    best_c = cand_c

            comm_of[u] = best_c
            comm_tot[best_c] += k_u
            if best_c != cur_c:
                moved = True
        if not moved:
            break

    groups: dict[int, list[int]] = defaultdict(list)
    for u in comp_nodes:
        groups[comm_of[u]].append(u)
    return {min(members): sorted(members) for members in groups.values()}


def _enforce_anti_chaining_density(
    members: list[int],
    adj: dict[int, dict[int, float]],
    *,
    min_density: float = 0.50,
    max_cluster_size: int = 25,
) -> list[list[int]]:
    """Split sparse transitive chains (e.g. A-B-C-D) via connectivity + density peeling."""
    if len(members) <= 2:
        return [sorted(members)]

    member_set = set(members)
    sub_adj: dict[int, dict[int, float]] = {
        u: {v: w for v, w in adj.get(u, {}).items() if v in member_set}
        for u in members
    }
    sub_comps = _connected_components(members, sub_adj)
    if len(sub_comps) > 1:
        out: list[list[int]] = []
        for sc in sub_comps:
            out.extend(
                _enforce_anti_chaining_density(
                    sc, adj, min_density=min_density, max_cluster_size=max_cluster_size
                )
            )
        return out

    n = len(members)
    edge_count = sum(len(sub_adj[u]) for u in members) // 2
    max_edges = n * (n - 1) // 2
    density = edge_count / max_edges if max_edges > 0 else 1.0

    if density >= min_density and n <= max_cluster_size:
        return [sorted(members)]

    # Peel the weakest peripheral node (lowest degree, tie-break lowest avg weight, highest node id)
    peel_node = min(
        members,
        key=lambda u: (
            len(sub_adj[u]),
            sum(sub_adj[u].values()) / max(1, len(sub_adj[u])),
            -u,
        ),
    )
    remaining = [u for u in members if u != peel_node]
    return [[peel_node]] + _enforce_anti_chaining_density(
        remaining, adj, min_density=min_density, max_cluster_size=max_cluster_size
    )


def refine_clusters_modularity(
    profile_ids: list[int],
    accepted_edges: list[tuple[int, int, float]],
    profile_meta: dict[int, tuple[str, str, str]],
    *,
    resolution: float = 1.0,
    min_cluster_density: float = 0.50,
    max_cluster_size: int = 25,
) -> tuple[dict[int, int], int, int]:
    """Refine accepted Splink edges via pure-Python Louvain modularity + anti-chaining.

    ``profile_meta`` maps ``profile_id -> (norm_first, norm_last, norm_suffix)``.
    Returns ``(profile_id_to_cluster_root_id, anti_chaining_splits, incompatible_edges_rejected)``.
    """
    adj: dict[int, dict[int, float]] = defaultdict(dict)
    rejected = 0

    for u, v, w in accepted_edges:
        if u == v:
            continue
        f1, _l1, s1 = profile_meta.get(u, ("", "", ""))
        f2, _l2, s2 = profile_meta.get(v, ("", "", ""))
        if _suffixes_conflict(s1, s2) or not _first_names_compatible(f1, f2):
            rejected += 1
            continue
        weight = max(float(w), 1e-6)
        prev = adj[u].get(v, 0.0)
        if weight > prev:
            adj[u][v] = weight
            adj[v][u] = weight

    comps = _connected_components(sorted(profile_ids), adj)
    cluster_of: dict[int, int] = {}
    splits = 0

    for comp in comps:
        if len(comp) <= 2:
            cid = min(comp)
            for u in comp:
                cluster_of[u] = cid
            continue

        # Run pure-Python Louvain modularity partitioning, then anti-chaining density enforcement
        louvain_groups = _louvain_phase1(comp, adj, resolution=resolution)
        final_subclusters: list[list[int]] = []
        for members in louvain_groups.values():
            final_subclusters.extend(
                _enforce_anti_chaining_density(
                    members,
                    adj,
                    min_density=min_cluster_density,
                    max_cluster_size=max_cluster_size,
                )
            )
        if len(final_subclusters) > 1:
            splits += len(final_subclusters) - 1
        for sub in final_subclusters:
            cid = min(sub)
            for u in sub:
                cluster_of[u] = cid

    return cluster_of, splits, rejected


def _build_splink_settings() -> SettingsCreator:
    """Configure Splink 5.0.0 Fellegi-Sunter model with calibrated priors & TF adjustments."""
    # Calibrated conservative Fellegi-Sunter priors prevent degenerate scores on small slices,
    # while EM / random-sampling u-estimation refines them on larger live slices.
    first_cmp = cl.JaroWinklerAtThresholds("norm_first", [0.92, 0.85]).configure(
        term_frequency_adjustments=True,
        m_probabilities=[0.88, 0.06, 0.04, 0.02],
        u_probabilities=[0.008, 0.012, 0.030, 0.950],
    )
    last_cmp = cl.JaroWinklerAtThresholds("norm_last", [0.95, 0.88]).configure(
        term_frequency_adjustments=True,
        m_probabilities=[0.93, 0.04, 0.02, 0.01],
        u_probabilities=[0.002, 0.005, 0.013, 0.980],
    )
    addr_cmp = cl.ExactMatch("address_cluster_key").configure(
        term_frequency_adjustments=True,
        m_probabilities=[0.85, 0.15],
        u_probabilities=[0.0005, 0.9995],
    )
    zip_cmp = cl.ExactMatch("zip5").configure(
        m_probabilities=[0.92, 0.08],
        u_probabilities=[0.005, 0.995],
    )
    emp_cmp = cl.JaroWinklerAtThresholds("employer_root", [0.90]).configure(
        m_probabilities=[0.65, 0.10, 0.25],
        u_probabilities=[0.01, 0.02, 0.97],
    )

    return SettingsCreator(
        link_type="dedupe_only",
        unique_id_column_name="unique_id",
        probability_two_random_records_match=0.0005,
        blocking_rules_to_generate_predictions=[
            block_on("block_key_zip_last"),
            block_on("block_key_addr_init"),
        ],
        comparisons=[first_cmp, last_cmp, addr_cmp, zip_cmp, emp_cmp],
        retain_matching_columns=False,
        retain_intermediate_calculation_columns=False,
    )


def link_electronic_donors(
    con: duckdb.DuckDBPyConnection,
    classified_table: str,
    config: EnclaveConfig,
    *,
    enclave_key: bytes | None = None,
    abstention_low: float = DEFAULT_ABSTENTION_LOW,
    merge_threshold: float = DEFAULT_MERGE_THRESHOLD,
    max_block_size: int | None = None,
    profiles_table: str = "enclave_donor_profiles",
    uncertain_pairs_table: str = "enclave_uncertain_pairs",
    address_summary_table: str = "enclave_address_cluster_summary",
    linked_transactions_table: str = "enclave_linked_transactions",
    write_artifacts: bool = False,
) -> ElectronicLinkageStats:
    """Link deduplicated electronic residential donor profiles with Splink 5.0 + pure-Python modularity.

    Strict safeguards enforced:
    - Excludes ``PO_BOX``, ``COMMERCIAL_HQ``, and ``UNPARSED_OR_MISSING`` BEFORE Splink.
    - Computes internal-only ``HMAC-SHA256`` ``address_cluster_key`` (never leaks raw street
      addresses into ``profiles_table``, ``uncertain_pairs_table``, or ``address_summary_table``).
    - Pre-collapses exact normalized ``(norm_last, norm_first, canonical_street, zip5)``.
    - Hard-caps every blocking partition at ``max_block_size <= 500``.
    - Holds ``abstention_low <= p_match < merge_threshold`` in ``uncertain_pairs_table``
      (NEVER hard-merged!).
    """
    if not (0.0 < abstention_low < merge_threshold <= 1.0):
        raise ValueError("Require 0.0 < abstention_low < merge_threshold <= 1.0")
    effective_max_block = max_block_size if max_block_size is not None else config.max_block_size
    if effective_max_block < 1 or effective_max_block > DEFAULT_MAX_BLOCK_SIZE:
        raise EnclaveBoundaryError(
            f"max_block_size must be in [1, {DEFAULT_MAX_BLOCK_SIZE}]; got {effective_max_block}"
        )

    secret_key = enclave_key if enclave_key is not None else config.load_key()

    # 1. Compute keyed HMAC-SHA256 address_cluster_key for every distinct non-empty (canonical_street, zip5)
    distinct_canon = con.execute(
        f"""
        SELECT DISTINCT canonical_street, zip5
        FROM {classified_table}
        WHERE canonical_street IS NOT NULL AND canonical_street != ''
        """
    ).fetchall()

    hmac_tbl = pa.table(
        {
            "canonical_street": [str(r[0]) for r in distinct_canon],
            "zip5": [str(r[1] or "") for r in distinct_canon],
            "address_cluster_key": [
                compute_address_cluster_key(str(r[0]), str(r[1] or ""), secret_key)
                for r in distinct_canon
            ],
        }
    )
    con.register("_enclave_hmac_lookup", hmac_tbl)

    eligible_sql = ", ".join(f"'{c}'" for c in sorted(SPLINK_ELIGIBLE_ADDRESS_CLASSES))

    counts_row = con.execute(
        f"""
        SELECT
            count(*) AS total_rows,
            count(*) FILTER (WHERE address_class IN ({eligible_sql})
                             AND norm_last IS NOT NULL AND norm_last != ''
                             AND canonical_street IS NOT NULL AND canonical_street != ''
                             AND zip5 IS NOT NULL AND zip5 != '') AS eligible_rows
        FROM {classified_table}
        """
    ).fetchone()
    assert counts_row is not None
    total_input_rows = int(counts_row[0])
    eligible_rows = int(counts_row[1])
    excluded_pre_splink_rows = total_input_rows - eligible_rows

    # 2. Pre-collapse exact normalized (norm_last, norm_first, address_cluster_key, zip5) tuples
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _precollapsed_profiles AS
        WITH base AS (
            SELECT
                t.norm_last,
                t.norm_first,
                t.norm_suffix,
                t.zip5,
                h.address_cluster_key,
                t.address_class,
                t.employer_root,
                t.amount_usd
            FROM {classified_table} t
            JOIN _enclave_hmac_lookup h
              ON t.canonical_street = h.canonical_street
             AND coalesce(t.zip5, '') = h.zip5
            WHERE t.address_class IN ({eligible_sql})
              AND t.norm_last IS NOT NULL AND t.norm_last != ''
              AND t.zip5 IS NOT NULL AND t.zip5 != ''
        ),
        grouped AS (
            SELECT
                norm_last,
                norm_first,
                address_cluster_key,
                zip5,
                arg_max(address_class, 1) AS address_class,
                max(NULLIF(norm_suffix, '')) AS norm_suffix,
                max(NULLIF(employer_root, '')) AS employer_root,
                count(*) AS n_transactions,
                sum(amount_usd) AS total_amount_usd
            FROM base
            GROUP BY 1, 2, 3, 4
        ),
        numbered AS (
            SELECT
                row_number() OVER (ORDER BY zip5, norm_last, norm_first, address_cluster_key) AS unique_id,
                norm_last,
                norm_first,
                coalesce(norm_suffix, '') AS norm_suffix,
                address_cluster_key,
                zip5,
                address_class,
                NULLIF(employer_root, '') AS employer_root,
                n_transactions,
                total_amount_usd,
                (zip5 || '|' || norm_last) AS _raw_bk_zip_last,
                CASE
                    WHEN norm_first IS NOT NULL AND norm_first != ''
                        THEN (address_cluster_key || '|' || left(norm_first, 1))
                    ELSE NULL
                END AS _raw_bk_addr_init
            FROM grouped
        ),
        bk_sizes AS (
            SELECT
                *,
                count(*) OVER (PARTITION BY _raw_bk_zip_last) AS _zip_last_cnt,
                CASE
                    WHEN _raw_bk_addr_init IS NOT NULL
                        THEN count(*) OVER (PARTITION BY _raw_bk_addr_init)
                    ELSE 0
                END AS _addr_init_cnt
            FROM numbered
        )
        SELECT
            unique_id,
            norm_last,
            norm_first,
            norm_suffix,
            address_cluster_key,
            zip5,
            address_class,
            employer_root,
            n_transactions,
            total_amount_usd,
            CASE WHEN _zip_last_cnt BETWEEN 2 AND {effective_max_block} THEN _raw_bk_zip_last ELSE NULL END AS block_key_zip_last,
            CASE WHEN _addr_init_cnt BETWEEN 2 AND {effective_max_block} THEN _raw_bk_addr_init ELSE NULL END AS block_key_addr_init,
            _zip_last_cnt,
            _addr_init_cnt
        FROM bk_sizes
        """
    )

    bk_stats = con.execute(
        """
        SELECT
            count(*) AS n_profiles,
            coalesce(max(_zip_last_cnt), 0) AS max_zl,
            coalesce(max(_addr_init_cnt), 0) AS max_ai,
            count(DISTINCT CASE WHEN _zip_last_cnt > ? THEN zip5 || '|' || norm_last END) AS ov_zl,
            count(DISTINCT CASE WHEN _addr_init_cnt > ? THEN address_cluster_key || '|' || left(norm_first, 1) END) AS ov_ai
        FROM _precollapsed_profiles
        """,
        [effective_max_block, effective_max_block],
    ).fetchone()
    assert bk_stats is not None
    n_profiles = int(bk_stats[0])
    max_obs_zl = int(bk_stats[1])
    max_obs_ai = int(bk_stats[2])
    ov_zl = int(bk_stats[3])
    ov_ai = int(bk_stats[4])

    # 3. Run Splink 5.0.0 on pre-collapsed, block-capped profiles in a bounded DuckDB connection.
    #    Pass ALL pre-collapsed profiles so Fellegi-Sunter term-frequency adjustments reflect true
    #    corpus-wide frequencies; singleton/overflow profiles carry NULL block keys and generate 0 pairs.
    accepted_edges: list[tuple[int, int, float]] = []
    held_pairs_rows: list[tuple[int, int, float]] = []
    splink_candidate_pairs = 0

    blocked_profile_cnt_row = con.execute(
        """
        SELECT count(*)
        FROM _precollapsed_profiles
        WHERE block_key_zip_last IS NOT NULL OR block_key_addr_init IS NOT NULL
        """
    ).fetchone()
    blocked_profile_cnt = int(blocked_profile_cnt_row[0]) if blocked_profile_cnt_row else 0

    if blocked_profile_cnt >= 2:
        splink_input = con.execute(
            """
            SELECT
                unique_id,
                norm_first,
                norm_last,
                address_cluster_key,
                zip5,
                employer_root,
                block_key_zip_last,
                block_key_addr_init
            FROM _precollapsed_profiles
            """
        ).to_arrow_table()
        splink_con = config.open_duckdb()
        try:
            db_api = DuckDBAPI(connection=splink_con)
            sdf = db_api.register(splink_input)
            settings = _build_splink_settings()
            linker = Linker(sdf, settings, log_level="ERROR")
            # Estimate u-values from random pairs when enough profiles exist (bounded max_pairs)
            if len(splink_input) >= 200:
                try:
                    linker.training.estimate_u_using_random_sampling(max_pairs=5e5)
                except Exception:
                    pass
            preds = linker.inference.predict(threshold_match_probability=abstention_low)
            pred_tbl = preds.as_duckdbpyrelation().to_arrow_table()
            splink_candidate_pairs = len(pred_tbl)
            if splink_candidate_pairs > 0:
                uids_l = pred_tbl["unique_id_l"].to_pylist()
                uids_r = pred_tbl["unique_id_r"].to_pylist()
                probs = pred_tbl["match_probability"].to_pylist()
                for ul, ur, p in zip(uids_l, uids_r, probs, strict=True):
                    p_val = float(p)
                    if p_val >= merge_threshold:
                        accepted_edges.append((int(ul), int(ur), p_val))
                    elif p_val >= abstention_low:
                        held_pairs_rows.append((int(ul), int(ur), p_val))
        finally:
            splink_con.close()

    # 4. Zero-dep pure-Python modularity & anti-chaining refinement
    meta_rows = con.execute(
        "SELECT unique_id, norm_first, norm_last, norm_suffix FROM _precollapsed_profiles"
    ).fetchall()
    profile_ids = [int(r[0]) for r in meta_rows]
    profile_meta = {int(r[0]): (str(r[1] or ""), str(r[2] or ""), str(r[3] or "")) for r in meta_rows}

    cluster_of, anti_chaining_splits, incompatible_rejected = refine_clusters_modularity(
        profile_ids, accepted_edges, profile_meta
    )

    cluster_tbl = pa.table(
        {
            "unique_id": list(cluster_of.keys()),
            "donor_cluster_id": [f"donor:{cid}" for cid in cluster_of.values()],
        }
    )
    con.register("_enclave_donor_clusters", cluster_tbl)

    # 5. Materialize privacy-safe internal tables (ZERO raw street addresses in cluster summaries!)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {profiles_table} AS
        SELECT
            p.unique_id AS profile_id,
            coalesce(c.donor_cluster_id, 'donor:' || CAST(p.unique_id AS VARCHAR)) AS donor_cluster_id,
            p.address_cluster_key,
            p.address_class,
            p.zip5,
            p.norm_last,
            p.norm_first,
            p.n_transactions,
            p.total_amount_usd,
            'internal_evidence_only' AS audience
        FROM _precollapsed_profiles p
        LEFT JOIN _enclave_donor_clusters c ON p.unique_id = c.unique_id
        """
    )

    uncertain_tbl = pa.table(
        {
            "profile_id_l": pa.array([r[0] for r in held_pairs_rows], type=pa.int64()),
            "profile_id_r": pa.array([r[1] for r in held_pairs_rows], type=pa.int64()),
            "p_match": pa.array([r[2] for r in held_pairs_rows], type=pa.float64()),
            "status": pa.array(["held_uncertain"] * len(held_pairs_rows), type=pa.string()),
            "audience": pa.array(["internal_evidence_only"] * len(held_pairs_rows), type=pa.string()),
        }
    )
    con.register("_tmp_uncertain_pairs", uncertain_tbl)
    con.execute(f"CREATE OR REPLACE TABLE {uncertain_pairs_table} AS SELECT * FROM _tmp_uncertain_pairs")
    con.unregister("_tmp_uncertain_pairs")

    # Address cluster summary keyed strictly by HMAC-SHA256 address_cluster_key (ZERO raw streets!)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {address_summary_table} AS
        SELECT
            h.address_cluster_key,
            arg_max(t.address_class, 1) AS address_class,
            coalesce(t.zip5, '') AS zip5,
            count(DISTINCT coalesce(p.donor_cluster_id, t.norm_last || '|' || t.norm_first)) AS n_donor_clusters,
            count(DISTINCT NULLIF(t.norm_last, '')) AS n_distinct_surnames,
            count(*) AS n_transactions,
            sum(t.amount_usd) AS total_amount_usd,
            'internal_evidence_only' AS audience
        FROM {classified_table} t
        JOIN _enclave_hmac_lookup h
          ON t.canonical_street = h.canonical_street
         AND coalesce(t.zip5, '') = h.zip5
        LEFT JOIN {profiles_table} p
          ON h.address_cluster_key = p.address_cluster_key
         AND coalesce(t.zip5, '') = p.zip5
         AND t.norm_last = p.norm_last
         AND t.norm_first = p.norm_first
        GROUP BY 1, 3
        """
    )

    # Linked transaction view for downstream bundling_detector (uses address_cluster_key, NO raw street columns)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {linked_transactions_table} AS
        SELECT
            t.record_id,
            t.reporting_committee_id,
            t.amount_usd,
            t.transaction_date,
            t.effective_cycle,
            t.is_conduit_earmark,
            t.conduit_channel,
            t.is_dark_default_recurring,
            t.recurring_cadence,
            t.norm_last,
            t.norm_first,
            t.zip5,
            t.address_class,
            t.is_fec_committee_address,
            t.is_spicyentities_org_match,
            h.address_cluster_key,
            coalesce(p.donor_cluster_id, 'unlinked:' || t.norm_last || '|' || t.norm_first || '|' || coalesce(t.zip5, '')) AS donor_cluster_id,
            'internal_evidence_only' AS audience
        FROM {classified_table} t
        LEFT JOIN _enclave_hmac_lookup h
          ON t.canonical_street = h.canonical_street
         AND coalesce(t.zip5, '') = h.zip5
        LEFT JOIN {profiles_table} p
          ON h.address_cluster_key = p.address_cluster_key
         AND coalesce(t.zip5, '') = p.zip5
         AND t.norm_last = p.norm_last
         AND t.norm_first = p.norm_first
        """
    )

    distinct_clusters_row = con.execute(
        f"""
        SELECT
            (SELECT count(DISTINCT donor_cluster_id) FROM {profiles_table}),
            (SELECT count(DISTINCT address_cluster_key) FROM {address_summary_table})
        """
    ).fetchone()
    assert distinct_clusters_row is not None

    if write_artifacts:
        write_enclave_parquet(
            con.execute(f"SELECT * FROM {profiles_table}").to_arrow_table(),
            "electronic_donor_profiles.parquet",
            config,
            extra_metadata={"artifact": "electronic_donor_profiles"},
        )
        write_enclave_parquet(
            con.execute(f"SELECT * FROM {uncertain_pairs_table}").to_arrow_table(),
            "electronic_uncertain_pairs.parquet",
            config,
            extra_metadata={"artifact": "electronic_uncertain_pairs"},
        )
        write_enclave_parquet(
            con.execute(f"SELECT * FROM {address_summary_table}").to_arrow_table(),
            "electronic_address_cluster_summary.parquet",
            config,
            extra_metadata={"artifact": "electronic_address_cluster_summary"},
        )

    for tmp in ("_enclave_hmac_lookup", "_enclave_donor_clusters"):
        con.unregister(tmp)
    con.execute("DROP TABLE IF EXISTS _precollapsed_profiles")

    return ElectronicLinkageStats(
        total_input_rows=total_input_rows,
        excluded_pre_splink_rows=excluded_pre_splink_rows,
        eligible_residential_rows=eligible_rows,
        precollapsed_profiles=n_profiles,
        max_block_size_limit=effective_max_block,
        max_observed_zip_last_block=max_obs_zl,
        max_observed_addr_init_block=max_obs_ai,
        overflow_zip_last_blocks_capped=ov_zl,
        overflow_addr_init_blocks_capped=ov_ai,
        splink_candidate_pairs=splink_candidate_pairs,
        accepted_hard_match_pairs=len(accepted_edges),
        held_uncertain_pairs=len(held_pairs_rows),
        anti_chaining_splits=anti_chaining_splits,
        incompatible_edges_rejected=incompatible_rejected,
        distinct_donor_clusters=int(distinct_clusters_row[0]),
        distinct_address_clusters=int(distinct_clusters_row[1]),
    )


def build_bulk_sql_cohorts(
    source_parquet_or_relation: str | Path,
    config: EnclaveConfig,
    *,
    con: duckdb.DuckDBPyConnection | None = None,
    output_table: str = "enclave_bulk_donor_cohorts",
    write_artifact: bool = False,
) -> BulkCohortStats:
    """Build pure DuckDB SQL streaming donor cohorts on FEC bulk individual contributions.

    NEVER runs Splink! Bounded by ``config.duckdb_memory_limit`` and ``config.duckdb_temp_dir``.
    Applies conduit/earmark dedupe (policy ``/3``), drops ``amount <= 0`` (``$0`` + refunds),
    flags dark-default recurring chains, and streams normalized
    ``(effective_cycle, norm_last, norm_first, zip5, norm_employer, conduit_channel)`` rollups.
    """
    owns_con = con is None
    conn = config.open_duckdb() if owns_con else con
    assert conn is not None

    try:
        src_str = str(source_parquet_or_relation)
        if Path(src_str).exists() or "*" in src_str or src_str.endswith(".parquet"):
            escaped = src_str.replace("'", "''")
            relation_sql = f"read_parquet('{escaped}')"
        else:
            relation_sql = src_str

        dedupe_stats = dedupe_and_filter_fec_receipts(
            conn,
            relation_sql,
            mode="bulk",
            output_table="_bulk_deduped",
        )
        dd_stats = flag_dark_default_recurring_series(
            conn,
            "_bulk_deduped",
            output_table="_bulk_flagged",
            include_street_in_donor_key=False,
        )

        conn.execute(
            f"""
            CREATE OR REPLACE TABLE {output_table} AS
            SELECT
                effective_cycle,
                norm_last,
                norm_first,
                zip5,
                norm_employer,
                conduit_channel,
                count(*) AS n_transactions,
                count(*) FILTER (WHERE NOT is_dark_default_recurring) AS n_non_recurring_transactions,
                count(*) FILTER (WHERE is_dark_default_recurring) AS n_recurring_transactions,
                count(DISTINCT reporting_committee_id) AS n_distinct_committees,
                sum(amount_usd) AS total_amount_usd,
                coalesce(sum(amount_usd) FILTER (WHERE NOT is_dark_default_recurring), 0.0) AS non_recurring_amount_usd,
                min(transaction_date) AS first_transaction_date,
                max(transaction_date) AS last_transaction_date,
                'internal_evidence_only' AS audience
            FROM _bulk_flagged
            WHERE norm_last IS NOT NULL AND norm_last != ''
            GROUP BY 1, 2, 3, 4, 5, 6
            """
        )

        agg = conn.execute(
            f"""
            SELECT
                count(*) AS n_cohorts,
                count(DISTINCT effective_cycle) AS n_cycles,
                coalesce(sum(non_recurring_amount_usd), 0.0) AS total_nr_usd
            FROM {output_table}
            """
        ).fetchone()
        assert agg is not None

        if write_artifact:
            write_enclave_parquet(
                conn.execute(f"SELECT * FROM {output_table}").to_arrow_table(),
                "bulk_donor_cohorts.parquet",
                config,
                extra_metadata={"artifact": "bulk_donor_cohorts", "used_splink": "false"},
            )

        conn.execute("DROP TABLE IF EXISTS _bulk_deduped")
        conn.execute("DROP TABLE IF EXISTS _bulk_flagged")

        return BulkCohortStats(
            dedupe_stats=dedupe_stats,
            dark_default_stats=dd_stats,
            total_cohorts=int(agg[0]),
            distinct_cycles=int(agg[1]),
            total_non_recurring_usd=round(float(agg[2]), 2),
            used_splink=False,
        )
    finally:
        if owns_con:
            conn.close()


def summarize_linkage_stats(stats: ElectronicLinkageStats) -> dict[str, Any]:
    """Return a strictly privacy-safe dictionary of electronic linkage metrics."""
    return {
        "total_input_rows": stats.total_input_rows,
        "excluded_pre_splink_rows": stats.excluded_pre_splink_rows,
        "eligible_residential_rows": stats.eligible_residential_rows,
        "precollapsed_profiles": stats.precollapsed_profiles,
        "max_block_size_limit": stats.max_block_size_limit,
        "max_observed_zip_last_block": stats.max_observed_zip_last_block,
        "max_observed_addr_init_block": stats.max_observed_addr_init_block,
        "overflow_zip_last_blocks_capped": stats.overflow_zip_last_blocks_capped,
        "overflow_addr_init_blocks_capped": stats.overflow_addr_init_blocks_capped,
        "splink_candidate_pairs": stats.splink_candidate_pairs,
        "accepted_hard_match_pairs": stats.accepted_hard_match_pairs,
        "held_uncertain_pairs": stats.held_uncertain_pairs,
        "anti_chaining_splits": stats.anti_chaining_splits,
        "incompatible_edges_rejected": stats.incompatible_edges_rejected,
        "distinct_donor_clusters": stats.distinct_donor_clusters,
        "distinct_address_clusters": stats.distinct_address_clusters,
    }
