"""End-to-end internal FEC enclave pipeline & planted synthetic ``KILL-1B`` benchmark.

Runs the full strictly internal pipeline in canonical order:
``conduit_dedupe`` -> ``address_classifier`` -> ``dark_default_filter`` (using
``canonical_street`` so street spelling variants collapse!) -> ``donor_linker``
(Splink 5.0 + pure-Python modularity/all-pairs refinement) -> ``bundling_detector``
(2-hop temporal scorer + read-only ``SpicyEntitiesCatalog``).

Enforces explicit Stage-3 decoy-routing integrity assertions so every adversarial
decoy group is verified to land in its intended address class and exercise its
intended downstream defense (``dark_default_filter`` / ``bundling_detector``)
rather than being accidentally masked upstream.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path
import resource
import sys
import time
from typing import Any

import pyarrow as pa

from spicy_regs.spicyentities_client import SpicyEntitiesCatalog

from .address_classifier import (
    ADDR_CLASS_COMMERCIAL_HQ,
    ADDR_CLASS_MULTI_UNIT_RESIDENTIAL,
    ADDR_CLASS_PO_BOX,
    ADDR_CLASS_SAME_SURNAME_HOUSEHOLD,
    ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    AddressClassificationStats,
    classify_electronic_addresses,
    parse_and_canonicalize_address,
    summarize_address_classes,
)
from .bundling_detector import (
    BundlingAnomalyRecord,
    DEFAULT_MIN_DISTINCT_SURNAMES,
    DEFAULT_SCORE_THRESHOLD,
    detect_residential_bundling_anomalies,
    summarize_bundling_anomalies,
)
from .conduit_dedupe import ConduitDedupeStats, dedupe_and_filter_fec_receipts
from .dark_default_filter import DarkDefaultStats, flag_dark_default_recurring_series
from .donor_linker import (
    ElectronicLinkageStats,
    link_electronic_donors,
    summarize_linkage_stats,
)
from .enclave_config import (
    EnclaveConfig,
    compute_address_cluster_key,
    write_enclave_json,
)

#: Upfront KILL-1B precision, recall, and commercial-HQ false-positive thresholds.
KILL_1B_MIN_PRECISION = 0.90
KILL_1B_MIN_RECALL = 0.90
KILL_1B_MAX_COMMERCIAL_HQ_FP_RATE = 0.05

#: Real public FEC committee IDs (non-conduit candidate/PAC committees) for synthetic rings.
_SYNTH_TARGET_COMMITTEES: tuple[str, ...] = (
    "C00703975",
    "C00580100",
    "C00431445",
    "C00694455",
    "C00508416",
    "C00495861",
    "C00632133",
    "C00541292",
    "C00431171",
    "C00575795",
)

_SYNTH_SURNAMES: tuple[str, ...] = (
    "ALDERMAN", "BRADSHAW", "CALDWELL", "DELGADO", "ERICKSON", "FITZGERALD",
    "GALLAGHER", "HARRINGTON", "INGRAM", "JENSEN", "KOWALSKI", "LINDQUIST",
    "MCALLISTER", "NAVARRO", "OCHOA", "PENDLETON", "QUINTANA", "REYNOLDS",
    "SULLIVAN", "THORNTON", "UNDERWOOD", "VASQUEZ", "WHITAKER", "ZAMORA",
    "AINSWORTH", "BEAUMONT", "CARLISLE", "DAVENPORT", "ELLSWORTH", "FAIRCHILD",
    "GREENWOOD", "HAWTHORNE", "IVY", "JARVIS", "KINGSLEY", "LANGSTON",
    "MONTGOMERY", "NORWOOD", "OSBORNE", "PRESCOTT",
)

_SYNTH_FIRSTS: tuple[str, ...] = (
    "ALICE", "BRIAN", "CAROL", "DAVID", "ELENA", "FRANK", "GRACE", "HENRY",
    "IRENE", "JACOB", "KAREN", "LIAM", "MARIA", "NATHAN", "OLIVIA", "PAUL",
    "QUINN", "RACHEL", "SAMUEL", "TESSA", "VICTOR", "WENDY", "XAVIER", "YARA",
)

#: Expected Stage-3 address class for every adversarial decoy category.
EXPECTED_DECOY_STAGE3_CLASS: dict[str, str] = {
    "commercial_hq": ADDR_CLASS_COMMERCIAL_HQ,
    "po_box": ADDR_CLASS_PO_BOX,
    "same_surname_household": ADDR_CLASS_SAME_SURNAME_HOUSEHOLD,
    "multi_unit_residential": ADDR_CLASS_MULTI_UNIT_RESIDENTIAL,
    "dark_default_recurring": ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    "small_dollar_conduit": ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
    "wide_temporal_gap": ADDR_CLASS_SINGLE_FAMILY_RESIDENTIAL,
}


@dataclass(frozen=True)
class PlantedScenarioGroundTruth:
    """Per-scenario (building-level) ground-truth registry for planted rings and decoys."""

    positive_ring_keys: dict[str, str]              # address_cluster_key -> scenario_id
    decoy_scenario_keys: dict[str, tuple[str, ...]] # scenario_id -> tuple of address_cluster_keys
    decoy_category_by_scenario: dict[str, str]      # scenario_id -> decoy category
    scenario_by_decoy_key: dict[str, str]           # address_cluster_key -> scenario_id


@dataclass(frozen=True)
class PlantedBenchmarkResult:
    """Auditable results & ``KILL-1B`` gate verdict for the planted synthetic benchmark."""

    live_slice_included: bool
    dedupe_stats: ConduitDedupeStats
    dark_default_stats: DarkDefaultStats
    address_stats: AddressClassificationStats
    linkage_stats: ElectronicLinkageStats
    planted_rings_total: int
    planted_rings_detected: int
    planted_decoys_total: int
    planted_decoys_flagged: int
    commercial_hq_decoys_total: int
    commercial_hq_decoys_flagged: int
    commercial_hq_decoys_classified_as_commercial: int
    live_unplanted_flagged_addresses: int
    planted_precision: float
    planted_recall: float
    planted_f1: float
    conservative_all_slice_precision: float
    commercial_hq_fp_rate: float
    decoy_stage_integrity: dict[str, dict[str, Any]]
    stage_integrity_passed: bool
    kill_1b_passed: bool
    runtime_seconds: float
    peak_rss_mb: float
    bundling_summary: dict[str, Any]
    flagged_decoy_categories: dict[str, int]


def _get_peak_rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return round(usage / (1024.0 * 1024.0), 2)
    return round(usage / 1024.0, 2)


def generate_planted_synthetic_benchmark_rows(
    enclave_key: bytes,
    *,
    num_positive_rings: int = 20,
    base_date: date = date(2026, 3, 1),
) -> tuple[pa.Table, PlantedScenarioGroundTruth]:
    """Generate ``num_positive_rings`` synthetic straw-donor rings + 35 building-level decoys.

    All synthetic addresses use ``998xx``/``999xx`` test ZIP codes so they NEVER collide
    with real people. Every decoy scenario carries distinct employers and realistic
    residential/commercial street cues so each group reaches its intended defense layer.
    """
    rows: list[dict[str, Any]] = []
    pos_keys: dict[str, str] = {}
    decoy_scenario_keys: dict[str, list[str]] = {}
    decoy_cat_by_scenario: dict[str, str] = {}
    scenario_by_decoy_key: dict[str, str] = {}
    rec_seq = 0

    def _register_decoy(scenario_id: str, category: str, akey: str) -> None:
        decoy_cat_by_scenario[scenario_id] = category
        decoy_scenario_keys.setdefault(scenario_id, [])
        if akey not in decoy_scenario_keys[scenario_id]:
            decoy_scenario_keys[scenario_id].append(akey)
        scenario_by_decoy_key[akey] = scenario_id

    def _add_row(
        *,
        cmte_id: str,
        last_name: str,
        first_name: str,
        street1: str,
        street2: str,
        zip5: str,
        employer: str,
        occupation: str,
        tx_date: date,
        amount: float,
        memo_text: str = "",
        conduit_name: str = "",
        memo_indicator: str = "",
    ) -> None:
        nonlocal rec_seq
        rec_seq += 1
        rows.append(
            {
                "record_id": f"synth-enclave-{rec_seq:06d}",
                "collection_id": "synth-benchmark-0001",
                "filing_header_record_id": "synth-header-0001",
                "source_representation_role": "snapshot",
                "correction_operation": "none",
                "reporting_committee_id": cmte_id,
                "entity_type": "IND",
                "contributor_type": None,
                "amount": float(amount),
                "transaction_date": tx_date,
                "source_cycle": None,
                "transaction_type": None,
                "transaction_code": "15",
                "memo_indicator": memo_indicator,
                "memo_text": memo_text,
                "conduit_name": conduit_name,
                "other_native_id": "",
                "form_type": "SA11AI",
                "transaction_id": f"SYNTH-TX-{rec_seq:06d}",
                "contributor_name": None,
                "contributor_last_name": last_name,
                "contributor_first_name": first_name,
                "contributor_middle_name": "",
                "contributor_suffix": "",
                "contributor_street1": street1,
                "contributor_street2": street2,
                "contributor_city": "SYNTHVILLE",
                "contributor_state": "VA",
                "contributor_zip": zip5,
                "employer": employer,
                "occupation": occupation,
            }
        )

    def _addr_key(s1: str, s2: str, z5: str) -> str:
        parsed = parse_and_canonicalize_address(s1, s2)
        return compute_address_cluster_key(parsed.canonical_street, z5, enclave_key)

    # 1. Positive planted straw-donor rings (20 rings, 3-8 unlinked surnames, 1-14d windows)
    street_names = [
        "SYCAMORE LN", "BIRCHWOOD DR", "MAPLE CREST RD", "ALDER GROVE CT",
        "CEDAR RIDGE WAY", "HAWTHORNE TER", "WILLOW BROOK LN", "PINEHURST DR",
        "CHESTNUT HILL RD", "LAUREL OAK CT", "JUNIPER PATH", "MAGNOLIA BLUFF DR",
        "SPRUCE HOLLOW LN", "DOGWOOD TRAIL", "REDWOOD CREST CT", "CYPRESS BEND RD",
        "ASPEN MEADOW DR", "HEMLOCK RIDGE LN", "POPLAR CREEK RD", "WALNUT GROVE CT",
    ]
    ring_sizes = [3, 4, 5, 6, 7, 8, 3, 4, 5, 6, 4, 5, 3, 7, 8, 4, 5, 6, 3, 5]
    ring_windows = [1, 3, 5, 2, 7, 4, 6, 10, 8, 12, 3, 14, 2, 5, 9, 4, 11, 6, 7, 3]
    ring_amounts = [
        3300.0, 2900.0, 2500.0, 3300.0, 2000.0, 2900.0, 1500.0, 2800.0, 3300.0, 1000.0,
        2900.0, 2500.0, 2000.0, 3300.0, 1500.0, 2900.0, 1000.0, 3300.0, 2500.0, 2900.0,
    ]
    ring_trades = ("BAKERY", "BOOKSHOP", "FLORIST", "TAILOR", "CAFE", "DELI", "PHARMACY", "HARDWARE")

    for i in range(num_positive_rings):
        n_donors = ring_sizes[i % len(ring_sizes)]
        span_days = ring_windows[i % len(ring_windows)]
        base_amt = ring_amounts[i % len(ring_amounts)]
        s1 = f"{101 + i * 14} {street_names[i % len(street_names)]}"
        z5 = f"999{i % 10:02d}"
        cmte1 = _SYNTH_TARGET_COMMITTEES[i % len(_SYNTH_TARGET_COMMITTEES)]
        cmte2 = _SYNTH_TARGET_COMMITTEES[(i + 3) % len(_SYNTH_TARGET_COMMITTEES)]
        start_d = base_date + timedelta(days=i * 3)
        akey = _addr_key(s1, "", z5)
        pos_keys[akey] = f"straw_ring_{i + 1:02d}"

        for j in range(n_donors):
            sn = _SYNTH_SURNAMES[(i * 7 + j) % len(_SYNTH_SURNAMES)]
            fn = _SYNTH_FIRSTS[(i * 3 + j) % len(_SYNTH_FIRSTS)]
            if j == 0:
                emp = "HOMEMAKER"
            elif j == 1 and n_donors >= 4:
                emp = "SELF"
            else:
                emp = f"RING{i + 1}M{j + 1} {ring_trades[(i + j) % len(ring_trades)]}"
            day_offset = int(round((j / max(1, n_donors - 1)) * span_days))
            amt = base_amt if (i % 4 != 3) else base_amt - (j % 3) * 150.0
            _add_row(
                cmte_id=cmte1,
                last_name=sn,
                first_name=fn,
                street1=s1,
                street2="",
                zip5=z5,
                employer=emp,
                occupation="STAFF",
                tx_date=start_d + timedelta(days=day_offset),
                amount=amt,
            )
            if i % 5 == 0 and j < 3:
                _add_row(
                    cmte_id=cmte2,
                    last_name=sn,
                    first_name=fn,
                    street1=s1,
                    street2="",
                    zip5=z5,
                    employer=emp,
                    occupation="STAFF",
                    tx_date=start_d + timedelta(days=day_offset + 1),
                    amount=1000.0,
                )

    # 2. Adversarial Decoy Group A: 10 Commercial HQs / Law Firms (5 suite cues + 5 plain-street HQ concentration)
    commercial_specs = [
        ("500 W MONROE ST", "STE 2400", "99801", "SYNTHETIC APEX LAW LLP", 7),
        ("1776 K ST NW", "FLOOR 9", "99802", "SYNTHETIC CAPITOL PARTNERS LLP", 6),
        ("ONE MERIDIAN PLAZA", "", "99803", "SYNTHETIC MERIDIAN FINANCIAL CORP", 8),
        ("2100 CORPORATE BLVD", "STE 400", "99804", "SYNTHETIC BIOHEALTH INC", 5),
        ("900 COMMERCE CENTER DR", "", "99805", "SYNTHETIC LOGISTICS GROUP LLC", 6),
        # Plain-street offices detected purely via employer concentration (no STE/FL/PLAZA!)
        ("420 MARKET ST", "", "99806", "SYNTHETIC TITAN MANUFACTURING CORP", 6),
        ("880 MAIN ST", "", "99807", "SYNTHETIC STERLING LEGAL LLP", 5),
        ("1450 BROADWAY", "", "99808", "SYNTHETIC PACIFIC STUDIOS INC", 7),
        ("310 STATE ST", "", "99809", "SYNTHETIC HEARTLAND INSURANCE CO", 4),
        ("725 ELM ST", "", "99810", "SYNTHETIC VANGUARD ADVISORY LLC", 5),
    ]
    for idx, (s1, s2, z5, emp, n_emp) in enumerate(commercial_specs):
        akey = _addr_key(s1, s2, z5)
        sid = f"decoy_commercial_hq_{idx + 1:02d}"
        _register_decoy(sid, "commercial_hq", akey)
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j in range(n_emp):
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 5 + j + 2) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2=s2,
                zip5=z5,
                employer=emp if j % 2 == 0 else f"{emp} USA",
                occupation="ATTORNEY" if "LAW" in emp or "LEGAL" in emp else "EXECUTIVE",
                tx_date=base_date + timedelta(days=idx * 2 + (j % 3)),
                amount=3300.0,
            )

    # 3. Adversarial Decoy Group B: 5 PO Boxes / PMB / Drawer
    pobox_specs = [
        ("PO BOX 88101", "", "99821"),
        ("P.O. BOX 44902", "", "99822"),
        ("PMB 309 1200 FIRST ST", "", "99823"),
        ("DRAWER 771", "", "99824"),
        ("LOCKBOX 5510", "", "99825"),
    ]
    for idx, (s1, s2, z5) in enumerate(pobox_specs):
        akey = _addr_key(s1, s2, z5)
        _register_decoy(f"decoy_pobox_{idx + 1:02d}", "po_box", akey)
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j in range(5):
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 4 + j + 10) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2=s2,
                zip5=z5,
                employer="SELF",
                occupation="OWNER",
                tx_date=base_date + timedelta(days=5 + (j % 2)),
                amount=2900.0,
            )

    # 4. Adversarial Decoy Group C: 5 Same-Surname Households (3-4 family members at one house)
    for idx in range(5):
        s1 = f"{300 + idx * 11} PEACHTREE LN"
        z5 = f"9983{idx}"
        akey = _addr_key(s1, "", z5)
        _register_decoy(f"decoy_household_{idx + 1:02d}", "same_surname_household", akey)
        fam_surname = _SYNTH_SURNAMES[(idx + 30) % len(_SYNTH_SURNAMES)]
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j in range(3 + (idx % 2)):
            _add_row(
                cmte_id=cmte,
                last_name=fam_surname,
                first_name=_SYNTH_FIRSTS[(idx * 4 + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2="",
                zip5=z5,
                employer="RETIRED" if j == 0 else f"HH{idx}MEMBER{j} BAKERY",
                occupation="RETIRED" if j == 0 else "STAFF",
                tx_date=base_date + timedelta(days=10),
                amount=3300.0,
            )

    # 5. Adversarial Decoy Group D: 5 Recurring Weekly/Biweekly Dark-Default Single-Family Houses
    #    (MUST classify SINGLE_FAMILY_RESIDENTIAL and be suppressed specifically by dark_default_filter!)
    for idx in range(5):
        s1 = f"{510 + idx * 17} CLOVERFIELD RD"
        z5 = f"9984{idx}"
        akey = _addr_key(s1, "", z5)
        _register_decoy(f"decoy_dark_default_{idx + 1:02d}", "dark_default_recurring", akey)
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        cadence_days = 7 if idx < 3 else 14
        for j in range(4):
            sn = _SYNTH_SURNAMES[(idx * 5 + j + 15) % len(_SYNTH_SURNAMES)]
            fn = _SYNTH_FIRSTS[(idx * 2 + j) % len(_SYNTH_FIRSTS)]
            for occ in range(4):
                _add_row(
                    cmte_id=cmte,
                    last_name=sn,
                    first_name=fn,
                    street1=s1,
                    street2="",
                    zip5=z5,
                    employer=f"DDHOUSE{idx}PERSON{j} CAFE",
                    occupation="TEACHER",
                    tx_date=base_date + timedelta(days=occ * cadence_days),
                    amount=50.0 if idx % 2 == 0 else 100.0,
                    memo_text="* Earmarked Contribution: ActBlue",
                    conduit_name="ActBlue",
                )

    # 6. Adversarial Decoy Group E: 5 Multi-Unit Apartments & Retirement Communities (counted per building!)
    multi_specs = [
        ("600 HARBOR VIEW DR", ["APT 101", "APT 204", "APT 310", "APT 412", "APT 508"], "99851", "WORK"),
        ("820 LAKEFRONT AVE", ["UNIT 1A", "UNIT 2B", "UNIT 3C", "UNIT 4D", "UNIT 5E"], "99852", "WORK"),
        ("950 SUNSET RIDGE RD", [""] * 10, "99853", "RETIRED"),  # Unlabeled 10-surname retirement building
        ("1100 MEADOWBROOK SENIOR LIVING", [""] * 5, "99854", "RETIRED"),  # Labeled senior living
        ("450 GRAND CONCOURSE", ["#12A", "#14B", "#18C", "#22D", "#25E"], "99855", "WORK"),
    ]
    for idx, (s1, units, z5, emp_mode) in enumerate(multi_specs):
        sid = f"decoy_multi_unit_{idx + 1:02d}"
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j, u in enumerate(units):
            akey = _addr_key(s1, u, z5)
            _register_decoy(sid, "multi_unit_residential", akey)
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 6 + j + 3) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2=u,
                zip5=z5,
                employer="RETIRED" if emp_mode == "RETIRED" else f"APTBLDG{idx}RES{j} SHOP",
                occupation="RETIRED" if emp_mode == "RETIRED" else "MANAGER",
                tx_date=base_date + timedelta(days=15 + (j % 3)),
                amount=1000.0,
            )

    # 7. Adversarial Decoy Group F: 3 Benign Small-Dollar Conduit Roommate Spikes ($25 ActBlue)
    #    (Uses "COLLEGE AVE" — MUST classify SINGLE_FAMILY_RESIDENTIAL and be suppressed by bundling_detector!)
    for idx in range(3):
        s1 = f"{710 + idx * 13} COLLEGE AVE"
        z5 = f"9986{idx}"
        akey = _addr_key(s1, "", z5)
        _register_decoy(f"decoy_small_conduit_{idx + 1:02d}", "small_dollar_conduit", akey)
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j in range(3):
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 4 + j + 20) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2="",
                zip5=z5,
                employer="STUDENT",
                occupation="STUDENT",
                tx_date=base_date + timedelta(days=20),
                amount=25.0,
                memo_text="* Earmarked Contribution: ActBlue",
                conduit_name="ActBlue",
            )

    # 8. Adversarial Decoy Group G: 2 Wide Temporal Gap Residential Houses (95 days apart)
    #    (MUST classify SINGLE_FAMILY_RESIDENTIAL and be suppressed by bundling_detector's temporal window!)
    for idx in range(2):
        s1 = f"{810 + idx * 19} RIVERVIEW DR"
        z5 = f"9987{idx}"
        akey = _addr_key(s1, "", z5)
        _register_decoy(f"decoy_wide_gap_{idx + 1:02d}", "wide_temporal_gap", akey)
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j in range(3):
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 4 + j + 25) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2="",
                zip5=z5,
                employer=f"WIDEGAP{idx}RES{j} BAKERY",
                occupation="ENGINEER",
                tx_date=base_date + timedelta(days=j * 95),
                amount=1500.0,
            )

    schema = pa.schema(
        [
            ("record_id", pa.string()),
            ("collection_id", pa.string()),
            ("filing_header_record_id", pa.string()),
            ("source_representation_role", pa.string()),
            ("correction_operation", pa.string()),
            ("reporting_committee_id", pa.string()),
            ("entity_type", pa.string()),
            ("contributor_type", pa.string()),
            ("amount", pa.float64()),
            ("transaction_date", pa.date32()),
            ("source_cycle", pa.int32()),
            ("transaction_type", pa.string()),
            ("transaction_code", pa.string()),
            ("memo_indicator", pa.string()),
            ("memo_text", pa.string()),
            ("conduit_name", pa.string()),
            ("other_native_id", pa.string()),
            ("form_type", pa.string()),
            ("transaction_id", pa.string()),
            ("contributor_name", pa.string()),
            ("contributor_last_name", pa.string()),
            ("contributor_first_name", pa.string()),
            ("contributor_middle_name", pa.string()),
            ("contributor_suffix", pa.string()),
            ("contributor_street1", pa.string()),
            ("contributor_street2", pa.string()),
            ("contributor_city", pa.string()),
            ("contributor_state", pa.string()),
            ("contributor_zip", pa.string()),
            ("employer", pa.string()),
            ("occupation", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    gt = PlantedScenarioGroundTruth(
        positive_ring_keys=pos_keys,
        decoy_scenario_keys={sid: tuple(keys) for sid, keys in decoy_scenario_keys.items()},
        decoy_category_by_scenario=decoy_cat_by_scenario,
        scenario_by_decoy_key=scenario_by_decoy_key,
    )
    return table, gt


def run_planted_synthetic_benchmark(
    config: EnclaveConfig,
    *,
    live_electronic_parquet_glob: str | Path | None = None,
    fec_committee_addresses_parquet: str | Path | None = None,
    spicyentities_catalog_dir: str | Path | None = None,
    spicyentities_catalog: SpicyEntitiesCatalog | None = None,
    num_positive_rings: int = 20,
    min_distinct_surnames: int = DEFAULT_MIN_DISTINCT_SURNAMES,
    score_threshold: float = DEFAULT_SCORE_THRESHOLD,
    write_artifacts: bool = False,
) -> tuple[PlantedBenchmarkResult, list[BundlingAnomalyRecord]]:
    """Run the full internal FEC enclave pipeline + planted synthetic ``KILL-1B`` benchmark."""
    t0 = time.perf_counter()
    secret_key = config.load_key()
    synth_table, gt = generate_planted_synthetic_benchmark_rows(
        secret_key, num_positive_rings=num_positive_rings
    )

    con = config.open_duckdb()
    try:
        con.register("_planted_synth_rows", synth_table)
        synth_cols = synth_table.column_names

        if live_electronic_parquet_glob is not None:
            glob_str = str(live_electronic_parquet_glob).replace("'", "''")
            live_cols = {
                str(r[0])
                for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{glob_str}')").fetchall()
            }
            proj = []
            for c in synth_cols:
                if c in live_cols:
                    if c == "amount":
                        proj.append("CAST(amount AS DOUBLE) AS amount")
                    else:
                        proj.append(f'"{c}"')
                else:
                    proj.append(f'NULL AS "{c}"')
            proj_sql = ", ".join(proj)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW _benchmark_input AS
                SELECT {proj_sql} FROM read_parquet('{glob_str}')
                UNION ALL
                SELECT {', '.join(f'"{c}"' for c in synth_cols)} FROM _planted_synth_rows
                """
            )
            source_rel = "_benchmark_input"
            live_included = True
        else:
            source_rel = "_planted_synth_rows"
            live_included = False

        # Stage 1: Conduit/earmark dedupe + snapshot + SA11AI/SA11A1 + amended-filing dedupe + IND + amount > 0
        dedupe_stats = dedupe_and_filter_fec_receipts(
            con,
            source_rel,
            mode="electronic",
            output_table="_bench_deduped",
        )

        # Stage 2: Address parsing (usaddress) & 6-way classification BEFORE dark-default filter so canonical_street collapses!
        addr_stats = classify_electronic_addresses(
            con,
            "_bench_deduped",
            output_table="_bench_classified",
            fec_committee_addresses_parquet=fec_committee_addresses_parquet,
            spicyentities_catalog_dir=spicyentities_catalog_dir,
            spicyentities_catalog=spicyentities_catalog,
        )

        # Stage 3: Dark-default recurring filter using canonical_street
        dd_stats = flag_dark_default_recurring_series(
            con,
            "_bench_classified",
            output_table="_bench_flagged",
            include_street_in_donor_key=True,
        )

        # Stage 4: Pre-collapsed Splink 5.0 + max_block_size cap + pure-Python modularity + HMAC-SHA256
        link_stats = link_electronic_donors(
            con,
            "_bench_flagged",
            config,
            enclave_key=secret_key,
            write_artifacts=write_artifacts,
        )

        # Stage 5: 2-hop temporal-window bundling detector + read-only SpicyEntitiesCatalog join
        anomalies = detect_residential_bundling_anomalies(
            con,
            "enclave_linked_transactions",
            config=config,
            min_distinct_surnames=min_distinct_surnames,
            score_threshold=score_threshold,
            spicyentities_catalog_dir=spicyentities_catalog_dir,
            spicyentities_catalog=spicyentities_catalog,
            write_artifact=write_artifacts,
        )

        # Verify Stage-3 address-class integrity for EVERY decoy scenario (building-level!)
        all_decoy_keys_list = sorted(gt.scenario_by_decoy_key.keys())
        decoy_tbl = pa.table({"address_cluster_key": all_decoy_keys_list})
        con.register("_gt_decoy_keys", decoy_tbl)
        key_class_map = dict(
            con.execute(
                """
                SELECT s.address_cluster_key, s.address_class
                FROM enclave_address_cluster_summary s
                JOIN _gt_decoy_keys g ON s.address_cluster_key = g.address_cluster_key
                """
            ).fetchall()
        )
        con.unregister("_gt_decoy_keys")

        stage_integrity: dict[str, dict[str, Any]] = {}
        stage_integrity_passed = True
        for cat, expected_cls in EXPECTED_DECOY_STAGE3_CLASS.items():
            sids = [sid for sid, c in gt.decoy_category_by_scenario.items() if c == cat]
            matched = 0
            actual_dist: dict[str, int] = {}
            for sid in sids:
                keys = gt.decoy_scenario_keys[sid]
                classes = {str(key_class_map.get(k, "MISSING")) for k in keys}
                if classes == {expected_cls}:
                    matched += 1
                for cl_name in classes:
                    actual_dist[cl_name] = actual_dist.get(cl_name, 0) + 1
            if matched != len(sids):
                stage_integrity_passed = False
            stage_integrity[cat] = {
                "expected_class": expected_cls,
                "scenarios_total": len(sids),
                "scenarios_in_expected_class": matched,
                "observed_classes": actual_dist,
            }

        # Evaluate detection accuracy at the scenario (building) level
        flagged_keys = {r.address_cluster_key for r in anomalies if r.is_flagged}
        pos_key_set = set(gt.positive_ring_keys.keys())
        all_decoy_key_set = set(gt.scenario_by_decoy_key.keys())

        tp = len(flagged_keys & pos_key_set)
        flagged_decoy_scenarios: set[str] = {
            gt.scenario_by_decoy_key[k] for k in (flagged_keys & all_decoy_key_set)
        }
        flagged_comm_scenarios = {
            sid for sid in flagged_decoy_scenarios if gt.decoy_category_by_scenario[sid] == "commercial_hq"
        }
        comm_scenarios_total = sum(1 for c in gt.decoy_category_by_scenario.values() if c == "commercial_hq")
        comm_classified_count = int(stage_integrity["commercial_hq"]["scenarios_in_expected_class"])
        live_unplanted_flagged = flagged_keys - pos_key_set - all_decoy_key_set

        flagged_decoy_cats: dict[str, int] = {}
        for sid in flagged_decoy_scenarios:
            cat = gt.decoy_category_by_scenario[sid]
            flagged_decoy_cats[cat] = flagged_decoy_cats.get(cat, 0) + 1

        planted_prec = tp / (tp + len(flagged_decoy_scenarios)) if (tp + len(flagged_decoy_scenarios)) > 0 else 0.0
        planted_rec = tp / len(pos_key_set) if pos_key_set else 0.0
        planted_f1 = (
            (2.0 * planted_prec * planted_rec) / (planted_prec + planted_rec)
            if (planted_prec + planted_rec) > 0
            else 0.0
        )
        all_flagged_denom = tp + len(flagged_decoy_scenarios) + len(live_unplanted_flagged)
        conservative_prec = tp / all_flagged_denom if all_flagged_denom > 0 else 0.0

        decoy_comm_fp_rate = len(flagged_comm_scenarios) / max(1, comm_scenarios_total)
        overall_comm_fp_rate = decoy_comm_fp_rate

        kill_1b_passed = bool(
            planted_prec >= KILL_1B_MIN_PRECISION
            and planted_rec >= KILL_1B_MIN_RECALL
            and overall_comm_fp_rate <= KILL_1B_MAX_COMMERCIAL_HQ_FP_RATE
            and stage_integrity_passed
        )

        elapsed = round(time.perf_counter() - t0, 3)
        peak_mb = _get_peak_rss_mb()

        result = PlantedBenchmarkResult(
            live_slice_included=live_included,
            dedupe_stats=dedupe_stats,
            dark_default_stats=dd_stats,
            address_stats=addr_stats,
            linkage_stats=link_stats,
            planted_rings_total=len(pos_key_set),
            planted_rings_detected=tp,
            planted_decoys_total=len(gt.decoy_scenario_keys),
            planted_decoys_flagged=len(flagged_decoy_scenarios),
            commercial_hq_decoys_total=comm_scenarios_total,
            commercial_hq_decoys_flagged=len(flagged_comm_scenarios),
            commercial_hq_decoys_classified_as_commercial=comm_classified_count,
            live_unplanted_flagged_addresses=len(live_unplanted_flagged),
            planted_precision=round(planted_prec, 4),
            planted_recall=round(planted_rec, 4),
            planted_f1=round(planted_f1, 4),
            conservative_all_slice_precision=round(conservative_prec, 4),
            commercial_hq_fp_rate=round(overall_comm_fp_rate, 4),
            decoy_stage_integrity=stage_integrity,
            stage_integrity_passed=stage_integrity_passed,
            kill_1b_passed=kill_1b_passed,
            runtime_seconds=elapsed,
            peak_rss_mb=peak_mb,
            bundling_summary=summarize_bundling_anomalies(anomalies),
            flagged_decoy_categories=flagged_decoy_cats,
        )

        if write_artifacts:
            write_enclave_json(
                benchmark_result_to_dict(result),
                "planted_benchmark_report.json",
                config,
            )

        return result, anomalies
    finally:
        con.close()


def benchmark_result_to_dict(result: PlantedBenchmarkResult) -> dict[str, Any]:
    """Serialize a strictly privacy-safe, masked benchmark summary dictionary."""
    return {
        "live_slice_included": result.live_slice_included,
        "kill_1b_gate": {
            "passed": result.kill_1b_passed,
            "stage_integrity_passed": result.stage_integrity_passed,
            "min_precision_required": KILL_1B_MIN_PRECISION,
            "min_recall_required": KILL_1B_MIN_RECALL,
            "max_commercial_hq_fp_rate_allowed": KILL_1B_MAX_COMMERCIAL_HQ_FP_RATE,
            "planted_precision": result.planted_precision,
            "planted_recall": result.planted_recall,
            "planted_f1": result.planted_f1,
            "conservative_all_slice_precision": result.conservative_all_slice_precision,
            "commercial_hq_fp_rate": result.commercial_hq_fp_rate,
        },
        "planted_counts": {
            "rings_total": result.planted_rings_total,
            "rings_detected": result.planted_rings_detected,
            "decoys_total": result.planted_decoys_total,
            "decoys_flagged": result.planted_decoys_flagged,
            "commercial_hq_decoys_total": result.commercial_hq_decoys_total,
            "commercial_hq_decoys_classified_as_commercial": result.commercial_hq_decoys_classified_as_commercial,
            "commercial_hq_decoys_flagged": result.commercial_hq_decoys_flagged,
            "live_unplanted_flagged_addresses": result.live_unplanted_flagged_addresses,
            "flagged_decoy_categories": dict(result.flagged_decoy_categories),
        },
        "decoy_stage_integrity": result.decoy_stage_integrity,
        "dedupe_stats": asdict(result.dedupe_stats),
        "dark_default_stats": asdict(result.dark_default_stats),
        "address_classification": summarize_address_classes(result.address_stats),
        "electronic_linkage": summarize_linkage_stats(result.linkage_stats),
        "bundling_summary": result.bundling_summary,
        "runtime_seconds": result.runtime_seconds,
        "peak_rss_mb": result.peak_rss_mb,
    }
