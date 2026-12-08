"""End-to-end internal FEC enclave pipeline & planted synthetic ``KILL-1B`` benchmark.

Runs the full strictly internal pipeline (``conduit_dedupe`` -> ``dark_default_filter``
-> ``address_classifier`` -> ``donor_linker`` [Splink 5.0 + pure-Python modularity]
-> ``bundling_detector`` [2-hop temporal scorer + read-only ``SpicyEntitiesCatalog``])
either standalone or injected directly into a real live ``fec-electronic-filing-schedule``
Parquet slice.

Privacy contract:
- NEVER prints, logs, or serializes any real private person's raw residential street
  address, phone, email, or small-donor identity.
- All emitted summary tables and JSON reports use strictly keyed ``HMAC-SHA256``
  ``address_cluster_key`` values and carry ``audience = "internal_evidence_only"``.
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

#: Upfront KILL-1B precision and commercial-HQ false-positive thresholds.
KILL_1B_MIN_PRECISION = 0.90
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

_SYNTH_DIVERSE_EMPLOYERS: tuple[str, ...] = (
    "SELF", "HOMEMAKER", "NOT EMPLOYED", "RETIRED", "LOCAL BAKERY",
    "CITY LIBRARY", "GREEN VALLEY DENTAL", "OAK CREEK LANDSCAPING",
    "SUNRISE COFFEE ROASTERS", "NORTHSIDE AUTO REPAIR", "MAPLEWOOD CLINIC",
    "HARBOR BOOKSHOP",
)


@dataclass(frozen=True)
class PlantedScenarioGroundTruth:
    """Ground-truth registry for synthetic planted rings and adversarial decoys."""

    positive_ring_keys: dict[str, str]          # address_cluster_key -> scenario_id
    commercial_hq_decoy_keys: dict[str, str]    # address_cluster_key -> scenario_id
    other_decoy_keys: dict[str, str]            # address_cluster_key -> scenario_id
    decoy_category_by_key: dict[str, str]       # address_cluster_key -> category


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
    """Generate ``num_positive_rings`` synthetic straw-donor rings + adversarial negative decoys.

    All addresses, names, and ZIP codes use synthetic ``998xx`` / ``999xx`` test ranges
    so they NEVER collide with or disclose any real individual's residential address.
    """
    rows: list[dict[str, Any]] = []
    pos_keys: dict[str, str] = {}
    comm_keys: dict[str, str] = {}
    other_keys: dict[str, str] = {}
    cat_by_key: dict[str, str] = {}
    rec_seq = 0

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

    # 1. Positive planted straw-donor rings (default 20 rings, 3-8 unlinked surnames, 1-14d windows)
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
            emp = _SYNTH_DIVERSE_EMPLOYERS[(i * 5 + j) % len(_SYNTH_DIVERSE_EMPLOYERS)]
            # Keep employer genuinely distinct across ring members (never >=2 sharing one employer)
            if emp not in ("SELF", "HOMEMAKER", "NOT EMPLOYED", "RETIRED"):
                emp = f"RING{i + 1}M{j + 1} {emp}"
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
            # Half of the rings also split donations to a second aligned committee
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

    # 2. Adversarial Decoy Group A: 10 Commercial HQs / Law Firms / Lobbying Suites
    #    (5 with suite/floor/plaza cues + 5 WITHOUT suite cues, detected via employer concentration!)
    commercial_specs = [
        ("500 W MONROE ST", "STE 2400", "99801", "SYNTHETIC APEX LAW LLP", 7),
        ("1776 K ST NW", "FLOOR 9", "99802", "SYNTHETIC CAPITOL PARTNERS LLP", 6),
        ("ONE MERIDIAN PLAZA", "", "99803", "SYNTHETIC MERIDIAN FINANCIAL CORP", 8),
        ("2100 CORPORATE BLVD", "STE 400", "99804", "SYNTHETIC BIOHEALTH INC", 5),
        ("900 COMMERCE CENTER DR", "", "99805", "SYNTHETIC LOGISTICS GROUP LLC", 6),
        # Pure residential-looking street strings with corporate HQ employer concentration (NO STE/FL/PLAZA!)
        ("420 MARKET ST", "", "99806", "SYNTHETIC TITAN MANUFACTURING CORP", 6),
        ("880 MAIN ST", "", "99807", "SYNTHETIC STERLING LEGAL LLP", 5),
        ("1450 BROADWAY", "", "99808", "SYNTHETIC PACIFIC STUDIOS INC", 7),
        ("310 STATE ST", "", "99809", "SYNTHETIC HEARTLAND INSURANCE CO", 4),
        ("725 ELM ST", "", "99810", "SYNTHETIC VANGUARD ADVISORY LLC", 5),
    ]
    for idx, (s1, s2, z5, emp, n_emp) in enumerate(commercial_specs):
        akey = _addr_key(s1, s2, z5)
        sid = f"decoy_commercial_hq_{idx + 1:02d}"
        comm_keys[akey] = sid
        cat_by_key[akey] = "commercial_hq"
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
        other_keys[akey] = f"decoy_pobox_{idx + 1:02d}"
        cat_by_key[akey] = "po_box"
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

    # 4. Adversarial Decoy Group C: 5 Same-Surname Households (2-4 family members at one house)
    for idx in range(5):
        s1 = f"{300 + idx * 11} PEACHTREE LN"
        z5 = f"9983{idx}"
        akey = _addr_key(s1, "", z5)
        other_keys[akey] = f"decoy_household_{idx + 1:02d}"
        cat_by_key[akey] = "same_surname_household"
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
                employer="RETIRED" if j == 0 else f"UNIQUE FAMILY EMP {idx}_{j}",
                occupation="RETIRED",
                tx_date=base_date + timedelta(days=10),
                amount=3300.0,
            )

    # 5. Adversarial Decoy Group D: 5 Recurring Weekly/Biweekly Dark-Default Micro-Donor Houses
    for idx in range(5):
        s1 = f"{510 + idx * 17} CLOVERFIELD RD"
        z5 = f"9984{idx}"
        akey = _addr_key(s1, "", z5)
        other_keys[akey] = f"decoy_dark_default_{idx + 1:02d}"
        cat_by_key[akey] = "dark_default_recurring"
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
                    employer=f"INDIVIDUAL SHOP {idx}_{j}",
                    occupation="TEACHER",
                    tx_date=base_date + timedelta(days=occ * cadence_days),
                    amount=50.0 if idx % 2 == 0 else 100.0,
                    memo_text="* Earmarked Contribution: ActBlue",
                    conduit_name="ActBlue",
                )

    # 6. Adversarial Decoy Group E: 5 Multi-Unit Apartments & Retirement Communities
    multi_specs = [
        ("600 HARBOR VIEW DR", ["APT 101", "APT 204", "APT 310", "APT 412", "APT 508"], "99851", "UNIQUE EMP"),
        ("820 LAKEFRONT AVE", ["UNIT 1A", "UNIT 2B", "UNIT 3C", "UNIT 4D", "UNIT 5E"], "99852", "UNIQUE EMP"),
        ("950 SUNSET RIDGE RD", ["", "", "", "", "", ""], "99853", "RETIRED"),  # Unlabeled retirement building (6 retired surnames)
        ("1100 MEADOWBROOK SENIOR LIVING", ["", "", "", "", ""], "99854", "RETIRED"),
        ("450 GRAND CONCOURSE", ["#12A", "#14B", "#18C", "#22D", "#25E"], "99855", "UNIQUE EMP"),
    ]
    for idx, (s1, units, z5, emp_mode) in enumerate(multi_specs):
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j, u in enumerate(units):
            akey = _addr_key(s1, u, z5)
            other_keys[akey] = f"decoy_multi_unit_{idx + 1:02d}_{j}"
            cat_by_key[akey] = "multi_unit_residential"
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 6 + j + 3) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2=u,
                zip5=z5,
                employer="RETIRED" if emp_mode == "RETIRED" else f"LOCAL FIRM {idx}_{j}",
                occupation="RETIRED" if emp_mode == "RETIRED" else "MANAGER",
                tx_date=base_date + timedelta(days=15 + (j % 3)),
                amount=1000.0,
            )

    # 7. Adversarial Decoy Group F: 3 Benign Small-Dollar Conduit Roommate Spikes ($25 ActBlue)
    for idx in range(3):
        s1 = f"{710 + idx * 13} COLLEGE AVE"
        z5 = f"9986{idx}"
        akey = _addr_key(s1, "", z5)
        other_keys[akey] = f"decoy_small_conduit_{idx + 1:02d}"
        cat_by_key[akey] = "small_dollar_conduit"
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

    # 8. Adversarial Decoy Group G: 2 Wide Temporal Gap Residential Houses (90-180 days apart)
    for idx in range(2):
        s1 = f"{810 + idx * 19} RIVERVIEW DR"
        z5 = f"9987{idx}"
        akey = _addr_key(s1, "", z5)
        other_keys[akey] = f"decoy_wide_gap_{idx + 1:02d}"
        cat_by_key[akey] = "wide_temporal_gap"
        cmte = _SYNTH_TARGET_COMMITTEES[idx % len(_SYNTH_TARGET_COMMITTEES)]
        for j in range(3):
            _add_row(
                cmte_id=cmte,
                last_name=_SYNTH_SURNAMES[(idx * 4 + j + 25) % len(_SYNTH_SURNAMES)],
                first_name=_SYNTH_FIRSTS[(idx + j) % len(_SYNTH_FIRSTS)],
                street1=s1,
                street2="",
                zip5=z5,
                employer=f"TENANT WORKPLACE {idx}_{j}",
                occupation="ENGINEER",
                tx_date=base_date + timedelta(days=j * 95),
                amount=1500.0,
            )

    schema = pa.schema(
        [
            ("record_id", pa.string()),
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
        commercial_hq_decoy_keys=comm_keys,
        other_decoy_keys=other_keys,
        decoy_category_by_key=cat_by_key,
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

        # Stage 1: Conduit/earmark dedupe + IND + amount > 0 + effective_cycle
        dedupe_stats = dedupe_and_filter_fec_receipts(
            con,
            source_rel,
            mode="electronic",
            output_table="_bench_deduped",
        )

        # Stage 2: Dark-default recurring filter
        dd_stats = flag_dark_default_recurring_series(
            con,
            "_bench_deduped",
            output_table="_bench_flagged",
            include_street_in_donor_key=True,
        )

        # Stage 3: Address parsing (usaddress) & 6-way classification
        addr_stats = classify_electronic_addresses(
            con,
            "_bench_flagged",
            output_table="_bench_classified",
            fec_committee_addresses_parquet=fec_committee_addresses_parquet,
            spicyentities_catalog_dir=spicyentities_catalog_dir,
            spicyentities_catalog=spicyentities_catalog,
        )

        # Stage 4: Pre-collapsed Splink 5.0 + max_block_size cap + pure-Python modularity + HMAC-SHA256
        link_stats = link_electronic_donors(
            con,
            "_bench_classified",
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

        # Check how many synthetic commercial-HQ decoys were classified as COMMERCIAL_HQ
        comm_keys_list = sorted(gt.commercial_hq_decoy_keys.keys())
        comm_tbl = pa.table({"address_cluster_key": comm_keys_list})
        con.register("_gt_comm_keys", comm_tbl)
        comm_classified_row = con.execute(
            f"""
            SELECT count(DISTINCT s.address_cluster_key)
            FROM enclave_address_cluster_summary s
            JOIN _gt_comm_keys g ON s.address_cluster_key = g.address_cluster_key
            WHERE s.address_class = '{ADDR_CLASS_COMMERCIAL_HQ}'
            """
        ).fetchone()
        comm_classified_count = int(comm_classified_row[0]) if comm_classified_row else 0
        con.unregister("_gt_comm_keys")

        # Evaluate detection accuracy at the address-cluster level
        flagged_keys = {r.address_cluster_key for r in anomalies if r.is_flagged}
        pos_key_set = set(gt.positive_ring_keys.keys())
        comm_key_set = set(gt.commercial_hq_decoy_keys.keys())
        all_decoy_key_set = comm_key_set | set(gt.other_decoy_keys.keys())

        tp = len(flagged_keys & pos_key_set)
        fp_decoys = flagged_keys & all_decoy_key_set
        fp_comm = flagged_keys & comm_key_set
        live_unplanted_flagged = flagged_keys - pos_key_set - all_decoy_key_set

        flagged_decoy_cats: dict[str, int] = {}
        for k in fp_decoys:
            cat = gt.decoy_category_by_key.get(k, "unknown")
            flagged_decoy_cats[cat] = flagged_decoy_cats.get(cat, 0) + 1

        planted_prec = tp / (tp + len(fp_decoys)) if (tp + len(fp_decoys)) > 0 else 0.0
        planted_rec = tp / len(pos_key_set) if pos_key_set else 0.0
        planted_f1 = (
            (2.0 * planted_prec * planted_rec) / (planted_prec + planted_rec)
            if (planted_prec + planted_rec) > 0
            else 0.0
        )
        all_flagged_denom = tp + len(fp_decoys) + len(live_unplanted_flagged)
        conservative_prec = tp / all_flagged_denom if all_flagged_denom > 0 else 0.0

        # Commercial-HQ FP rate: flagged commercial HQs / total commercial HQ address clusters
        # (including both planted commercial-HQ decoys AND real live commercial HQs!)
        real_comm_clusters = addr_stats.address_counts_by_class.get(ADDR_CLASS_COMMERCIAL_HQ, 0)
        comm_denom = max(len(comm_key_set), real_comm_clusters)
        # Also evaluate strict planted commercial-HQ decoy FP rate and take the worst (higher) of the two!
        decoy_comm_fp_rate = len(fp_comm) / len(comm_key_set) if comm_key_set else 0.0
        overall_comm_fp_rate = max(decoy_comm_fp_rate, len(fp_comm) / max(1, comm_denom))

        kill_1b_passed = bool(
            planted_prec >= KILL_1B_MIN_PRECISION
            and overall_comm_fp_rate <= KILL_1B_MAX_COMMERCIAL_HQ_FP_RATE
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
            planted_decoys_total=len(all_decoy_key_set),
            planted_decoys_flagged=len(fp_decoys),
            commercial_hq_decoys_total=len(comm_key_set),
            commercial_hq_decoys_flagged=len(fp_comm),
            commercial_hq_decoys_classified_as_commercial=comm_classified_count,
            live_unplanted_flagged_addresses=len(live_unplanted_flagged),
            planted_precision=round(planted_prec, 4),
            planted_recall=round(planted_rec, 4),
            planted_f1=round(planted_f1, 4),
            conservative_all_slice_precision=round(conservative_prec, 4),
            commercial_hq_fp_rate=round(overall_comm_fp_rate, 4),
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
            "min_precision_required": KILL_1B_MIN_PRECISION,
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
        "dedupe_stats": asdict(result.dedupe_stats),
        "dark_default_stats": asdict(result.dark_default_stats),
        "address_classification": summarize_address_classes(result.address_stats),
        "electronic_linkage": summarize_linkage_stats(result.linkage_stats),
        "bundling_summary": result.bundling_summary,
        "runtime_seconds": result.runtime_seconds,
        "peak_rss_mb": result.peak_rss_mb,
    }
