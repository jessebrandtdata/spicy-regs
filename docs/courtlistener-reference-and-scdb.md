# CourtListener Reference Pack and Supreme Court Database (SCDB)

Two hand-run local-publication families extend SpicyGov's federal and state courts
slice with structured judge/court reference metadata, AO-10 judicial financial
disclosures, and complete Supreme Court Database (OT1791–OT2025) voting records:

- **`courtlistener-reference`** (19 tables, ~102.3 MiB zstd Parquet, 4,074,916 rows):
  pinned strictly to the **`2026-09-30`** CourtListener S3 bulk export cut so
  every `court_id`, `person_id`, and `cluster_id` aligns with the live
  `2026-09-30` `court_opinions` and `court_opinion_texts` generations.
- **`scdb-supreme-court`** (2 tables, ~4.28 MiB zstd Parquet, 285,739 rows):
  authoritative Penn State Law / Washington University Law Supreme Court
  Database combining **Modern (`SCDB_2026_01`, OT1946–OT2025)** and **Legacy
  (`SCDB_Legacy_07`, OT1791–OT1945)** case-centered and justice-centered CSV
  releases, closing CourtListener's post-2019 NULL gap in SCOTUS `scdb_id` and
  vote splits.

Both families enforce **`policy="hash_only"`** source evidence (raw archives
remain in the local `CentralRawArchiveStore` and are referenced by SHA-256
digest without uploading raw bulk blobs to R2 `source-evidence/blobs/`) and
**receipts-free** generation publication (`etlReceipts: null`), matching
`ss-crgo` and `courtlistener-bankruptcy-dockets`.

## Pinned `2026-09-30` CourtListener Tables and Excluded Stubs

### Included (19 tables)

| Dataset stem (`2026-09-30`) | Table name | Primary key | 2026-09-30 rows |
| --- | --- | --- | ---: |
| `courts` | `court_courts` | `court_id` | 3,361 |
| `courthouses` | `court_courthouses` | `courthouse_id` | 3,361 |
| `people-db-people` | `court_people` | `person_id` | 16,191 |
| `people-db-positions` | `court_people_positions` | `position_id` | 51,291 |
| `people-db-educations` | `court_people_educations` | `education_id` | 12,777 |
| `people-db-schools` | `court_people_schools` | `school_id` | 6,011 |
| `people-db-political-affiliations` | `court_people_political_affiliations` | `political_affiliation_id` | 8,486 |
| `people-db-races` | `court_people_races` | `person_race_id` | 6,542 |
| `search_opinioncluster_panel` | `court_opinion_cluster_panels` | `panel_id` | 835,616 |
| `originating-court-information` | `court_originating_court_information` | `originating_court_info_id` | 1,060,419 |
| `financial-disclosures` | `court_financial_disclosures` | `financial_disclosure_id` | 32,336 |
| `financial-disclosure-investments` *(singular)* | `court_financial_disclosure_investments` | `investment_id` | 1,901,720 |
| `financial-disclosures-agreements` | `court_financial_disclosure_agreements` | `agreement_id` | 10,007 |
| `financial-disclosures-debts` | `court_financial_disclosure_debts` | `debt_id` | 18,775 |
| `financial-disclosures-gifts` | `court_financial_disclosure_gifts` | `gift_id` | 2,025 |
| `financial-disclosures-non-investment-income` | `court_financial_disclosure_non_investment_income` | `non_investment_income_id` | 15,302 |
| `financial-disclosures-positions` | `court_financial_disclosure_positions` | `disclosure_position_id` | 37,050 |
| `financial-disclosures-reimbursements` | `court_financial_disclosure_reimbursements` | `reimbursement_id` | 33,472 |
| `financial-disclosures-spousal-income` | `court_financial_disclosure_spousal_income` | `spousal_income_id` | 20,174 |

### Explicitly excluded micro-stubs (4 files, refused by acquirer and builder)

| Excluded stub (`2026-09-30`) | Compressed size | Decompressed content | Why excluded |
| --- | ---: | --- | --- |
| `search_opinioncluster_non_participating_judges` | 65 B | 31 B header-only, 0 rows | Empty table |
| `people-db-retention-events` | 118 B | 140 B header-only, 0 rows | Empty table |
| `court-appeals-to` | 118 B | 171 B, 8 rows | Static specialized-court mapping (`uscfc`/`cavc`/`cit`/`ccpa`/`ttab`/`ptab`/`bpai` → `cafc`, `mtd` → `com`) |
| `people_db_race` | 83 B | 75 B, 8 rows | Static 8-code enum (`1:w`–`8:o`), documented directly on `court_people_races.race_id` |

## Raw Visual Review Findings

1. **PostgreSQL CSV dialect & multiline text:** All 19 CourtListener CSVs use
   PostgreSQL `COPY ... WITH (FORMAT csv, HEADER true, FORCE_QUOTE *, ESCAPE '\')`
   in UTF-8. Multiline fields (including CRLF in `courts.notes` and newlines in
   AO-10 `addendum_content_raw`, `date_raw`, `organization_name`, and
   `originating-court-information.docket_number`) are preserved verbatim.
2. **Historical & clerical dates:** Outlier dates (such as `date_dob = '1697-09-17'`,
   `date_dod = '0031-01-01'`, `date_start = '0217-08-11'`,
   `date_judgment = '3030-11-30'`) and partial dates paired with
   `date_granularity_*` (`%Y`, `%Y-%m`) remain literal ISO `VARCHAR` strings
   matching `court_opinions` and `court_opinion_clusters`.
3. **Judge bridge to FJC (`court_people.fjc_id -> fjc_judges.jid_raw`):**
   CourtListener populates `fjc_id` with legacy FJC `jid` for pre-2017 Article
   III judges (e.g., Ruth Bader Ginsburg `865`, John Roberts `3001`) and FJC
   `nid` for post-2017 appointees (e.g., Amy Coney Barrett `3979311`). In
   `fjc_judges`, `jid_raw` stores that exact hybrid identifier and is 100%
   unique (4,077 of 4,077). Joining `court_people.fjc_id = fjc_judges.jid_raw`
   resolves **3,710 of 3,711 (99.97%)** non-null keys (the single unjoined ID,
   `9288`, is non-Article-III Magistrate Judge Page Kelley), whereas joining to
   `fjc_judges.nid` matches only 3.53%.
4. **Appointer FK (`court_people_positions.appointer_id`):** Per CourtListener's
   `schema-2026-09-30.sql`, `appointer_id` references `people_db_position.id`
   (`court_people_positions.position_id`), not `people_db_person.id` (152/152 =
   100%).
5. **SCDB encoding & sentinels:** Modern `SCDB_2026_01` is UTF-8 (`35 U.S.C. § 33`)
   and writes `'NA'` in `lawMinor` (1,136 rows); Legacy `SCDB_Legacy_07` is
   Windows-1252 (`cp1252`, raw `0xa7` byte for `§`), writes `'NULL'` in
   `lawMinor` (16,106 rows) and `voteId` (25 rows), and uses `-99` for 25
   historical no-vote rows in `scdb_justice_votes` absent from
   `caseCentered_Citation`. All dates (`M/D/YYYY`) parse cleanly into native
   `DATE` alongside `*_raw` strings.

## Quarterly Alignment and Freshness Cadence

Both families are registered in `scripts/check_rollup_freshness.py`:

- **`courtlistener-reference`:** `months=3, release_lag=1, grace=30` — aligned
  on the exact same quarterly CourtListener bulk-export cadence as
  `court-opinions` and `court-opinion-texts`. Whenever `court-opinions` moves to
  a newer quarterly cut (e.g., `2026-12-31`), refresh `courtlistener-reference`
  from the same cut so `court_opinions.author_id`, `court_opinion_clusters.cluster_id`,
  and `court_courts.court_id` remain synchronized.
- **`scdb-supreme-court`:** `months=12, release_lag=270, grace=90` — refreshed
  annually after the Penn State / WashU SCDB post-Term release (typically
  September following the June end of the Supreme Court Term).

## Staged Local Refresh and Publish Commands

From the primary checkout with `unset SPICYGOV_RAW_ROOT` (so raw archives land in
the shared `CentralRawArchiveStore`) and `unset R2_ALLOW_SHRINK R2_MIN_SIZE_RATIO`:

```sh
export WORK=/path/to/a/fresh/scratch/dir
mkdir -p "$WORK"

# 1. Acquire and build courtlistener-reference (2026-09-30)
uv run --frozen --extra comments-reader python -m spicy_regs.pipelines.courtlistener_reference \
  acquire --dump-date 2026-09-30 \
  --output-dir "$WORK/cl-ref-acquire" \
  --selection-out "$WORK/cl-ref-selection.json"
uv run --frozen --extra comments-reader python -m spicy_regs.pipelines.courtlistener_reference \
  build --dump-date 2026-09-30 \
  --selection "$WORK/cl-ref-selection.json" \
  --output-dir "$WORK/cl-ref-build" \
  > "$WORK/cl-ref-build.json"
CL_REF_EVIDENCE=$(jq -r .evidence "$WORK/cl-ref-build.json")

# 2. Dry-run and publish courtlistener-reference
uv run --frozen --extra comments-reader publish-local-generation \
  --family courtlistener-reference \
  --generation "$WORK/cl-ref-build/generation" \
  --evidence "$CL_REF_EVIDENCE" \
  --dry-run --output "$WORK/cl-ref-dry-run"
uv run --frozen --extra comments-reader publish-local-generation \
  --family courtlistener-reference \
  --generation "$WORK/cl-ref-build/generation" \
  --evidence "$CL_REF_EVIDENCE" \
  --output "$WORK/cl-ref-receipt"

# 3. Acquire and build scdb-supreme-court (SCDB_2026_01 + SCDB_Legacy_07)
uv run --frozen --extra comments-reader python -m spicy_regs.pipelines.scdb \
  acquire \
  --output-dir "$WORK/scdb-acquire" \
  --selection-out "$WORK/scdb-selection.json"
uv run --frozen --extra comments-reader python -m spicy_regs.pipelines.scdb \
  build \
  --selection "$WORK/scdb-selection.json" \
  --output-dir "$WORK/scdb-build" \
  > "$WORK/scdb-build.json"
SCDB_EVIDENCE=$(jq -r .evidence "$WORK/scdb-build.json")

# 4. Dry-run and publish scdb-supreme-court
uv run --frozen --extra comments-reader publish-local-generation \
  --family scdb-supreme-court \
  --generation "$WORK/scdb-build/generation" \
  --evidence "$SCDB_EVIDENCE" \
  --dry-run --output "$WORK/scdb-dry-run"
uv run --frozen --extra comments-reader publish-local-generation \
  --family scdb-supreme-court \
  --generation "$WORK/scdb-build/generation" \
  --evidence "$SCDB_EVIDENCE" \
  --output "$WORK/scdb-receipt"
```

*(For subsequent refreshes after the initial publish, pass `--expect-prior "$PRIOR"`
from `dry-run.json`'s `prior.artifactDigest`.)*

## Post-Publish Join Baselining

In the initial PR (before live R2 publication), `src/spicy_regs/table_joins.py`
declares the 29 new-child joins as `kind="unmeasured"` so `CI/changed-joins`
(`--allow-unpublished-new`) passes cleanly before live upload. Immediately after
publishing both families to live R2:

1. Add the 5 existing-child → new-parent cross-family joins to `src/spicy_regs/table_joins.py`:
   - `court_opinions.author_id -> court_people.person_id` (verified 6,583 / 6,583 = 100.00%, 1,242,050 rows)
   - `court_opinion_clusters.scdb_id -> scdb_cases.case_id` (verified 28,109 / 28,109 = 100.00%)
   - `court_opinion_clusters.court_id -> court_courts.court_id` (verified 2,213 / 2,213 = 100.00%)
   - `court_dockets.court_id -> court_courts.court_id` (verified 101 / 101 = 100.00%)
   - `courtlistener_bankruptcy_dockets.court_id -> court_courts.court_id` (verified 99 / 99 = 100.00%)
2. Baseline all 34 joins against live R2 with `scripts/check_table_joins.py` and
   regenerate `table_joins.json` via `spicy-regs-dict generate`.
