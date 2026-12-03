# Statute compilations (GovInfo COMPS) and PLAW bulk acquisition

`statute_compilations` and `statute_compilation_sections` publish the House
Office of the Legislative Counsel's compiled non-positive-law federal statutes
from GovInfo's keyless `bulkdata/COMPS/COMPS.zip` archive. Together with the
keyless `bulkdata/PLAW/{113..119}/{public,private}/PLAW-{congress}-{kind}.zip`
archives used by `laws`, they give researchers both enacted slip-law text and
up-to-date amended Act text without spending `api.data.gov` quota.

## Tables and grain

- **`statute_compilations`** (single-file ZSTD Parquet): one row per compiled
  Act (`compilation_id = COMPS-{file_id}`), preserving native `<meta>`
  citations, popular `<containsShortTitle>` entries, literal currency
  statements, normalized Public Law join keys (`enacted_law_number`,
  `enacted_law_id`, `current_through_law_number`, `current_through_law_id`),
  `<preface>` text (including stub U.S. Code pointers), and `<main>` remainder
  text outside `<section>` subtrees.
- **`statute_compilation_sections`** (single-file ZSTD Parquet): one row per
  native section occurrence inside `<main>` — covering both standard USLM
  `<section>` (`section_namespace='uslm'`) and legacy House Legislative Counsel
  DTD `<comps-dtd:section>` (`section_namespace='comps-dtd'`), with exact
  XPath `native_path`, `parent_seq`, container `hierarchy`, `is_quoted`, and
  pipe-delimited text rendering for CALS and XHTML tables.

Every XML member is identity-validated against its declared
`COMPS-{fileId}.xml` file name through
`spicy_docs.sources.govinfo.uslm.validate_statute_compilation_xml` before
extraction. Compilations are a curated corpus of non-positive-law Acts
maintained by House Legislative Counsel, not a complete index of all enacted
public laws or positive-law U.S. Code titles.

## Bulk-archive evidence and cadence

- **Evidence policy (`policy='hash_only'`):** `COMPS.zip` exceeds the 50 MiB
  R2 source-evidence blob cap. `spicy_regs.pipelines.statute_compilations`
  records the captured archive's exact `sha256`, `byte_size`, `source_url`, and
  `policy_decision_id='ss-b5li-govinfo-comps-hash-only'` in the evidence
  journal without duplicating the archive bytes into R2 `source-evidence/blobs/`.
  Each compilation row also records its uncompressed member's `member_sha256`,
  `member_bytes`, and `archive_sha256`.
- **Receipts-free:** The `statute-compilations` family emits zero
  `etl_receipts` files.
- **No-op unchanged skips:** `StatuteCompilationsRollup` exits cleanly as
  `Unchanged` (zero R2 writes, zero new generations) only when BOTH the live
  generation's `producer.implementationId` matches the running
  `implementation_id()` AND the prior evidence journal's `capture` event matches
  `stage='govinfo-comps-zip'`, `sha256`, `parser_version` (which hashes
  `READER_VERSION`, `spicy_docs/sources/govinfo/uslm.py`,
  `build_statute_compilations.py`, and `pipelines/statute_compilations.py`),
  `evidence_policy='hash_only'`, `policy_decision_id`, and `publisher_id`. Any
  code, parser, or schema change on an unchanged `COMPS.zip` rebuilds fresh
  Parquet directly from the downloaded ZIP without carrying forward stale R2
  tables.
- **Hosted workflow & freshness cadence:**
  `.github/workflows/rollup-statute-compilations.yml` starts dispatch-only
  (`workflow_dispatch`, default `skip_upload=true`) until a hosted rehearsal
  passes, matching the repo's schedule-after-rehearsal invariant
  (`tests/test_source_refresh_rollups.py`). Once rehearsed, enable its weekly
  Sunday schedule (`cron: '17 4 * * 0'`) in the workflow and register it in
  `SCHEDULED`. Freshness cadence is registered in
  `scripts/check_rollup_freshness.py` under `statute-compilations` (`months=3`,
  `release_lag=1`, `grace=60`). Because unchanged runs do not move
  `publishedAt`, the 60-day post-quarter grace absorbs normal adjournment and
  new-Congress lulls; if House Legislative Counsel publishes zero compilation
  amendments across an unusually quiet Congress transition beyond that window,
  `check_rollup_freshness.py` will flag `publishedAt` age even while the rollup
  itself exits green — confirm the latest workflow run and `COMPS.zip`
  `Last-Modified` header before treating it as a pipeline failure.

## PLAW bulk ZIP acquisition (`laws` 113th–119th)

`spicy_regs.transforms.build_laws` acquires one keyless
`https://www.govinfo.gov/bulkdata/PLAW/{congress}/{kind}/PLAW-{congress}-{kind}.zip`
bulk archive per `(congress, kind)` for `congress >= 113` via
`spicy_docs.sources.govinfo.uslm_acquisition.UslmAcquirer.acquire_public_law_archive`,
rather than fetching individual USLM XML files under the per-run cap:

- Every PLAW bulk ZIP is under 10 MiB and stays well below the 50 MiB evidence
  blob limit.
- Only one Congress's ZIP archive is held open at a time during a multi-Congress
  run.
- Newly enacted laws absent from the latest bulk ZIP (or Congresses whose bulk
  ZIP is temporarily unavailable) fall back to per-law USLM XML fetches bounded
  by `MAX_USLM_PER_RUN`.
- Pre-113th Congresses (`congress < 113`) skip bulk ZIP and per-law USLM
  fetches because GovInfo does not publish PLAW USLM for 104th–112th Congresses
  (HTTP 404).
- Downstream `congress_bills.statutes_at_large_cite` is filled from `laws` by
  `fill_statutes_at_large_cite` during the bill-family rollup.

## Refresh, post-cutover baseline, and example queries

```sh
# 1. Local dry-run (no R2 writes)
uv run run-rollup-statute-compilations --skip-upload

# 2. Hosted rehearsal (dispatch-only until rehearsal passes; skip_upload defaults to true)
gh workflow run rollup-statute-compilations.yml -f skip_upload=true

# 3. Hosted publish cutover (after merge + green rehearsal)
gh workflow run rollup-statute-compilations.yml -f skip_upload=false
gh workflow run rollup-laws.yml -f congresses=113-119 -f skip_upload=false
gh workflow run rollup-bill-family.yml -f skip_upload=false

# 4. Mandatory post-cutover join baseline recording (run BEFORE Monday 08:37 UTC check-table-joins.yml)
uv run python scripts/check_table_joins.py \
  --record "statute_compilation_sections.compilation_id -> statute_compilations.compilation_id" \
  --record "statute_compilations.congress -> congress_sessions.congress" \
  --record "statute_compilations.enacted_law_number -> table3_historical_records.act_key" \
  --record "statute_compilations.current_through_law_number -> table3_historical_records.act_key" \
  --record "statute_compilations.enacted_law_id -> laws.law_id" \
  --record "statute_compilations.current_through_law_id -> laws.law_id" \
  --receipt docs/evidence/statute-compilations-joins.json
uv run spicy-regs-dict generate
```

> **Post-cutover note:** The 6 `statute_compilations` joins are initially
> declared as `unmeasured` so CI passes before first live R2 publication. Once
> `statute-compilations` and 113th–119th `laws` are live on R2, run step 4
> before the Monday 08:37 UTC `check-table-joins.yml` run so all 6 joins are
> recorded in `join_measurements.json` and reflected in the generated data
> dictionary artifacts. Then enable the weekly schedule in
> `.github/workflows/rollup-statute-compilations.yml` and add
> `"statute-compilations"` to `SCHEDULED` in
> `tests/test_source_refresh_rollups.py`.

```sql
-- Look up a compiled Act by popular short title and join its latest amending law
SELECT c.compilation_id,
       c.title,
       c.enacted_law_id,
       c.current_through_law_id,
       c.current_through_date,
       c.section_count,
       l.statutes_at_large_cite AS amending_stat_cite
FROM statute_compilations c
LEFT JOIN laws l ON c.current_through_law_id = l.law_id
WHERE list_contains(c.contains_short_titles, 'Social Security Act')
   OR c.title ILIKE '%Social Security Act%';
```

## Raw Visual Review (2026-12-03)

Performed directly against live keyless GovInfo bulk archives downloaded on
2026-12-03 (`User-Agent: spicy-docs-uslm/1.0`, zero live R2 writes) and
compared byte-for-byte against local dry-run Parquet outputs.

### Verified source archives

| Archive | Size (bytes) | SHA-256 | Notes |
| --- | ---: | --- | --- |
| `PLAW-113-public.zip` | 5,689,746 | `ea1773820b82544aa9d0f614a7f8d303106797e668cd6be3d3c86126efaf18ff` | `113/private` returns HTTP 404 |
| `PLAW-114-public.zip` | 6,748,741 | `8f02bf1a0a8e778d13b9269b2a7e7f75abc54b38682756c82cab241dbe8b8920` | `114/private` returns HTTP 404 |
| `PLAW-115-public.zip` | 8,419,862 | `9b2762dd4546e431bcb403b5eb362b2eeaa3a3d3e442ce462c95d0c678f9d99e` | |
| `PLAW-115-private.zip` | 2,056 | `3b2f8c1cd844878601ca46f7dea18463aefdf89ed935af602e2049879ee093fe` | 1 private law |
| `PLAW-116-public.zip` | 9,017,116 | `a9b3b088fe45c35735d16619e63689e444affe3b62925bddf94a44920cb6dd4d` | `116/private` returns HTTP 404 |
| `PLAW-117-public.zip` | 9,490,590 | `ee2a00537597d34e3d99fdecc7994cb0fb03e84706964170e25878df138ff6d7` | |
| `PLAW-117-private.zip` | 8,292 | `ca1e174935ff8b1fabe65c2b5e5a656dc71e3fe58f261fb070e14ae9a86b7051` | 3 private laws |
| `PLAW-118-public.zip` | 5,016,235 | `4048f66ae160167f5b8ec45f62af484b9c907b06765fcde43431468945aeed1e` | `118/private` returns HTTP 404 |
| `PLAW-119-public.zip` | 3,432,770 | `65fc324026aaa83aa07db7b3f0fa267ac4db73c1f7d353c9b3445e12b23ce808` | |
| `PLAW-119-private.zip` | 4,219 | `7b61b7835f872cef2f29afb6019e9e89ddde17d03090824ab4b2b01f5f094c40` | 2 private laws |
| `COMPS.zip` | 85,284,331 | `a4c0203a55d84c18c8b1e3d6ba6f43fded6ddcb8dd4c3fcc831361a9c719ff58` | `Last-Modified: Fri, 27 Nov 2026 16:28:10 GMT` (`policy='hash_only'`) |

`PLAW-112-public.zip` was probed and confirmed HTTP 404.

### PLAW 113th–119th visual check and findings

Dry-run across Congresses 113–119 completed in 56.77 s using 10 PLAW bulk ZIP
requests (0 per-law fetches), emitting 2,202 `laws` rows (2,172 `captured`, 30
`captured_partial`, 0 unavailable, 0 refused; 1 Parquet file, 3.01 MiB) and
53,965 `law_sections` rows (100% parsed; 1 Parquet file, 23.60 MiB). Applying
`fill_statutes_at_large_cite` to a local copy of live `congress_bills.parquet`
(422,510 rows) raised 113th–119th populated citations from 146 to 2,172.

Sampled raw XML members verified side-by-side against Parquet rows (`source_sha256` matched on all 7 sampled laws):

- `PLAW-113publ1.xml` (5,013 B) → `113-public-1` (`113-hr-41`), `127 Stat. 3`, `approved_date=2013-01-06`, 1 section (`SECTION 1.` National Flood Insurance borrowing authority).
- `PLAW-113publ127.xml` (6,157 B) → `113-public-127` (`113-hr-2388`), `captured_partial` (`statutes_citation_not_stated`): raw `<meta>` contains an empty `<citableAs/>` element; body parsed cleanly (1 section).
- `PLAW-114publ101.xml` (8,633 B) → `114-public-101` (`114-hr-2270`), `captured_partial` (`statutes_citation_not_stated`): empty `<citableAs/>`; 3 sections parsed cleanly (Billy Frank Jr. Tell Your Story Act).
- `PLAW-115publ262.xml` → `115-public-262`, `captured_partial` (`statutes_citation_not_stated`): raw `<citableAs>` contains publisher missing-space typo `"132 Stat.3670"` (the other 23 `captured_partial` public laws and all 6 private laws carry an empty or omitted Statutes at Large `<citableAs>`). Kept literal in `citable_as_json` rather than silently rewriting publisher XML.
- `PLAW-115pvtl1.xml` (4,645 B) → `115-private-1` (`115-hr-4641`), `captured_partial`, 1 section (Medal of Honor waiver for John L. Canley).
- `PLAW-116publ136.xml` (2,391,025 B) → `116-public-136` (`116-hr-748`), `134 Stat. 281`, `approved_date=2020-03-27`, 304 sections (CARES Act).
- `PLAW-119publ1.xml` (23,349 B) → `119-public-1` (`119-s-5`), `139 Stat. 3`, `approved_date=2025-01-29`, 3 sections (Laken Riley Act).
- `PLAW-119publ149.xml` (11,173 B) → `119-public-149` (`119-hr-8552`), `140 Stat. 1127`, `approved_date=2026-11-23`, 3 sections (Veterans' Compensation Cost-of-Living Adjustment Act of 2026).

### COMPS visual check, parser fixes, and findings

Full dry-run over all 2,730 XML members in `COMPS.zip` (604.8 MiB uncompressed)
completed in 32.26 s (48.13 s including full rollup + `policy='hash_only'`
admission), producing 2 single-file Parquet tables (`statute_compilations.parquet`:
2,730 rows, 3.76 MiB; `statute_compilation_sections.parquet`: 87,863 rows,
57.63 MiB — 79,849 `uslm` and 8,014 `comps-dtd`, zero `unknown_element` issues,
zero `source-evidence/blobs/` files, zero `etl_receipts` files). Outcomes:
2,712 `parsed`, 17 `unsectioned`, 1 `stub`.

Two real defects were caught by visual inspection of raw XML vs Parquet and
fixed before merge:

1. **Uppercase `STAT.` citations (3 files):** `COMPS-1442.xml` (`100 STAT. 3341`),
   `COMPS-1483.xml` (`100 STAT. 3816, as amended`), and `COMPS-5311.xml`
   (`103 STAT. 783, as amended`) missed the initial case-sensitive regex.
   Making `_STAT_CITE_RE` case-insensitive recovered all 3 (331/331 stated
   Statutes at Large citations canonicalized to `NNN Stat. NNN`).
2. **`<preface><editionNote><currentThroughPublicLaw>` fallback (44 files):**
   44 compilations — including the two largest Acts in the corpus, Public Health
   Service Act (`COMPS-77777777`, `P.L. 119–118`) and Social Security Act
   (`COMPS-88888888`, `P.L. 119–103`) — leave `<meta><currentThroughPublicLaw>`
   empty while printing the amending Public Law inside
   `<preface><editionNote><currentThroughPublicLaw>`. Falling back to
   `<preface>` when `<meta>` yields no valid Public Law reduced
   `current_through_law_number` nulls from 114 (4.18%) to 70 (2.56%) while
   keeping `current_through_public_laws` faithful to `<meta>`.

Sampled raw XML members verified side-by-side against Parquet rows (`member_sha256` matched on all 11 sampled Acts):

- `COMPS-10542.xml` (33,745 B) — Hydropower Regulatory Efficiency Act of 2013 (`113-23`, `approved_date=2013-08-09`, 7 `uslm` sections, `[This law has not been amended]`).
- `COMPS-838.xml` (422,950 B) — Public Utility Regulatory Policies Act of 1978 (`PURPA`, 95th Congress, current through `117-58` / `2021-11-15`, 67 `uslm` sections; observed GPO `<explanationNote>` boilerplate misprinting "Public Law 113–23").
- `COMPS-10212.xml` (3,849 B) — Act of March 29, 1949 (`81st Congress`, `doc_number='ch38'`, `63 Stat. 17`, `unsectioned`, full text in `body_remainder`).
- `COMPS-3101.xml` (1,882 B) — Paperwork Reduction Act (`96th Congress`, sole `stub`: empty `<main/>`, `body_present=false`, preface points to 44 U.S.C. ch. 35 subch. I).
- `COMPS-10057.xml` (3,555 B) — Public Health Service Act Title XXXII (Repealed) (`78th Congress`, `unsectioned`, repeal note retained in `body_remainder`).
- `COMPS-1442.xml` (4,018 B) — Department of Defense Appropriations Act, 1987 (`99-591`, `100 Stat. 3341`, raw `current_through_public_laws=['99–591', '3341–109']` with out-of-range `3341` rejected so `current_through_law_number='99-591'`).
- `COMPS-1381.xml` (82,965 B) — Miscellaneous and Technical Immigration and Naturalization Amendments of 1991 (`102-232`, `105 Stat. 1733`, multi-entry `current_through_public_laws=['104–208', '115–141']` → highest valid `115-141`, 21 sections).
- `COMPS-5356.xml` (7,178 B) — Mitchell Act (`75th Congress`, `doc_number='ch193'`, `52 Stat. 345`, pre-1957 chapter currency `current_through_public_laws=['ch883']` → `current_through_law_number=NULL`, 3 sections).
- `COMPS-77777777.xml` (13,323,469 B) — Public Health Service Act (publisher omits `<congress>` and emits `<approvedDate>--</approvedDate>` → `approved_date=NULL`; preface fallback resolves `current_through_law_id='119-public-118'`, `current_through_date=2026-09-30`, 1,214 sections).
- `COMPS-88888888.xml` (20,419,253 B) — Social Security Act (`74th Congress`, `approved_date=1935-08-14`; preface fallback resolves `current_through_law_id='119-public-103'`, `current_through_date=2026-09-02`, 573 sections).
- `COMPS-13805.xml` (4,524,897 B) — Consolidated Appropriations Act, 2017 (`115-31`, current through `119-60` / `2025-12-18`, 1,065 sections exercising mixed `uslm` + `comps-dtd` + CALS table rendering).

### Null-rate and join summary (2026-12-03 dry-run)

- `statute_compilations` (2,730 rows) non-zero null rates: `congress` 0.04% (1),
  `approved_date` 0.04% (1), `edition_note` 1.79% (49),
  `current_through_law_number` / `current_through_law_id` 2.56% (70),
  `short_title` 6.74% (184), `doc_number` 10.11% (276),
  `enacted_law_number` / `enacted_law_id` 15.71% (429 — pre-1957 chapters and
  multi-Act omnibus compilations), `current_through_date` 51.43% (1,404 —
  unamended Acts carry `[This law has not been amended]` without a date),
  `statutes_at_large_cite` 87.88% (2,399 — publisher rarely populates Stat.
  cites in `<meta><citableAs>`).
- `statute_compilation_sections` (87,863 rows) non-zero null rates:
  `section_number` 1.39% (1,220), `section_number_value` 10.45% (9,183),
  `publisher_identifier` 16.41% (14,416), `heading` 19.79% (17,384),
  `publisher_id` 90.88% (79,849 — present on `comps-dtd` sections, absent on
  USLM sections), `parent_seq` 93.95% (82,547 — top-level sections).
- Verified cross-family join overlap against live R2 tables + dry-run 113–119
  `laws`: `statute_compilation_sections.compilation_id -> statute_compilations`
  87,863/87,863 (100% across all 2,712 parsed Acts); `congress -> congress_sessions`
  2,729/2,729 non-null Acts (100%, 71 Congresses 37th–119th);
  `enacted_law_number -> table3_historical_records.act_key` 2,059/2,301
  (89.48%); `current_through_law_number -> table3_historical_records.act_key`
  2,296/2,660 (86.32%); `enacted_law_id -> laws(113–119)` 1,282 rows (1,277
  distinct PLs); `current_through_law_id -> laws(113–119)` 2,034 rows (1,229
  distinct PLs).

### Sample limits

Side-by-side manual XML inspection covered 8 PLAW XML files spanning the
113th–119th Congresses (including public, private, mega-bill CARES Act, empty
`<citableAs/>`, and typo `"132 Stat.3670"`) and 11 COMPS XML files spanning
USLM, `comps-dtd` with CALS tables, stub, unsectioned/repealed, pre-1957
chapter, multi-PL currency, out-of-range currency typo, uppercase `STAT.`, and
the two largest compiled Acts (`COMPS-77777777`, `COMPS-88888888`). Automated
schema, XML-identity, zero-`unknown_element`, null-rate, and join-overlap
checks ran across 100% of both dry-run builds (all 2,202 PLAW laws / 53,965
sections and all 2,730 COMPS Acts / 87,863 sections).
