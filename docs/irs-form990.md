# Find a nonprofit return and trace its finances

The `irs-form990` pipeline streams official multi-year IRS Tax Exempt Organization Search (TEOS)
annual indexes and bulk XML ZIP archives into three receipts-free, `submission_year`-partitioned
Parquet tables: `irs990_filings`, `irs990_officers`, and `irs990_grants`. SpicyDocs owns
streaming Expat XML parsing, archive bounds, and URL validation; SpicyRegs owns Form 990
financial interpretation, partitioned Parquet building, dual-tier evidence retention, and
R2/MCP publication.

## Scope & Explicit Form-Type Boundaries

- **Form 990 (`ReturnTypeCd = "990"`, `<IRS990>`):** Interpreted across all visually qualified
  schema families in `QUALIFIED_VERSION_SPECS` (`2016v3.*`, `2017v2.*`, `2018v3.*`, `2019v5.*`,
  `2020v4.*`, `2021v4.*`, `2022v4.*`, `2022v5.*`, `2023v4.*`, `2023v5.*`, `2023v6.*`, `2024v5.*`,
  `2025v4.*`). Unreviewed older/other cohorts (`2015v2.*`, `2019v4.*`) and future schema releases
  (`2025v5.*`, `2026v*`) stay unqualified until raw visual review of rendered original XMLs;
  unrecognized versions are quarantined and fail the build above `0.1%`
  (`max_quarantined_ratio=0.001`) or `500` rows.
- **Form 990-EZ (`990EZ`), Form 990-PF (`990PF`), and Form 990-T (`990T`):** Present in the
  same IRS TEOS annual indexes and ZIP archives. The reader skips indexed members of these types
  using the CSV and validates their XML when a 2019–2020 member has no index row. The population
  summary counts both paths as exclusions by archive and year.
- **Form 990-N (e-Postcard):** Published by the IRS as a separate non-XML bulk file
  (`data-download-epostcard.zip`) with no financial, officer, or grant schedules; out of scope.
- **IRS Section 527 (Forms 8871/8872):** Political organization filings live in the separate
  `irs-527` family (`irs527_*` tables) and are never conflated with `irs-form990`. Both families
  carry literal 9-digit `ein` strings for explicit cross-family joins.

## Submission year and source records

For 2019–2020, `submission_year` is the year under which the IRS lists the ZIP archive. The
reader matches each member's exact 18-digit `OBJECT_ID` against `index_2019.csv` and
`index_2020.csv`. For 2021 onward, members still require a match in the same year's annual CSV.

Every filing, officer, and grant row shares the same `source_locator_json` for its filing. The
locator captures the archive descriptor, member path, and SHA-256 digests of the archive and XML
member. For 2019–2020 it also records `archive_year`, `index_year`, and `index_match`.

| `index_match` | What the locator records |
| --- | --- |
| `same_year` | The archive year's CSV and the matching row ordinal. |
| `adjacent_year` | The other legacy year's CSV and the matching row ordinal. The filing stays in the archive year's partition. |
| `xml_only_unindexed` | JSON `null` for `index`, `index_year`, and `index_row`. The filing has SQL `NULL` for `return_id` and `index_native_json`. |

Matched filings use the literal CSV `EIN`, `TAXPAYER_NAME`, `RETURN_ID`, and `TAX_PERIOD`, and
preserve the complete CSV row in `index_native_json`, including `DLN` and `SUB_DATE`. XML-only
filings use the XML filer's EIN and business-name lines joined with a space. A missing name is
SQL `NULL`. `tax_period` comes from `TaxPeriodEndDt` as `YYYYMM`. The XML timestamp supplies
neither a document locator number (`DLN`) nor a CSV submission date.

The reviewed IRS 2020 index contains some Form 990 rows with a year alone in
`TAX_PERIOD`. The reader retains the original value and row number in the index
lookup. If a ZIP member matches one of those rows, it is quarantined because
the index cannot corroborate the XML month. This treatment is tied to the
reviewed CSV digest and preserves its membership in both legacy-year searches.

## Streaming, source retention, and carry-forward

1. **Discover official IRS URLs sequentially:**
   `python -m spicy_regs.pipelines.irs_form990 discover --years 2019,2020 --output manifest.json`
   Performs one `GET` against `https://www.irs.gov/charities-non-profits/form-990-series-downloads`
   followed by strictly sequential `HEAD` probes (`min_interval >= 1.5s`, explicit `User-Agent`,
   immediate `CredentialRefusedError` abort on HTTP `401`/`403`). Selecting either legacy year
   discovers both legacy indexes and the ZIP groups for the requested years.
2. **Stream build with closed-year carry-forward:**
   `python -m spicy_regs.pipelines.irs_form990 sync-build --manifest manifest.json --output-dir fresh-output`
   - **Dual-tier evidence:** Annual index CSVs are retained under `policy="full"` in
     `CentralRawArchiveStore` (reusing exact retained originals by SHA-256 or verified
     `(url, etag, byte_size)` receipt match). Multi-hundred-MB TEOS XML ZIPs are streamed strictly
     sequentially (`max_workers=1`) under `policy="hash_only"` into one private temporary file at a
     time, parsed via single-pass Expat `scan_form990_return()`, and unlinked immediately before the
     next ZIP. Already-retained local ZIPs (such as `2023_TEOS_XML_01A.zip`) are also reused in
     place under `policy="hash_only"` so bulk ZIPs are never uploaded to R2 evidence.
   - **Checkpoints & year-level resume:** `checkpoints/<year>.json` records per-ZIP progress audit
     state (`completed_zips`, `pending_zips`, dispositions, and peak RSS) for operational tracking.
     Legacy checkpoints and year summaries include the `index_matching` version and fingerprints
     for both source indexes.
     Restart/resume operates at the **submission-year** boundary via `--carry-forward-generation` +
     `--carry-forward-summary` (not intra-year mid-ZIP resume).
   - **Carry-forward & truncation guard:** Passing `--carry-forward-generation <mirrored-generation>`
     with `--carry-forward-summary <prior-summary.json>` copies unchanged closed-year
     `submission_year=<YYYY>/part-*.parquet` members verbatim (failing closed if prior year
     metadata/fingerprints are missing or schemas drift) so `publish-local-generation` reuses them
     via server-side R2 `copy_object`. A requested legacy year rebuilds if its two-index metadata
     is stale. If an unlisted legacy year depends on a changed shared index, the build names the
     year to include on the next run. Bounded `--max-zips > 0` runs seal as `local-partial` and
     are blocked from live publication.
   - **Population checks:** The summary reports parsed and admitted Form 990s, exclusions,
     duplicates, and anomalies by archive and year. Legacy counts also show which index match
     path the member followed. Child rows retain an exact positional `source_xpath` and the
     complete entry in `native_entry_json`.
   - **Manual CI workflow:** `.github/workflows/refresh-irs-form990.yml` runs `discover` +
     `sync-build` + candidate validation (`skip_upload=true` dry-run default) and guarded
     `publish-local-generation` with live `publication.v2.json` re-read.

Offline single-slice replay (`acquire` and `build`) remains available for bounded fixtures and
explicitly selected object IDs.

## Querying & Witness Guarantees

Set `SPICY_REGS_DATA_DIR` to the resulting `generation/` to use normal local serving:

```sql
SELECT f.organization_name, f.ein, f.filing_id, f.tax_year,
       f.tax_period_end, f.submission_year, f.document_cnt_status,
       f.revenue_usd, f.expenses_usd, f.grants_paid_usd,
       g.recipient_name, g.recipient_ein, g.cash_usd, g.noncash_usd,
       g.purpose, g.source_xpath, g.source_locator_json
FROM irs990_filings f
LEFT JOIN irs990_grants g USING (filing_id, ein, submission_year)
WHERE f.ein = '943231120'
ORDER BY f.filing_id, g.entry_ordinal
```

- **Exact money & statuses:** All dollar columns use exact `DECIMAL(38,0)` reported whole US
  dollars with paired `_raw` and `_status` (`exact`, `absent`, `empty`). Missing fields remain
  `NULL` and never invent zero.
- **Unallocated grant gaps (Ruth Asawa Fund witness):** Ruth Asawa Fund (`ein = '943231120'`,
  `filing_id = '202330199349301313'`) reports `$42,610` revenue, `$30,070` expenses, and `$28,000`
  grants paid against a `$20,000` Schedule I domestic-organization grant to Friends of Scrap Inc
  (`recipient_ein = '942566798'`, `$0` noncash). The `$8,000` unallocated remainder stays explicit.
- **Corporate trustees in Part VII:** Institutional trustees/management firms reported with
  `<BusinessName>` and no `<PersonNm>` (e.g. `COMMERCE TRUST COMPANY` in `202300129349300400`)
  populate `irs990_officers.business_name` alongside nullable `person_name`.
- **IRS-redacted attachments:** `document_cnt_status` records `matched`, `redacted_fewer`
  (`observed < declared`), or `absent`; `observed > declared` still refuses.
- **Amendments and filing identity:** Distinct `OBJECT_ID` values identify separate filings,
  including amendments. Within a year, the build keeps the first byte-identical repost across
  ZIPs and counts it in `duplicate_identical_oids`. For the pinned 2020 index and reviewed ZIPs,
  a later numbered ZIP copy of a literal Form 990 can match the first CT1 copy under ordered XML
  comparison that excludes the IRS `ReturnHeader/BuildTS` and
  `ReturnHeader/FilingSecurityInformation` children. The build keeps the CT1 filing and its child
  rows, counts the match in `duplicate_reviewed_repost_oids`, and records both source locators
  and raw member hashes in the source evidence journal. Conflicting XML bytes and repeated IDs
  within a single ZIP are quarantined. Before sealing, the build checks global `filing_id` uniqueness
  across all partitions, including carried-forward years. A cross-year collision blocks sealing
  even if the XML bytes match. Each child key must be unique and resolve to one parent with the
  same `filing_id`, `ein`, and `submission_year`.
