# ACS county and congressional district comparisons

`census-acs` publishes two companion tables comparing population and median
household income in one American Community Survey (ACS) five-year vintage:

- `census_acs_county_observations`: counties and county-equivalents across all
  52 U.S. jurisdictions (50 states, District of Columbia, and Puerto Rico).
- `census_acs_congressional_district_observations`: congressional districts
  (including at-large `00`, non-voting delegate `98`, and Census undefined `ZZ`
  areas) across the same 52 jurisdictions.

SpicyDocs owns the original Census API responses, variable metadata, request
partitioning, and source release. SpicyRegs reads those verified releases and
writes an ordinary generation using the existing source-evidence and
publication paths.

## Published 2024 baseline scope

The live `census-acs` baseline covers the complete 2020–2024 ACS five-year
period (`dataset=acs/acs5`, `vintage=2024`) across all 52 jurisdictions (state
codes `01`–`56` plus Puerto Rico `72`), published in generation
`sha256:777a0f30cc64678f495f8637720be4c5ebf3741194f63be8f3a831c6c6896d1c`
(`2026-11-26T01:49:29Z`):

- `census_acs_county_observations.parquet`: 6,444 rows across 3,222 counties
  and county-equivalents × 2 measures (`population`, `median_household_income`),
  with 6,443 numeric estimates and 1 Census `-666666666` (`-`) unavailable
  median household income (De Baca County, New Mexico, `county_geoid=35011`).
- `census_acs_congressional_district_observations.parquet`: 880 rows across 440
  119th Congress (`source_geo_prefix=5001900US`, `congress_session_code=19`)
  district/delegate/undefined-area entries × 2 measures, with 877 numeric
  estimates and 3 Census `-666666666` (`-`) unavailable median household income
  rows on undefined `ZZ` areas (`09ZZ` Connecticut, `17ZZ` Illinois, `33ZZ` New
  Hampshire).

Completeness is verified against the admitted SpicyDocs source release for each
geography level (or an explicit `--counties` / `--districts` subset when
replaying a bounded slice), never inferred from partial returned rows. Other
ACS vintages and additional variables remain outside this baseline.

## Values and identifiers

The selected variables are `B01003_001E/M/EA/MA` (population) and
`B19013_001E/M/EA/MA` (median household income). Population uses persons; income
uses US dollars adjusted to the selected vintage. The full original variable
metadata remains in each row. Margins of error use the same units as their
estimates and the ACS 90% confidence level, as described in the
[Census guidance on estimates and margins of error](https://www2.census.gov/about/training-workshops/2026/2026-03-11-using-acs-estimates-margins-of-error-transcript.pdf).
A ranking of estimates alone does not establish a statistically significant
difference.

Exact decimal values never pass through floating point. Null, empty and Census
sentinel values remain distinct, with the original value and annotation alongside
the interpreted status. The
[Census annotation definitions](https://www.census.gov/data/developers/data-sets/acs-1year/notes-on-acs-estimate-and-annotation-values.html)
define the sentinel meanings and open-ended median intervals. A numeric median
annotation such as `250,000+` marks a lower bound; a numeric median followed by
`-` marks an upper bound. A standalone `-` is not interpreted as a numeric bound.
Unrecognized annotations remain visible. Controlled-estimate margins remain
explicit instead of silently becoming a reported zero.

County and district codes retain leading zeros. `county_geoid` joins the
two-character `state_code` and three-character `county_code`, reusing the County
row exported by RefSpec's maintained Census reader, pinned in
`src/spicy_regs/reference/refspec/census-county-geoid.json`. It defines the code
structure, not the county roster. `district_geoid` joins the two-character
`state_code` and two-character `congressional_district` (preserving `00`, `98`,
and `ZZ`). The original Census `GEO_ID` and the reference digest remain in every
observation.

## Replay and query

The build command reads local retained evidence only. Pass the admitted county
and congressional-district source release identities and verifier identities
explicitly to build both tables atomically across all 52 jurisdictions
(`--state '*'`), or pass a specific two-digit `--state` and `--counties` /
`--districts` list for a bounded local slice:

```sh
python -m spicy_regs.pipelines.census_acs \
  --source-release "$ACS_COUNTY_RELEASE" --source-blobs "$ACS_COUNTY_BLOBS" \
  --source-logical-id "$ACS_COUNTY_LOGICAL_ID" --source-digest "$ACS_COUNTY_DIGEST" \
  --verifier-implementation-id "$ACS_COUNTY_VERIFIER" \
  --cd-source-release "$ACS_CD_RELEASE" --cd-source-blobs "$ACS_CD_BLOBS" \
  --cd-source-logical-id "$ACS_CD_LOGICAL_ID" --cd-source-digest "$ACS_CD_DIGEST" \
  --cd-verifier-implementation-id "$ACS_CD_VERIFIER" \
  --vintage 2024 --state '*' \
  --output-dir "$ACS_OUTPUT"
```

Use a fresh output directory for each build. Missing, repeated or mismatched
geographies refuse the output. The command emits the ordinary generation and
source-evidence paths and exact generation identity. The generation uses
`publish-local-generation --family census-acs` (backed by
`sources.publication.publish_generation`); the build command does not publish
it. Source refresh stays in the maintained SpicyDocs acquisition and replay
workflow.

Rehearse against the live index before any cutover:

```sh
uv run --frozen publish-local-generation \
  --family census-acs --generation "$ACS_OUTPUT/generation" \
  --evidence "$ACS_EVIDENCE" --dry-run --live-index "$ACS_PRIOR_INDEX" \
  --output "$ACS_DRY_RUN"
```

The dry run retains the shared-archive, schema-parity, and exact
source-evidence checks, and leaves the supplied index unchanged. A wrong family
or missing/mismatched source evidence refuses. See
[the maintained publication steps](local-family-refresh.md#the-publish-steps-for-every-family).

Point the local SQL consumer's `SPICY_REGS_DATA_DIR` at the `generation/`
directory (or query live via MCP). These queries inspect income comparisons,
margins of error, and source URLs across counties and congressional districts:

```sql
SELECT state_code, county_geoid, name, estimate, margin_of_error, unit,
       estimate_status, margin_status,
       json_extract_string(value_sources_json, '$.B19013_001E.request_url') AS source_url,
       source_release_digest
FROM census_acs_county_observations
WHERE vintage = 2024
  AND measure = 'median_household_income'
ORDER BY estimate DESC NULLS LAST
LIMIT 20;

SELECT state_code, district_geoid, name, estimate, margin_of_error, unit,
       estimate_status, congress_session_code
FROM census_acs_congressional_district_observations
WHERE vintage = 2024
  AND measure = 'median_household_income'
ORDER BY estimate DESC NULLS LAST
LIMIT 20;
```

Both tables retain the source record ID, release digest, literal estimate and
margin cells, all annotations, and per-variable response hashes and row/column
locators. The bounded original source archive is retained once through the
existing `CaptureEvidence` owner. No additional downloader, query engine or cache
is introduced.
