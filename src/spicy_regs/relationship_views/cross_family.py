"""Cross-family MCP SQL relationship views for normalized and JSON-embedded bridges (ss-1z3l).

Every view preserves literal raw columns from its source tables, applies explicit
read-time normalization (e.g., blank-sentinel filtering, hyphenless EINs, district
GEOID alignment, case-insensitive ticker extraction, Assistance Listing JSON expansion),
and records source publication pins without asserting entity adjudication or completeness.
"""

from spicy_regs.table_joins import key_expression

from .sql_views import SQLView, pin


def _sam_exclusion_entity_vetting(p):
    return f"""WITH excl AS (
        SELECT snapshot_id, native_id, name_raw, exclusion_program_raw, excluding_agency_raw,
               active_date_raw, termination_date_raw,
               uei, cage_code, npi,
               {key_expression('uei', 'nonempty')} AS normalized_uei,
               {key_expression('cage_code', 'nonempty')} AS normalized_cage_code,
               {key_expression('npi', 'nonempty')} AS normalized_npi
        FROM sam_exclusion_observations
        WHERE {key_expression('uei', 'nonempty')} IS NOT NULL
           OR {key_expression('cage_code', 'nonempty')} IS NOT NULL
           OR {key_expression('npi', 'nonempty')} IS NOT NULL
    ),
    sam_uei AS (
        SELECT {key_expression('uei', 'nonempty')} AS uei, count(*) AS sam_registration_count
        FROM sam_entities WHERE {key_expression('uei', 'nonempty')} IS NOT NULL GROUP BY 1
    ),
    sam_cage AS (
        SELECT {key_expression('cage_code', 'nonempty')} AS cage_code, count(*) AS sam_cage_registration_count
        FROM sam_entities WHERE {key_expression('cage_code', 'nonempty')} IS NOT NULL GROUP BY 1
    ),
    usa_uei AS (
        SELECT {key_expression('uei', 'nonempty')} AS uei, count(*) AS usaspending_recipient_count
        FROM usaspending_recipients WHERE {key_expression('uei', 'nonempty')} IS NOT NULL GROUP BY 1
    ),
    cms_prov AS (
        SELECT {key_expression('npi', 'nonempty')} AS npi, count(*) AS medicare_provider_rows
        FROM cms_medicare_provider WHERE {key_expression('npi', 'nonempty')} IS NOT NULL GROUP BY 1
    ),
    cms_open AS (
        SELECT {key_expression('npi', 'nonempty')} AS npi, count(*) AS open_payments_rows
        FROM cms_open_payments_summaries WHERE {key_expression('npi', 'nonempty')} IS NOT NULL GROUP BY 1
    )
    SELECT e.snapshot_id, e.native_id, e.name_raw, e.exclusion_program_raw, e.excluding_agency_raw,
           e.active_date_raw, e.termination_date_raw,
           e.uei, e.cage_code, e.npi,
           coalesce(s.sam_registration_count, 0) AS sam_registration_count,
           coalesce(sc.sam_cage_registration_count, 0) AS sam_cage_registration_count,
           coalesce(u.usaspending_recipient_count, 0) AS usaspending_recipient_count,
           coalesce(m.medicare_provider_rows, 0) AS medicare_provider_rows,
           coalesce(o.open_payments_rows, 0) AS open_payments_rows,
           {pin(p, 'sam_exclusion_observations')} AS source_publication_json,
           'Blank raw strings are excluded at read time; non-zero counts indicate literal identifier overlap, not active debarment adjudication.'
               AS interpretation_limit
    FROM excl e
    LEFT JOIN sam_uei s ON e.normalized_uei = s.uei
    LEFT JOIN sam_cage sc ON e.normalized_cage_code = sc.cage_code
    LEFT JOIN usa_uei u ON e.normalized_uei = u.uei
    LEFT JOIN cms_prov m ON e.normalized_npi = m.npi
    LEFT JOIN cms_open o ON e.normalized_npi = o.npi
    WHERE coalesce(s.sam_registration_count, 0) > 0
       OR coalesce(sc.sam_cage_registration_count, 0) > 0
       OR coalesce(u.usaspending_recipient_count, 0) > 0
       OR coalesce(m.medicare_provider_rows, 0) > 0
       OR coalesce(o.open_payments_rows, 0) > 0"""


def _cms_drug_program_crosswalk(p):
    return f"""SELECT a.hcpcs_code, a.benefit_year, a.brand_name, a.generic_name, a.manufacturer_name,
           b.total_spending_usd AS part_b_spending_usd,
           d.total_spending_usd AS part_d_spending_usd,
           m.total_spending_usd AS medicaid_spending_usd,
           d.observation_id IS NOT NULL AS in_part_d,
           m.observation_id IS NOT NULL AS in_medicaid,
           {pin(p, 'cms_part_b_manufacturer_associations')} AS source_publication_json,
           'Cross-program spending figures remain separate per CMS program and benefit year; Part B spending is reported at HCPCS level, not split per manufacturer.'
               AS interpretation_limit
    FROM cms_part_b_manufacturer_associations a
    LEFT JOIN cms_part_b_drug_spending b
      ON a.hcpcs_code = b.hcpcs_code AND a.benefit_year = b.benefit_year
    LEFT JOIN cms_part_d_drug_spending d
      ON {key_expression('a.brand_name', 'nonempty')} = {key_expression('d.brand_name', 'nonempty')}
     AND {key_expression('a.generic_name', 'nonempty')} = {key_expression('d.generic_name', 'nonempty')}
     AND {key_expression('a.manufacturer_name', 'nonempty')} = {key_expression('d.manufacturer_name', 'nonempty')}
     AND a.benefit_year = d.benefit_year
    LEFT JOIN cms_medicaid_drug_spending m
      ON {key_expression('a.brand_name', 'nonempty')} = {key_expression('m.brand_name', 'nonempty')}
     AND {key_expression('a.generic_name', 'nonempty')} = {key_expression('m.generic_name', 'nonempty')}
     AND {key_expression('a.manufacturer_name', 'nonempty')} = {key_expression('m.manufacturer_name', 'nonempty')}
     AND a.benefit_year = m.benefit_year"""


def _irs_nonprofit_political_ein_links(p):
    return f"""WITH s527 AS (
        SELECT {key_expression('ein', 'hyphenless_ein')} AS normalized_ein,
               count(*) AS form8871_rows,
               min(organization_name) AS sample_527_name
        FROM irs527_form8871
        WHERE {key_expression('ein', 'hyphenless_ein')} IS NOT NULL
        GROUP BY 1
    ),
    f990 AS (
        SELECT {key_expression('ein', 'hyphenless_ein')} AS normalized_ein,
               count(*) AS form990_filing_rows,
               min(organization_name) AS sample_990_name
        FROM irs990_filings
        WHERE {key_expression('ein', 'hyphenless_ein')} IS NOT NULL
        GROUP BY 1
    ),
    g990 AS (
        SELECT {key_expression('recipient_ein', 'hyphenless_ein')} AS normalized_ein,
               count(*) AS form990_grant_rows
        FROM irs990_grants
        WHERE {key_expression('recipient_ein', 'hyphenless_ein')} IS NOT NULL
        GROUP BY 1
    )
    SELECT s.normalized_ein, s.form8871_rows, s.sample_527_name,
           coalesce(f.form990_filing_rows, 0) AS form990_filing_rows,
           f.sample_990_name,
           coalesce(g.form990_grant_rows, 0) AS form990_grant_rows,
           {pin(p, 'irs527_form8871')} AS source_publication_json,
           'Matched on hyphenless 9-digit EIN without mutating literal raw columns; placeholder EINs (e.g. 000000000) are preserved as reported, and EIN overlap does not merge separate tax filings.'
               AS interpretation_limit
    FROM s527 s
    LEFT JOIN f990 f ON s.normalized_ein = f.normalized_ein
    LEFT JOIN g990 g ON s.normalized_ein = g.normalized_ein
    WHERE coalesce(f.form990_filing_rows, 0) > 0 OR coalesce(g.form990_grant_rows, 0) > 0"""


def _house_disclosure_district_links(p):
    return f"""WITH filings AS (
        SELECT filing_id, doc_id, index_year, filing_type, first, last, state_district,
               CASE WHEN length(TRIM(state_district)) = 4 THEN UPPER(LEFT(TRIM(state_district), 2)) END AS normalized_state,
               CASE WHEN length(TRIM(state_district)) = 4 THEN RIGHT(TRIM(state_district), 2) END AS normalized_district2,
               {key_expression('state_district', 'postal_district_to_geoid')} AS normalized_district_geoid
        FROM house_disclosure_filings
        WHERE length(TRIM(state_district)) = 4
    ),
    acs AS (
        SELECT district_geoid, min(name) AS acs_district_name, count(*) AS acs_observation_count
        FROM census_acs_congressional_district_observations
        WHERE district_geoid IS NOT NULL
        GROUP BY 1
    ),
    mem AS (
        SELECT UPPER(TRIM(current_term_state)) AS st,
               {key_expression('current_term_district', 'district_unpadded')} AS dist,
               count(*) AS member_count
        FROM members
        WHERE current_term_state IS NOT NULL AND current_term_district IS NOT NULL
        GROUP BY 1, 2
    )
    SELECT f.filing_id, f.doc_id, f.index_year, f.filing_type, f.first, f.last, f.state_district,
           f.normalized_state, f.normalized_district2, f.normalized_district_geoid,
           a.acs_district_name,
           coalesce(a.acs_observation_count, 0) AS acs_observation_count,
           coalesce(m.member_count, 0) AS member_count,
           {pin(p, 'house_disclosure_filings')} AS source_publication_json,
           'District linkage normalizes postal state_district (e.g. OH01) to 4-digit Census GEOID (3901) and unpadded member district without mutating raw columns; historical pre-redistricting districts may not match current ACS boundaries.'
               AS interpretation_limit
    FROM filings f
    LEFT JOIN acs a ON f.normalized_district_geoid = a.district_geoid
    LEFT JOIN mem m
      ON f.normalized_state = m.st
     AND {key_expression('f.normalized_district2', 'district_unpadded')} = m.dist"""


def _senate_disclosure_sec_issuers(p):
    return f"""WITH parsed_sources AS (
        SELECT s.cik, TRY_CAST(s.metadata_json AS JSON) AS meta
        FROM sec_issuer_sources s
        WHERE s.kind = 'submissions'
    ),
    issuer_tickers AS (
        SELECT DISTINCT
               p.cik,
               json_extract_string(p.meta, '$.name') AS issuer_name,
               json_extract_string(p.meta, '$.ein') AS issuer_ein,
               UPPER(TRIM(json_extract_string(t.value, '$'), E' \\t\\r\\n')) AS normalized_ticker
        FROM parsed_sources p,
             json_each(CASE WHEN p.meta IS NOT NULL AND json_type(p.meta, '$.tickers') = 'ARRAY'
                            THEN json_extract(p.meta, '$.tickers') ELSE CAST('[]' AS JSON) END) t
        WHERE NULLIF(UPPER(TRIM(json_extract_string(t.value, '$'), E' \\t\\r\\n')), '') IS NOT NULL
    )
    SELECT tx.filing_year, tx.report_id, tx.row_number, tx.transaction_date,
           tx.owner, tx.ticker, tx.asset_name, tx.asset_type, tx.transaction_type, tx.amount_raw,
           i.cik, i.issuer_name, i.issuer_ein, i.normalized_ticker,
           {pin(p, 'senate_disclosure_transactions')} AS source_publication_json,
           {pin(p, 'sec_issuer_sources')} AS target_publication_json,
           'Case-insensitive UPPER(TRIM(ticker)) match against SEC EDGAR submissions tickers JSON without mutating literal raw ticker strings; bounded to captured SEC issuers.'
               AS interpretation_limit
    FROM senate_disclosure_transactions tx
    JOIN issuer_tickers i
      ON UPPER(TRIM(tx.ticker, E' \\t\\r\\n')) = i.normalized_ticker
    WHERE NULLIF(TRIM(tx.ticker, E' \\t\\r\\n'), '') IS NOT NULL"""


def _grants_usaspending_assistance_links(p):
    return f"""WITH parsed_grants AS (
        SELECT g.opportunity_id, g.opportunity_number, g.title, g.agency_code, g.post_date, g.close_date,
               TRY_CAST(g.assistance_listing_numbers_json AS JSON) AS alns
        FROM grants_opportunity_observations g
    ),
    grant_alns AS (
        SELECT DISTINCT
               g.opportunity_id, g.opportunity_number, g.title, g.agency_code, g.post_date, g.close_date,
               TRIM(json_extract_string(aln.value, '$'), E' \\t\\r\\n') AS assistance_listing_number
        FROM parsed_grants g,
             json_each(CASE WHEN g.alns IS NOT NULL AND json_type(g.alns) = 'ARRAY'
                            THEN g.alns ELSE CAST('[]' AS JSON) END) aln
        WHERE NULLIF(TRIM(json_extract_string(aln.value, '$'), E' \\t\\r\\n'), '') IS NOT NULL
    ),
    parsed_usa AS (
        SELECT award_key, federal_action_obligation, TRY_CAST(raw_cells_json AS JSON) AS raw_cells
        FROM usaspending_transactions
    ),
    usa_cfda AS (
        SELECT TRIM(json_extract_string(raw_cells, '$.cfda_number'), E' \\t\\r\\n') AS cfda_number,
               count(*) AS usaspending_transaction_count,
               count(DISTINCT award_key) AS usaspending_award_count,
               sum(federal_action_obligation) AS total_selected_obligations
        FROM parsed_usa
        WHERE raw_cells IS NOT NULL
          AND NULLIF(TRIM(json_extract_string(raw_cells, '$.cfda_number'), E' \\t\\r\\n'), '') IS NOT NULL
        GROUP BY 1
    )
    SELECT g.opportunity_id, g.opportunity_number, g.title, g.agency_code, g.post_date, g.close_date,
           g.assistance_listing_number,
           u.usaspending_transaction_count, u.usaspending_award_count, u.total_selected_obligations,
           {pin(p, 'grants_opportunity_observations')} AS source_publication_json,
           {pin(p, 'usaspending_transactions')} AS target_publication_json,
           'Links Grants.gov assistance_listing_numbers_json elements to USAspending cfda_number in raw_cells_json; bounded to the published USAspending award cohort.'
               AS interpretation_limit
    FROM grant_alns g
    JOIN usa_cfda u
      ON g.assistance_listing_number = u.cfda_number"""


CROSS_FAMILY_VIEWS = (
    SQLView(
        "sam_exclusion_entity_vetting",
        {
            "sam_exclusion_observations": (
                "snapshot_id", "native_id", "name_raw", "exclusion_program_raw",
                "excluding_agency_raw", "active_date_raw", "termination_date_raw",
                "uei", "cage_code", "npi",
            ),
            "sam_entities": ("uei", "cage_code"),
            "usaspending_recipients": ("uei",),
            "cms_medicare_provider": ("npi",),
            "cms_open_payments_summaries": ("npi",),
        },
        _sam_exclusion_entity_vetting,
        "SAM exclusion observations with non-empty UEI, CAGE code, or NPI overlap counts across SAM entities, USAspending recipients, CMS Medicare providers, and CMS Open Payments.",
        ("snapshot_id", "native_id"),
        rule_version="cross-family-sam-vetting/1",
        column_descriptions={
            "sam_registration_count": "Number of active sam_entities rows sharing this non-empty UEI.",
            "sam_cage_registration_count": "Number of active sam_entities rows sharing this non-empty CAGE code.",
            "usaspending_recipient_count": "Number of usaspending_recipients rows sharing this non-empty UEI.",
            "medicare_provider_rows": "Number of cms_medicare_provider rows sharing this non-empty NPI.",
            "open_payments_rows": "Number of cms_open_payments_summaries rows sharing this non-empty NPI.",
            "interpretation_limit": "Scope and debarment-adjudication limits for literal identifier overlap.",
        },
    ),
    SQLView(
        "cms_drug_program_crosswalk",
        {
            "cms_part_b_manufacturer_associations": (
                "hcpcs_code", "benefit_year", "brand_name", "generic_name", "manufacturer_name",
            ),
            "cms_part_b_drug_spending": ("hcpcs_code", "benefit_year", "total_spending_usd"),
            "cms_part_d_drug_spending": (
                "observation_id", "benefit_year", "brand_name", "generic_name",
                "manufacturer_name", "total_spending_usd",
            ),
            "cms_medicaid_drug_spending": (
                "observation_id", "benefit_year", "brand_name", "generic_name",
                "manufacturer_name", "total_spending_usd",
            ),
        },
        _cms_drug_program_crosswalk,
        "Cross-program CMS drug spending crosswalk linking Part B manufacturer associations to Part B HCPCS spending, Part D spending, and Medicaid spending by benefit year.",
        ("hcpcs_code", "benefit_year", "brand_name", "generic_name", "manufacturer_name"),
        rule_version="cross-family-cms-drugs/1",
        column_descriptions={
            "part_b_spending_usd": "Total Medicare Part B drug spending (USD) at the HCPCS-year level.",
            "part_d_spending_usd": "Total Medicare Part D drug spending (USD) for the matched brand, generic, manufacturer, and benefit year.",
            "medicaid_spending_usd": "Total Medicaid drug spending (USD) for the matched brand, generic, manufacturer, and benefit year.",
            "in_part_d": "Whether a matching Medicare Part D drug spending row exists for this drug-manufacturer-year.",
            "in_medicaid": "Whether a matching Medicaid drug spending row exists for this drug-manufacturer-year.",
            "interpretation_limit": "Program-boundary and HCPCS-level spending interpretation limits.",
        },
    ),
    SQLView(
        "irs_nonprofit_political_ein_links",
        {
            "irs527_form8871": ("ein", "organization_name"),
            "irs990_filings": ("ein", "organization_name"),
            "irs990_grants": ("recipient_ein",),
        },
        _irs_nonprofit_political_ein_links,
        "IRS Section 527 political organizations (Form 8871) overlapping IRS Form 990 filers or Schedule I grant recipients on hyphenless normalized 9-digit EIN.",
        ("normalized_ein",),
        rule_version="cross-family-irs-ein/1",
        column_descriptions={
            "normalized_ein": "Hyphenless 9-digit EIN computed at read time without mutating raw columns.",
            "form8871_rows": "Count of IRS Form 8871 rows carrying this normalized EIN.",
            "sample_527_name": "Representative Form 8871 organization name for this EIN.",
            "form990_filing_rows": "Count of IRS Form 990 filing rows carrying this normalized EIN.",
            "sample_990_name": "Representative Form 990 filer name for this EIN, or NULL if matched only via Schedule I grants.",
            "form990_grant_rows": "Count of IRS Form 990 Schedule I grant rows listing this normalized EIN as recipient_ein.",
            "interpretation_limit": "Limits on EIN normalization and separate tax filing boundaries.",
        },
    ),
    SQLView(
        "house_disclosure_district_links",
        {
            "house_disclosure_filings": (
                "filing_id", "doc_id", "index_year", "filing_type", "first", "last", "state_district",
            ),
            "census_acs_congressional_district_observations": ("district_geoid", "name"),
            "members": ("current_term_state", "current_term_district"),
        },
        _house_disclosure_district_links,
        "House financial disclosure filings linked to Census ACS congressional districts and members via postal-to-GEOID and unpadded-district normalization.",
        ("filing_id",),
        rule_version="cross-family-house-districts/1",
        column_descriptions={
            "normalized_state": "Two-letter uppercase postal state code parsed from state_district.",
            "normalized_district2": "Two-digit zero-padded district number parsed from state_district.",
            "normalized_district_geoid": "Four-digit Census district GEOID derived from postal state_district.",
            "acs_district_name": "Matched Census ACS congressional district label for this GEOID, if present.",
            "acs_observation_count": "Number of Census ACS observations for this district GEOID.",
            "member_count": "Number of members rows sharing this normalized state and unpadded current_term_district.",
            "interpretation_limit": "Redistricting and normalization limits for historical district codes.",
        },
    ),
    SQLView(
        "senate_disclosure_sec_issuers",
        {
            "senate_disclosure_transactions": (
                "filing_year", "report_id", "row_number", "transaction_date",
                "owner", "ticker", "asset_name", "asset_type", "transaction_type", "amount_raw",
            ),
            "sec_issuer_sources": ("cik", "kind", "metadata_json"),
        },
        _senate_disclosure_sec_issuers,
        "Senate Periodic Transaction Report trades matched case-insensitively on UPPER(TRIM(ticker)) to captured SEC EDGAR submission tickers.",
        ("report_id", "row_number", "cik"),
        rule_version="cross-family-senate-sec-ticker/1",
        column_descriptions={
            "issuer_name": "SEC submissions issuer name from sec_issuer_sources.metadata_json.",
            "issuer_ein": "SEC submissions EIN from sec_issuer_sources.metadata_json, if reported.",
            "normalized_ticker": "Uppercase trimmed ticker symbol matched across Senate PTRs and SEC submissions.",
            "interpretation_limit": "Case-insensitive ticker matching and bounded SEC issuer capture limits.",
        },
    ),
    SQLView(
        "grants_usaspending_assistance_links",
        {
            "grants_opportunity_observations": (
                "opportunity_id", "opportunity_number", "title", "agency_code",
                "post_date", "close_date", "assistance_listing_numbers_json",
            ),
            "usaspending_transactions": ("award_key", "federal_action_obligation", "raw_cells_json"),
        },
        _grants_usaspending_assistance_links,
        "Grants.gov opportunity announcements expanded by Assistance Listing Number (CFDA) and matched to USAspending assistance transactions.",
        ("opportunity_id", "assistance_listing_number"),
        rule_version="cross-family-grants-usaspending/1",
        column_descriptions={
            "assistance_listing_number": "Expanded Assistance Listing Number (CFDA) from grants_opportunity_observations.assistance_listing_numbers_json.",
            "usaspending_transaction_count": "Count of published usaspending_transactions rows with this CFDA number.",
            "usaspending_award_count": "Count of distinct usaspending_transactions award_key values with this CFDA number.",
            "total_selected_obligations": "Sum of federal_action_obligation across published USAspending transactions for this CFDA number.",
            "interpretation_limit": "Bounded USAspending cohort and JSON-extracted CFDA limits.",
        },
    ),
)
