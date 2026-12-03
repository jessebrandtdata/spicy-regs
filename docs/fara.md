# Follow disclosed FARA relationships, individual agents, and filing evidence

The FARA pipeline publishes DOJ's full production Foreign Agents Registration Act
bulk exports (`Registrants`, `ForeignPrincipals`, `RegistrantDocs`, and
`ShortForms`) on a weekly schedule (`rollup-fara.yml`, Sundays 11:23 UTC) via
`run-rollup-fara`. Bulk index publication is decoupled from per-URL PDF downloads,
reads each DOJ ZIP once in a single pass, publishes receipts-free with
`policy="hash_only"` source evidence (so raw bulk ZIPs are never duplicated into
R2 `source-evidence/blobs/`), and exits unchanged when all four export SHA-256
digests match the live generation.

DOJ's production XML bulk exports (`FARA_All_{Registrants,ForeignPrincipals,RegistrantDocs,ShortForms}.xml.zip`)
are the lossless qualified input path: raw visual reviews on November 13, 2026 and
December 3, 2026 confirmed that DOJ's parallel CSV exports contain unescaped
embedded double quotes across all four files (corrupting column widths on 15 rows
of `FARA_All_ForeignPrincipals.csv`), whereas the cp1252-decoded XML exports
parse losslessly across the entire population with zero malformed rows.

For local acquisition or bounded cohort/PDF workflows, the CLI remains available:

```sh
# Full DOJ bulk population (default: XML exports, hash_only evidence, no PDF downloads)
uv run --frozen python -m spicy_regs.pipelines.fara acquire \
  --output-dir /new/acquisition --captures-out /new/captures.json
uv run --frozen python -m spicy_regs.pipelines.fara build \
  --captures /new/captures.json --output-dir /new/candidate

# Optional bounded cohort with explicit PDF retention
uv run --frozen python -m spicy_regs.pipelines.fara acquire \
  --registrant 6335 --registrant 7649 \
  --document-url https://efile.fara.gov/docs/6335-Exhibit-AB-20160224-3.pdf \
  --output-dir /new/acquisition --captures-out /new/captures.json
```

The generation contains [registrants](tables/fara_registrants.md),
[foreign principals](tables/fara_foreign_principals.md),
[filings](tables/fara_filings.md), [short-form individual agents](tables/fara_short_forms.md),
and [export accounting](tables/fara_snapshots.md). Native registration numbers and
publisher PDF filenames remain text. Repeated DOJ registrant observations (such as
registration `5769`, which appears twice with distinct termination dates) survive
without deduplication. Separate principal entity IDs are not supplied;
`source_record_id` identifies each exact source row. Literal native fields, source
coordinates, and original ZIP/member hashes remain queryable.

`registration_status`, `relationship_status`, and `short_form_status` describe
termination-date evidence. `no_termination_reported` preserves an absent or blank
termination value without claiming independently confirmed current activity.
`terminated` requires a parseable `MM/DD/YYYY` termination date; malformed dates
remain `unresolved`. Date diagnostics distinguish `value`, `absent`, `blank`, and
`unparsed` source values. Filings dated after capture are preserved with
`date_after_capture=true`. Pre-digitization paper filings carrying DOJ's literal
`Available-FARA-Public-Office` sentinel in `URL` record `document_id=null` and
`document_status=public_office_only`; online PDF links without separately retained
PDF bytes record `document_status=not_selected`.

This ordinary SQL example traces a registrant's foreign principals and filed
documents, and a second query lists its individual short-form agents:

```sql
SELECT r.registration_number, r.registrant_name,
       p.principal_name, p.country, p.relationship_status,
       f.document_type, f.stamped_date, f.document_url,
       f.association_status, f.document_status
FROM fara_registrants r
JOIN fara_foreign_principals p USING (registration_number)
JOIN fara_filings f ON f.foreign_principal_observation_id = p.source_record_id
WHERE r.registration_number = '6335'
ORDER BY f.stamped_date DESC;

SELECT sf.registration_number, sf.registrant_name,
       sf.short_form_first_name, sf.short_form_last_name,
       sf.short_form_date, sf.termination_date, sf.short_form_status
FROM fara_short_forms sf
WHERE sf.registration_number = '6335'
ORDER BY sf.short_form_date DESC;
```

A filing joins to a principal observation only when registration number,
principal label and country match exactly and uniquely within the export.
`export_label_unique` means that limited source-label association. Duplicate labels
remain `ambiguous_label`; other nonempty labels remain `unresolved_label`; filings
without a principal label remain `registrant_only`. No fuzzy matching, identity
equivalence, date-based attribution, financial interpretation, or activity
extraction is performed. Registrant-level filings must not be joined to every
principal and presented as principal-specific facts.

Freshness is monitored daily by `scripts/check_rollup_freshness.py` via
`fara_filings.stamped_date` (14-day budget excluding `date_after_capture=true`),
matching the weekly Sunday schedule plus holiday slack.
